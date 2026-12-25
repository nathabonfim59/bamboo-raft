package cli

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"uuid"
)

// shellIDEnv names the environment variable that gives a shell its identity.
// `bbraft shell-init` prints the line that sets it once per shell.
const shellIDEnv = "BBRAFT_SHELL"

// shellsDirName is the directory of per-shell state inside the configuration
// directory: one <id>.json file for each shell.
const shellsDirName = "shells"

const (
	// minShellIDLen and maxShellIDLen bound the id, which becomes a file name.
	minShellIDLen = 16
	maxShellIDLen = 64
	// maxShellStateBytes bounds one state file when reading; real ones are tiny.
	maxShellStateBytes = 64 << 10
	// maxShellConversations bounds the sandboxes whose conversation one shell
	// remembers; past it the older ones are forgotten (a lost entry only means
	// the conversation has to be named once).
	maxShellConversations = 200
	// shellStateMaxAge is how long a shell's file may stay untouched before the
	// shell counts as dead and the file is removed.
	shellStateMaxAge = 14 * 24 * time.Hour
	// shellTouchAfter is how stale a file's modification time must be before a
	// read refreshes it.
	shellTouchAfter = 24 * time.Hour
	// maxShellStateFiles bounds how many shell files are kept; the least
	// recently used go first.
	maxShellStateFiles = 200
)

// shellState is the content of shells/<id>.json.
type shellState struct {
	// Current is the sandbox most recently created or forked in this shell.
	Current string `json:"current,omitzero"`
	// Conversations maps a sandbox id to the conversation this shell prompted
	// last on it.
	Conversations map[string]string `json:"conversations,omitempty"`
}

// shellID returns this shell's id: the value of BBRAFT_SHELL when it has the
// form `bbraft shell-init` generates (16 to 64 lower-case letters and digits),
// "" otherwise (a script, CI, or a shell without the init line). The value
// becomes a file name, so any other value is refused, never used as a path; a
// non-empty one that is refused earns one warning on stderr.
func (a *App) shellID() string {
	if a.opts.Getenv == nil {
		// An App built without options (a bare literal) has no environment.
		return ""
	}
	id := a.opts.Getenv(shellIDEnv)
	if validShellID(id) {
		return id
	}
	if id != "" && !a.shellWarned && a.out != nil {
		a.shellWarned = true
		fmt.Fprintf(a.out.Stderr, "bbraft: ignoring %s: it is not a shell id from bbraft shell-init; the shell setup is off\n", shellIDEnv)
	}
	return ""
}

// validShellID reports whether id is a shell id of the form shell-init makes.
func validShellID(id string) bool {
	if len(id) < minShellIDLen || len(id) > maxShellIDLen {
		return false
	}
	for _, r := range id {
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	return true
}

// loadShellState reads this shell's state. A missing or unreadable file is an
// empty state: the state is a convenience, never a reason to fail a command.
func (a *App) loadShellState(ctx context.Context, id string) shellState {
	var state shellState
	dir, err := a.configDir()
	if err != nil || ctx.Err() != nil {
		return state
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return state
	}
	defer root.Close()
	shells, err := root.OpenRoot(shellsDirName)
	if err != nil {
		return state
	}
	defer shells.Close()
	file, err := shells.Open(id + ".json")
	if err != nil {
		return state
	}
	defer file.Close()
	if info, err := file.Stat(); err == nil && time.Since(info.ModTime()) > shellTouchAfter {
		// A shell that is still in use keeps its file from being pruned.
		now := time.Now()
		shells.Chtimes(id+".json", now, now)
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxShellStateBytes+1))
	if err != nil || len(raw) > maxShellStateBytes {
		return state
	}
	if err := json.Unmarshal(raw, &state); err != nil {
		return shellState{}
	}
	return state
}

// updateShellState applies change to this shell's state and writes it back
// atomically: temporary file, then rename, mode 0600 in a 0700 directory. It
// also prunes the files of dead shells. Two commands of one shell that update
// at the same moment can lose one update; the last writer wins.
func (a *App) updateShellState(ctx context.Context, id string, change func(*shellState)) error {
	dir, err := a.configDir()
	if err != nil {
		return err
	}
	state := a.loadShellState(ctx, id)
	change(&state)
	raw, err := json.Marshal(state)
	if err != nil {
		return errors.New("encode shell state failed")
	}
	if err := os.MkdirAll(filepath.Join(dir, shellsDirName), 0o700); err != nil {
		return fmt.Errorf("create shell state directory: %w", err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return fmt.Errorf("open config directory: %w", err)
	}
	defer root.Close()
	shells, err := root.OpenRoot(shellsDirName)
	if err != nil {
		return fmt.Errorf("open shell state directory: %w", err)
	}
	defer shells.Close()
	if err := atomicWriteIn(shells, id+".json", raw); err != nil {
		return fmt.Errorf("write shell state: %w", err)
	}
	pruneShellStates(shells, id, time.Now())
	return nil
}

// atomicWriteIn writes raw to name inside root through a temporary file and a
// rename, with mode 0600.
func atomicWriteIn(root *os.Root, name string, raw []byte) error {
	tmp := ".tmp-" + uuid.NewV7().String()
	file, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		file.Close()
		root.Remove(tmp)
		return err
	}
	if err := file.Close(); err != nil {
		root.Remove(tmp)
		return err
	}
	if err := root.Rename(tmp, name); err != nil {
		root.Remove(tmp)
		return err
	}
	return nil
}

// pruneShellStates removes the state files of shells that were not used for
// shellStateMaxAge, then the least recently used ones beyond
// maxShellStateFiles. The file of keep (this shell) is never removed. Errors
// are ignored: pruning is housekeeping.
func pruneShellStates(shells *os.Root, keep string, now time.Time) {
	entries, err := fs.ReadDir(shells.FS(), ".")
	if err != nil {
		return
	}
	type shellFile struct {
		name string
		when time.Time
	}
	var kept []shellFile
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		name := entry.Name()
		if name == keep+".json" {
			continue
		}
		isState := strings.HasSuffix(name, ".json")
		isTemp := strings.HasPrefix(name, ".tmp-")
		if !isState && !isTemp {
			continue
		}
		if now.Sub(info.ModTime()) > shellStateMaxAge {
			shells.Remove(name)
			continue
		}
		if isState {
			kept = append(kept, shellFile{name, info.ModTime()})
		}
	}
	// This shell's file counts toward the bound too.
	if over := len(kept) + 1 - maxShellStateFiles; over > 0 {
		slices.SortFunc(kept, func(x, y shellFile) int { return x.when.Compare(y.when) })
		for _, victim := range kept[:over] {
			shells.Remove(victim.name)
		}
	}
}

// currentSandbox returns the sandbox `current` names in this shell.
func (a *App) currentSandbox(ctx context.Context) (string, error) {
	id := a.shellID()
	if id == "" {
		return "", &CLIError{
			Code: "no_shell",
			Message: "current needs the shell setup (add: eval \"$(bbraft shell-init bash)\" to your shell's startup file; " +
				"see bbraft shell-init --help); scripts and CI have no current sandbox: pass the sandbox id",
		}
	}
	if sandbox := a.loadShellState(ctx, id).Current; sandbox != "" {
		return sandbox, nil
	}
	return "", &CLIError{
		Code:    "no_current_sandbox",
		Message: "no sandbox was created or forked in this shell yet: pass the sandbox id, or run bbraft new first",
	}
}

// setCurrentSandbox makes sandbox the current one of this shell. Outside a
// shell with the setup it does nothing. A failure to save is reported on
// stderr and never fails the command: the sandbox exists either way.
func (a *App) setCurrentSandbox(ctx context.Context, sandbox string) {
	id := a.shellID()
	if id == "" || sandbox == "" {
		return
	}
	err := a.updateShellState(ctx, id, func(s *shellState) { s.Current = sandbox })
	if err != nil {
		fmt.Fprintf(a.out.Stderr, "bbraft: could not remember the current sandbox: %v\n", err)
	}
}

// sandboxArgPaths lists the commands whose positional argument at the given
// index is a sandbox id, by command path below the root. These accept
// "current".
var sandboxArgPaths = map[string]int{
	"exec": 0, "stop": 0, "resume": 0, "fork": 0, "recover": 0, "extend": 0,
	"share": 0, "unshare": 0,
	"rename": 0, "info": 0, "usage": 0, "delete": 0, "snapshot": 0, "snapshot latest": 0,
	"snapshots": 0, "push": 0, "ssh": 0, "events": 0, "desktop": 0, "browser": 0, "forward": 0,
	"ps": 0, "prompt": 0, "conversations": 0, "steer": 0, "interrupt": 0,
	"host": 0, "host list": 0, "host hide": 0,
	"port open": 0, "port list": 0, "port close": 0,
	"history list": 0, "history show": 0, "history output": 0,
	"agents install": 0,
}

// resolveSandboxArg replaces "current" in the sandbox position of cmd's
// arguments with the shell's current sandbox, in place. Commands run after the
// root's pre-run hook see the resolved id.
func (a *App) resolveSandboxArg(ctx context.Context, path string, all bool, args []string) error {
	index, ok := sandboxArgPaths[path]
	if path == "snapshot delete" && all {
		index, ok = 0, true
	}
	if !ok || index >= len(args) || args[index] != "current" {
		return nil
	}
	sandbox, err := a.currentSandbox(ctx)
	if err != nil {
		return err
	}
	args[index] = sandbox
	return nil
}
