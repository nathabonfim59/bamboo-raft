package session

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"

	"golang.org/x/sys/unix"
)

// ExitBroken is the exit code of a command that was refused because the
// environment exists and can't be used as a whole (EX_SOFTWARE).
const ExitBroken = 70

// originalCommand is where sshd puts the client's command when it runs another.
const originalCommand = "SSH_ORIGINAL_COMMAND"

// Main is `bbraft-guest session`, which sshd runs as the sandbox user for every
// session on a key without a command= of its own ([AuthorizedKeysMain] adds
// one). It adds the variables in force and replaces
// itself with the user's login shell, started as sshd would have started it.
// It returns, with an exit code, only when it can't.
//
//	-store DIR   the environment store
//	-sftp CMD    the command of sshd's sftp subsystem
//
// It reads the store's files and never asks the guest agent, so a session
// starts when the agent hangs or is gone. Without any set it adds nothing and
// says nothing. With a broken one, a terminal login, sftp and scp start without
// any of its variables and with a warning, so that nobody is locked out; a
// command, or a script on stdin, is refused with [ExitBroken], because it would
// run with settings missing.
func Main(args []string, stderr io.Writer) int {
	fail := func(code int, format string, a ...any) int {
		fmt.Fprintf(stderr, "bbraft: "+format+"\n", a...)
		return code
	}
	fs := flag.NewFlagSet("bbraft-guest session", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	store := fs.String("store", DefaultDir, "environment store")
	sftp := fs.String("sftp", "/usr/lib/openssh/sftp-server", "command of the sftp subsystem")
	if err := fs.Parse(args); err != nil || fs.NArg() > 0 {
		return fail(1, "usage: bbraft-guest session [-store DIR] [-sftp COMMAND]")
	}

	command, hasCommand := os.LookupEnv(originalCommand)
	login := !hasCommand && isTerminal(os.Stdin)
	var vars []string
	set, err := Load(*store)
	switch {
	case err == nil && set != nil:
		vars = set.Env
	case err == nil:
	case login || hasCommand && (isSFTP(command, *sftp) || isSCP(command)):
		fail(0, "warning: the sandbox environment is incomplete; this session starts without its variables")
	default:
		return fail(ExitBroken, "the sandbox environment is incomplete, so nothing was started; apply the environment again or restart the sandbox")
	}

	account := lookupAccount("/etc/passwd", os.Getuid())
	if login {
		welcome(os.Stdout, account.home, "/run/motd.dynamic", "/etc/motd") // as pam_motd
	}
	name := filepath.Base(account.shell)
	argv := []string{"-" + name}
	if hasCommand {
		argv = []string{name, "-c", command}
	}
	err = syscall.Exec(account.shell, argv, environment(os.Environ(), vars))
	if errors.Is(err, syscall.E2BIG) {
		return fail(1, "the command and the sandbox environment are too large together")
	}
	return fail(1, "start %s: %v", account.shell, err)
}

// environment returns what the user's shell gets: the variables sshd set,
// without what the shell that ran this program added, and over them the set's.
// HOME and what describes this very connection stay sshd's.
func environment(outer, vars []string) []string {
	names := map[string]bool{originalCommand: true, "SHLVL": true, "_": true, "PWD": true, "OLDPWD": true}
	own := map[string]bool{"HOME": true}
	for _, kv := range outer {
		if name, _, _ := strings.Cut(kv, "="); name == "TERM" || strings.HasPrefix(name, "SSH_") {
			own[name] = true
		}
	}
	var added []string
	for _, kv := range vars {
		if name, _, _ := strings.Cut(kv, "="); !own[name] {
			names[name] = true
			added = append(added, kv)
		}
	}
	kept := slices.DeleteFunc(slices.Clone(outer), func(kv string) bool {
		name, _, _ := strings.Cut(kv, "=")
		return names[name]
	})
	return append(kept, added...)
}

// isSFTP reports whether command is the sftp subsystem's. OpenSSH 9.6 puts a
// space after a subsystem command that has no arguments.
func isSFTP(command, sftp string) bool { return strings.TrimSuffix(command, " ") == sftp }

// isSCP reports whether command is the remote side of scp: scp, options, and
// among them -t (receive) or -f (send).
func isSCP(command string) bool {
	words := strings.Fields(command)
	if len(words) == 0 || words[0] != "scp" {
		return false
	}
	for _, w := range words[1:] {
		if w == "-t" || w == "-f" {
			return true
		}
		if !strings.HasPrefix(w, "-") || w == "--" {
			return false
		}
	}
	return false
}

func isTerminal(f *os.File) bool {
	_, err := unix.IoctlGetTermios(int(f.Fd()), unix.TCGETS)
	return err == nil
}

type account struct{ home, shell string }

// lookupAccount reads the home directory and login shell of uid from a
// passwd(5) file. As for sshd, no shell means /bin/sh.
func lookupAccount(passwd string, uid int) account {
	a := account{home: os.Getenv("HOME")}
	data, _ := os.ReadFile(passwd) // unreadable: the fallback below
	for line := range strings.Lines(string(data)) {
		f := strings.Split(strings.TrimSuffix(line, "\n"), ":")
		if len(f) == 7 && f[2] == strconv.Itoa(uid) {
			a = account{home: f[5], shell: f[6]}
			break
		}
	}
	if a.shell == "" {
		a.shell = "/bin/sh"
	}
	return a
}

// welcome prints the message of the day, which sshd leaves out when a command
// is forced. Nothing is run for it.
func welcome(w io.Writer, home string, files ...string) {
	if _, err := os.Stat(filepath.Join(home, ".hushlogin")); err == nil {
		return
	}
	for _, name := range files {
		if f, err := os.Open(name); err == nil {
			io.Copy(w, io.LimitReader(f, 64<<10))
			f.Close()
		}
	}
}
