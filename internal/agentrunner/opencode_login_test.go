package agentrunner

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// These tests cover the sign-in of OpenCode 2.x, which keeps its logins in a
// database (opencode.db) and not in auth.json. The program they run is a
// script that answers `auth list --standalone` with a text; the texts
// openCodeLoginStored and openCodeLoginEnvOnly, and the empty one, are those
// the real 2.6.0 prints (stdout, exit status 0; recordings c7rec-1 and c7rec-2).
// The form without --standalone leaves the background service running, so the
// fake program refuses it.
//
// Everything runs in temporary directories with a script as the program: no
// OpenCode, no network, no SQLite. XDG_DATA_HOME and OPENCODE_DB of the test
// process are cleared by [openCodeLoginHome], for [OpenCode.Detect] reads the
// process's environment.

const (
	openCodeLoginStored   = `echo "Anthropic  API key                     stored"`
	openCodeLoginEnvOnly  = `echo "Anthropic  ANTHROPIC_API_KEY           environment"`
	openCodeLoginNothing  = `echo "No authenticated integrations"`
	openCodeLoginPathEnv  = "PATH=/usr/bin:/bin"
	openCodeLoginDBFile   = ".local/share/opencode/opencode.db"
	openCodeLoginAuthFile = ".local/share/opencode/auth.json"
)

// openCodeLoginHome makes a home directory with the layout of OpenCode 2.6.0:
// a database file and no auth.json.
func openCodeLoginHome(t *testing.T) string {
	t.Helper()
	t.Setenv("XDG_DATA_HOME", "")
	t.Setenv("OPENCODE_DB", "")
	home := t.TempDir()
	localWrite(t, home, openCodeLoginDBFile, "SQLite format 3\x00")
	return home
}

// openCodeLoginScript is a program that answers `auth list --standalone`
// (exactly those three arguments: the form without --standalone starts the
// background service, so it answers it with a failure) with listBody, and
// `--version` with 2.6.0.
func openCodeLoginScript(t *testing.T, listBody string) string {
	t.Helper()
	return claudeScript(t, t.TempDir(), "opencode", `if [ $# -eq 3 ] && [ "$1" = "auth" ] && [ "$2" = "list" ] && [ "$3" = "--standalone" ]; then
`+listBody+`
else
echo "2.6.0"
fi`)
}

// openCodeLoginRuns is how many times a script wrote a line "run" to the file
// path.
func openCodeLoginRuns(t *testing.T, path string) int {
	t.Helper()
	b, err := os.ReadFile(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.Count(string(b), "run\n")
}

// TestOpenCodeDetectSignedInByDatabase: with the layout of 2.6.0 (the login
// only in opencode.db, no auth.json) the adapter reports the login the
// program lists, and only a stored one.
func TestOpenCodeDetectSignedInByDatabase(t *testing.T) {
	tests := []struct {
		name string
		list string
		want bool
	}{
		{"a stored login", openCodeLoginStored, true},
		{"nothing listed", openCodeLoginNothing, false},
		{"only a key variable of the environment", openCodeLoginEnvOnly, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := openCodeLoginHome(t)
			o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, tt.list)})
			want := agentwire.HarnessState{Provider: agentwire.ProviderOpenCode, Installed: true, Version: "2.6.0", LocalLogin: tt.want}
			if st := o.Detect(t.Context()); st != want {
				t.Fatalf("Detect = %+v, want %+v", st, want)
			}
			if _, err := os.Stat(filepath.Join(home, openCodeLoginAuthFile)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("the test layout has an auth.json: %v", err)
			}
		})
	}
}

// TestOpenCodeSignedInLayouts: the program is asked only when a database file
// of the layout exists, wherever the data directory and the database are put.
func TestOpenCodeSignedInLayouts(t *testing.T) {
	tests := []struct {
		name  string
		files []string // under the home directory
		env   []string // {home} is the home directory
		want  bool     // the answer, and whether the program was asked at all
	}{
		{"opencode.db", []string{openCodeLoginDBFile}, nil, true},
		{"another channel's database", []string{".local/share/opencode/opencode-next.db"}, nil, true},
		{"no files", nil, nil, false},
		{"auth.json only", []string{openCodeLoginAuthFile}, nil, false},
		{"a file that is not a database", []string{".local/share/opencode/other.json"}, nil, false},
		{"the write-ahead file alone", []string{".local/share/opencode/opencode.db-wal"}, nil, true},
		{"XDG_DATA_HOME", []string{"xdg/opencode/opencode.db"}, []string{"XDG_DATA_HOME={home}/xdg"}, true},
		{"XDG_DATA_HOME, the database in the default place", []string{openCodeLoginDBFile}, []string{"XDG_DATA_HOME={home}/xdg"}, false},
		{"XDG_DATA_HOME not absolute is ignored", []string{openCodeLoginDBFile}, []string{"XDG_DATA_HOME=xdg"}, true},
		{"OPENCODE_DB relative", []string{".local/share/opencode/mine.db"}, []string{"OPENCODE_DB=mine.db"}, true},
		{"OPENCODE_DB names another file", []string{openCodeLoginDBFile}, []string{"OPENCODE_DB=mine.db"}, false},
		{"OPENCODE_DB absolute", []string{"elsewhere/mine.db"}, []string{"OPENCODE_DB={home}/elsewhere/mine.db"}, true},
		{"OPENCODE_DB in memory", []string{openCodeLoginDBFile}, []string{"OPENCODE_DB=:memory:"}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := t.TempDir()
			counter := filepath.Join(t.TempDir(), "runs")
			for _, f := range tt.files {
				localWrite(t, home, f, "SQLite format 3\x00")
			}
			env := []string{openCodeLoginPathEnv}
			for _, e := range tt.env {
				env = append(env, strings.ReplaceAll(e, "{home}", home))
			}
			o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, fmt.Sprintf("echo run >> %s\n%s", counter, openCodeLoginStored))})
			if got := o.SignedIn(t.Context(), env); got != tt.want {
				t.Fatalf("SignedIn = %v, want %v", got, tt.want)
			}
			wantRuns := 0
			if tt.want {
				wantRuns = 1
			}
			if n := openCodeLoginRuns(t, counter); n != wantRuns {
				t.Fatalf("the program was run %d times, want %d", n, wantRuns)
			}
		})
	}
}

// TestOpenCodeSignedInTexts: what the program says, fail closed: only a stored
// row is a login; an exit status, a text that is not a list, an empty text, a
// text over the cap and a program that does not answer in time are not.
func TestOpenCodeSignedInTexts(t *testing.T) {
	long := `i=0
while [ $i -lt 3000 ]; do
echo "anthropic  a-label-that-makes-the-line-long-enough-to-pass-the-cap  stored"
i=$((i+1))
done`
	tests := []struct {
		name string
		list string
		want bool
	}{
		{"a stored row", openCodeLoginStored, true},
		{"a stored row among others", openCodeLoginEnvOnly + "\n" + openCodeLoginStored, true},
		{"a stored row first, then an environment row", openCodeLoginStored + "\n" + openCodeLoginEnvOnly, true},
		{"a stored row with a label of two words", `echo "Anthropic  my work account  stored"`, true},
		{"a stored row with a trailing space and a carriage return", `printf 'Anthropic  API key  stored \r\n'`, true},
		{"nothing listed", openCodeLoginNothing, false},
		{"an environment row", openCodeLoginEnvOnly, false},
		{"prose that ends in the word stored", `echo "nothing is stored"`, false},
		{"a row with one space between its columns", `echo "anthropic work stored"`, false},
		{"a stored row, then exit status 3", "echo \"anthropic  work  stored\"\nexit 3", false},
		{"not a list", `echo "hello"`, false},
		{"a header that is not a row", "echo \"Integration  Source  Type\"\necho \"anthropic  work  stored\"", false},
		{"a row of a type that is not known", `echo "anthropic  work  oauth"`, false},
		{"a row of two words", `echo "anthropic stored"`, false},
		{"no output", `true`, false},
		{"output over the cap", long, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := openCodeLoginHome(t)
			o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, tt.list)})
			if got := o.SignedIn(t.Context(), []string{openCodeLoginPathEnv}); got != tt.want {
				t.Fatalf("SignedIn = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestOpenCodeSignedInTimeout: a program that does not answer in time is ended
// with the processes it started, and the answer is false.
func TestOpenCodeSignedInTimeout(t *testing.T) {
	home := openCodeLoginHome(t)
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, "sleep 30\n"+openCodeLoginStored)})
	o.probeTimeout = 300 * time.Millisecond
	start := time.Now()
	if o.SignedIn(t.Context(), []string{openCodeLoginPathEnv}) {
		t.Fatal("a program that did not answer counts as signed in")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("the program was waited for %v, its timeout is %v", d, o.probeTimeout)
	}
}

// TestOpenCodeSignedInStopsWithItsContext: the context of the caller ends the
// program too.
func TestOpenCodeSignedInStopsWithItsContext(t *testing.T) {
	home := openCodeLoginHome(t)
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, "sleep 30\n"+openCodeLoginStored)})
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(200*time.Millisecond, cancel)
	start := time.Now()
	if o.SignedIn(ctx, []string{openCodeLoginPathEnv}) {
		t.Fatal("a stopped program counts as signed in")
	}
	if d := time.Since(start); d > 10*time.Second {
		t.Fatalf("the program was waited for %v after its context ended", d)
	}
}

// TestOpenCodeSignedInEndsTheGroup: what the program left running in its
// process group is ended when it exits, so a probe never leaves a process
// behind.
func TestOpenCodeSignedInEndsTheGroup(t *testing.T) {
	home := openCodeLoginHome(t)
	marker := filepath.Join(t.TempDir(), "late")
	body := fmt.Sprintf("(sleep 0.4; echo late > %s) >/dev/null 2>&1 &\n%s", marker, openCodeLoginStored)
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, body)})
	if !o.SignedIn(t.Context(), []string{openCodeLoginPathEnv}) {
		t.Fatal("the stored login was not seen")
	}
	time.Sleep(time.Second)
	if _, err := os.Stat(marker); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("a process the program started outlived it (stat: %v)", err)
	}
}

// TestOpenCodeSignedInAsksAgainOnlyWhenTheDatabaseChanges: the answer is kept
// while the program and the database files are as they were, and asked for
// again when a file's size changes; a failed answer is not kept.
func TestOpenCodeSignedInAsksAgainOnlyWhenTheDatabaseChanges(t *testing.T) {
	home := openCodeLoginHome(t)
	dir := t.TempDir()
	counter := filepath.Join(dir, "runs")
	state := filepath.Join(dir, "signed")
	body := fmt.Sprintf("echo run >> %s\nif [ -e %s ]; then\n%s\nelse\n%s\nfi", counter, state, openCodeLoginStored, openCodeLoginNothing)
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, body)})
	env := []string{openCodeLoginPathEnv}
	ask := func(want bool, runs int, what string) {
		t.Helper()
		if got := o.SignedIn(t.Context(), env); got != want {
			t.Fatalf("%s: SignedIn = %v, want %v", what, got, want)
		}
		if n := openCodeLoginRuns(t, counter); n != runs {
			t.Fatalf("%s: the program was run %d times in all, want %d", what, n, runs)
		}
	}
	ask(false, 1, "first look")
	ask(false, 1, "same files")

	// The user signs in: the program and opencode.db change (a longer file).
	if err := os.WriteFile(state, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	ask(false, 1, "signed in, database not yet written")
	localWrite(t, home, openCodeLoginDBFile, "SQLite format 3\x00 with a stored credential")
	ask(true, 2, "database changed")
	ask(true, 2, "same files again")

	// A write-ahead file is a change too.
	localWrite(t, home, openCodeLoginDBFile+"-wal", "w")
	ask(true, 3, "write-ahead file")

	// A failed answer is not kept: it is asked for again.
	failing := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, "echo run >> "+counter+"\nexit 3")})
	for range 2 {
		if failing.SignedIn(t.Context(), env) {
			t.Fatal("a failing program counts as signed in")
		}
	}
	if n := openCodeLoginRuns(t, counter); n != 5 {
		t.Fatalf("a failing program was run %d times in all, want 5 (3 before, 2 now)", n)
	}
}

// TestOpenCodeSignedInKeyIsTakenAfterTheProbe: the program writes its database
// as it answers (a longer file, a new time), so the files are looked at after
// it ended: a second look with nothing else changed does not run it, and a
// change made after the answer does.
func TestOpenCodeSignedInKeyIsTakenAfterTheProbe(t *testing.T) {
	home := openCodeLoginHome(t)
	db := filepath.Join(home, openCodeLoginDBFile)
	counter := filepath.Join(t.TempDir(), "runs")
	body := fmt.Sprintf("echo run >> %s\necho \"more of the database\" >> %s\n%s", counter, db, openCodeLoginStored)
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, body)})
	env := []string{openCodeLoginPathEnv}
	before, err := os.Stat(db)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		if !o.SignedIn(t.Context(), env) {
			t.Fatalf("look %d: the stored login was not seen", i+1)
		}
	}
	if after, err := os.Stat(db); err != nil || after.Size() <= before.Size() {
		t.Fatalf("the program did not write the database (stat: %v); the test proves nothing", err)
	}
	if n := openCodeLoginRuns(t, counter); n != 1 {
		t.Fatalf("the program was run %d times in 3 looks that saw no change after its answer, want 1", n)
	}

	// Something else writes the database after the answer.
	if f, err := os.OpenFile(db, os.O_APPEND|os.O_WRONLY, 0); err != nil {
		t.Fatal(err)
	} else {
		_, werr := f.WriteString("a session was saved")
		if cerr := f.Close(); werr != nil || cerr != nil {
			t.Fatalf("write: %v, close: %v", werr, cerr)
		}
	}
	if !o.SignedIn(t.Context(), env) {
		t.Fatal("the stored login was not seen after a change")
	}
	if n := openCodeLoginRuns(t, counter); n != 2 {
		t.Fatalf("the program was run %d times after a change of the database, want 2", n)
	}
}

// TestOpenCodeSignedInEnvironment: the program gets the search path, the
// locale, the places of its data and the no-update variable, HOME of the
// adapter, and no credential or other variable of the sandbox.
func TestOpenCodeSignedInEnvironment(t *testing.T) {
	home := t.TempDir()
	xdg := filepath.Join(home, "xdg")
	localWrite(t, home, "xdg/opencode/custom.db", "SQLite format 3\x00")
	out := filepath.Join(t.TempDir(), "env")
	o := NewOpenCode(OpenCodeOptions{Home: home, Binary: openCodeLoginScript(t, "env > "+out+"\n"+openCodeLoginStored)})
	env := []string{
		openCodeLoginPathEnv,
		"HOME=/nonexistent-canary-home",
		"ANTHROPIC_API_KEY=canary-anthropic",
		"OPENCODE_API_KEY=canary-opencode",
		"OPENCODE_BASE_URL=http://203.0.113.5/canary-base",
		"SECRET_KEY=canary-secret",
		"XDG_DATA_HOME=" + xdg,
		"OPENCODE_DB=custom.db",
		"LANG=C",
	}
	if !o.SignedIn(t.Context(), env) {
		t.Fatal("the stored login was not seen")
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	seen := string(b)
	if strings.Contains(seen, "canary") {
		t.Fatalf("a credential or a variable of the sandbox reached the program:\n%s", seen)
	}
	lines := strings.Split(seen, "\n")
	for _, want := range []string{
		"HOME=" + home, openCodeLoginPathEnv, "XDG_DATA_HOME=" + xdg, "OPENCODE_DB=custom.db", "LANG=C", "OPENCODE_DISABLE_AUTOUPDATE=1",
	} {
		if !slices.Contains(lines, want) {
			t.Errorf("the program's environment lacks %s", want)
		}
	}
}

// TestOpenCodeSignedInLogsNoOutput: what the program prints, on its standard
// output or error, is in no log line.
func TestOpenCodeSignedInLogsNoOutput(t *testing.T) {
	logs := &coreLogBuffer{}
	log := slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	for _, list := range []string{
		"echo \"boom CANARY-STDERR\" >&2\necho \"anthropic  CANARY-STDOUT  stored\"",
		"echo \"boom CANARY-STDERR\" >&2\necho \"CANARY-STDOUT\"\nexit 3",
		"echo \"boom CANARY-STDERR\" >&2\necho \"anthropic  CANARY-STDOUT  oauth\"",
	} {
		home := openCodeLoginHome(t)
		o := NewOpenCode(OpenCodeOptions{Home: home, Log: log, Binary: openCodeLoginScript(t, list)})
		o.SignedIn(t.Context(), []string{openCodeLoginPathEnv})
	}
	if s := logs.String(); s == "" || strings.Contains(s, "CANARY") {
		t.Fatalf("log lines of the probe: %q", s)
	}
}

// TestRunnerSeesAnOpenCodeDatabaseLogin: the hello's recheck and the check
// before a prompt (configuredNow, which decides whether a prompt runs at all)
// both see a login that is only in opencode.db. With nothing stored, no
// database or an auth.json the detector already counts, nothing changes; and
// the program is not asked when the detector's own answer is yes.
func TestRunnerSeesAnOpenCodeDatabaseLogin(t *testing.T) {
	tests := []struct {
		name     string
		list     string
		noDB     bool
		authFile bool
		want     bool
		wantRuns int
	}{
		{"a stored login in the database", openCodeLoginStored, false, false, true, 1},
		{"nothing stored", openCodeLoginNothing, false, false, false, 1},
		{"no database", openCodeLoginStored, true, false, false, 0},
		{"auth.json is enough, the program is not asked", openCodeLoginNothing, true, true, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			home := openCodeLoginHome(t)
			if tt.noDB {
				if err := os.Remove(filepath.Join(home, openCodeLoginDBFile)); err != nil {
					t.Fatal(err)
				}
			}
			if tt.authFile {
				localWrite(t, home, openCodeLoginAuthFile, "{}")
			}
			counter := filepath.Join(t.TempDir(), "runs")
			bin := openCodeLoginScript(t, fmt.Sprintf("echo run >> %s\n%s", counter, tt.list))
			env := []string{openCodeLoginPathEnv}
			r, err := New(Options{
				StateDir:  t.TempDir(),
				Home:      home,
				Caller:    newFakeControlPlane(),
				LoadEnv:   func() ([]string, error) { return env, nil },
				Harnesses: []Harness{NewOpenCode(OpenCodeOptions{Home: home, Binary: bin})},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer r.close()
			if got := r.localLogins(t.Context(), env)[agentwire.ProviderOpenCode]; got != tt.want {
				t.Errorf("localLogins = %v, want %v", got, tt.want)
			}
			if got := r.configuredNow(t.Context(), agentwire.ProviderOpenCode, env); got != tt.want {
				t.Errorf("configuredNow = %v, want %v", got, tt.want)
			}
			if n := openCodeLoginRuns(t, counter); n > tt.wantRuns {
				t.Errorf("the program was run %d times, want at most %d", n, tt.wantRuns)
			}
		})
	}
}
