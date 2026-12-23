//go:build linux

package guest

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// environReport is bash that sets names to the variables that its process got
// from its parent with a planted value. It reads what the kernel keeps of the
// execve, not the variables of the shell, and never shows a value.
const environReport = `names=
while IFS= read -r -d '' kv; do
	case ${kv#*=} in *` + environPlanted + `*) names+=" ${kv%%=*}" ;; esac
done </proc/$$/environ
`

// environExecStream collects what a command prints.
type environExecStream struct {
	grpc.ServerStream
	ctx context.Context
	out bytes.Buffer
}

func (s *environExecStream) Context() context.Context { return s.ctx }

func (s *environExecStream) Send(ev *nodev1.ExecEvent) error {
	s.out.Write(ev.GetStdout())
	return nil
}

// TestEnvironOwnProcesses: the applied variables are for the commands of the
// sandbox user. The agent does not take them, and neither does a process it
// starts for its own work: LD_PRELOAD or PATH would let the user decide what
// runs there, in the case of systemctl as root.
func TestEnvironOwnProcesses(t *testing.T) {
	// The agent finds systemctl in its own PATH.
	bin, record := t.TempDir(), filepath.Join(t.TempDir(), "record")
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	standIn := func(name, then string) string {
		t.Helper()
		path := filepath.Join(bin, name)
		script := "#!/bin/bash\n" + environReport + fmt.Sprintf("echo \"%s:$names\" >>'%s'\n%s\n", name, record, then)
		if err := os.WriteFile(path, []byte(script), 0o755); err != nil {
			t.Fatal(err)
		}
		return path
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	helper := standIn("helper", "exec '"+exe+"'")
	standIn("systemctl", "echo inactive")

	vm := newEnvironVM(t)
	for _, files := range []any{vm.svc.files, vm.svc.environ.home} {
		files.(*helperFiles).exe = helper
	}
	// runs returns the report lines of the processes that do started, which
	// have to be so many at least.
	runs := func(what string, least int, do func()) []string {
		t.Helper()
		if err := os.WriteFile(record, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		do()
		b, err := os.ReadFile(record)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Fields(strings.ReplaceAll(string(b), " ", ","))
		t.Logf("%s: %d processes", what, len(lines))
		if len(lines) < least {
			t.Errorf("%s: %d processes reported, want %d or more", what, len(lines), least)
		}
		return lines
	}

	env := map[string]string{"MARKER": environPlanted}
	for _, name := range []string{"LD_PRELOAD", "PATH", "HOME"} {
		env[name] = "/" + environPlanted + "/" + name
	}
	apply := func(revision uint64) func() {
		return func() {
			vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: revision, Env: env, Files: []*nodev1.SecretFile{environFile(".env", "x")}})
		}
	}
	apply(1)()

	// The positive control, with the same report: a command gets them, all but
	// HOME, which is always that of the sandbox.
	command := environReport + `echo "got:$names"; echo "home:$HOME"`
	want := "got: LD_PRELOAD MARKER PATH\nhome:" + vm.home + "\n"
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stream := &environExecStream{ctx: ctx}
	if err := vm.svc.Exec(&guestv1.ExecRequest{Command: command}, stream); err != nil {
		t.Fatal(err)
	}
	if got := stream.out.String(); got != want {
		t.Errorf("Exec: %q, want %q", got, want)
	}
	done := filepath.Join(vm.home, "started")
	if _, err := vm.svc.StartProcess(ctx, &guestv1.StartProcessRequest{ProcessId: 1, Command: "{ " + command + "; } >started.new; /bin/mv started.new started"}); err != nil {
		t.Fatal(err)
	}
	var got []byte
	for got == nil && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
		got, _ = os.ReadFile(done)
	}
	if string(got) != want {
		t.Errorf("StartProcess: %q, want %q", got, want)
	}
	// The command wrote its output and ended, but the supervisor still syncs
	// the logs and writes the exit record under .bbraft/processes/1, and a
	// service's Shutdown leaves supervisors running. Wait for the EXITED
	// state, which is set after that record, so nothing writes into the
	// directory once the test returns and TempDir removes it.
	for ctx.Err() == nil {
		out, err := vm.svc.GetProcess(ctx, &guestv1.GetProcessRequest{ProcessId: 1})
		if err != nil {
			t.Fatal(err)
		}
		if out.GetProcess().GetState() == nodev1.ProcessState_PROCESS_STATE_EXITED {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err := ctx.Err(); err != nil {
		t.Fatalf("the started process did not end: %v", err)
	}

	// The agent's own work while the variables are in force.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	vm.svc.desktopAddr = ln.Addr().String()
	ln.Close() // nobody answers: systemctl is asked, and then starts the unit
	vm.svc.desktopUnitFile = filepath.Join(bin, "systemctl")
	for _, tt := range []struct {
		what  string
		least int
		do    func()
	}{
		{"a file RPC", 1, func() {
			if _, err := vm.svc.StatFile(ctx, &guestv1.StatFileRequest{Path: "."}); err != nil {
				t.Error(err)
			}
		}},
		{"EnsureDesktop", 2, func() {
			if _, err := vm.svc.EnsureDesktop(ctx, &guestv1.EnsureDesktopRequest{}); err != nil {
				t.Error(err)
			}
		}},
		{"the next ApplyEnvironment", 2, apply(2)},
		{"a scrub", 2, func() { vm.apply(&guestv1.ApplyEnvironmentRequest{Revision: 3, Env: env, Scrub: true}) }},
	} {
		for _, line := range runs(tt.what, tt.least, tt.do) {
			if name, names, _ := strings.Cut(line, ":"); names != "" {
				t.Errorf("%s: the process %s got%s", tt.what, name, strings.ReplaceAll(names, ",", " "))
			}
		}
	}

	// The agent itself: what it was started with, and what it would pass on.
	started, err := os.ReadFile("/proc/self/environ")
	if err != nil {
		t.Fatal(err)
	}
	for what, vars := range map[string][]string{"was started with": strings.Split(string(started), "\x00"), "has": os.Environ()} {
		for _, kv := range vars {
			if name, value, _ := strings.Cut(kv, "="); strings.Contains(value, environPlanted) {
				t.Errorf("the agent %s the applied %s", what, name)
			}
		}
	}
	if !slices.Contains(vm.vars(), "MARKER="+environPlanted) {
		t.Error("the variables are no longer in force, so this showed nothing")
	}
}
