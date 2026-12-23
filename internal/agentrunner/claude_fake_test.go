package agentrunner

import (
	"bufio"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestMain lets the test binary stand in for the claude executable: a test
// starts it with BBRAFT_FAKE_CLAUDE=1 in the environment (the helper-process
// pattern) and it replays a fixture instead of running tests.
func TestMain(m *testing.M) {
	switch os.Getenv("BBRAFT_FAKE_CLAUDE_CHILD") {
	case "":
	case "late":
		// A descendant of the fake opencode that writes to its inherited
		// standard output after the fake exited: events one second apart.
		for _, id := range []string{"A", "B", "C"} {
			time.Sleep(time.Second)
			fmt.Printf(`{"type":"text","sessionID":"ses_late","part":{"id":"prt_late_%s","messageID":"msg_late","type":"text","text":"%s"}}`+"\n", id, id)
		}
		os.Exit(0)
	case "ignore-term":
		// A tool the fake claude started that survives its parent's SIGTERM.
		signal.Ignore(syscall.SIGTERM)
		fmt.Println("ready") // the parent goes on only now: SIGTERM is ignored from here on
		time.Sleep(time.Minute)
		os.Exit(0)
	case "vibe-chatter":
		// A descendant of the fake vibe that writes to its inherited standard
		// output without end (lines that are not entries).
		for {
			fmt.Println("chatter")
			time.Sleep(50 * time.Millisecond)
		}
	case "hold-stdout":
		// A tool of the fake codex that holds its parent's stdout open and
		// keeps the default signal actions.
		time.Sleep(time.Minute)
		os.Exit(0)
	case "ignore-int-term":
		// A tool of the fake codex that survives SIGINT and SIGTERM: only
		// SIGKILL ends it.
		signal.Ignore(syscall.SIGINT, syscall.SIGTERM)
		fmt.Println("ready")
		time.Sleep(time.Minute)
		os.Exit(0)
	default:
		fmt.Println("ready")
		time.Sleep(time.Minute)
		os.Exit(0)
	}
	if os.Getenv("BBRAFT_FAKE_CLAUDE") == "1" {
		os.Exit(fakeClaudeMain())
	}
	if os.Getenv("BBRAFT_FAKE_OPENCODE") == "1" {
		os.Exit(fakeOpenCodeMain())
	}
	if os.Getenv("BBRAFT_FAKE_CODEX") == "1" {
		os.Exit(fakeCodexMain())
	}
	if os.Getenv("BBRAFT_FAKE_KIMI") == "1" {
		os.Exit(fakeKimiMain())
	}
	if os.Getenv("BBRAFT_FAKE_VIBE") == "1" {
		os.Exit(fakeVibeMain())
	}
	if os.Getenv("BBRAFT_FAKE_PI") == "1" {
		os.Exit(fakePiMain())
	}
	os.Exit(runGuarded(m))
}

// runGuarded runs the tests with a PATH and a HOME that are empty temporary
// directories, so that no test can find, let alone run, a real claude,
// opencode or codex. (A check that none is reachable would run after PATH was replaced
// and could never fire, so there is none.)
func runGuarded(m *testing.M) int {
	dir, err := os.MkdirTemp("", "claude-test-env-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "agentrunner tests: no temporary directory")
		return 1
	}
	defer os.RemoveAll(dir)
	os.Setenv("PATH", dir)
	os.Setenv("HOME", dir)
	return m.Run()
}

// fakeClaudeMain is the fake claude. It replays the fixture named by
// BBRAFT_FAKE_CLAUDE_SCRIPT line by line and appends what it sees to the file
// named by BBRAFT_FAKE_CLAUDE_LOG ("args ...", "env ...", "stdin <line>").
//
// A fixture line is one of:
//
//	"# ..."          a comment
//	"#wait-user"     read the next stdin line (the prompt or a steer)
//	"#replay-last"   echo the last stdin line back as a replayed user event
//	"#wait-sigint"   block until SIGINT arrives (it is trapped from the start)
//	"#ignore-sigterm" ignore SIGTERM from now on
//	"#sleep-ms N"    sleep N milliseconds without reading stdin
//	"#exit-if-resume N" exit with status N at once when started with --resume
//	"#child"         start a sleeping child in the same process group
//	"#child-ignore-term" the same, and the child ignores SIGTERM
//	"#hold"          never go on
//	"#stderr TEXT"   write TEXT to standard error
//	"#exit N"        exit with status N
//	anything else    written to standard output as it is
//
// At the end of the fixture the process waits for its stdin to close, so
// that it lives on between turns like the real thing.
func fakeClaudeMain() int {
	data, err := os.ReadFile(os.Getenv("BBRAFT_FAKE_CLAUDE_SCRIPT"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake claude: no script")
		return 70
	}
	logPath := os.Getenv("BBRAFT_FAKE_CLAUDE_LOG")
	record := func(kind, text string) {
		f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return
		}
		fmt.Fprintf(f, "%s %s\n", kind, text)
		f.Close()
	}
	wd, _ := os.Getwd()
	record("args", strings.Join(os.Args[1:], " "))
	record("env", fmt.Sprintf("autoupdater=%s traffic=%s cwd=%s",
		os.Getenv("DISABLE_AUTOUPDATER"), os.Getenv("CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC"), wd))

	sigint := make(chan os.Signal, 8)
	signal.Notify(sigint, syscall.SIGINT)
	stdin := make(chan string, 16)
	// Standard input is read from the first "#wait-user" on, so that a
	// process that sleeps first is one that does not read its stdin yet.
	readStdin := sync.OnceFunc(func() {
		go func() {
			sc := bufio.NewScanner(os.Stdin)
			sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
			for sc.Scan() {
				stdin <- sc.Text()
			}
			close(stdin)
		}()
	})

	var last string
	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "# "):
		case line == "#wait-user":
			readStdin()
			l, ok := <-stdin
			if !ok {
				return 0
			}
			last = l
			record("stdin", l)
		case line == "#replay-last":
			var in struct {
				UUID    string `json:"uuid"`
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
			}
			json.Unmarshal([]byte(last), &in)
			echo, _ := json.Marshal(map[string]any{
				"type":               "user",
				"message":            map[string]any{"role": "user", "content": in.Message.Content},
				"parent_tool_use_id": nil,
				"session_id":         "sess-1",
				"uuid":               in.UUID,
				"isReplay":           true,
			})
			fmt.Println(string(echo))
		case line == "#wait-sigint":
			<-sigint
		case line == "#ignore-sigterm":
			signal.Ignore(syscall.SIGTERM)
		case strings.HasPrefix(line, "#sleep-ms "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#sleep-ms "))
			time.Sleep(time.Duration(n) * time.Millisecond)
		case strings.HasPrefix(line, "#exit-if-resume "):
			if slices.Contains(os.Args[1:], "--resume") {
				n, _ := strconv.Atoi(strings.TrimPrefix(line, "#exit-if-resume "))
				fmt.Fprintln(os.Stderr, "No conversation found")
				return n
			}
		case line == "#child" || line == "#child-ignore-term":
			mode := "1"
			if line == "#child-ignore-term" {
				mode = "ignore-term"
			}
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=" + mode}
			ready, err := child.StdoutPipe()
			if err != nil {
				fmt.Fprintln(os.Stderr, "fake claude: no child")
				return 70
			}
			if err := child.Start(); err != nil {
				fmt.Fprintln(os.Stderr, "fake claude: no child")
				return 70
			}
			// The child says when it is set up (its signals are), so the
			// test cannot signal it before.
			if line, err := bufio.NewReader(ready).ReadString('\n'); err != nil || line != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake claude: the child did not start")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case line == "#hold":
			time.Sleep(time.Hour)
		case strings.HasPrefix(line, "#stderr "):
			fmt.Fprintln(os.Stderr, strings.TrimPrefix(line, "#stderr "))
		case strings.HasPrefix(line, "#exit "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#exit "))
			return n
		default:
			fmt.Println(line)
		}
	}
	readStdin()
	for range stdin {
	}
	return 0
}

// claudeTimer is a timer of a claudeClock.
type claudeTimer struct {
	d       time.Duration
	f       func()
	stopped bool
	fired   bool
}

// claudeClock is the injected clock of the adapter: timers fire when the
// test says so.
type claudeClock struct {
	t       *testing.T
	mu      sync.Mutex
	timers  []*claudeTimer
	changed chan struct{}
}

func newClaudeClock(t *testing.T) *claudeClock {
	return &claudeClock{t: t, changed: make(chan struct{}, 1)}
}

// after is the adapter's AfterFunc.
func (c *claudeClock) after(d time.Duration, f func()) func() bool {
	tm := &claudeTimer{d: d, f: f}
	c.mu.Lock()
	c.timers = append(c.timers, tm)
	c.mu.Unlock()
	select {
	case c.changed <- struct{}{}:
	default:
	}
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		was := !tm.stopped && !tm.fired
		tm.stopped = true
		return was
	}
}

// find returns a timer of duration d that is neither stopped nor fired.
func (c *claudeClock) find(d time.Duration) *claudeTimer {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, tm := range c.timers {
		if tm.d == d && !tm.stopped && !tm.fired {
			return tm
		}
	}
	return nil
}

// pending reports whether a timer of duration d is armed.
func (c *claudeClock) pending(d time.Duration) bool { return c.find(d) != nil }

// fire waits for a timer of duration d to be armed and runs it.
func (c *claudeClock) fire(d time.Duration) {
	c.t.Helper()
	deadline := time.After(20 * time.Second)
	for {
		if tm := c.find(d); tm != nil {
			c.mu.Lock()
			tm.fired = true
			c.mu.Unlock()
			tm.f()
			return
		}
		select {
		case <-c.changed:
		case <-deadline:
			c.t.Fatalf("no timer of %v was armed", d)
		}
	}
}
