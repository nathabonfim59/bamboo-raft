package agentrunner

import (
	"bufio"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// fakeKimiMain is the fake `kimi acp` (the test binary, started with
// BBRAFT_FAKE_KIMI=1 in the environment). It replays a fixture line by line,
// and appends what it sees to the file named by BBRAFT_FAKE_KIMI_LOG
// ("args ...", "cwd ...", "stdin <line>", "child <pid>", "hold now").
//
// BBRAFT_FAKE_KIMI_SCRIPT names the fixture, or several separated by commas:
// the Nth process started with the same log replays the Nth (the last one
// when there are fewer), so that a test can follow a conversation across
// processes.
//
// The recorded fixtures (m0b-stdin__kimi-*-stdout, what kimi printed while
// M0b drove it) replay as they are: a line that answers a request (an "id"
// with a result or an error, no "method") is written only once the request
// with that id was read on stdin, so the answers come in the order of the
// adapter's requests; every other line (an update, a request of the agent) is
// written once the request that the next answer line of the fixture answers
// was read (the prompt's updates after the prompt, a session/load's replay
// after the load), or, after the last answer, once a session/prompt was read,
// as the real kimi only talks after it was asked. A fixture line is one of:
//
//	"# ..." and "#M0-..."   a comment
//	"#wait METHOD"          wait until a message of METHOD was read on stdin
//	"#wait-id N"            wait until a request with id N was read
//	"#wait-raw TEXT"        wait until a stdin line holding TEXT was read
//	"#wait-file"            wait until the file named by BBRAFT_FAKE_KIMI_GATE
//	                        exists (a test lets a turn end by creating it)
//	"#write-now"            write the next line at once, without waiting for
//	                        the request it belongs to (an update that comes
//	                        between two turns, as kimi's late usage_update does)
//	"#ignore-term"          ignore SIGTERM from now on
//	"#sleep-ms N"           sleep N milliseconds
//	"#child-ignore-int-term" start a sleeping child in the same process
//	                        group that ignores SIGINT and SIGTERM
//	"#child-hold-stdout"    start a sleeping child in the same process
//	                        group that holds the fake's stdout open
//	"#long-line N"          write an agent_message_chunk of N bytes of text
//	"#hold"                 never go on; SIGINT ends it with status 130
//	"#stderr TEXT"          write TEXT to standard error
//	"#exit N"               exit with status N
//	anything else           written to standard output, after its request
//	                        when it is an answer
//
// At the end of the fixture the process waits for its stdin to close, then
// exits with status 0, like the real kimi.
func fakeKimiMain() int {
	logPath := os.Getenv("BBRAFT_FAKE_KIMI_LOG")
	record := func(kind, text string) {
		f, err := os.OpenFile(logPath, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return
		}
		fmt.Fprintf(f, "%s %s\n", kind, text)
		f.Close()
	}
	nth := 0
	if data, err := os.ReadFile(logPath); err == nil {
		for line := range strings.SplitSeq(string(data), "\n") {
			if strings.HasPrefix(line, "args ") {
				nth++
			}
		}
	}
	scripts := strings.Split(os.Getenv("BBRAFT_FAKE_KIMI_SCRIPT"), ",")
	data, err := os.ReadFile(scripts[min(nth, len(scripts)-1)])
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake kimi: no script")
		return 70
	}
	wd, _ := os.Getwd()
	record("args", strings.Join(os.Args[1:], " "))
	record("cwd", wd)

	type msg struct {
		raw    string
		id     int64
		hasID  bool
		method string
	}
	in := make(chan msg, 64)
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
		for sc.Scan() {
			line := sc.Text()
			record("stdin", line)
			var m struct {
				ID     jsontext.Value `json:"id"`
				Method string         `json:"method"`
			}
			json.Unmarshal([]byte(line), &m)
			var id int64
			hasID := len(m.ID) > 0 && json.Unmarshal(m.ID, &id) == nil
			in <- msg{raw: line, id: id, hasID: hasID, method: m.Method}
		}
		close(in)
	}()
	var seen []msg
	// waitFor reads stdin until a message matches; false when stdin ended.
	waitFor := func(match func(msg) bool) bool {
		for _, m := range seen {
			if match(m) {
				return true
			}
		}
		for m := range in {
			seen = append(seen, m)
			if match(m) {
				return true
			}
		}
		return false
	}

	lines := strings.Split(string(data), "\n")
	// next[i] is the id of the next answer line after line i, 0 for none.
	next := make([]int64, len(lines))
	var upcoming int64
	for i := len(lines) - 1; i >= 0; i-- {
		next[i] = upcoming
		if id, ok := kimiAnswerID(lines[i]); ok {
			upcoming = id
		}
	}
	// waitAsked holds a line back until what it belongs to was asked.
	waitAsked := func(i int) bool {
		if n := next[i]; n > 0 {
			return waitFor(func(m msg) bool { return m.hasID && m.method != "" && m.id == n })
		}
		return waitFor(func(m msg) bool { return m.method == "session/prompt" })
	}

	now := false
	for i, line := range lines {
		switch {
		case line == "" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#M0-"):
		case strings.HasPrefix(line, "#wait "):
			method := strings.TrimPrefix(line, "#wait ")
			if !waitFor(func(m msg) bool { return m.method == method }) {
				return 0
			}
		case strings.HasPrefix(line, "#wait-id "):
			n, _ := strconv.ParseInt(strings.TrimPrefix(line, "#wait-id "), 10, 64)
			if !waitFor(func(m msg) bool { return m.hasID && m.method != "" && m.id == n }) {
				return 0
			}
		case line == "#write-now":
			now = true
		case line == "#wait-file":
			gate := os.Getenv("BBRAFT_FAKE_KIMI_GATE")
			for range 6000 {
				if _, err := os.Stat(gate); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
			}
		case line == "#ignore-term":
			signal.Ignore(syscall.SIGTERM)
		case strings.HasPrefix(line, "#wait-raw "):
			text := strings.TrimPrefix(line, "#wait-raw ")
			if !waitFor(func(m msg) bool { return strings.Contains(m.raw, text) }) {
				return 0
			}
		case strings.HasPrefix(line, "#sleep-ms "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#sleep-ms "))
			time.Sleep(time.Duration(n) * time.Millisecond)
		case line == "#child-ignore-int-term":
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=ignore-int-term"}
			ready, err := child.StdoutPipe()
			if err != nil || child.Start() != nil {
				fmt.Fprintln(os.Stderr, "fake kimi: no child")
				return 70
			}
			if l, err := bufio.NewReader(ready).ReadString('\n'); err != nil || l != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake kimi: the child did not start")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case line == "#child-hold-stdout":
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=hold-stdout"}
			child.Stdout = os.Stdout
			if child.Start() != nil {
				fmt.Fprintln(os.Stderr, "fake kimi: no child")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case strings.HasPrefix(line, "#long-line "):
			if !waitAsked(i) {
				return 0
			}
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#long-line "))
			out := bufio.NewWriterSize(os.Stdout, 1<<20)
			out.WriteString(`{"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"session_k1","update":{"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"`)
			out.WriteString(strings.Repeat("x", n))
			out.WriteString("\"}}}}\n")
			out.Flush()
		case line == "#hold":
			// SIGINT ends it, with status 130, also when the test binary was
			// started with SIGINT ignored (Notify enables it).
			sigint := make(chan os.Signal, 1)
			signal.Notify(sigint, syscall.SIGINT)
			record("hold", "now")
			select {
			case <-sigint:
				return 130
			case <-time.After(time.Hour):
			}
		case strings.HasPrefix(line, "#stderr "):
			fmt.Fprintln(os.Stderr, strings.TrimPrefix(line, "#stderr "))
		case strings.HasPrefix(line, "#exit "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#exit "))
			return n
		default:
			if id, ok := kimiAnswerID(line); ok {
				if !waitFor(func(r msg) bool { return r.hasID && r.method != "" && r.id == id }) {
					return 0
				}
			} else if !now && !waitAsked(i) {
				return 0
			}
			now = false
			fmt.Println(line)
		}
	}
	for range in {
	}
	return 0
}

// kimiAnswerID is the id of a line that answers a request (an id with a
// result or an error, no method).
func kimiAnswerID(line string) (int64, bool) {
	var m struct {
		ID     jsontext.Value `json:"id"`
		Method string         `json:"method"`
	}
	if json.Unmarshal([]byte(line), &m) != nil || m.Method != "" || len(m.ID) == 0 {
		return 0, false
	}
	var id int64
	if json.Unmarshal(m.ID, &id) != nil {
		return 0, false
	}
	return id, true
}
