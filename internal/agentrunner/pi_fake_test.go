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

// fakePiMain is the fake `pi --mode rpc` and `prime-agent --mode rpc` (the
// test binary, started with BBRAFT_FAKE_PI=1 in the environment). It replays
// a script line by line, and appends what it sees to the file named by
// BBRAFT_FAKE_PI_LOG ("args ...", "cwd ...", "env ...", "stdin <line>",
// "child <pid>", "int <n>", "hold now").
//
// BBRAFT_FAKE_PI_SCRIPT names the script, or several separated by commas:
// the Nth process started with the same log replays the Nth (the last one
// when there are fewer).
//
// The recorded scripts (pi__*, prime__*: what the harness printed while M0
// drove it) replay as they are: a line that answers a command
// ("type":"response") is written, with the id of the command it answers,
// only once a command of its "command" kind was read on stdin that no
// earlier answer used; every other line is written at once. A script line
// is one of:
//
//	"# ..." and "#M0-..."   a comment
//	"#wait TYPE [N]"        wait until the Nth (default 1st) command of
//	                        TYPE was read on stdin
//	"#wait-file"            wait until the file BBRAFT_FAKE_PI_GO exists
//	"#sleep-ms N"           sleep N milliseconds
//	"#child-ignore-int-term" start a sleeping child in the same process
//	                        group that ignores SIGINT and SIGTERM
//	"#child-hold-stdout"    start a sleeping child in the same process
//	                        group that holds the fake's stdout open
//	"#echo-steer"           echo the last steer read as a user message
//	"#long-line N"          write a text_delta of N bytes of text
//	"#hold"                 never go on; SIGINT ends it with status 130
//	"#hold-second-int"      never go on; the first SIGINT is ignored, the
//	                        second ends it with status 130
//	"#wait-int"             wait for a SIGINT and go on (the process
//	                        survives it)
//	"#stderr TEXT"          write TEXT to standard error
//	"#exit N"               exit with status N
//	anything else           written to standard output
//
// At the end of the script the process waits for its stdin to close, so
// that it lives on between turns like the real harness.
func fakePiMain() int {
	logPath := os.Getenv("BBRAFT_FAKE_PI_LOG")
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
	scripts := strings.Split(os.Getenv("BBRAFT_FAKE_PI_SCRIPT"), ",")
	data, err := os.ReadFile(scripts[min(nth, len(scripts)-1)])
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake pi: no script")
		return 70
	}
	wd, _ := os.Getwd()
	record("args", strings.Join(os.Args[1:], " "))
	record("cwd", wd)
	record("env", os.Getenv("PRIME_AGENT_TELEMETRY")+"|"+os.Getenv("DO_NOT_TRACK")+"|"+os.Getenv("PI_SKIP_VERSION_CHECK"))

	type cmd struct {
		raw  string
		id   string
		typ  string
		used bool
	}
	in := make(chan *cmd, 64)
	go func() {
		sc := bufio.NewScanner(os.Stdin)
		sc.Buffer(make([]byte, 0, 1<<20), 64<<20)
		for sc.Scan() {
			line := sc.Text()
			record("stdin", line)
			var m struct {
				ID   string `json:"id"`
				Type string `json:"type"`
			}
			json.Unmarshal([]byte(line), &m)
			in <- &cmd{raw: line, id: m.ID, typ: m.Type}
		}
		close(in)
	}()
	var seen []*cmd
	// waitFor reads stdin until a command matches; false when stdin ended.
	waitFor := func(match func(*cmd) bool) *cmd {
		for _, m := range seen {
			if match(m) {
				return m
			}
		}
		for m := range in {
			seen = append(seen, m)
			if match(m) {
				return m
			}
		}
		return nil
	}
	sigint := make(chan os.Signal, 4)
	signal.Notify(sigint, syscall.SIGINT)

	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#M0-"):
		case strings.HasPrefix(line, "#wait "):
			f := strings.Fields(strings.TrimPrefix(line, "#wait "))
			n := 1
			if len(f) > 1 {
				n, _ = strconv.Atoi(f[1])
			}
			// The Nth command of the type: walk what was read, then read on.
			k, found := 0, false
			for _, s := range seen {
				if s.typ == f[0] {
					if k++; k >= n {
						found = true
						break
					}
				}
			}
			for !found {
				m, ok := <-in
				if !ok {
					return 0
				}
				seen = append(seen, m)
				if m.typ == f[0] {
					if k++; k >= n {
						found = true
					}
				}
			}
		case line == "#wait-file":
			for {
				if _, err := os.Stat(os.Getenv("BBRAFT_FAKE_PI_GO")); err == nil {
					break
				}
				time.Sleep(5 * time.Millisecond)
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
				fmt.Fprintln(os.Stderr, "fake pi: no child")
				return 70
			}
			if l, err := bufio.NewReader(ready).ReadString('\n'); err != nil || l != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake pi: the child did not start")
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
				fmt.Fprintln(os.Stderr, "fake pi: no child")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case line == "#echo-steer":
			var last string
			for _, m := range seen {
				if m.typ == "steer" {
					last = m.raw
				}
			}
			var st struct {
				Message string `json:"message"`
			}
			if json.Unmarshal([]byte(last), &st) != nil || st.Message == "" {
				fmt.Fprintln(os.Stderr, "fake pi: no steer to echo")
				return 70
			}
			msg, _ := json.Marshal(map[string]any{
				"role":      "user",
				"content":   []any{map[string]any{"type": "text", "text": st.Message}},
				"timestamp": 1,
			})
			fmt.Printf("{\"type\":\"message_start\",\"message\":%s}\n{\"type\":\"message_end\",\"message\":%s}\n", msg, msg)
		case strings.HasPrefix(line, "#long-line "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#long-line "))
			out := bufio.NewWriterSize(os.Stdout, 1<<20)
			out.WriteString(`{"type":"message_update","assistantMessageEvent":{"type":"text_delta","contentIndex":0,"delta":"`)
			out.WriteString(strings.Repeat("x", n))
			out.WriteString("\"}}\n")
			out.Flush()
		case line == "#hold":
			record("hold", "now")
			select {
			case <-sigint:
				record("int", "1")
				return 130
			case <-time.After(time.Hour):
			}
		case line == "#hold-second-int":
			record("hold", "now")
			for k := 1; ; k++ {
				select {
				case <-sigint:
					record("int", strconv.Itoa(k))
					if k >= 2 {
						return 130
					}
				case <-time.After(time.Hour):
					return 0
				}
			}
		case line == "#wait-int":
			record("hold", "now")
			select {
			case <-sigint:
				record("int", "1")
			case <-time.After(time.Hour):
				return 0
			}
		case strings.HasPrefix(line, "#stderr "):
			fmt.Fprintln(os.Stderr, strings.TrimPrefix(line, "#stderr "))
		case strings.HasPrefix(line, "#exit "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#exit "))
			return n
		default:
			var m struct {
				Type    string `json:"type"`
				Command string `json:"command"`
			}
			if json.Unmarshal([]byte(line), &m) == nil && m.Type == "response" && m.Command != "" {
				c := waitFor(func(c *cmd) bool { return !c.used && c.typ == m.Command })
				if c == nil {
					return 0
				}
				c.used = true
				var obj map[string]jsontext.Value
				if json.Unmarshal([]byte(line), &obj) != nil {
					fmt.Fprintln(os.Stderr, "fake pi: a response that is not an object")
					return 70
				}
				obj["id"], _ = json.Marshal(c.id)
				out, _ := json.Marshal(obj)
				fmt.Println(string(out))
				continue
			}
			fmt.Println(line)
		}
	}
	for range in {
	}
	return 0
}
