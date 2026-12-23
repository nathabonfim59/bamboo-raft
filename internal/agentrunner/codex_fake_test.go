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

// fakeCodexMain is the fake `codex app-server` (the test binary, started
// with BBRAFT_FAKE_CODEX=1 in the environment). It replays a fixture line by
// line, and appends what it sees to the file named by BBRAFT_FAKE_CODEX_LOG
// ("args ...", "cwd ...", "stdin <line>", "child <pid>", "hold now").
//
// BBRAFT_FAKE_CODEX_SCRIPT names the fixture, or several separated by
// commas: the Nth process started with the same log replays the Nth (the
// last one when there are fewer), so that a test can follow a conversation
// across processes.
//
// The recorded fixtures (codex__*-stdout, what Codex printed while M0 drove
// it) replay as they are: a line that answers a request (an "id" with a
// result or an error, no "method") is written only once the request with
// that id was read on stdin, so the answers come in the order of the
// adapter's requests; every other line is written at once. A fixture line is
// one of:
//
//	"# ..." and "#M0-..."   a comment
//	"#wait METHOD"          wait until a message of METHOD was read on stdin
//	"#wait-raw TEXT"        wait until a stdin line holding TEXT was read
//	"#sleep-ms N"           sleep N milliseconds
//	"#child-ignore-int-term" start a sleeping child in the same process
//	                        group that ignores SIGINT and SIGTERM
//	"#child-hold-stdout"    start a sleeping child in the same process
//	                        group that holds the fake's stdout open
//	"#echo-steer"           echo the last turn/steer read as a userMessage
//	                        item of its expectedTurnId, with its
//	                        clientUserMessageId as the clientId
//	"#echo-steer-noid"      the same with clientId null (as M0 recorded)
//	"#long-line N"          write an agentMessage delta of N bytes of text
//	"#hold"                 never go on; SIGINT ends it with status 130
//	"#stderr TEXT"          write TEXT to standard error
//	"#exit N"               exit with status N
//	anything else           written to standard output, after its request
//	                        when it is an answer
//
// At the end of the fixture the process waits for its stdin to close, so
// that it lives on between turns like the real app server.
func fakeCodexMain() int {
	logPath := os.Getenv("BBRAFT_FAKE_CODEX_LOG")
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
	scripts := strings.Split(os.Getenv("BBRAFT_FAKE_CODEX_SCRIPT"), ",")
	data, err := os.ReadFile(scripts[min(nth, len(scripts)-1)])
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake codex: no script")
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

	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#M0-"):
		case strings.HasPrefix(line, "#wait "):
			method := strings.TrimPrefix(line, "#wait ")
			if !waitFor(func(m msg) bool { return m.method == method }) {
				return 0
			}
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
				fmt.Fprintln(os.Stderr, "fake codex: no child")
				return 70
			}
			if l, err := bufio.NewReader(ready).ReadString('\n'); err != nil || l != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake codex: the child did not start")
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
				fmt.Fprintln(os.Stderr, "fake codex: no child")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case line == "#echo-steer" || line == "#echo-steer-noid":
			var last string
			for _, m := range seen {
				if m.method == "turn/steer" {
					last = m.raw
				}
			}
			var st struct {
				Params struct {
					ThreadID       string `json:"threadId"`
					ExpectedTurnID string `json:"expectedTurnId"`
					ClientID       string `json:"clientUserMessageId"`
					Input          []struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"input"`
				} `json:"params"`
			}
			if json.Unmarshal([]byte(last), &st) != nil || len(st.Params.Input) == 0 {
				fmt.Fprintln(os.Stderr, "fake codex: no turn/steer to echo")
				return 70
			}
			var clientID any
			if line == "#echo-steer" {
				clientID = st.Params.ClientID
			}
			echo, _ := json.Marshal(map[string]any{
				"method": "item/started",
				"params": map[string]any{
					"threadId": st.Params.ThreadID,
					"turnId":   st.Params.ExpectedTurnID,
					"item": map[string]any{
						"type":     "userMessage",
						"id":       "um_echo_" + strconv.Itoa(len(seen)),
						"clientId": clientID,
						"content":  []any{map[string]any{"type": "text", "text": st.Params.Input[0].Text, "text_elements": []any{}}},
					},
				},
			})
			fmt.Println(string(echo))
		case strings.HasPrefix(line, "#long-line "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#long-line "))
			out := bufio.NewWriterSize(os.Stdout, 1<<20)
			out.WriteString(`{"method":"item/agentMessage/delta","params":{"threadId":"thr_k","turnId":"turn_k","itemId":"msg_long","delta":"`)
			out.WriteString(strings.Repeat("x", n))
			out.WriteString("\"}}\n")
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
			var m struct {
				ID     jsontext.Value `json:"id"`
				Method string         `json:"method"`
			}
			if json.Unmarshal([]byte(line), &m) == nil && m.Method == "" && len(m.ID) > 0 {
				var id int64
				if json.Unmarshal(m.ID, &id) == nil &&
					!waitFor(func(r msg) bool { return r.hasID && r.method != "" && r.id == id }) {
					return 0
				}
			}
			fmt.Println(line)
		}
	}
	for range in {
	}
	return 0
}
