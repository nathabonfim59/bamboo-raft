package agentrunner

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// fakeOpenCodeMain is the fake opencode (the test binary, started with
// BBRAFT_FAKE_OPENCODE=1 in the environment). It replays the fixture named
// by BBRAFT_FAKE_OPENCODE_SCRIPT line by line and appends what it sees to the
// file named by BBRAFT_FAKE_OPENCODE_LOG ("args ...", "cwd ...", "stdin
// <prompt>", "child <pid>").
//
// A fixture line is one of:
//
//	"# ..." and "#M0-..."  a comment
//	"#wait-sigint"    block until SIGINT arrives (it is trapped from the start)
//	"#ignore-sigterm" ignore SIGTERM from now on
//	"#sleep-ms N"     sleep N milliseconds
//	"#child"          start a sleeping child in the same process group
//	"#child-ignore-term" the same, and the child ignores SIGTERM
//	"#long-line N"    write one line of an event with N bytes of text
//	"#late-child"     start a child that writes three more events to the
//	                  inherited standard output, a second apart
//	"#hold"           never go on
//	"#stderr TEXT"    write TEXT to standard error
//	"#exit N"         exit with status N
//	anything else     written to standard output as it is
//
// The process reads its standard input to the end first (the prompt; with
// BBRAFT_FAKE_OPENCODE_NOREAD=1 it closes it unread) and exits with status 0
// at the end of the fixture.
func fakeOpenCodeMain() int {
	data, err := os.ReadFile(os.Getenv("BBRAFT_FAKE_OPENCODE_SCRIPT"))
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake opencode: no script")
		return 70
	}
	logPath := os.Getenv("BBRAFT_FAKE_OPENCODE_LOG")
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
	record("cwd", wd)
	record("env", "OPENCODE_DISABLE_AUTOUPDATE="+os.Getenv("OPENCODE_DISABLE_AUTOUPDATE"))

	if os.Getenv("BBRAFT_FAKE_OPENCODE_NOREAD") == "1" {
		// A process that closes its standard input without reading it.
		os.Stdin.Close()
	} else {
		prompt, _ := io.ReadAll(os.Stdin)
		record("stdin", string(prompt))
	}

	sigint := make(chan os.Signal, 8)
	signal.Notify(sigint, syscall.SIGINT)
	out := bufio.NewWriterSize(os.Stdout, 1<<20)
	defer out.Flush()

	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#M0-"):
		case line == "#wait-sigint":
			out.Flush()
			<-sigint
		case line == "#ignore-sigterm":
			signal.Ignore(syscall.SIGTERM)
		case strings.HasPrefix(line, "#sleep-ms "):
			out.Flush()
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#sleep-ms "))
			time.Sleep(time.Duration(n) * time.Millisecond)
		case line == "#child" || line == "#child-ignore-term":
			mode := "1"
			if line == "#child-ignore-term" {
				mode = "ignore-term"
			}
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=" + mode}
			ready, err := child.StdoutPipe()
			if err != nil || child.Start() != nil {
				fmt.Fprintln(os.Stderr, "fake opencode: no child")
				return 70
			}
			if l, err := bufio.NewReader(ready).ReadString('\n'); err != nil || l != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake opencode: the child did not start")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case strings.HasPrefix(line, "#long-line "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#long-line "))
			out.WriteString(`{"type":"text","sessionID":"ses_long","part":{"id":"prt_long","messageID":"msg_long","type":"text","text":"`)
			out.WriteString(strings.Repeat("x", n))
			out.WriteString("\"}}\n")
		case line == "#late-child":
			out.Flush()
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=late"}
			child.Stdout = os.Stdout
			if child.Start() != nil {
				fmt.Fprintln(os.Stderr, "fake opencode: no child")
				return 70
			}
			go child.Wait()
		case line == "#hold":
			out.Flush()
			time.Sleep(time.Hour)
		case strings.HasPrefix(line, "#stderr "):
			fmt.Fprintln(os.Stderr, strings.TrimPrefix(line, "#stderr "))
		case strings.HasPrefix(line, "#exit "):
			out.Flush()
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#exit "))
			return n
		default:
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	return 0
}
