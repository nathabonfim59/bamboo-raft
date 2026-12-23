package agentrunner

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// vibeSessionField is the session id of an entry. The fake vibe puts the id it
// was given (--session-id or --resume) in its place, as the real one reports
// the session it runs.
var vibeSessionField = regexp.MustCompile(`"sessionId":"[^"]*"`)

// fakeVibeMain is the fake vibe (the test binary, started with
// BBRAFT_FAKE_VIBE=1 in the environment). It replays the fixture named by
// BBRAFT_FAKE_VIBE_SCRIPT line by line (BBRAFT_FAKE_VIBE_RESUME_SCRIPT, when
// set, for a run with --resume) and appends what it sees to the file named by
// BBRAFT_FAKE_VIBE_LOG ("args ...", "cwd ...", "stdin <prompt>", "promptfile
// <prompt>", "promptmodes <file mode> <dir mode>", "child <pid>").
//
// A fixture line is one of:
//
//	"# ..." and "#M0-..."  a comment
//	"#wait-sigterm"   block until SIGTERM arrives (it is trapped from the start)
//	"#ignore-sigterm" ignore SIGTERM from now on
//	"#sleep-ms N"     sleep N milliseconds
//	"#child"          start a sleeping child in the same process group
//	"#child-ignore-term" the same, and the child ignores SIGTERM
//	"#child-chatter"  start a child that keeps writing lines to the inherited
//	                  standard output, in the same process group
//	"#long-line N"    write one assistant message entry with N bytes of text
//	"#keep-session"   do not put the id of the run in the entries' place
//	"#hold"           never go on
//	"#stderr TEXT"    write TEXT to standard error
//	"#exit N"         exit with status N
//	anything else     written to standard output as it is, with the session
//	                  id of every entry replaced by the run's
//
// BBRAFT_FAKE_VIBE_THEN names a second script whose lines run after the first
// one's (a recorded stream cannot hold directives).
//
// The process reads its standard input to the end first (the prompt; with
// BBRAFT_FAKE_VIBE_NOREAD=1 it closes it unread) unless it was given
// --prompt-file, whose file it reads instead. It exits with status 0 at the
// end of the fixture.
func fakeVibeMain() int {
	script := os.Getenv("BBRAFT_FAKE_VIBE_SCRIPT")
	if rs := os.Getenv("BBRAFT_FAKE_VIBE_RESUME_SCRIPT"); rs != "" {
		for _, a := range os.Args[1:] {
			if a == "--resume" {
				script = rs
			}
		}
	}
	data, err := os.ReadFile(script)
	if err != nil {
		fmt.Fprintln(os.Stderr, "fake vibe: no script")
		return 70
	}
	if then := os.Getenv("BBRAFT_FAKE_VIBE_THEN"); then != "" {
		// More lines to run after a recorded stream (which cannot hold them).
		more, err := os.ReadFile(then)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fake vibe: no script")
			return 70
		}
		data = append(append(data, '\n'), more...)
	}
	logPath := os.Getenv("BBRAFT_FAKE_VIBE_LOG")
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

	session, promptFile := "", ""
	for i, a := range os.Args[1:] {
		switch a {
		case "--session-id", "--resume":
			if i+2 < len(os.Args) {
				session = os.Args[i+2]
			}
		case "--prompt-file":
			if i+2 < len(os.Args) {
				promptFile = os.Args[i+2]
			}
		}
	}

	switch {
	case promptFile != "":
		b, err := os.ReadFile(promptFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, "fake vibe: no prompt file")
			return 70
		}
		record("promptfile", string(b))
		fi, _ := os.Stat(promptFile)
		di, _ := os.Stat(strings.TrimSuffix(promptFile, "/prompt.txt"))
		if fi != nil && di != nil {
			record("promptmodes", fmt.Sprintf("%o %o", fi.Mode().Perm(), di.Mode().Perm()))
		}
	case os.Getenv("BBRAFT_FAKE_VIBE_NOREAD") == "1":
		// A process that closes its standard input without reading it.
		os.Stdin.Close()
	default:
		prompt, _ := io.ReadAll(os.Stdin)
		record("stdin", string(prompt))
	}

	sigterm := make(chan os.Signal, 8)
	if strings.Contains(string(data), "\n#wait-sigterm\n") {
		signal.Notify(sigterm, syscall.SIGTERM)
	}
	keep := strings.Contains(string(data), "\n#keep-session\n")
	out := bufio.NewWriterSize(os.Stdout, 1<<20)
	defer out.Flush()

	for line := range strings.SplitSeq(string(data), "\n") {
		switch {
		case line == "" || strings.HasPrefix(line, "# ") || strings.HasPrefix(line, "#M0-") || line == "#keep-session":
		case line == "#wait-sigterm":
			out.Flush()
			<-sigterm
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
				fmt.Fprintln(os.Stderr, "fake vibe: no child")
				return 70
			}
			if l, err := bufio.NewReader(ready).ReadString('\n'); err != nil || l != "ready\n" {
				fmt.Fprintln(os.Stderr, "fake vibe: the child did not start")
				return 70
			}
			record("child", strconv.Itoa(child.Process.Pid))
			go child.Wait()
		case line == "#child-chatter":
			out.Flush()
			exe, _ := os.Executable()
			child := exec.Command(exe)
			child.Env = []string{"BBRAFT_FAKE_CLAUDE_CHILD=vibe-chatter"}
			child.Stdout = os.Stdout
			if child.Start() != nil {
				fmt.Fprintln(os.Stderr, "fake vibe: no child")
				return 70
			}
			go child.Wait()
		case strings.HasPrefix(line, "#long-line "):
			n, _ := strconv.Atoi(strings.TrimPrefix(line, "#long-line "))
			fmt.Fprintf(out, `{"id":"assistant-long","sessionId":%q,"turnId":"turn-long","generationStatus":"completed","type":"message","role":"assistant","content":[{"type":"text","text":"`, session)
			out.WriteString(strings.Repeat("x", n))
			out.WriteString(`"}],"outcome":{"type":"committed"}}` + "\n")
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
			if !keep && session != "" {
				line = vibeSessionField.ReplaceAllString(line, `"sessionId":"`+session+`"`)
			}
			out.WriteString(line)
			out.WriteByte('\n')
		}
	}
	return 0
}
