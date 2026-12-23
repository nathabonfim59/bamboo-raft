package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json/v2"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
)

const (
	// gitCredentialTimeout bounds one run; the agent gives up after 35 s.
	gitCredentialTimeout = 40 * time.Second
	// gitCredentialMax bounds what is read from git and from the platform.
	gitCredentialMax = 64 << 10
	// gitCredentialPath is the platform's endpoint; the node stamps the sandbox.
	gitCredentialPath = "/api/bbraft/sandboxes/self/git-credential"
	// gitCredentialUsage is what wrong arguments get on stderr, with exit 1.
	gitCredentialUsage = "bbraft-guest git-credential: usage: git-credential get|store|erase [-store DIR] [-socket PATH]"
	// gitCredentialUnreachable is the only thing said on stderr once the
	// arguments are right: it names no host, path or answer.
	gitCredentialUnreachable = "bbraft-guest git-credential: the platform could not be reached; no credential"
)

// gitCredentialRequest is the body of the call.
type gitCredentialRequest struct {
	Protocol string `json:"protocol"`
	Host     string `json:"host"`
	Path     string `json:"path,omitzero"`
}

// gitCredentialAnswer is the platform's answer.
type gitCredentialAnswer struct {
	OK       bool   `json:"ok"`
	Type     string `json:"type"`
	Username string `json:"username"`
	Password string `json:"password"`
}

// gitCredentialMain implements the hidden subcommand
//
//	bbraft-guest git-credential get|store|erase [-store DIR] [-socket PATH]
//
// the system credential helper of git. It never saves anything, asks the
// platform for the token on every "get". Wrong arguments exit 1; with right
// ones it exits 0 whatever happens, since a helper that fails would stop git
// from trying the next one.
func gitCredentialMain(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return gitCredentialRun(args, stdin, stdout, stderr, gitCredentialTimeout)
}

func gitCredentialRun(args []string, stdin io.Reader, stdout, stderr io.Writer, timeout time.Duration) int {
	fs := flag.NewFlagSet("bbraft-guest git-credential", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	store := fs.String("store", session.DefaultDir, "the environment store")
	socket := fs.String("socket", guestcall.DefaultSocket, "the agent's socket")

	// Git appends the operation, so flags may come before or after it.
	var operands []string
	for {
		if err := fs.Parse(args); err != nil {
			fmt.Fprintln(stderr, gitCredentialUsage)
			return 1
		}
		if fs.NArg() == 0 {
			break
		}
		operands = append(operands, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(operands) != 1 {
		fmt.Fprintln(stderr, gitCredentialUsage)
		return 1
	}
	if operands[0] != "get" {
		return 0
	}

	req, ok := readGitCredentialRequest(stdin)
	if !ok {
		return 0
	}
	// Ask only when the environment in force has git access.
	set, err := session.Load(*store)
	if err != nil || set == nil || !set.Manifest.GitCredentials {
		return 0
	}

	username, password, reached, ok := askGitCredential(*socket, req, timeout)
	if !reached {
		fmt.Fprintln(stderr, gitCredentialUnreachable)
		return 0
	}
	if ok {
		fmt.Fprintf(stdout, "username=%s\npassword=%s\n", username, password)
	}
	return 0
}

// readGitCredentialRequest reads git's key=value lines up to an empty line or
// EOF. ok is false for input that gives no credential: more than 64 KiB, a
// line without "=", a control character, a second protocol, host or path, no
// https or no host. Git itself sends none of that, so whoever did may want the
// platform and git to understand the request differently.
func readGitCredentialRequest(stdin io.Reader) (req gitCredentialRequest, ok bool) {
	r := bufio.NewReader(io.LimitReader(stdin, gitCredentialMax+1))
	total := 0
	seen := map[string]bool{}
	for {
		line, err := r.ReadString('\n')
		total += len(line)
		if total > gitCredentialMax {
			return req, false
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return req, false
		}
		line = strings.TrimSuffix(line, "\n")
		if line == "" && err == nil {
			break
		}
		if line != "" {
			key, value, isPair := strings.Cut(line, "=")
			if key == "wwwauth[]" {
				// A server's header, trimmed by git. HTTP allows tabs inside.
				value = strings.ReplaceAll(value, "\t", " ")
			}
			if !isPair || hasControl(key) || hasControl(value) {
				return req, false
			}
			var field *string
			switch key {
			case "protocol":
				field = &req.Protocol
			case "host":
				field = &req.Host
			case "path":
				field = &req.Path
			}
			if field != nil {
				if seen[key] {
					return req, false
				}
				seen[key] = true
				*field = value
			}
		}
		if err != nil {
			break
		}
	}
	return req, req.Protocol == "https" && req.Host != ""
}

// hasControl reports whether s has an ASCII control character.
func hasControl(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// askGitCredential makes the call. reached is false when the platform did not
// answer (no socket, an agent-made failure, a timeout); ok is true for a
// credential that is safe to hand to git.
func askGitCredential(socket string, req gitCredentialRequest, timeout time.Duration) (username, password string, reached, ok bool) {
	body, err := json.Marshal(req)
	if err != nil {
		return "", "", false, false
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, guestcall.BaseURL+gitCredentialPath, bytes.NewReader(body))
	if err != nil {
		return "", "", false, false
	}
	httpReq.Header.Set("Content-Type", "application/json")
	client := guestcall.NewClient(socket)
	defer client.CloseIdleConnections()
	resp, err := client.Do(httpReq)
	if err != nil {
		return "", "", false, false
	}
	defer resp.Body.Close()
	if resp.Header.Get(guestcall.CodeHeader) != "" {
		return "", "", false, false
	}
	if resp.StatusCode != http.StatusOK {
		return "", "", true, false
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, gitCredentialMax+1))
	if err != nil {
		// The answer was cut short: the platform was not fully reached.
		return "", "", false, false
	}
	if len(data) > gitCredentialMax {
		return "", "", true, false
	}
	var answer gitCredentialAnswer
	if err := json.Unmarshal(data, &answer); err != nil {
		return "", "", true, false
	}
	// A newline, carriage return or NUL could smuggle another key into git.
	if !answer.OK || answer.Type != "git_credential" || answer.Password == "" ||
		strings.ContainsAny(answer.Username+answer.Password, "\n\r\x00") {
		return "", "", true, false
	}
	return answer.Username, answer.Password, true, true
}
