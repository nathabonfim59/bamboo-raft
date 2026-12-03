//go:build windows

package cli

import "os/exec"

// killProcessGroupOnCancel keeps os/exec's default on Windows: context
// cancellation kills the child process itself. Windows has no POSIX process
// groups to signal, and the children the CLI starts (git, ssh) do not leave
// long-lived helpers behind.
func killProcessGroupOnCancel(*exec.Cmd) {}
