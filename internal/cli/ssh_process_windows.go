//go:build windows

package cli

import (
	"context"
	"os/exec"
	"time"
)

// processWaitDelay bounds how long Wait keeps waiting after the context is
// done (or the child exited) for the child to exit and its I/O pipes to close.
// When it expires os/exec closes the pipes and kills the child.
const processWaitDelay = 2 * time.Second

// runProcess starts one child and kills it on cancellation. Windows has no
// terminal foreground process groups: the child shares the parent's console,
// so an interactive command (ProcessCommand.Foreground) needs no handoff and
// nothing has to be restored afterwards.
func runProcess(ctx context.Context, command ProcessCommand) (int, error) {
	childCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(childCtx, command.Path, command.Args...)
	cmd.Stdin = command.Stdin
	cmd.Stdout = command.Stdout
	cmd.Stderr = command.Stderr
	cmd.WaitDelay = processWaitDelay

	if err := cmd.Start(); err != nil {
		return 0, processStartFailure(ctx, err)
	}
	return processStatus(ctx, cmd.Wait())
}
