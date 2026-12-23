package cli

import (
	"io"
	"strings"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// shareCodeWarning is what a create from a share code prints once. It names
// neither the code nor an account: the line can end up in a log.
const shareCodeWarning = "bbraft: warning: a share code starts from somebody else's disk, and code on it can read " +
	"the variables, secret files and git access of your account's default environment; " +
	"the API's noEnv, or an environment that is safe for third parties, keeps them out\n"

// warnShareCode prints [shareCodeWarning] on standard error, also with --json,
// when request makes a sandbox from a share code and says nothing about its
// environment. Every command that creates from a share code calls it right before
// the create. It never stops the command.
func (a *App) warnShareCode(request api.CreateSandboxRequest) {
	if request.From == nil || !strings.HasPrefix(*request.From, api.ShareCodePrefix) {
		return
	}
	if request.Environment != nil || (request.NoEnv != nil && *request.NoEnv) {
		return
	}
	_, _ = io.WriteString(a.opts.Stderr, shareCodeWarning)
}
