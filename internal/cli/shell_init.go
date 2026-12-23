package cli

import (
	"context"
	"fmt"

	"github.com/spf13/cobra"
)

// shellInitSnippets are the lines `bbraft shell-init SHELL` prints. Each gives
// the shell an id of its own (BBRAFT_SHELL), fresh every time the startup file
// runs, so two terminals never share a current sandbox or conversation. Child
// processes of the shell (scripts, subshells) inherit it and share its state.
var shellInitSnippets = map[string]string{
	"bash": "export BBRAFT_SHELL=\"$(printf 's%07d%05d%05d' \"$$\" \"$RANDOM\" \"$RANDOM\")\"\n",
	"zsh":  "export BBRAFT_SHELL=\"$(printf 's%07d%05d%05d' \"$$\" \"$RANDOM\" \"$RANDOM\")\"\n",
	"fish": "set -gx BBRAFT_SHELL (printf 's%07d%05d%05d' $fish_pid (random) (random))\n",
}

// newShellInitCommand builds `bbraft shell-init bash|zsh|fish`.
func newShellInitCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "shell-init bash|zsh|fish",
		Short: "Print the shell setup that gives each shell its own current sandbox",
		Long: "Print one line for your shell's startup file. It gives every shell an id\n" +
			"of its own (the " + shellIDEnv + " variable), and with it each shell keeps its\n" +
			"own current sandbox and conversation: `current` names the sandbox last\n" +
			"created or forked in this shell, and a bare `bbraft prompt` continues the\n" +
			"conversation this shell prompted last.\n\n" +
			"Without it (scripts, CI) `current` is refused and the conversation is\n" +
			"remembered per user and sandbox instead.",
		Example: "  # ~/.bashrc or ~/.zshrc\n  eval \"$(bbraft shell-init bash)\"\n\n" +
			"  # ~/.config/fish/config.fish\n  bbraft shell-init fish | source",
		Args:      cobra.ExactArgs(1),
		ValidArgs: []string{"bash", "zsh", "fish"},
		RunE: a.runE(func(_ context.Context, args []string) error {
			snippet, ok := shellInitSnippets[args[0]]
			if !ok {
				return &UsageError{Err: fmt.Errorf("unknown shell %q: use bash, zsh or fish", args[0])}
			}
			_, err := fmt.Fprint(a.out.Stdout, snippet)
			return err
		}),
	}
}
