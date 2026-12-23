package cli

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

// The model catalog and the account's agent defaults: `bbraft models` and
// `bbraft agents settings get|set`. Their types are defined here from
// api/bbraft-v1.yaml (provider-models) and api/bbraft-ext.yaml (agent-settings).

const (
	agentTypeProviderModels = "provider.models"
	agentTypeSettings       = "agent.settings"
	agentModelsPath         = "/api/v1/provider-models"
	agentSettingsPath       = "/api/bbraft/agent-settings"
)

// agentProviderModel is a ProviderModel of the spec.
type agentProviderModel struct {
	ID               string   `json:"id"`
	Name             string   `json:"name"`
	ReasoningEfforts []string `json:"reasoningEfforts"`
	FastMode         bool     `json:"fastMode"`
	UltrafastMode    bool     `json:"ultrafastMode"`
}

// agentProviderEntry is a ProviderEntry of the spec.
type agentProviderEntry struct {
	Provider     string               `json:"provider"`
	Aliases      []string             `json:"aliases"`
	DefaultModel string               `json:"defaultModel"`
	Models       []agentProviderModel `json:"models"`
}

// agentModelsResponse is the answer of GET /provider-models.
type agentModelsResponse struct {
	OK        bool                 `json:"ok"`
	Type      string               `json:"type"`
	Providers []agentProviderEntry `json:"providers"`
}

// agentSettings is the body and the answer of agent-settings.
type agentSettings struct {
	DefaultProvider *string         `json:"defaultProvider"`
	DefaultModel    *string         `json:"defaultModel"`
	Fast            map[string]bool `json:"fast"`
}

// agentSettingsResponse is the answer of GET and PUT agent-settings.
type agentSettingsResponse struct {
	OK   bool   `json:"ok"`
	Type string `json:"type"`
	agentSettings
}

// newModelsCommand builds `bbraft models [--provider P]`.
func newModelsCommand(a *App) *cobra.Command {
	var provider string
	cmd := &cobra.Command{
		Use:   "models",
		Short: "List the agent harnesses and their models",
		Long: "Print the server's model catalog: for each harness its models, the\n" +
			"reasoning efforts each accepts and whether it has fast and ultrafast mode\n" +
			"(bbraft prompt --fast and --ultrafast). A model the catalog does not list\n" +
			"still runs when a prompt names it, but without fast or ultrafast mode. A *\n" +
			"marks a harness's default model. With --json each harness is one JSON line.",
		Example: "  bbraft models\n  bbraft models --provider codex",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var res agentModelsResponse
			if err := agentCall(ctx, client, http.MethodGet, agentModelsPath, nil, nil, &res, agentTypeProviderModels); err != nil {
				return err
			}
			list := res.Providers
			if provider != "" {
				want := strings.ToLower(provider)
				list = slices.DeleteFunc(slices.Clone(list), func(p agentProviderEntry) bool {
					return p.Provider != want && !slices.Contains(p.Aliases, want)
				})
				if len(list) == 0 {
					return &UsageError{Err: errors.New("no harness " + eventText(provider) + " in the catalog")}
				}
			}
			if a.out.JSON {
				for _, p := range list {
					if err := a.out.JSONLine(p); err != nil {
						return err
					}
				}
				return nil
			}
			return a.printModels(list)
		}),
	}
	cmd.Flags().StringVar(&provider, "provider", "", "only this harness (a canonical name or an alias)")
	return cmd
}

func (a *App) printModels(list []agentProviderEntry) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := table.Write([]byte("HARNESS\tMODEL\tNAME\tEFFORTS\tFAST\tULTRAFAST\n")); err != nil {
		return err
	}
	yesNo := func(b bool) string {
		if b {
			return "yes"
		}
		return "-"
	}
	for _, p := range list {
		if len(p.Models) == 0 {
			row := p.Provider + "\t(no models listed: the harness's own default runs)\t\t\t\t\n"
			if _, err := table.Write([]byte(row)); err != nil {
				return err
			}
		}
		for _, m := range p.Models {
			id := eventText(m.ID)
			if m.ID == p.DefaultModel {
				id += " *"
			}
			efforts := "-"
			if len(m.ReasoningEfforts) > 0 {
				efforts = strings.Join(m.ReasoningEfforts, ",")
			}
			row := strings.Join([]string{p.Provider, id, eventText(m.Name), eventText(efforts), yesNo(m.FastMode), yesNo(m.UltrafastMode)}, "\t") + "\n"
			if _, err := table.Write([]byte(row)); err != nil {
				return err
			}
		}
	}
	return table.Flush()
}

// newAgentsCommand builds `bbraft agents`, whose subcommand today is
// `settings`.
func newAgentsCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "agents",
		Short: "Manage the account's agent settings and install harnesses",
	}
	settings := &cobra.Command{
		Use:   "settings",
		Short: "Show or change the account's agent defaults",
	}
	settings.AddCommand(newAgentSettingsGetCommand(a), newAgentSettingsSetCommand(a))
	cmd.AddCommand(settings, newAgentInstallCommand(a))
	return cmd
}

func newAgentSettingsGetCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "get",
		Short: "Show the harness, model and fast choices a prompt uses when it names none",
		Args:  cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			s, err := a.readAgentSettings(ctx)
			if err != nil {
				return err
			}
			return a.printAgentSettings(s)
		}),
	}
}

func (a *App) readAgentSettings(ctx context.Context) (agentSettings, error) {
	client, err := a.apiClient(ctx)
	if err != nil {
		return agentSettings{}, err
	}
	var res agentSettingsResponse
	if err := agentCall(ctx, client, http.MethodGet, agentSettingsPath, nil, nil, &res, agentTypeSettings); err != nil {
		return agentSettings{}, err
	}
	return res.agentSettings, nil
}

func (a *App) printAgentSettings(s agentSettings) error {
	if a.out.JSON {
		return a.out.JSONLine(s)
	}
	provider, model := derefString(s.DefaultProvider), derefString(s.DefaultModel)
	if provider == "" {
		provider = "claude (not set)"
	}
	if model == "" {
		model = "the harness's own (not set)"
	}
	if err := a.out.Humanf("provider: %s", eventText(provider)); err != nil {
		return err
	}
	if err := a.out.Humanf("model: %s", eventText(model)); err != nil {
		return err
	}
	for _, id := range slices.Sorted(maps.Keys(s.Fast)) {
		mode := "standard"
		if s.Fast[id] {
			mode = "fast"
		}
		if err := a.out.Humanf("%s: %s", eventText(id), mode); err != nil {
			return err
		}
	}
	return nil
}

func newAgentSettingsSetCommand(a *App) *cobra.Command {
	var (
		provider, model string
		fast, noFast    []string
		reset           bool
	)
	var cmd *cobra.Command
	cmd = &cobra.Command{
		Use:   "set [--provider P] [--model M] [--fast MODEL]... [--no-fast MODEL]... [--reset]",
		Short: "Change the account's agent defaults",
		Long: "Change the harness, model and fast choices a prompt uses when it names\n" +
			"none. Only what the flags name changes; --provider \"\" and --model \"\" unset\n" +
			"them (claude and the harness's own model are used then), --fast MODEL asks\n" +
			"for fast mode on a model that has it (bbraft models), --no-fast MODEL for\n" +
			"standard speed, and --reset clears everything first.",
		Example: "  bbraft agents settings set --provider codex --model gpt-6.1-sol --fast gpt-6.1-sol",
		Args:    cobra.NoArgs,
		RunE: a.runE(func(ctx context.Context, _ []string) error {
			flags := cmd.Flags()
			if !reset && !flags.Changed("provider") && !flags.Changed("model") && len(fast) == 0 && len(noFast) == 0 {
				return &UsageError{Err: errors.New("nothing to change: name --provider, --model, --fast, --no-fast or --reset")}
			}
			for _, id := range fast {
				if slices.Contains(noFast, id) {
					return &UsageError{Err: errors.New("a model is named by both --fast and --no-fast")}
				}
			}
			current := agentSettings{Fast: map[string]bool{}}
			if !reset {
				var err error
				if current, err = a.readAgentSettings(ctx); err != nil {
					return err
				}
				if current.Fast == nil {
					current.Fast = map[string]bool{}
				}
			}
			if flags.Changed("provider") {
				current.DefaultProvider = &provider
			}
			if flags.Changed("model") {
				current.DefaultModel = &model
			}
			for _, id := range fast {
				current.Fast[id] = true
			}
			for _, id := range noFast {
				current.Fast[id] = false
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			var res agentSettingsResponse
			if err := agentCall(ctx, client, http.MethodPut, agentSettingsPath, nil, current, &res, agentTypeSettings); err != nil {
				return err
			}
			return a.printAgentSettings(res.agentSettings)
		}),
	}
	flags := cmd.Flags()
	flags.StringVar(&provider, "provider", "", "default harness (a name or an alias; empty unsets it)")
	flags.StringVar(&model, "model", "", "default model (empty unsets it)")
	flags.StringArrayVar(&fast, "fast", nil, "ask for fast mode on this model id (repeatable)")
	flags.StringArrayVar(&noFast, "no-fast", nil, "ask for standard speed on this model id (repeatable)")
	flags.BoolVar(&reset, "reset", false, "clear every setting before applying the others")
	return cmd
}

// agentInstallTimeoutSeconds bounds one install: the longest command the exec
// API runs without the detached path.
const agentInstallTimeoutSeconds = 600

// newAgentInstallCommand builds `bbraft agents install SANDBOX PROVIDER`.
func newAgentInstallCommand(a *App) *cobra.Command {
	return &cobra.Command{
		Use:   "install SANDBOX PROVIDER",
		Short: "Install an agent harness in a sandbox",
		Long: "Run bbraft-agents install PROVIDER in the sandbox, as the sandbox user, over\n" +
			"the exec API, and print its output. The status is the installer's own: 0 when\n" +
			"the harness is installed, 2 for an unknown provider, 3 when the sandbox's\n" +
			"BBRAFT_AGENTS_DENY refuses it. A harness that is already installed is\n" +
			"installed again to the pinned version. The command stops after 600 seconds.\n" +
			"SANDBOX may be current.",
		Example:           "  bbraft agents install bx_23456789 codex\n  bbraft agents install current claude",
		Args:              cobra.ExactArgs(2),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			provider := args[1]
			if err := checkAgentProviderName(provider); err != nil {
				return &UsageError{Err: err}
			}
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			out := ExecutionOutput{Stdout: a.out.Stdout, Stderr: a.out.Stderr}
			if a.out.JSON {
				out.JSON = a.out.Stdout
			}
			_, err = ExecuteCommand(ctx, client, ExecutionRequest{
				SandboxID:      args[0],
				Command:        agentInstallCommand(provider),
				TimeoutSeconds: agentInstallTimeoutSeconds,
				Stream:         true,
			}, out)
			return err
		}),
	}
}

// agentInstallCommand is the shell command line that installs provider. The
// provider passed checkAgentProviderName: letters, digits, dot, dash and
// underscore, no leading dash, so it needs no quoting.
func agentInstallCommand(provider string) string {
	return "bbraft-agents install " + provider
}

// checkAgentProviderName refuses a provider name that is not a plain word, so
// nothing but a harness name reaches the sandbox's shell.
func checkAgentProviderName(provider string) error {
	if provider == "" || len(provider) > 64 {
		return errors.New("provider must be a harness name of 1 to 64 characters")
	}
	for _, r := range provider {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.':
		default:
			return errors.New("provider must be a harness name: letters, digits, dot, dash and underscore")
		}
	}
	if provider[0] == '-' {
		return errors.New("provider must not start with a dash")
	}
	return nil
}
