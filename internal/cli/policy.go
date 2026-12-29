package cli

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// PolicyClient is the policies part of [APIClient].
type PolicyClient interface {
	// Policies and SetPolicy are for install admins.
	Policies(ctx context.Context) (api.PoliciesResponse, error)
	// SetPolicy sets a feature's policy for account, or for the install when
	// account is empty.
	SetPolicy(ctx context.Context, feature, account, policy string) (api.PolicyUpdatedResponse, error)
	// SandboxPolicies reads what the caller may do with one sandbox.
	SandboxPolicies(ctx context.Context, id string) (api.SandboxPoliciesResponse, error)
}

// Policies implements APIClient.
func (c *Client) Policies(ctx context.Context) (api.PoliciesResponse, error) {
	var out api.PoliciesResponse
	err := c.do(ctx, http.MethodGet, api.PathAdminPolicies, nil, nil, nil, &out, api.TypePolicies)
	return out, err
}

// SetPolicy implements APIClient.
func (c *Client) SetPolicy(ctx context.Context, feature, account, policy string) (api.PolicyUpdatedResponse, error) {
	path := api.PathAdminPolicies + "/" + url.PathEscape(feature)
	if account != "" {
		path += "/accounts/" + url.PathEscape(account)
	}
	var out api.PolicyUpdatedResponse
	err := c.do(ctx, http.MethodPut, path, nil, nil, api.PolicyRequest{Policy: policy}, &out, api.TypePolicyUpdated)
	return out, err
}

// SandboxPolicies implements APIClient.
func (c *Client) SandboxPolicies(ctx context.Context, id string) (api.SandboxPoliciesResponse, error) {
	var out api.SandboxPoliciesResponse
	err := c.do(ctx, http.MethodGet, hostingExtPath(id)+"/policies", nil, nil, nil, &out, api.TypeSandboxPolicies)
	return out, err
}

// newPolicyCommand builds `bbraft policy …`, for install admins.
func newPolicyCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "policy",
		Short: "Allow or deny a feature for the install, an organization or a person",
		Long: "Allow or deny a feature. Install admins only.\n\n" +
			"A person's own setting wins over that of the organization whose sandbox it\n" +
			"is, and that one over the install's. A feature without a setting is allowed.\n\n" +
			"Features: ssh_forwarding (port forwarding over SSH) and quick_tunnels\n" +
			"(public addresses with bbraft tunnel).",
		Example: "  bbraft policy set ssh_forwarding deny\n" +
			"  bbraft policy set ssh_forwarding allow --account alice\n" +
			"  bbraft policy list",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("policy needs a subcommand; see bbraft policy --help")}
		},
	}
	cmd.AddCommand(newPolicyListCommand(a), newPolicySetCommand(a))
	return cmd
}

func newPolicyListCommand(a *App) *cobra.Command {
	return orgCommand(a, "list", "List every policy that is set", 0,
		func(ctx context.Context, c APIClient, _ []string) (api.PoliciesResponse, error) {
			return c.Policies(ctx)
		},
		func(r api.PoliciesResponse) error { return a.printPolicies(r.Policies) })
}

func newPolicySetCommand(a *App) *cobra.Command {
	var account string
	cmd := orgCommand(a, "set FEATURE allow|deny|inherit", "Set a feature's policy", 2,
		func(ctx context.Context, c APIClient, args []string) (api.PolicyUpdatedResponse, error) {
			return c.SetPolicy(ctx, args[0], account, args[1])
		},
		func(r api.PolicyUpdatedResponse) error { return a.printPolicies([]api.PolicyInfo{r.Policy}) })
	cmd.Long = "Set a feature's policy for the whole install, or with --account for one\n" +
		"person or organization. inherit takes the setting away."
	cmd.Flags().StringVar(&account, "account", "", "a person's `NAME` or id, or an organization's team_ id")
	return cmd
}

// printPolicies prints one line for each setting, the install's first.
func (a *App) printPolicies(policies []api.PolicyInfo) error {
	var rows [][]string
	for _, p := range policies {
		rows = append(rows, []string{p.Feature, "install", "", p.Install})
		for _, account := range p.Accounts {
			rows = append(rows, []string{p.Feature, policySourceText(account.Type), account.Name + " (" + account.ID + ")", account.Policy})
		}
	}
	return a.printOrgTable("FEATURE\tSCOPE\tACCOUNT\tPOLICY", rows)
}

// policySourceText names, for people, an account's type or the setting that
// decided.
func policySourceText(source string) string {
	switch source {
	case "personal", "account":
		return "person"
	case "org", "organization":
		return "organization"
	}
	return "install"
}
