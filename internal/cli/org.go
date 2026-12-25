package cli

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
)

// maxInviteCodeInput bounds an invite code read from stdin.
const maxInviteCodeInput = 1 << 10

// newOrgCommand builds `bbraft org …`. The group is not runnable on its own.
// The code of an invite is printed by invite, once, on stdout; nothing else
// prints or logs it.
func newOrgCommand(a *App) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "org",
		Short: "Create organizations and manage their members",
		Long: "Create organizations, invite people and manage what each member may do.\n" +
			"ORG is an organization's id or name, MEMBER a member's account id or name.",
		Example: "  bbraft org create acme\n" +
			"  bbraft org invite acme --role member\n" +
			"  bbraft org accept - < code.txt",
		Args: cobra.NoArgs,
		RunE: func(*cobra.Command, []string) error {
			return &UsageError{Err: errors.New("org needs a subcommand; see bbraft org --help")}
		},
	}
	cmd.AddCommand(
		newOrgListCommand(a),
		newOrgCreateCommand(a),
		newOrgDeleteCommand(a),
		newOrgTransferCommand(a),
		newOrgMembersCommand(a),
		newOrgSetMemberCommand(a),
		newOrgRemoveCommand(a),
		newOrgInviteCommand(a),
		newOrgInvitesCommand(a),
		newOrgRevokeInviteCommand(a),
		newOrgAcceptCommand(a),
		newOrgReassignCommand(a),
		newOrgSnapshotsCommand(a),
		newOrgDeleteSnapshotCommand(a),
	)
	return cmd
}

// orgCommand builds one `bbraft org` subcommand of exactly args arguments: call
// makes the request and show prints its answer in human form.
func orgCommand[T any](a *App, use, short string, args int,
	call func(context.Context, APIClient, []string) (T, error), show func(T) error,
) *cobra.Command {
	return &cobra.Command{
		Use:               use,
		Short:             short,
		Args:              cobra.ExactArgs(args),
		ValidArgsFunction: cobra.NoFileCompletions,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			client, err := a.apiClient(ctx)
			if err != nil {
				return err
			}
			response, err := call(ctx, client, args)
			if err != nil {
				return err
			}
			if a.out.JSON {
				return a.out.JSONLine(response)
			}
			return show(response)
		}),
	}
}

func newOrgListCommand(a *App) *cobra.Command {
	return orgCommand(a, "list", "List your wallets: your account and your organizations", 0,
		func(ctx context.Context, c APIClient, _ []string) (api.OrgListResponse, error) {
			return c.ListOrgs(ctx)
		},
		func(response api.OrgListResponse) error {
			rows := make([][]string, 0, len(response.Orgs))
			for _, o := range response.Orgs {
				active := ""
				if o.Active {
					active = "*"
				}
				rows = append(rows, []string{o.ID, o.Name, o.Role, strconv.Itoa(o.MemberCount), active})
			}
			return a.printOrgTable("ID\tNAME\tROLE\tMEMBERS\tACTIVE", rows)
		})
}

func newOrgCreateCommand(a *App) *cobra.Command {
	return orgCommand(a, "create NAME", "Create an organization that you own", 1,
		func(ctx context.Context, c APIClient, args []string) (api.MemberOrgResponse, error) {
			return c.CreateOrg(ctx, args[0])
		},
		func(r api.MemberOrgResponse) error {
			return a.out.Humanf("created %s (%s)", escapeControl(r.Org.Name, false), escapeControl(r.Org.ID, false))
		})
}

func newOrgDeleteCommand(a *App) *cobra.Command {
	cmd := orgCommand(a, "delete ORG", "Delete an organization that has no sandboxes or saved snapshots", 1,
		func(ctx context.Context, c APIClient, args []string) (api.OrgDeletedResponse, error) {
			return c.DeleteOrg(ctx, args[0])
		},
		func(r api.OrgDeletedResponse) error { return a.out.Humanf("deleted %s", escapeControl(r.OrgID, false)) })
	cmd.Long = "Delete an organization you own. It must have no sandboxes and no saved\n" +
		"snapshots: delete those first. Its memberships, invites and keys go with it."
	return cmd
}

func newOrgTransferCommand(a *App) *cobra.Command {
	return orgCommand(a, "transfer ORG MEMBER", "Make another member the owner; you become an admin", 2,
		func(ctx context.Context, c APIClient, args []string) (api.OrgTransferredResponse, error) {
			return c.TransferOrg(ctx, args[0], args[1])
		},
		func(r api.OrgTransferredResponse) error {
			return a.out.Humanf("%s is now owned by %s", escapeControl(r.OrgID, false), escapeControl(r.OwnerID, false))
		})
}

func newOrgMembersCommand(a *App) *cobra.Command {
	return orgCommand(a, "members ORG", "List an organization's members", 1,
		func(ctx context.Context, c APIClient, args []string) (api.OrgMembersResponse, error) {
			return c.OrgMembers(ctx, args[0])
		},
		func(r api.OrgMembersResponse) error {
			rows := make([][]string, 0, len(r.Members))
			for _, m := range r.Members {
				limit := "none"
				if m.MaxActiveSandboxes != nil {
					limit = strconv.Itoa(*m.MaxActiveSandboxes)
				}
				rows = append(rows, []string{m.ID, m.Name, m.Role, limit, m.JoinedAt.UTC().Format(time.DateOnly)})
			}
			return a.printOrgTable("ID\tNAME\tROLE\tMAX ACTIVE\tJOINED", rows)
		})
}

func newOrgSetMemberCommand(a *App) *cobra.Command {
	var (
		role      string
		maxActive int
		noMax     bool
	)
	var cmd *cobra.Command
	cmd = orgCommand(a, "set-member ORG MEMBER", "Change a member's role or cap of active sandboxes", 2,
		func(ctx context.Context, c APIClient, args []string) (api.OrgMemberResponse, error) {
			req := OrgMemberUpdate{Role: role}
			switch {
			case noMax && cmd.Flags().Changed("max-active"):
				return api.OrgMemberResponse{}, &UsageError{Err: errors.New("org set-member: use --max-active or --no-max-active, not both")}
			case noMax:
				req.MaxActiveSandboxes = new((*int)(nil))
			case cmd.Flags().Changed("max-active"):
				req.MaxActiveSandboxes = new(&maxActive)
			case role == "":
				return api.OrgMemberResponse{}, &UsageError{Err: errors.New("org set-member: give --role, --max-active or --no-max-active")}
			}
			return c.UpdateOrgMember(ctx, args[0], args[1], req)
		},
		func(r api.OrgMemberResponse) error {
			return a.out.Humanf("updated %s: %s", escapeControl(r.Member.Name, false), escapeControl(r.Member.Role, false))
		})
	cmd.Flags().StringVar(&role, "role", "", "admin or member")
	cmd.Flags().IntVar(&maxActive, "max-active", 0, "most active sandboxes the member may have in the organization")
	cmd.Flags().BoolVar(&noMax, "no-max-active", false, "remove the member's cap")
	return cmd
}

func newOrgRemoveCommand(a *App) *cobra.Command {
	cmd := orgCommand(a, "remove ORG MEMBER", "Remove a member, or leave by naming yourself", 2,
		func(ctx context.Context, c APIClient, args []string) (api.OrgMemberRemovedResponse, error) {
			return c.RemoveOrgMember(ctx, args[0], args[1])
		},
		func(r api.OrgMemberRemovedResponse) error {
			return a.out.Humanf("removed %s from %s", escapeControl(r.MemberID, false), escapeControl(r.OrgID, false))
		})
	cmd.Long = "Remove a member from an organization; name yourself to leave it. Their\n" +
		"organization keys stop working at once. Their sandboxes stay with the\n" +
		"organization. The owner cannot leave: transfer the organization first."
	return cmd
}

func newOrgInviteCommand(a *App) *cobra.Command {
	var role string
	cmd := orgCommand(a, "invite ORG", "Make an invite code and print it", 1,
		func(ctx context.Context, c APIClient, args []string) (api.OrgInviteCreatedResponse, error) {
			return c.CreateOrgInvite(ctx, args[0], role)
		},
		func(r api.OrgInviteCreatedResponse) error {
			return a.out.Humanf("invite %s as %s, until %s\ncode: %s\nThe code is shown once and works once.",
				escapeControl(r.Invite.ID, false), escapeControl(r.Invite.Role, false),
				r.Invite.ExpiresAt.UTC().Format(time.RFC3339), escapeControl(r.Code, false))
		})
	cmd.Flags().StringVar(&role, "role", "member", "role the invite gives: admin or member")
	return cmd
}

func newOrgInvitesCommand(a *App) *cobra.Command {
	return orgCommand(a, "invites ORG", "List the invites nobody has used", 1,
		func(ctx context.Context, c APIClient, args []string) (api.OrgInvitesResponse, error) {
			return c.OrgInvites(ctx, args[0])
		},
		func(r api.OrgInvitesResponse) error {
			rows := make([][]string, 0, len(r.Invites))
			for _, i := range r.Invites {
				rows = append(rows, []string{i.ID, i.Role, i.CreatedBy, i.ExpiresAt.UTC().Format(time.RFC3339)})
			}
			return a.printOrgTable("ID\tROLE\tCREATED BY\tEXPIRES", rows)
		})
}

func newOrgRevokeInviteCommand(a *App) *cobra.Command {
	return orgCommand(a, "revoke-invite ORG ID", "Revoke an unused invite", 2,
		func(ctx context.Context, c APIClient, args []string) (api.OrgInviteRevokedResponse, error) {
			return c.RevokeOrgInvite(ctx, args[0], args[1])
		},
		func(r api.OrgInviteRevokedResponse) error {
			return a.out.Humanf("revoked %s", escapeControl(r.InviteID, false))
		})
}

func newOrgAcceptCommand(a *App) *cobra.Command {
	cmd := orgCommand(a, "accept CODE|-", "Join an organization with an invite code", 1,
		func(ctx context.Context, c APIClient, args []string) (api.MemberOrgResponse, error) {
			code := args[0]
			if code == "-" {
				raw, err := io.ReadAll(io.LimitReader(a.opts.Stdin, maxInviteCodeInput))
				if err != nil {
					return api.MemberOrgResponse{}, fmt.Errorf("read the invite code: %w", err)
				}
				code = strings.TrimSpace(string(raw))
			}
			return c.AcceptOrgInvite(ctx, code)
		},
		func(r api.MemberOrgResponse) error {
			return a.out.Humanf("joined %s (%s) as %s", escapeControl(r.Org.Name, false),
				escapeControl(r.Org.ID, false), escapeControl(r.Org.Role, false))
		})
	cmd.Long = "Join an organization with an invite code. Give - to read the code from\n" +
		"stdin, which keeps it out of the shell history and the process list."
	return cmd
}

func newOrgReassignCommand(a *App) *cobra.Command {
	return orgCommand(a, "reassign ORG SANDBOX MEMBER", "Hand the sandbox of someone who left to a member", 3,
		func(ctx context.Context, c APIClient, args []string) (api.SandboxReassignedResponse, error) {
			return c.ReassignSandbox(ctx, args[0], args[1], args[2])
		},
		func(r api.SandboxReassignedResponse) error {
			return a.out.Humanf("%s now belongs to %s", escapeControl(r.SandboxID, false), escapeControl(r.CreatedBy, false))
		})
}

func newOrgSnapshotsCommand(a *App) *cobra.Command {
	return orgCommand(a, "snapshots ORG", "List saved snapshots of people who left", 1,
		func(ctx context.Context, c APIClient, args []string) (api.OrgSnapshotsResponse, error) {
			return c.FormerMemberSnapshots(ctx, args[0])
		},
		func(r api.OrgSnapshotsResponse) error {
			rows := make([][]string, 0, len(r.Snapshots))
			for _, s := range r.Snapshots {
				rows = append(rows, []string{s.Name, s.CreatedBy, s.Status, s.CreatedAt.UTC().Format(time.DateOnly)})
			}
			return a.printOrgTable("NAME\tSAVED BY\tSTATUS\tCREATED", rows)
		})
}

func newOrgDeleteSnapshotCommand(a *App) *cobra.Command {
	return orgCommand(a, "delete-snapshot ORG NAME", "Delete a saved snapshot of someone who left", 2,
		func(ctx context.Context, c APIClient, args []string) (api.OrgSnapshotDeletedResponse, error) {
			return c.DeleteFormerMemberSnapshot(ctx, args[0], args[1])
		},
		func(r api.OrgSnapshotDeletedResponse) error {
			return a.out.Humanf("deleted %s", escapeControl(r.Name, false))
		})
}

// printOrgTable writes a human table, its cells escaped.
func (a *App) printOrgTable(header string, rows [][]string) error {
	table := tabwriter.NewWriter(a.out.Stdout, 0, 4, 2, ' ', 0)
	if _, err := fmt.Fprintln(table, header); err != nil {
		return fmt.Errorf("write output: %w", err)
	}
	for _, row := range rows {
		for i, cell := range row {
			row[i] = escapeControl(cell, false)
		}
		if _, err := fmt.Fprintln(table, strings.Join(row, "\t")); err != nil {
			return fmt.Errorf("write output: %w", err)
		}
	}
	return table.Flush()
}
