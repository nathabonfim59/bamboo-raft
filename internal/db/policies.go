package db

// Who may use a feature that an install can turn off.
//
// An install admin allows or denies a feature for a person, for an organization
// and for the whole install. The narrowest setting there is decides: the person's
// own, then that of the organization whose sandbox it is, then the install's.
// Without any the feature is allowed.
//
// A new feature is a name in [PolicyFeatures], the check where it is used
// ([Store.SandboxPolicy], or policyAllowedSQL in a query) and, when something of
// it goes on after the check, a condition in featureDueSQL that finds the
// sandboxes in which it must end.

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// PolicyFeature names a feature with a policy. The names are part of the API.
type PolicyFeature string

// PolicySSHForwarding is port forwarding over SSH. A denied person's key gets a
// line in the guest that refuses it, and a key whose line allows it is due to
// leave the guest (sshKeyDueSQL): adding it again gives it the line that refuses.
const PolicySSHForwarding PolicyFeature = "ssh_forwarding"

// PolicyQuickTunnels is giving a port a public address with a Cloudflare quick
// tunnel (tunnels.go).
const PolicyQuickTunnels PolicyFeature = "quick_tunnels"

// PolicyFeatures returns every feature with a policy, in the order they are shown.
func PolicyFeatures() []PolicyFeature {
	return []PolicyFeature{PolicySSHForwarding, PolicyQuickTunnels}
}

// PolicySource is the setting that decided about a feature.
type PolicySource string

// The sources, from the narrowest to the widest; the last is no setting at all.
const (
	PolicyFromAccount PolicySource = "account"
	PolicyFromOrg     PolicySource = "organization"
	PolicyFromInstall PolicySource = "install"
	PolicyFromDefault PolicySource = "default"
)

// PolicyDecision says whether a person may use a feature with a sandbox, and
// which setting says so.
type PolicyDecision struct {
	Allowed bool
	Source  PolicySource
}

// FeaturePolicy holds the settings of one feature.
type FeaturePolicy struct {
	Feature PolicyFeature
	// Install is the setting of the whole install; nil when there is none.
	Install *bool
	// Accounts are the people and organizations with a setting of their own.
	Accounts []AccountPolicy
}

// AccountPolicy is one person's or organization's setting of a feature.
type AccountPolicy struct {
	Account AccountInfo
	Allowed bool
}

// policyAllowedSQL says, for a sandbox s, that person may use the feature.
func policyAllowedSQL(feature PolicyFeature, person string) string {
	setting := `(SELECT p.allowed FROM feature_policies p WHERE p.feature = '` + string(feature) + `' AND p.account_id `
	return `COALESCE(` + setting + `= ` + person + `), ` + setting + `= s.owner_id), ` + setting + `IS NULL), true)`
}

// featureDueSQL says that something in a sandbox s must end because of the
// feature's policy; a [JobAccess] ends it.
func featureDueSQL(feature PolicyFeature) string {
	switch feature {
	case PolicySSHForwarding:
		return sshKeysDueSQL()
	case PolicyQuickTunnels:
		return tunnelsDueSQL()
	}
	return `false`
}

// SandboxPolicy tells whether person may use a feature with a sandbox of owner. It
// does not say whether they may use the sandbox.
func (s *Store) SandboxPolicy(ctx context.Context, owner uuid.UUID, sandboxID string, person uuid.UUID, feature PolicyFeature) (PolicyDecision, error) {
	var own, wallet, install *bool
	if err := s.pool.QueryRow(ctx, `
		SELECT (SELECT allowed FROM feature_policies WHERE feature = $4 AND account_id = $3),
			(SELECT allowed FROM feature_policies WHERE feature = $4 AND account_id = s.owner_id),
			(SELECT allowed FROM feature_policies WHERE feature = $4 AND account_id IS NULL)
		FROM sandboxes s WHERE s.id = $1 AND s.owner_id = $2 AND s.deleted_at IS NULL`,
		sandboxID, owner, person, string(feature)).Scan(&own, &wallet, &install); err != nil {
		return PolicyDecision{}, errNoRows("read a policy", err)
	}
	switch {
	case own != nil:
		return PolicyDecision{Allowed: *own, Source: PolicyFromAccount}, nil
	case wallet != nil:
		return PolicyDecision{Allowed: *wallet, Source: PolicyFromOrg}, nil
	case install != nil:
		return PolicyDecision{Allowed: *install, Source: PolicyFromInstall}, nil
	}
	return PolicyDecision{Allowed: true, Source: PolicyFromDefault}, nil
}

// Policies returns the settings of every feature, their accounts by name and id.
func (s *Store) Policies(ctx context.Context) ([]FeaturePolicy, error) {
	out := make([]FeaturePolicy, 0, len(PolicyFeatures()))
	for _, feature := range PolicyFeatures() {
		policy := FeaturePolicy{Feature: feature}
		err := s.pool.QueryRow(ctx, `SELECT allowed FROM feature_policies WHERE feature = $1 AND account_id IS NULL`,
			string(feature)).Scan(&policy.Install)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return nil, fmtError("read the install's policy", err)
		}
		rows, err := s.pool.Query(ctx, `
			SELECT id, name, kind, suspended_at, install_admin, created_at, p.allowed
			FROM accounts JOIN feature_policies p ON p.account_id = accounts.id
			WHERE p.feature = $1 AND `+listedAccount+` ORDER BY lower(name), id`, string(feature))
		if err != nil {
			return nil, fmtError("list policies", err)
		}
		policy.Accounts, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (AccountPolicy, error) {
			var a AccountPolicy
			err := row.Scan(&a.Account.ID, &a.Account.Name, &a.Account.Kind, &a.Account.SuspendedAt,
				&a.Account.InstallAdmin, &a.Account.CreatedAt, &a.Allowed)
			return a, err
		})
		if err != nil {
			return nil, fmtError("list policies", err)
		}
		out = append(out, policy)
	}
	return out, nil
}

// SetPolicy sets whether an account, a person or an organization, may use a
// feature; a nil account is the whole install. A nil allowed takes the setting
// away. The running sandboxes in which something must end now get a [JobAccess]
// each.
func (s *Store) SetPolicy(ctx context.Context, feature PolicyFeature, account *uuid.UUID, allowed *bool) error {
	return s.runTx(ctx, "set policy", func(ctx context.Context, tx pgx.Tx) error {
		var err error
		if allowed == nil {
			_, err = tx.Exec(ctx, `DELETE FROM feature_policies WHERE feature = $1 AND account_id IS NOT DISTINCT FROM $2`,
				string(feature), account)
		} else {
			_, err = tx.Exec(ctx, `INSERT INTO feature_policies (feature, account_id, allowed) VALUES ($1, $2, $3)
				ON CONFLICT (feature, account_id) DO UPDATE SET allowed = EXCLUDED.allowed, updated_at = now()`,
				string(feature), account, *allowed)
		}
		if err != nil {
			return fmtError("set policy", err)
		}
		if account == nil {
			return enqueueAccessJobsTx(ctx, tx, `$1::uuid IS NOT NULL AND `+featureDueSQL(feature), uuid.Nil())
		}
		return enqueueAccessJobsTx(ctx, tx, `(s.owner_id = $1 OR EXISTS (
			SELECT 1 FROM org_members m WHERE m.org_id = s.owner_id AND m.account_id = $1))
			AND `+featureDueSQL(feature), *account)
	})
}
