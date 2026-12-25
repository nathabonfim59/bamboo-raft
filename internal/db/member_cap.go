package db

// The cap of one org member: how many active sandboxes of the org's wallet a
// member may have made. It is separate from the wallet's quota profile, which
// may be unlimited and then takes no lock, so it has a lock of its own: the
// member's org_members row.
//
// Lock order of an admission: the account's rows (retention, quota, and the org
// row held against its deletion), the member row, then the sandbox, snapshot and
// node rows. Every change of the membership takes the org row first too.

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// memberCap is the cap that applies to the starts of one transaction. The zero
// value caps nothing.
type memberCap struct {
	org, member uuid.UUID
	limit       *int
	// present reports, under the locks, that member is the wallet itself or one
	// of its members.
	present bool
}

// lockMemberCapTx reads the cap of member in the wallet org and locks the
// membership for the rest of the transaction, so the starts that count against
// one member run one at a time and each counts what the earlier ones committed.
// It first holds the org's row against [Store.DeleteOrg], which checks under a
// lock on it that the org is empty. A personal wallet has no cap, and neither
// has someone who left the org: their sandboxes stay the org's and teammates may
// go on using them. A caller that makes something new for member must also call
// [memberCap.requireMember].
//
// Call it after [Store.lockQuotaTx] and before locking any sandbox, snapshot or
// node row.
func lockMemberCapTx(ctx context.Context, tx pgx.Tx, org, member uuid.UUID) (memberCap, error) {
	out := memberCap{org: org, member: member, present: org == member}
	if org == member {
		return out, nil
	}
	if err := lockOrgForUseTx(ctx, tx, org); err != nil {
		return memberCap{}, err
	}
	err := tx.QueryRow(ctx, `
		SELECT max_active_sandboxes FROM org_members
		WHERE org_id = $1 AND account_id = $2 FOR NO KEY UPDATE`, org, member).Scan(&out.limit)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return memberCap{}, fmtError("lock member cap", err)
	default:
		out.present = true
	}
	return out, nil
}

// requireMember refuses a new sandbox or saved snapshot in an org's wallet by
// someone who is not a member of it: removed after their request was authorized.
func (c memberCap) requireMember() error {
	if !c.present {
		return ErrNotOrgMember
	}
	return nil
}

// lockCreatorCapTx is [lockMemberCapTx] for a sandbox that exists: a resume
// counts against the member who made the sandbox, whoever asks for it. The
// creator is read before the sandbox row is locked, to keep the lock order;
// [memberCap.admitTx] refuses a sandbox whose creator changed since.
func lockCreatorCapTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (memberCap, error) {
	var creator uuid.UUID
	if err := tx.QueryRow(ctx,
		`SELECT created_by FROM sandboxes WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL`,
		sandboxID, owner).Scan(&creator); err != nil {
		return memberCap{}, errNoRows("read sandbox creator", err)
	}
	return lockMemberCapTx(ctx, tx, owner, creator)
}

// admitTx decides whether the member may have the sandboxes active that the
// transaction has already written. It returns a *[quota.Refusal] of
// [quota.KindMember] when they are more than the cap, and [ErrConflict] when a
// sandbox is not of the member the cap was locked for.
func (c memberCap) admitTx(ctx context.Context, tx pgx.Tx, sandboxes ...Sandbox) error {
	for _, sbx := range sandboxes {
		if sbx.OwnerID != c.org || sbx.CreatedBy != c.member {
			return ErrConflict
		}
	}
	if c.limit == nil {
		return nil
	}
	var active int
	if err := tx.QueryRow(ctx, `
		SELECT count(*) FROM sandboxes
		WHERE owner_id = $1 AND created_by = $2 AND deleted_at IS NULL AND state = ANY($3::text[])`,
		c.org, c.member, activeStates).Scan(&active); err != nil {
		return fmtError("count a member's active sandboxes", err)
	}
	if active <= *c.limit {
		return nil
	}
	return &quota.Refusal{
		Kind:  quota.KindMember,
		Limit: *c.limit,
		Message: fmt.Sprintf("Member limit reached: this organization lets the sandbox's creator have %d active sandboxes, and this request would make it %d. Stop one and retry.",
			*c.limit, active),
		RetryAfter: quota.ActiveRetryAfter,
	}
}
