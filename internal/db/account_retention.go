package db

// Account retention (migration 00034): the three settings of an account that
// decide what the server keeps. Zero data retention (ZDR) deletes a sandbox
// when it stops and refuses saved snapshots; snapshots off and monitoring off
// are the defaults of every sandbox created from then on.
//
// The settings are a person's and follow what the person makes: a sandbox and
// a saved snapshot obey the settings of their creator (created_by), in the
// person's own wallet and in an org's, as long as the person is a member of that
// org. The sandboxes of a former member follow the org's own row
// ([retentionAccount]), which every account has and nothing sets yet.
//
// Only the stop's outcome needs the setting to be stable: every transaction
// that ends a stop takes the account's row FOR SHARE as its first lock
// ([lockRetentionTx]); a change takes the row for update. A change therefore
// waits for the stops in flight, and a stop that starts after it reads the new
// value. A create, a fork and a save read the setting plainly ([readRetentionTx])
// and are ordered before or after a change. The row is the first lock of every
// transaction that holds it, which is what keeps it out of any lock cycle.

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"uuid"
)

var (
	// ErrZeroDataRetention means the account has zero data retention on: it
	// keeps no saved snapshot, so a save is refused (409 zero_data_retention).
	ErrZeroDataRetention = errors.New("db: zero data retention is on")

	// ErrSnapshotsOffForAccount means the account has snapshots off as its
	// default, and the create or fork asked for snapshots on explicitly (409
	// snapshots_off_for_account).
	ErrSnapshotsOffForAccount = errors.New("db: the account has snapshots off")

	// ErrMonitoringOffForAccount means the account has monitoring off as its
	// default, and the create or fork asked for monitoring on explicitly (409
	// monitoring_off_for_account).
	ErrMonitoringOffForAccount = errors.New("db: the account has monitoring off")

	// ErrRetentionChanged means a stop skipped the final snapshot because
	// zero data retention was on, and it is off when the stop finalizes. The
	// stop must run again, so that the disk is saved before it is kept.
	ErrRetentionChanged = errors.New("db: zero data retention changed during the stop")
)

// AccountRetention is the retention settings of one account. A nil time means
// the setting is off; a time is when it was turned on.
type AccountRetention struct {
	ZDREnabledAt    *time.Time
	SnapshotsOffAt  *time.Time
	MonitoringOffAt *time.Time
}

// ZDR reports whether zero data retention is on.
func (r AccountRetention) ZDR() bool { return r.ZDREnabledAt != nil }

// SnapshotsOff reports whether new sandboxes are created with snapshots off.
func (r AccountRetention) SnapshotsOff() bool { return r.SnapshotsOffAt != nil }

// MonitoringOff reports whether new sandboxes are created with monitoring off.
func (r AccountRetention) MonitoringOff() bool { return r.MonitoringOffAt != nil }

const retentionCols = `zdr_enabled_at, snapshots_off_at, monitoring_off_at`

func scanRetention(row scanner) (AccountRetention, error) {
	var r AccountRetention
	err := row.Scan(&r.ZDREnabledAt, &r.SnapshotsOffAt, &r.MonitoringOffAt)
	return r, err
}

// AccountRetention reads the settings of owner. An unknown account answers
// [ErrNotFound]; every account has a row (migration 00034).
func (s *Store) AccountRetention(ctx context.Context, owner uuid.UUID) (AccountRetention, error) {
	if owner == uuid.Nil() {
		return AccountRetention{}, ErrNoOwner
	}
	r, err := scanRetention(s.pool.QueryRow(ctx,
		`SELECT `+retentionCols+` FROM account_retention WHERE owner_id = $1`, owner))
	if err != nil {
		return AccountRetention{}, errNoRows("read account retention", err)
	}
	return r, nil
}

// SandboxRetention reads the settings that apply to a sandbox of the wallet
// owner, deleted ones included: its creator's, or the org's own when the creator
// is not a member of the org any more. A sandbox that is not there answers
// [ErrNotFound].
func (s *Store) SandboxRetention(ctx context.Context, owner uuid.UUID, sandboxID string) (AccountRetention, error) {
	if owner == uuid.Nil() {
		return AccountRetention{}, ErrNoOwner
	}
	r, err := scanRetention(s.pool.QueryRow(ctx, `
		SELECT `+retentionCols+` FROM account_retention
		WHERE owner_id = (
			SELECT `+retentionAccount("s")+` FROM sandboxes s WHERE s.id = $2 AND s.owner_id = $1)`,
		owner, sandboxID))
	if err != nil {
		return AccountRetention{}, errNoRows("read sandbox retention", err)
	}
	return r, nil
}

// retentionAccount is the account whose settings apply to the sandbox of alias:
// its creator, while [zdrCovered] holds, and otherwise the org.
func retentionAccount(alias string) string {
	return `(CASE WHEN ` + zdrCovered(alias) + ` THEN ` + alias + `.created_by ELSE ` + alias + `.owner_id END)`
}

// lockRetentionTx reads the settings that apply to owner's sandbox
// ([retentionAccount]), with the row locked FOR SHARE until the transaction ends,
// and bounds every later lock wait of the transaction. The creator never changes;
// the membership is read without a lock, so a creator who leaves the org
// meanwhile makes the later read find the org's row. For a sandbox that is not
// there it takes owner's own row, and the caller finds the sandbox missing. A
// change of a setting waits for the transaction; the transaction waits for a
// change that is under way. An account without a row cannot happen (a trigger
// makes it); it is an error and not a default, so that a missing row never reads
// as "everything off".
//
// LOCK ORDER: it is the FIRST lock of every transaction that takes it (the
// writers of a stop's outcome and [Store.AcceptZDRDeletion]); the change
// ([Store.SetRetention]) holds nothing else. A transaction waits for the row
// only while a change holds it, and then it holds nothing itself, so nothing
// can wait for it: there is no cycle. A change that merely waits for the
// share holders does not stop new ones: PostgreSQL grants a FOR SHARE request
// at once while the row has only share lockers, even with an UPDATE waiting.
// So a long run of overlapping stops can hold a change back; it waits at most
// the lock timeout and then fails with 55P03 ([IsLockTimeout]), having written
// nothing, and may be sent again. Creates, forks and saves never lock the row:
// they read it plainly ([readRetentionTx]), which orders them before or after a
// change, as they would be anyway.
func lockRetentionTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) (AccountRetention, error) {
	if err := setLockTimeoutTx(ctx, tx); err != nil {
		return AccountRetention{}, err
	}
	r, err := scanRetention(tx.QueryRow(ctx, `
		SELECT `+retentionCols+` FROM account_retention
		WHERE owner_id = COALESCE(
			(SELECT `+retentionAccount("s")+` FROM sandboxes s WHERE s.id = $2 AND s.owner_id = $1::uuid), $1::uuid)
		FOR SHARE`, owner, sandboxID))
	if err != nil {
		return AccountRetention{}, errNoRows("lock account retention", err)
	}
	return r, nil
}

// holdRetentionTx takes the row as [lockRetentionTx] does, for a transaction
// that reads it later with [readSandboxRetentionTx].
func holdRetentionTx(ctx context.Context, tx pgx.Tx, owner uuid.UUID, sandboxID string) error {
	_, err := lockRetentionTx(ctx, tx, owner, sandboxID)
	return err
}

// readSandboxRetentionTx reads the settings that apply to a sandbox
// ([retentionAccount]) without a lock. Under [holdRetentionTx] the settings
// cannot change.
func readSandboxRetentionTx(ctx context.Context, tx pgx.Tx, sandboxID string) (AccountRetention, error) {
	r, err := scanRetention(tx.QueryRow(ctx, `
		SELECT `+retentionCols+` FROM account_retention
		WHERE owner_id = (SELECT `+retentionAccount("s")+` FROM sandboxes s WHERE s.id = $1)`, sandboxID))
	if err != nil {
		return AccountRetention{}, errNoRows("read sandbox retention", err)
	}
	return r, nil
}

// readRetentionTx reads the settings of person, who makes the sandbox or the
// saved snapshot now, without a lock: the committed state at the time of the
// statement, which orders the reader before or after a change.
func readRetentionTx(ctx context.Context, tx pgx.Tx, person uuid.UUID) (AccountRetention, error) {
	r, err := scanRetention(tx.QueryRow(ctx,
		`SELECT `+retentionCols+` FROM account_retention WHERE owner_id = $1`, person))
	if err != nil {
		return AccountRetention{}, errNoRows("read account retention", err)
	}
	return r, nil
}

// RetentionSetting names one of the three settings.
type RetentionSetting string

// The settings of [AccountRetention].
const (
	RetentionZDR           RetentionSetting = "zdr"
	RetentionSnapshotsOff  RetentionSetting = "snapshots_off"
	RetentionMonitoringOff RetentionSetting = "monitoring_off"
)

// SetRetention turns one setting on or off and returns the settings after the
// change. Turning on a setting that is on keeps the time it was turned on.
// The change waits for the decisions that hold the row (and fails with a lock
// timeout, [IsLockTimeout], when one is held for good).
func (s *Store) SetRetention(ctx context.Context, owner uuid.UUID, setting RetentionSetting, on bool) (AccountRetention, error) {
	if owner == uuid.Nil() {
		return AccountRetention{}, ErrNoOwner
	}
	var column string
	switch setting {
	case RetentionZDR:
		column = "zdr_enabled_at"
	case RetentionSnapshotsOff:
		column = "snapshots_off_at"
	case RetentionMonitoringOff:
		column = "monitoring_off_at"
	default:
		return AccountRetention{}, errors.New("db: unknown retention setting")
	}
	var out AccountRetention
	err := s.runTx(ctx, "set account retention", func(ctx context.Context, tx pgx.Tx) error {
		if err := setLockTimeoutTx(ctx, tx); err != nil {
			return err
		}
		// The column name is one of three constants above.
		r, err := scanRetention(tx.QueryRow(ctx, `
			UPDATE account_retention SET
				`+column+` = CASE WHEN $2 THEN COALESCE(`+column+`, now()) ELSE NULL END,
				updated_at = now()
			WHERE owner_id = $1
			RETURNING `+retentionCols, owner, on))
		if err != nil {
			return errNoRows("set account retention", err)
		}
		out = r
		if setting == RetentionZDR && on {
			// Zero data retention keeps no memory snapshot of what the person
			// made, in the wallets zdrCovered names.
			_, err = s.eraseMemoryTx(ctx, tx, MemoryOfCreator(owner), MemoryRefusedNotAllowed)
			return err
		}
		return nil
	})
	if err != nil {
		return AccountRetention{}, err
	}
	return out, nil
}

// accountDefaultsTx applies the snapshots-off and monitoring-off settings of
// person, who makes the sandbox, to the snapshots and monitoring members of a
// create or a fork, in the transaction that inserts the sandbox. While the account's snapshots-off
// setting is ON, a nil snapshots member becomes false and an explicit true is
// refused with [ErrSnapshotsOffForAccount]; likewise monitoring with
// [ErrMonitoringOffForAccount]. An explicit false stays false, and while a
// setting is OFF its member stays as it is. The read takes no lock: a change that
// commits during the create orders the create before it, and existing
// sandboxes keep their settings.
func accountDefaultsTx(ctx context.Context, tx pgx.Tx, person uuid.UUID, snapshots, monitoring *bool) (*bool, *bool, error) {
	r, err := readRetentionTx(ctx, tx, person)
	if err != nil {
		return nil, nil, err
	}
	if r.SnapshotsOff() {
		if snapshots != nil && *snapshots {
			return nil, nil, ErrSnapshotsOffForAccount
		}
		snapshots = new(false)
	}
	if r.MonitoringOff() {
		if monitoring != nil && *monitoring {
			return nil, nil, ErrMonitoringOffForAccount
		}
		monitoring = new(false)
	}
	return snapshots, monitoring, nil
}
