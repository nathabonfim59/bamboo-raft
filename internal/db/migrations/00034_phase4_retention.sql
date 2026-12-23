-- +goose Up
-- Phase 4 data retention: the settings of an account that decide what the
-- server keeps (zero data retention, snapshots off, monitoring off).
--
-- account_retention: one row per account, always. A transaction that ends a
-- stop (it archives a sandbox, or fails it to error) takes its account's row
-- FOR SHARE as its FIRST lock and deletes the sandbox when zero data retention is
-- on; a change takes the row for update, so it waits for the stops in flight
-- and every later stop reads it. A stop that found no row would lock nothing and
-- could race the change; this is why a trigger makes a row for every new account
-- and the migration makes one for every account that exists. A create, a fork and
-- a save only read the row, without a lock.
--
-- Nothing else is held while the row is waited for, so it adds no lock cycle: a
-- change waiting for the row is an exclusive waiter, and a transaction that held
-- another lock before asking for the row could wait for it while the holder of
-- that other lock waits for the change.
--
-- It is a table of its own, not columns of accounts: a PUT of telemetry locks
-- that row FOR NO KEY UPDATE, which a FOR SHARE would wait for.
--
-- A NULL timestamp means off; the timestamp is when the setting was turned on.
CREATE TABLE account_retention (
    owner_id          uuid PRIMARY KEY REFERENCES accounts (id),
    zdr_enabled_at    timestamptz,
    snapshots_off_at  timestamptz,
    monitoring_off_at timestamptz,
    updated_at        timestamptz NOT NULL DEFAULT now()
);

INSERT INTO account_retention (owner_id) SELECT id FROM accounts;

-- +goose StatementBegin
CREATE FUNCTION bbraft_account_retention_row() RETURNS trigger AS $$
BEGIN
    INSERT INTO account_retention (owner_id) VALUES (NEW.id) ON CONFLICT DO NOTHING;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER accounts_retention_row
    AFTER INSERT ON accounts
    FOR EACH ROW EXECUTE FUNCTION bbraft_account_retention_row();

-- The operations listing of zero data retention (GET /api/bbraft/data-retention/operations):
-- the newest first, one account at a time.
CREATE INDEX deletion_operations_zdr_idx
    ON deletion_operations (owner_id, requested_at DESC, id DESC) WHERE reason = 'zdr';

-- The sweep of the lifecycle role finds the archived sandboxes of the accounts
-- that have zero data retention on.
CREATE INDEX sandboxes_archived_owner_idx
    ON sandboxes (owner_id, id) WHERE state = 'archived' AND deleted_at IS NULL;

-- +goose Down
-- Refuse while any account has a setting on. Dropping the table would turn
-- retention (or the collection of snapshots and monitoring data) back on for an
-- account that asked for it off, and the time it was turned on cannot be rebuilt.
-- With every setting off the table holds nothing but empty rows.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM account_retention
               WHERE zdr_enabled_at IS NOT NULL
                  OR snapshots_off_at IS NOT NULL
                  OR monitoring_off_at IS NOT NULL) THEN
        RAISE EXCEPTION 'cannot roll back data retention: an account has zero data retention, snapshots off or monitoring off turned on';
    END IF;
END $$;
-- +goose StatementEnd

DROP INDEX sandboxes_archived_owner_idx;
DROP INDEX deletion_operations_zdr_idx;
DROP TRIGGER accounts_retention_row ON accounts;
DROP FUNCTION bbraft_account_retention_row();
DROP TABLE account_retention;
