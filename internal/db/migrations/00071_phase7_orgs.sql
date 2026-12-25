-- +goose Up
-- Phase 7: organizations. An org is an accounts row with kind 'org': the wallet
-- (owner_id) of the sandboxes made for it. A person is an accounts row with
-- kind 'personal'; every account that exists now is one.
--
-- suspended_at: set by an install admin; a suspended org (or account) answers
-- 403 org_suspended. new_sandboxes_private: an org's default for the
-- visibility of a new sandbox. active_org_id and active_wallet_chosen: a
-- person's active wallet (PATCH /orgs/active); NULL with chosen = true is
-- 'personal on purpose', NULL with chosen = false is 'never chose'.
-- install_admin: the person may use the admin routes.
ALTER TABLE accounts
    ADD COLUMN kind                  text        NOT NULL DEFAULT 'personal'
                                     CHECK (kind IN ('personal', 'org')),
    ADD COLUMN suspended_at          timestamptz,
    ADD COLUMN new_sandboxes_private boolean     NOT NULL DEFAULT false,
    ADD COLUMN active_org_id         uuid        REFERENCES accounts (id) ON DELETE SET NULL,
    ADD COLUMN active_wallet_chosen  boolean     NOT NULL DEFAULT false,
    ADD COLUMN install_admin         boolean     NOT NULL DEFAULT false,
    -- (id, kind) is what org_members references, so a membership can only join
    -- an org to a person.
    ADD CONSTRAINT accounts_id_kind_key UNIQUE (id, kind),
    -- Only a person has an active wallet or is an install admin; only an org
    -- has a default for the visibility of its sandboxes.
    ADD CONSTRAINT accounts_kind_columns_check CHECK (
        (kind = 'personal' AND NOT new_sandboxes_private)
        OR (kind = 'org' AND active_org_id IS NULL AND NOT active_wallet_chosen AND NOT install_admin)),
    ADD CONSTRAINT accounts_active_org_check CHECK (active_org_id IS NULL OR active_org_id <> id),
    -- An org's name is what people type to pick it: trimmed, at most 80
    -- characters, never 'personal' (any case) and never the form of an org id.
    ADD CONSTRAINT accounts_org_name_check CHECK (kind = 'personal' OR (
        name = btrim(name) AND name <> '' AND char_length(name) <= 80
        AND lower(name) <> 'personal'
        AND name !~* '^team_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'));

-- Account names are unique among people only. Two orgs may share a name, even
-- across tenants; a request that names such an org by name answers 409
-- ambiguous_org unless one of them is not the caller's.
ALTER TABLE accounts DROP CONSTRAINT accounts_name_key;
CREATE UNIQUE INDEX accounts_personal_name_key ON accounts (name) WHERE kind = 'personal';
CREATE INDEX accounts_org_name_idx ON accounts (lower(name)) WHERE kind = 'org';

-- org_kind and member_kind only carry the constants the two foreign keys need.
-- A membership is removed with its org or its person. max_active_sandboxes
-- NULL: no cap for the member.
CREATE TABLE org_members (
    org_id               uuid        NOT NULL,
    account_id           uuid        NOT NULL,
    role                 text        NOT NULL CHECK (role IN ('owner', 'admin', 'member')),
    max_active_sandboxes integer     CHECK (max_active_sandboxes IS NULL OR max_active_sandboxes >= 0),
    created_at           timestamptz NOT NULL DEFAULT now(),
    org_kind             text        NOT NULL DEFAULT 'org' CHECK (org_kind = 'org'),
    member_kind          text        NOT NULL DEFAULT 'personal' CHECK (member_kind = 'personal'),
    PRIMARY KEY (org_id, account_id),
    FOREIGN KEY (org_id, org_kind) REFERENCES accounts (id, kind) ON DELETE CASCADE,
    FOREIGN KEY (account_id, member_kind) REFERENCES accounts (id, kind) ON DELETE CASCADE
);
CREATE INDEX org_members_account_idx ON org_members (account_id);

-- A person who leaves an org (or is removed) no longer has it as their active
-- wallet: it goes back to personal, wherever the membership is deleted from.
-- active_wallet_chosen stays as it was.
-- +goose StatementBegin
CREATE FUNCTION bbraft_org_member_left() RETURNS trigger AS $$
BEGIN
    UPDATE accounts SET active_org_id = NULL
    WHERE id = OLD.account_id AND active_org_id = OLD.org_id;
    RETURN NULL;
END;
$$ LANGUAGE plpgsql;
-- +goose StatementEnd

CREATE TRIGGER org_members_left
    AFTER DELETE ON org_members
    FOR EACH ROW EXECUTE FUNCTION bbraft_org_member_left();

-- An invite is a code shown once; only its SHA-256 is stored. used_at and
-- used_by are set together when someone accepts it.
CREATE TABLE org_invites (
    id          uuid        PRIMARY KEY,
    org_id      uuid        NOT NULL REFERENCES accounts (id) ON DELETE CASCADE,
    code_sha256 bytea       NOT NULL UNIQUE CHECK (length(code_sha256) = 32),
    role        text        NOT NULL CHECK (role IN ('admin', 'member')),
    created_by  uuid        NOT NULL REFERENCES accounts (id),
    created_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz NOT NULL,
    used_at     timestamptz,
    used_by     uuid        REFERENCES accounts (id),
    CHECK ((used_at IS NULL) = (used_by IS NULL))
);
CREATE INDEX org_invites_org_idx ON org_invites (org_id, created_at);

-- +goose Down
-- Refuse while an org exists: dropping its columns would turn its sandboxes,
-- snapshots and keys into a person's, and its members would lose it. That also
-- covers org names that repeat, which the unique name of 00001 would refuse
-- once they are people's.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM accounts WHERE kind = 'org') THEN
        RAISE EXCEPTION 'cannot roll back organizations: an organization exists';
    END IF;
END $$;
-- +goose StatementEnd

DROP TABLE org_invites;
DROP TABLE org_members;
DROP FUNCTION bbraft_org_member_left();
DROP INDEX accounts_org_name_idx;
DROP INDEX accounts_personal_name_key;
ALTER TABLE accounts ADD CONSTRAINT accounts_name_key UNIQUE (name);
ALTER TABLE accounts
    DROP CONSTRAINT accounts_org_name_check,
    DROP CONSTRAINT accounts_active_org_check,
    DROP CONSTRAINT accounts_kind_columns_check,
    DROP CONSTRAINT accounts_id_kind_key,
    DROP COLUMN install_admin,
    DROP COLUMN active_wallet_chosen,
    DROP COLUMN active_org_id,
    DROP COLUMN new_sandboxes_private,
    DROP COLUMN suspended_at,
    DROP COLUMN kind;
