-- +goose Up
-- Phase 7: access lists of an organization's environments. access_restricted
-- false (every row that exists now): every member may use the environment. True:
-- the org's owner and admins, and the members listed in
-- environment_access_members. Only an org's environment is ever restricted.
ALTER TABLE environments
    ADD COLUMN access_restricted boolean NOT NULL DEFAULT false;

-- The first key ties a listed member to the environment's own wallet, the second
-- to a membership of it: a person who leaves the org, or is removed, or whose org
-- is deleted, drops from every list in the same transaction. A personal
-- environment can list nobody, for a personal account has no memberships of its
-- own.
CREATE TABLE environment_access_members (
    environment_id uuid        NOT NULL,
    org_id         uuid        NOT NULL,
    account_id     uuid        NOT NULL,
    created_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (environment_id, account_id),
    FOREIGN KEY (environment_id, org_id) REFERENCES environments (id, owner_id) ON DELETE CASCADE,
    FOREIGN KEY (org_id, account_id) REFERENCES org_members (org_id, account_id) ON DELETE CASCADE
);
-- What the second key's cascade looks up.
CREATE INDEX environment_access_members_member_idx ON environment_access_members (org_id, account_id);

-- +goose Down
-- Refuse while an environment is restricted: without the column every member
-- could use it.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM environments WHERE access_restricted AND deleted_at IS NULL) THEN
        RAISE EXCEPTION 'cannot roll back environment access: an environment is restricted';
    END IF;
END $$;
-- +goose StatementEnd

DROP TABLE environment_access_members;
ALTER TABLE environments DROP COLUMN access_restricted;
