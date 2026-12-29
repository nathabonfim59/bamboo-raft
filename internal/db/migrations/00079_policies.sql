-- +goose Up
-- Who may use a feature. A row with an account is that person's or that
-- organization's setting of it, the one without is the install's. No row says
-- nothing: the next wider one decides, and without any the feature is allowed
-- (policies.go, which also names the features).
CREATE TABLE feature_policies (
    feature    text        NOT NULL CHECK (feature <> ''),
    account_id uuid        REFERENCES accounts (id) ON DELETE CASCADE,
    allowed    boolean     NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE NULLS NOT DISTINCT (feature, account_id)
);
CREATE INDEX feature_policies_account_idx ON feature_policies (account_id);

-- False once the guest has said that the key's line refuses port forwarding. Every
-- key from before this migration has a line that allows it.
ALTER TABLE sandbox_ssh_keys ADD COLUMN forwarding boolean NOT NULL DEFAULT true;

-- +goose Down
-- Refuse while a policy denies something: without the table it would be allowed.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM feature_policies WHERE NOT allowed) THEN
        RAISE EXCEPTION 'cannot roll back the policies: feature_policies denies a feature';
    END IF;
END $$;
-- +goose StatementEnd

ALTER TABLE sandbox_ssh_keys DROP COLUMN forwarding;
DROP TABLE feature_policies;
