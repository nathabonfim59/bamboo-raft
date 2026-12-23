-- +goose Up
-- The edge's TLS state: the account the install holds with each ACME directory
-- and the certificates it was issued, shared by every edge instance. These rows
-- belong to the install, not to an account. Private keys are only stored sealed
-- with the install data key.
CREATE TABLE acme_accounts (
    directory_url text        PRIMARY KEY,
    key_sealed    bytea       NOT NULL,
    account_uri   text        NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- name is the sorted, comma-joined list of the certificate's DNS names. A
-- renewal replaces the row.
CREATE TABLE edge_certificates (
    name       text        PRIMARY KEY,
    chain_pem  text        NOT NULL,
    key_sealed bytea       NOT NULL,
    not_after  timestamptz NOT NULL,
    issued_at  timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE edge_certificates;
DROP TABLE acme_accounts;
