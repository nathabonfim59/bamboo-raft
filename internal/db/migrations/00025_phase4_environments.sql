-- +goose Up
-- Phase 4 environments: named, versioned sets of variables, secret files and
-- repositories an account's sandboxes start with, the repositories themselves,
-- and the git credentials of an account. The contents are sealed with the install
-- data key (internal/db/environments.go, AAD binds field, owner, environment and
-- version); nothing in these tables holds one in clear.

-- environments: one row per named environment of an account. A deleted one stays,
-- because sandboxes are pinned to its versions.
CREATE TABLE environments (
    id                 uuid PRIMARY KEY,
    owner_id           uuid NOT NULL REFERENCES accounts (id),
    name               text NOT NULL
        CHECK (name ~ '^[a-zA-Z0-9._-]+$' AND char_length(name) <= 64),
    is_default         boolean NOT NULL DEFAULT false,
    safety_answered_at timestamptz,
    created_at         timestamptz NOT NULL DEFAULT now(),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    deleted_at         timestamptz,
    -- the target of the composite foreign key of environment_versions
    UNIQUE (id, owner_id),
    CHECK (NOT (is_default AND deleted_at IS NOT NULL))
);
-- A name is used once among the environments that are not deleted.
CREATE UNIQUE INDEX environments_name_idx
    ON environments (owner_id, name) WHERE deleted_at IS NULL;
-- At most one default per account (the check above keeps a deleted one from
-- being it). The store keeps it at exactly one; see the lock order in
-- internal/db/environments.go.
CREATE UNIQUE INDEX environments_default_idx
    ON environments (owner_id) WHERE is_default;

-- environment_versions: an immutable snapshot of an environment's configuration.
-- number counts from 1 per environment. The flags are in clear; the contents are
-- sealed (always, even when empty, so that no column says "empty"). The sizes
-- are in clear on purpose: they hold no content, and they let the Down tell an
-- environment nobody has touched from one that holds data.
CREATE TABLE environment_versions (
    id                      uuid PRIMARY KEY,
    environment_id          uuid NOT NULL,
    owner_id                uuid NOT NULL,
    number                  integer NOT NULL CHECK (number >= 1),
    safe_for_third_parties  boolean NOT NULL,
    pass_github             boolean NOT NULL,
    pass_secrets            boolean NOT NULL,
    pass_sandbox_credentials boolean NOT NULL,
    pass_agents_credentials boolean NOT NULL,
    -- nonce (12 bytes) plus tag (16 bytes) at least
    env_contents_sealed     bytea NOT NULL CHECK (octet_length(env_contents_sealed) >= 28),
    secret_files_sealed     bytea NOT NULL CHECK (octet_length(secret_files_sealed) >= 28),
    repositories_sealed     bytea NOT NULL CHECK (octet_length(repositories_sealed) >= 28),
    env_bytes               integer NOT NULL CHECK (env_bytes >= 0),
    file_count              integer NOT NULL CHECK (file_count >= 0),
    repo_count              integer NOT NULL CHECK (repo_count >= 0),
    created_at              timestamptz NOT NULL DEFAULT now(),
    UNIQUE (environment_id, number),
    -- the target of the foreign key of the sandboxes pinned to a version
    UNIQUE (id, owner_id),
    FOREIGN KEY (environment_id, owner_id) REFERENCES environments (id, owner_id)
);

-- +goose StatementBegin
CREATE FUNCTION environment_versions_immutable() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'environment versions are immutable'
        USING ERRCODE = 'integrity_constraint_violation';
END
$$;
-- +goose StatementEnd

CREATE TRIGGER environment_versions_no_update
    BEFORE UPDATE ON environment_versions
    FOR EACH ROW EXECUTE FUNCTION environment_versions_immutable();

-- repositories: what an environment can select. url is what is cloned, as it was
-- given; url_key is its canonical form (host lower case without the port 443,
-- no trailing slash, no trailing .git), so that two spellings of one repository
-- are one row. The listing fields come from a host's API and are NULL for a
-- repository that was only registered by its URL.
CREATE TABLE repositories (
    id                uuid PRIMARY KEY,
    owner_id          uuid NOT NULL REFERENCES accounts (id),
    url               text NOT NULL
        CHECK (char_length(url) <= 2048 AND url ~* '^https://[^/@?#[:space:]]+/[^?#@[:space:]]*$'),
    url_key           text NOT NULL
        CHECK (url_key ~ '^https://[^/@?#[:space:]]+/[^?#@[:space:]]*[^?#@[:space:]/]$'
               AND url_key !~ '\.git$'),
    host              text NOT NULL CHECK (host <> '' AND host = lower(host)),
    full_name         text NOT NULL CHECK (full_name <> ''),
    name              text NOT NULL CHECK (name <> ''),
    github_id         bigint CHECK (github_id IS NULL OR github_id > 0),
    description       text,
    private           boolean,
    permissions       text,
    pushed_at         timestamptz,
    account_login     text,
    account_type      text,
    account_avatar_url text,
    created_at        timestamptz NOT NULL DEFAULT now(),
    updated_at        timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, url_key)
);
-- The listing, in the order it is paged.
CREATE INDEX repositories_listing_idx ON repositories (owner_id, full_name, id);

-- git_credentials: the token a sandbox's git asks for, per account and host
-- (host[:port], lower case, :443 dropped). The token is sealed; its AAD binds
-- field, owner, credential id and host.
CREATE TABLE git_credentials (
    id           uuid PRIMARY KEY,
    owner_id     uuid NOT NULL REFERENCES accounts (id),
    host         text NOT NULL
        CHECK (host <> '' AND host = lower(host) AND char_length(host) <= 255),
    username     text NOT NULL CHECK (username <> ''),
    token_sealed bytea NOT NULL CHECK (octet_length(token_sealed) >= 28),
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (owner_id, host)
);

-- +goose Down
-- Refuse while a row exists that cannot be rebuilt: a git credential, a
-- repository, or an environment that is not exactly the untouched `base` the
-- store makes on first use (the default one, version 1, every pass flag on,
-- safeForThirdParties off, nothing in it, no safety answer).
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM git_credentials) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 environments: git credentials exist';
    END IF;
    IF EXISTS (SELECT 1 FROM repositories) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 environments: repositories exist';
    END IF;
    IF EXISTS (
        SELECT 1 FROM environments e
        WHERE NOT (
            e.name = 'base' AND e.is_default AND e.deleted_at IS NULL AND e.safety_answered_at IS NULL
            AND (SELECT count(*) FROM environment_versions v WHERE v.environment_id = e.id) = 1
            AND EXISTS (
                SELECT 1 FROM environment_versions v
                WHERE v.environment_id = e.id AND v.number = 1
                  AND NOT v.safe_for_third_parties
                  AND v.pass_github AND v.pass_secrets AND v.pass_sandbox_credentials AND v.pass_agents_credentials
                  AND v.env_bytes = 0 AND v.file_count = 0 AND v.repo_count = 0)
        )
    ) THEN
        RAISE EXCEPTION 'cannot roll back phase 4 environments: an environment other than an untouched base exists';
    END IF;
END $$;
-- +goose StatementEnd

DROP TABLE git_credentials;
DROP TABLE repositories;
DROP TRIGGER environment_versions_no_update ON environment_versions;
DROP TABLE environment_versions;
DROP FUNCTION environment_versions_immutable();
DROP TABLE environments;
