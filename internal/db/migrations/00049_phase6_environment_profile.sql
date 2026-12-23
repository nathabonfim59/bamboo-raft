-- +goose Up
-- The credential profile an environment version names (credentialProfileId):
-- NULL means the owner's default profile. There is no foreign key on purpose:
-- versions are immutable (a trigger refuses every UPDATE), so a key with SET
-- NULL could not act, and a plain key would let an old version that no
-- environment uses any more block the delete of a profile for ever. The store
-- keeps the rule instead: a profile is deleted only while no live environment's
-- latest version names it (internal/db/credential_profiles.go), under the
-- profile's row lock, which an edit that sets the profile takes too. A sandbox
-- pinned to an older version that names a profile that is gone gets the
-- owner's default.
ALTER TABLE environment_versions ADD COLUMN credential_profile_id uuid;

-- +goose Down
ALTER TABLE environment_versions DROP COLUMN credential_profile_id;
