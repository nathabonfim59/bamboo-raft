-- +goose Up
-- A custom API's base URL may be plain http when the operator allows private
-- networks (-aiproxy.allow-private-custom-apis; the server checks the flag when
-- it saves the URL and again on every request). 00048 allowed https only.
-- The length bound stays. The new rule is added under a new name before the old
-- one is dropped, so applying this migration twice fails (duplicate_object)
-- instead of passing silently.
ALTER TABLE custom_apis ADD CONSTRAINT custom_apis_base_url_scheme_check
    CHECK (char_length(base_url) <= 2048 AND (base_url LIKE 'https://%' OR base_url LIKE 'http://%'));
ALTER TABLE custom_apis DROP CONSTRAINT custom_apis_base_url_check;

-- +goose Down
-- Rows saved as http cannot satisfy the old rule: they go.
ALTER TABLE custom_apis DROP CONSTRAINT custom_apis_base_url_scheme_check;
DELETE FROM custom_apis WHERE base_url NOT LIKE 'https://%';
ALTER TABLE custom_apis ADD CONSTRAINT custom_apis_base_url_check
    CHECK (char_length(base_url) <= 2048 AND base_url LIKE 'https://%');
