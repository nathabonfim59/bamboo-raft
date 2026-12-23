package db_test

// Planted secrets must be in no column of the database (migration 00025 and
// the stores built on it). environmentsScanTables is the helper that walks
// every column; later packages that handle secrets (P17, deletion) reuse it.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// environmentsScanTables looks for every needle in every column of every table
// of the test's schema that can hold text: text, character, json, jsonb, arrays
// (compared as text) and bytea (compared as bytes). It returns the sorted
// "table.column" of each column that holds one, never the needle or the row. The
// store's own tables are scanned too: whatever a later migration adds is covered
// without a change here. A query error fails the test (naming table and column,
// never a needle): an unscanned column must not look like a clean one.
//
// What it cannot see: a value stored encoded (base64, hex, escaped or compressed)
// rather than as the needle's own bytes, and in json, jsonb and array columns a
// needle with a quote, a backslash or a non-ASCII character, because their text
// form escapes it. It is evidence that a plain value is nowhere, not proof that
// no trace of it is.
func environmentsScanTables(t *testing.T, s *db.Store, needles ...string) []string {
	t.Helper()
	ctx := t.Context()
	rows, err := s.Pool().Query(ctx, `
		SELECT c.table_name, c.column_name, c.data_type
		FROM information_schema.columns c
		JOIN information_schema.tables t
		  ON t.table_schema = c.table_schema AND t.table_name = c.table_name AND t.table_type = 'BASE TABLE'
		WHERE c.table_schema = current_schema()
		  AND c.data_type IN ('text', 'character varying', 'character', 'bytea', 'json', 'jsonb', 'ARRAY', 'USER-DEFINED')
		ORDER BY c.table_name, c.ordinal_position`)
	if err != nil {
		t.Fatalf("scan: list columns: %v", err)
	}
	type column struct{ table, name, kind string }
	var columns []column
	for rows.Next() {
		var c column
		if err := rows.Scan(&c.table, &c.name, &c.kind); err != nil {
			t.Fatalf("scan: %v", err)
		}
		columns = append(columns, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if len(columns) < 50 {
		t.Fatalf("scan: only %d text-like columns found; the walk is broken", len(columns))
	}
	var hits []string
	for _, c := range columns {
		for _, needle := range needles {
			var query string
			var arg any
			if c.kind == "bytea" {
				query, arg = `SELECT EXISTS (SELECT 1 FROM `+pgx.Identifier{c.table}.Sanitize()+` WHERE position($1::bytea in `+pgx.Identifier{c.name}.Sanitize()+`) > 0)`, []byte(needle)
			} else {
				query, arg = `SELECT EXISTS (SELECT 1 FROM `+pgx.Identifier{c.table}.Sanitize()+` WHERE strpos(`+pgx.Identifier{c.name}.Sanitize()+`::text, $1) > 0)`, needle
			}
			var found bool
			if err := s.Pool().QueryRow(ctx, query, arg).Scan(&found); err != nil {
				// Every type in the list casts to text, so an error means the scan
				// is broken or the connection failed: never "no hit". It names
				// the column, not the needle.
				t.Fatalf("scan: column %s.%s (%s): %v", c.table, c.name, c.kind, err)
			}
			if found {
				hits = append(hits, c.table+"."+c.name)
			}
		}
	}
	slices.Sort(hits)
	return slices.Compact(hits)
}

// TestEnvironmentsScanFindsWhatItShould is the positive control of the scan: a
// value in a text column, in a bytea column and in a jsonb column is found, and
// one that is nowhere is not.
func TestEnvironmentsScanFindsWhatItShould(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	const control = "CONTROL-VALUE-91xz"
	acct, err := s.EnsureAccount(ctx, "account-"+control)
	if err != nil {
		t.Fatal(err)
	}
	hook := "wh_" + populateHex(24)
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO webhooks (id, owner_id, name, url, events, secret_sealed)
		VALUES ($1, $2, 'hook', 'https://hooks.example.test/x', '{sandbox.ready}', $3)`,
		hook, acct.ID, []byte("prefix-"+control+"-suffix")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO webhook_deliveries (id, webhook_id, owner_id, event_id, event_type, payload, status, attempt)
		VALUES ($1, $2, $3, 1, 'sandbox.ready', $4::jsonb, 'pending', 0)`,
		"evt_"+populateHex(32), hook, acct.ID, fmt.Sprintf(`{"k":{"deep":["%s"]}}`, control)); err != nil {
		t.Fatal(err)
	}
	got := environmentsScanTables(t, s, control, "NOT-ANYWHERE-3141")
	want := []string{"accounts.name", "webhook_deliveries.payload", "webhooks.secret_sealed"}
	if !slices.Equal(got, want) {
		t.Fatalf("scan found %v, want %v", got, want)
	}
}

// TestEnvironmentsPlantedValuesAreInNoColumn: contents planted in every field of
// an environment, a git credential and a repository are in no text, json or
// bytea column of any table, whether they were stored or refused.
func TestEnvironmentsPlantedValuesAreInNoColumn(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	repo, err := s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: "https://git.example.test/acme/web"})
	if err != nil {
		t.Fatal(err)
	}
	env := envsBase(t, s, own)
	cfg := envsPlantedConfig(repo.ID)
	if _, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error { *c = cfg; return nil }); err != nil {
		t.Fatal(err)
	}
	// A second version that keeps them, and one that is refused.
	envsSetVar(t, s, own, env.ID, "ANOTHER", envsPlantedVar+"-2")
	_, err = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.SecretFiles = append(c.SecretFiles, environments.SecretFile{Path: "../" + envsPlantedFile, Contents: envsPlantedFile})
		return nil
	})
	if _, ok := errors.AsType[*environments.ValidationError](err); !ok {
		t.Fatalf("the refused edit: %v", err)
	}
	if _, err := s.PutGitCredential(ctx, own, "git.example.test", "me", envsPlantedToken); err != nil {
		t.Fatal(err)
	}
	if _, err := s.PutGitCredential(ctx, own, "bad host "+envsPlantedToken, "me", envsPlantedToken); err == nil {
		t.Fatal("a bad host was accepted")
	}

	planted := []string{envsPlantedVar, envsPlantedName, envsPlantedFile, envsPlantedScript, envsPlantedToken, ".config/svc.json"}
	if hits := environmentsScanTables(t, s, planted...); len(hits) != 0 {
		t.Fatalf("planted values are in %v", hits)
	}
	// The data is there, so the empty result is not for lack of rows.
	if n := count(t, s, `SELECT count(*) FROM environment_versions WHERE octet_length(env_contents_sealed) > 28`); n < 2 {
		t.Fatalf("%d versions with contents", n)
	}
	if n := count(t, s, `SELECT count(*) FROM git_credentials WHERE octet_length(token_sealed) > 28`); n != 1 {
		t.Fatalf("%d credentials", n)
	}
	_, got, err := s.LatestEnvironmentConfig(ctx, own, env.ID)
	if err != nil || !strings.Contains(got.EnvContents, envsPlantedVar) {
		t.Fatalf("the contents do not read back: %v", err)
	}
}

// TestEnvironmentsErrorsShowNoContents: the errors of the store, each of them
// provoked with a planted value in the input, quote none.
func TestEnvironmentsErrorsShowNoContents(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	env := envsBase(t, s, own)
	// A variable's name is no secret and an error may name it (the rule of
	// ValidateConfig), so the name is not in this list.
	planted := []string{envsPlantedVar, envsPlantedFile, envsPlantedScript, envsPlantedToken}

	badName := "bad name " + envsPlantedVar
	tooMany := make([]environments.SecretFile, 129)
	for i := range tooMany {
		tooMany[i] = environments.SecretFile{Path: fmt.Sprintf("f%d", i), Contents: envsPlantedFile}
	}
	errs := map[string]error{}
	_, errs["create name"] = s.CreateEnvironment(ctx, own, badName)
	_, errs["rename"] = s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{Name: &badName})
	_, errs["parse"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.EnvContents = envsPlantedName + "='" + envsPlantedVar
		return nil
	})
	_, errs["nul"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.EnvContents = envsPlantedName + "=" + envsPlantedVar + "\x00\n"
		return nil
	})
	_, errs["files"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error { c.SecretFiles = tooMany; return nil })
	_, errs["script"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.Repositories = []environments.Repository{{RepositoryID: env.ID, BaseBranch: "main", SetupScript: envsPlantedScript + "\x00"}}
		return nil
	})
	_, errs["unknown repository"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.Repositories = []environments.Repository{{RepositoryID: env.ID, SetupScript: envsPlantedScript}}
		return nil
	})
	_, errs["set var"] = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		_, err := environments.SetVar(c.EnvContents, "BAD-NAME", envsPlantedVar)
		return err
	})
	_, errs["credential host"] = s.PutGitCredential(ctx, own, envsPlantedToken+"/x", "u", "t")
	_, errs["credential user"] = s.PutGitCredential(ctx, own, "git.example.test", envsPlantedToken+"\n", "t")
	_, errs["credential token"] = s.PutGitCredential(ctx, own, "git.example.test", "u", envsPlantedToken+" ")
	_, errs["repository url"] = s.UpsertRepository(ctx, db.UpsertRepositoryParams{Owner: own, URL: "https://user:" + envsPlantedToken + "@git.example.test/a/b"})
	_, _, errs["credential host lookup"] = s.GitCredentialForHost(ctx, own, envsPlantedToken+"/x")
	for name, err := range errs {
		if err == nil {
			t.Errorf("%s: no error", name)
			continue
		}
		for _, p := range planted {
			if strings.Contains(err.Error(), p) {
				t.Errorf("%s: the error quotes a planted value: %v", name, err)
			}
		}
	}
	if n := count(t, s, `SELECT count(*) FROM environment_versions`); n != 1 {
		t.Fatalf("%d versions, want only the base's", n)
	}
}
