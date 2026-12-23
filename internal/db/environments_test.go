package db_test

// Environments (migration 00025): the store of environments and their versions.
// These tests need BBRAFT_TEST_DATABASE_URL and skip without it; each one runs
// on its own copy of the migrated template database.

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// Values planted in every field that holds contents; none may appear in an
// error, a log or a column.
const (
	envsPlantedVar    = "PLANTED-VAR-VALUE-31c9"
	envsPlantedName   = "PLANTED_VAR_NAME_31c9"
	envsPlantedFile   = "PLANTED-FILE-CONTENTS-77ab"
	envsPlantedScript = "PLANTED-SCRIPT-5e02"
	envsPlantedToken  = "PLANTED-TOKEN-a4d8"
)

// envsPlantedConfig is a configuration with a planted value in every content
// field. The repository must be one of the owner's.
func envsPlantedConfig(repo uuid.UUID) environments.Config {
	return environments.Config{
		PassGithub: true, PassSecrets: true, PassSandboxCredentials: true,
		EnvContents: "# c\r\nexport " + envsPlantedName + "='" + envsPlantedVar + "'\r\nOTHER=\"a\\nb\"\r\n",
		SecretFiles: []environments.SecretFile{{Path: ".config/svc.json", Contents: `{"k":"` + envsPlantedFile + `"}`}},
		Repositories: []environments.Repository{{
			RepositoryID: repo, BaseBranch: "dev", SetupScript: "echo " + envsPlantedScript, SetupBlocking: true,
		}},
	}
}

// envsRepo registers a repository of the owner.
func envsRepo(t *testing.T, s *db.Store, own uuid.UUID, path string) db.Repository {
	t.Helper()
	r, err := s.UpsertRepository(t.Context(), db.UpsertRepositoryParams{Owner: own, URL: "https://git.example.test/" + path})
	if err != nil {
		t.Fatalf("upsert repository %s: %v", path, err)
	}
	return r
}

// envsSetVar changes one variable of an environment, as the API's PUT var does.
func envsSetVar(t *testing.T, s *db.Store, own, env uuid.UUID, name, value string) db.EnvironmentVersion {
	t.Helper()
	v, err := s.ChangeEnvironment(t.Context(), own, env, func(c *environments.Config) error {
		text, err := environments.SetVar(c.EnvContents, name, value)
		c.EnvContents = text
		return err
	})
	if err != nil {
		t.Fatalf("set %s: %v", name, err)
	}
	return v
}

// envsBase lists the account's environments and returns the base one.
func envsBase(t *testing.T, s *db.Store, own uuid.UUID) db.Environment {
	t.Helper()
	list, err := s.ListEnvironments(t.Context(), own)
	if err != nil || len(list) == 0 {
		t.Fatalf("list environments: %v %v", list, err)
	}
	return list[0]
}

// envsOneDefault asserts the account has exactly one default among the
// environments that are not deleted, and returns the number of those.
func envsOneDefault(t *testing.T, s *db.Store, own uuid.UUID) int64 {
	t.Helper()
	if n := count(t, s, `SELECT count(*) FROM environments WHERE owner_id = $1 AND is_default AND deleted_at IS NULL`, own); n != 1 {
		t.Fatalf("%d default environments, want exactly 1", n)
	}
	return count(t, s, `SELECT count(*) FROM environments WHERE owner_id = $1 AND deleted_at IS NULL`, own)
}

// envsNumbersConsecutive asserts that the versions of every environment of the
// account are numbered 1..n without a gap.
func envsNumbersConsecutive(t *testing.T, s *db.Store, own uuid.UUID) {
	t.Helper()
	rows, err := s.Pool().Query(t.Context(), `
		SELECT environment_id::text, count(*), min(number), max(number)
		FROM environment_versions WHERE owner_id = $1 GROUP BY environment_id`, own)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		var n, lo, hi int64
		if err := rows.Scan(&id, &n, &lo, &hi); err != nil {
			t.Fatal(err)
		}
		if lo != 1 || hi != n {
			t.Fatalf("environment %s: %d versions numbered %d..%d", id, n, lo, hi)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestEnvironmentsBaseOnFirstList(t *testing.T) {
	s := dbtestOpen(t)
	own, other := owner(t, s), owner(t, s)

	list, err := s.ListEnvironments(t.Context(), own)
	if err != nil || len(list) != 1 {
		t.Fatalf("list: %v %v", list, err)
	}
	base := list[0]
	if base.Name != "base" || !base.IsDefault || base.LatestVersionNumber != 1 || base.DeletedAt != nil || base.SafetyAnsweredAt != nil {
		t.Fatalf("base = %+v", base)
	}
	v, cfg, err := s.LatestEnvironmentConfig(t.Context(), own, base.ID)
	if err != nil {
		t.Fatal(err)
	}
	want := environments.NewConfig()
	if v.ID != base.LatestVersionID || v.Number != 1 || !cfg.Equal(want) || cfg.SafeForThirdParties {
		t.Fatalf("base version = %+v config %v", v, cfg)
	}
	if v.EnvBytes != 0 || v.SecretFileCount != 0 || v.RepositoryCount != 0 {
		t.Fatalf("base sizes = %+v", v)
	}
	// A second list returns the same one.
	again, err := s.ListEnvironments(t.Context(), own)
	if err != nil || len(again) != 1 || again[0].ID != base.ID {
		t.Fatalf("second list: %v %v", again, err)
	}
	// Another account has its own.
	theirs := envsBase(t, s, other)
	if theirs.ID == base.ID || theirs.OwnerID != other {
		t.Fatalf("another account's base: %+v", theirs)
	}
	if n := count(t, s, `SELECT count(*) FROM environments`); n != 2 {
		t.Fatalf("%d environments, want 2", n)
	}
}

// TestEnvironmentsConcurrentFirstList: 20 concurrent first lists create one
// `base`, and every one of them sees it.
func TestEnvironmentsConcurrentFirstList(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	const n = 20
	ids := make([]uuid.UUID, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			list, err := s.ListEnvironments(t.Context(), own)
			if err == nil && len(list) != 1 {
				err = fmt.Errorf("%d environments", len(list))
			}
			if err == nil {
				ids[i] = list[0].ID
			}
			errs[i] = err
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("list %d: %v", i, err)
		}
		if ids[i] != ids[0] {
			t.Fatalf("list %d saw another base", i)
		}
	}
	if envs, versions := count(t, s, `SELECT count(*) FROM environments`), count(t, s, `SELECT count(*) FROM environment_versions`); envs != 1 || versions != 1 {
		t.Fatalf("%d environments and %d versions, want 1 and 1", envs, versions)
	}
}

// TestEnvironmentsDefaultCreatesBase: DefaultEnvironment makes `base` when the
// account has none, concurrently too.
func TestEnvironmentsDefaultCreatesBase(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	var wg sync.WaitGroup
	got := make([]uuid.UUID, 10)
	for i := range got {
		wg.Go(func() {
			e, err := s.DefaultEnvironment(t.Context(), own)
			if err != nil {
				t.Errorf("default %d: %v", i, err)
				return
			}
			got[i] = e.ID
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	for _, id := range got {
		if id != got[0] {
			t.Fatal("DefaultEnvironment returned different environments")
		}
	}
	e, err := s.DefaultEnvironment(t.Context(), own)
	if err != nil || e.Name != "base" || !e.IsDefault || e.ID != got[0] {
		t.Fatalf("default = %+v %v", e, err)
	}
	if n := envsOneDefault(t, s, own); n != 1 {
		t.Fatalf("%d environments", n)
	}
}

func TestEnvironmentsCreateRenameDefaultDelete(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)

	// The first environment an account creates comes with `base`.
	dev, err := s.CreateEnvironment(ctx, own, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if dev.IsDefault || dev.LatestVersionNumber != 1 || dev.Name != "dev" {
		t.Fatalf("dev = %+v", dev)
	}
	list, _ := s.ListEnvironments(ctx, own)
	if len(list) != 2 || list[0].Name != "base" || !list[0].IsDefault || list[1].ID != dev.ID {
		t.Fatalf("list = %+v", list)
	}
	_, cfg, err := s.LatestEnvironmentConfig(ctx, own, dev.ID)
	if err != nil || !cfg.Equal(environments.NewConfig()) {
		t.Fatalf("a new environment: all pass flags on, safe off, empty: %v %v", cfg, err)
	}

	// Names.
	if _, err := s.CreateEnvironment(ctx, own, "dev"); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("duplicate name: %v", err)
	}
	if _, err := s.CreateEnvironment(ctx, own, "base"); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("name of the base: %v", err)
	}
	for _, bad := range []string{"", "a b", strings.Repeat("a", 65)} {
		_, err := s.CreateEnvironment(ctx, own, bad)
		if _, ok := errors.AsType[*environments.ValidationError](err); !ok {
			t.Fatalf("name %q: %v, want a *ValidationError", bad, err)
		}
	}
	if _, err := s.CreateEnvironment(ctx, owner(t, s), "dev"); err != nil {
		t.Fatalf("the same name in another account: %v", err)
	}
	byName, err := s.EnvironmentByName(ctx, own, "dev")
	if err != nil || byName.ID != dev.ID {
		t.Fatalf("by name: %+v %v", byName, err)
	}

	// Rename and default in one edit; the old default loses the flag.
	name := "staging"
	res, err := s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{Name: &name, MakeDefault: true, AnswerSafety: true})
	if err != nil {
		t.Fatal(err)
	}
	if res.NewVersion || res.Environment.Name != "staging" || !res.Environment.IsDefault || res.Environment.SafetyAnsweredAt == nil ||
		res.Version.Number != 1 || res.Environment.LatestVersionNumber != 1 {
		t.Fatalf("edit = %+v", res)
	}
	if n := envsOneDefault(t, s, own); n != 2 {
		t.Fatalf("%d environments", n)
	}
	if def, err := s.DefaultEnvironment(ctx, own); err != nil || def.ID != dev.ID {
		t.Fatalf("default after the edit: %+v %v", def, err)
	}
	// Rename onto a name in use, and a rename to the own name.
	taken := name
	if _, err := s.EditEnvironment(ctx, own, list[0].ID, db.EnvironmentEdit{Name: &taken}); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("rename onto a taken name: %v", err)
	}
	if _, err := s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{Name: &name}); err != nil {
		t.Fatalf("rename to its own name: %v", err)
	}
	if n := count(t, s, `SELECT count(*) FROM environment_versions WHERE environment_id = $1`, dev.ID); n != 1 {
		t.Fatalf("%d versions after renames, want 1", n)
	}
	// Setting the default again changes nothing.
	if _, err := s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{MakeDefault: true}); err != nil {
		t.Fatal(err)
	}
	envsOneDefault(t, s, own)

	// Delete: the default refuses, the last refuses, another goes.
	if _, err := s.DeleteEnvironment(ctx, own, dev.ID); !errors.Is(err, db.ErrEnvironmentIsDefault) {
		t.Fatalf("delete the default: %v", err)
	}
	deleted, err := s.DeleteEnvironment(ctx, own, list[0].ID)
	if err != nil || deleted.DeletedAt == nil || deleted.ID != list[0].ID {
		t.Fatalf("delete: %+v %v", deleted, err)
	}
	if _, err := s.DeleteEnvironment(ctx, own, dev.ID); !errors.Is(err, db.ErrLastEnvironment) {
		t.Fatalf("delete the last: %v", err)
	}
	if _, err := s.DeleteEnvironment(ctx, own, list[0].ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("delete twice: %v", err)
	}
	if _, err := s.Environment(ctx, own, list[0].ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("read a deleted one: %v", err)
	}
	if _, err := s.EnvironmentByName(ctx, own, "base"); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("by name, deleted: %v", err)
	}
	if e, err := s.EnvironmentAny(ctx, own, list[0].ID); err != nil || e.DeletedAt == nil {
		t.Fatalf("EnvironmentAny of a deleted one: %+v %v", e, err)
	}
	// Its versions stay readable: sandboxes are pinned to them.
	if _, cfg, err := s.EnvironmentVersionConfig(ctx, own, list[0].LatestVersionID); err != nil || !cfg.Equal(environments.NewConfig()) {
		t.Fatalf("version of a deleted environment: %v %v", cfg, err)
	}
	if vs, err := s.EnvironmentVersions(ctx, own, list[0].ID, 0); err != nil || len(vs) != 1 {
		t.Fatalf("versions of a deleted environment: %v %v", vs, err)
	}
	// Edits of a deleted one are not found; its name can be used again.
	if _, err := s.ChangeEnvironment(ctx, own, list[0].ID, func(*environments.Config) error { return nil }); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("change a deleted one: %v", err)
	}
	if _, err := s.CreateEnvironment(ctx, own, "base"); err != nil {
		t.Fatalf("reuse the name of a deleted one: %v", err)
	}
	// When the account has the default and another, an account whose only
	// environment is deleted by hand still gets a base on first use.
	if n := envsOneDefault(t, s, own); n != 2 {
		t.Fatalf("%d environments", n)
	}
}

// TestEnvironmentsChangeEdit: the semantics of ChangeEnvironment (always writes)
// and EditEnvironment (writes when it differs), the passthrough of the
// function's error, and what a refused configuration leaves.
func TestEnvironmentsChangeEdit(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	env := envsBase(t, s, own)
	versions := func() int64 {
		return count(t, s, `SELECT count(*) FROM environment_versions WHERE environment_id = $1`, env.ID)
	}

	// A change that changes nothing still writes a version.
	v, err := s.ChangeEnvironment(ctx, own, env.ID, func(*environments.Config) error { return nil })
	if err != nil || v.Number != 2 || v.ID == env.LatestVersionID {
		t.Fatalf("change that changes nothing: %+v %v", v, err)
	}
	// Edit writes none when nothing differs ...
	res, err := s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{Config: func(*environments.Config) error { return nil }})
	if err != nil || res.NewVersion || res.Version.Number != 2 || versions() != 2 {
		t.Fatalf("edit without a change: %+v %v (%d versions)", res, err, versions())
	}
	// ... unless the same values are written back through a different route:
	// a flag set to what it is, an empty list for no list.
	res, err = s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{Config: func(c *environments.Config) error {
		c.PassGithub = true
		c.SecretFiles = []environments.SecretFile{}
		c.Repositories = []environments.Repository{}
		return nil
	}})
	if err != nil || res.NewVersion || versions() != 2 {
		t.Fatalf("edit with the same values: %+v %v", res, err)
	}
	// ... and writes one when it differs.
	res, err = s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{Config: func(c *environments.Config) error {
		c.SafeForThirdParties = true
		return nil
	}})
	if err != nil || !res.NewVersion || res.Version.Number != 3 || !res.Version.SafeForThirdParties || res.Environment.LatestVersionNumber != 3 {
		t.Fatalf("edit with a change: %+v %v", res, err)
	}
	// Always forces it.
	res, err = s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{Always: true, Config: func(*environments.Config) error { return nil }})
	if err != nil || !res.NewVersion || res.Version.Number != 4 {
		t.Fatalf("edit with Always: %+v %v", res, err)
	}
	// An edit without Config only touches what it names.
	if res, err = s.EditEnvironment(ctx, own, env.ID, db.EnvironmentEdit{AnswerSafety: true}); err != nil || res.NewVersion || res.Environment.SafetyAnsweredAt == nil || versions() != 4 {
		t.Fatalf("answer safety: %+v %v", res, err)
	}

	// The function's error comes back unchanged and nothing is written.
	sentinel := errors.New("sentinel")
	if _, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error { c.EnvContents = "X=1\n"; return sentinel }); err != sentinel {
		t.Fatalf("function error: %v", err)
	}
	_, err = s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		_, err := environments.RemoveVar(c.EnvContents, "MISSING")
		return err
	})
	if !errors.Is(err, environments.ErrVarNotFound) || versions() != 4 {
		t.Fatalf("remove of a missing variable: %v (%d versions)", err, versions())
	}
	// A refused configuration is a ValidationError and writes nothing.
	for name, edit := range map[string]func(*environments.Config){
		"text that does not parse": func(c *environments.Config) { c.EnvContents = "A='" + envsPlantedVar },
		"too many files":           func(c *environments.Config) { c.SecretFiles = make([]environments.SecretFile, 129) },
		"escaping path": func(c *environments.Config) {
			c.SecretFiles = []environments.SecretFile{{Path: "../x", Contents: envsPlantedFile}}
		},
		"bad branch": func(c *environments.Config) {
			c.Repositories = []environments.Repository{{RepositoryID: uuid.NewV7(), BaseBranch: "--upload-pack=" + envsPlantedScript}}
		},
	} {
		_, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error { edit(c); return nil })
		if _, ok := errors.AsType[*environments.ValidationError](err); !ok {
			t.Fatalf("%s: %v, want a *ValidationError", name, err)
		}
		for _, p := range []string{envsPlantedVar, envsPlantedFile, envsPlantedScript} {
			if strings.Contains(err.Error(), p) {
				t.Fatalf("%s: the error quotes contents: %v", name, err)
			}
		}
	}
	if versions() != 4 {
		t.Fatalf("%d versions after refused edits, want 4", versions())
	}
	envsNumbersConsecutive(t, s, own)

	// A repository of another account, or an unknown one, is refused by index.
	mine := envsRepo(t, s, own, "acme/mine")
	foreign := envsRepo(t, s, owner(t, s), "acme/foreign")
	for name, id := range map[string]uuid.UUID{"foreign": foreign.ID, "unknown": uuid.NewV7()} {
		_, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
			c.Repositories = []environments.Repository{{RepositoryID: mine.ID}, {RepositoryID: id}}
			return nil
		})
		ve, ok := errors.AsType[*environments.ValidationError](err)
		if !ok || ve.Field != "repositories[1].repositoryId" || ve.Rule != "unknown repository" {
			t.Fatalf("%s repository: %v", name, err)
		}
	}
	if v, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error {
		c.Repositories = []environments.Repository{{RepositoryID: mine.ID}}
		return nil
	}); err != nil || v.RepositoryCount != 1 {
		t.Fatalf("an own repository: %+v %v", v, err)
	}
	_, cfg, err := s.LatestEnvironmentConfig(ctx, own, env.ID)
	if err != nil || len(cfg.Repositories) != 1 || cfg.Repositories[0].BaseBranch != "main" {
		t.Fatalf("the base branch defaults to main: %v %v", cfg.Repositories, err)
	}
}

// TestEnvironmentsRepositoryDirectories: two repositories of one name, and one
// whose name can't be a directory of its own, are refused by index and write no
// version; names that only differ in case are two directories.
func TestEnvironmentsRepositoryDirectories(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	env := envsBase(t, s, own)
	before := count(t, s, `SELECT count(*) FROM environment_versions WHERE environment_id = $1`, env.ID)
	const badName = "the repository's name can't be a directory in the home directory"
	for _, tc := range []struct {
		name        string
		paths       []string
		field, rule string // "" when it is saved
	}{
		{"same name, other owner", []string{"acme/api", "acme/web", "other/web"}, "repositories[2].repositoryId", "same directory as repositories[1]"},
		{"leading dot", []string{"acme/web", "acme/.ssh"}, "repositories[1].repositoryId", badName},
		{"leading hyphen", []string{"acme/-rf"}, "repositories[0].repositoryId", badName},
		{"too long", []string{"acme/" + strings.Repeat("a", 256)}, "repositories[0].repositoryId", badName},
		{"other case and .github", []string{"acme/web", "acme/Web", "acme/.github"}, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var repos []environments.Repository
			for _, path := range tc.paths {
				repos = append(repos, environments.Repository{RepositoryID: envsRepo(t, s, own, path).ID})
			}
			_, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error {
				c.Repositories = repos
				return nil
			})
			versions := count(t, s, `SELECT count(*) FROM environment_versions WHERE environment_id = $1`, env.ID)
			if tc.field == "" {
				if err != nil || versions != before+1 {
					t.Fatalf("save: %v, %d versions, want %d", err, versions, before+1)
				}
				return
			}
			ve, ok := errors.AsType[*environments.ValidationError](err)
			if !ok || ve.Field != tc.field || ve.Rule != tc.rule || versions != before {
				t.Fatalf("save: %v, %d versions; want %s: %s and %d", err, versions, tc.field, tc.rule, before)
			}
		})
	}
}

// TestEnvironmentsRoundTrip: every field of a configuration comes back byte for
// byte, from the latest version and from an older one by id.
func TestEnvironmentsRoundTrip(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	env := envsBase(t, s, own)
	repo := envsRepo(t, s, own, "acme/web")

	cfg := envsPlantedConfig(repo.ID)
	cfg.SafeForThirdParties = true
	cfg.PassGithub, cfg.PassSecrets, cfg.PassSandboxCredentials, cfg.PassAgentsCredentials = false, true, false, true
	cfg.EnvContents = "\xEF\xBB\xBF# bom, crlf, quotes\r\nA='x y'\r\nB=\"l1\nl2\"\r\n\r\nC=é✓ # c\r\n"
	cfg.SecretFiles = []environments.SecretFile{
		{Path: ".config/a.json", Contents: "{\"a\":\"\\u0000\"}\n"},
		{Path: "b/c", Contents: "line1\r\nline2\x00end"},
		{Path: "empty", Contents: ""},
	}
	cfg.Repositories = []environments.Repository{{RepositoryID: repo.ID, BaseBranch: "release/1.x", SetupScript: "set -e\nmake \"all\" # ✓\n\x01", SetupBlocking: true}}
	want := cfg.Clone()
	v, err := s.ChangeEnvironment(ctx, own, env.ID, func(c *environments.Config) error { *c = cfg; return nil })
	if err != nil {
		t.Fatal(err)
	}
	if v.EnvBytes != len(want.EnvContents) || v.SecretFileCount != 3 || v.RepositoryCount != 1 || !v.SafeForThirdParties || v.PassGithub {
		t.Fatalf("version metadata: %+v", v)
	}
	_, got, err := s.EnvironmentVersionConfig(ctx, own, v.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.EnvContents != want.EnvContents {
		t.Fatalf("env contents differ: %q vs %q", got.EnvContents, want.EnvContents)
	}
	if !got.Equal(want) {
		t.Fatalf("configuration differs after a round trip")
	}
	for i, f := range want.SecretFiles {
		if got.SecretFiles[i].Path != f.Path || got.SecretFiles[i].Contents != f.Contents {
			t.Fatalf("file %d differs", i)
		}
	}
	if r := got.Repositories[0]; r.BaseBranch != "release/1.x" || r.SetupScript != want.Repositories[0].SetupScript || !r.SetupBlocking || r.RepositoryID != repo.ID {
		t.Fatalf("repository differs")
	}
	// The older version is still there, unchanged.
	if _, old, err := s.EnvironmentVersionConfig(ctx, own, env.LatestVersionID); err != nil || !old.Equal(environments.NewConfig()) {
		t.Fatalf("version 1: %v %v", old, err)
	}
	// Both versions are listed, newest first.
	vs, err := s.EnvironmentVersions(ctx, own, env.ID, 0)
	if err != nil || len(vs) != 2 || vs[0].Number != 2 || vs[1].Number != 1 {
		t.Fatalf("versions: %+v %v", vs, err)
	}
	if one, err := s.EnvironmentVersion(ctx, own, v.ID); err != nil || one.Number != 2 || one.EnvironmentID != env.ID {
		t.Fatalf("version by id: %+v %v", one, err)
	}
}

// TestEnvironmentsVersionsLimit: newest first, at most limit.
func TestEnvironmentsVersionsLimit(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	env := envsBase(t, s, own)
	for i := range 6 {
		envsSetVar(t, s, own, env.ID, "V", fmt.Sprint(i))
	}
	for limit, want := range map[int]int{0: 7, 1: 1, 3: 3, 7: 7, 50: 7, -4: 1, 5000: 7} {
		vs, err := s.EnvironmentVersions(t.Context(), own, env.ID, limit)
		if err != nil || len(vs) != want {
			t.Fatalf("limit %d: %d versions %v, want %d", limit, len(vs), err, want)
		}
		if !slices.IsSortedFunc(vs, func(a, b db.EnvironmentVersion) int { return b.Number - a.Number }) || vs[0].Number != 7 {
			t.Fatalf("limit %d: not newest first: %+v", limit, vs)
		}
	}
}

// TestEnvironmentsConcurrentChanges: 20 concurrent changes of different
// variables give 20 new versions with consecutive numbers and lose none.
func TestEnvironmentsConcurrentChanges(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	env := envsBase(t, s, own)
	const n = 20
	numbers := make([]int, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			v, err := s.ChangeEnvironment(t.Context(), own, env.ID, func(c *environments.Config) error {
				text, err := environments.SetVar(c.EnvContents, fmt.Sprintf("VAR_%02d", i), fmt.Sprintf("value %d", i))
				c.EnvContents = text
				return err
			})
			numbers[i], errs[i] = v.Number, err
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("change %d: %v", i, err)
		}
	}
	slices.Sort(numbers)
	for i, got := range numbers {
		if got != i+2 {
			t.Fatalf("version numbers %v, want 2..%d", numbers, n+1)
		}
	}
	envsNumbersConsecutive(t, s, own)
	v, cfg, err := s.LatestEnvironmentConfig(t.Context(), own, env.ID)
	if err != nil || v.Number != n+1 {
		t.Fatalf("latest: %+v %v", v, err)
	}
	vars, err := environments.Parse(cfg.EnvContents)
	if err != nil || len(vars) != n {
		t.Fatalf("%d variables survived, want %d: %v", len(vars), n, err)
	}
	for i := range n {
		if vars[fmt.Sprintf("VAR_%02d", i)] != fmt.Sprintf("value %d", i) {
			t.Fatalf("variable %d was lost", i)
		}
	}
	// Every version holds exactly the variables set up to it (none was
	// written from a stale read).
	versions, err := s.EnvironmentVersions(t.Context(), own, env.ID, 100)
	if err != nil {
		t.Fatal(err)
	}
	for _, ver := range versions {
		_, c, err := s.EnvironmentVersionConfig(t.Context(), own, ver.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got := len(mustParse(t, c.EnvContents)); got != ver.Number-1 {
			t.Fatalf("version %d has %d variables, want %d", ver.Number, got, ver.Number-1)
		}
	}
}

func mustParse(t *testing.T, text string) map[string]string {
	t.Helper()
	vars, err := environments.Parse(text)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	return vars
}

// TestEnvironmentsConcurrentSetDefault: concurrent set-defaults leave exactly one.
func TestEnvironmentsConcurrentSetDefault(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	envsBase(t, s, own)
	var envs []db.Environment
	for i := range 4 {
		e, err := s.CreateEnvironment(t.Context(), own, fmt.Sprintf("env-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		envs = append(envs, e)
	}
	for round := range 5 {
		var wg sync.WaitGroup
		for _, e := range envs {
			wg.Go(func() {
				if _, err := s.EditEnvironment(t.Context(), own, e.ID, db.EnvironmentEdit{MakeDefault: true}); err != nil {
					t.Errorf("round %d: set default: %v", round, err)
				}
			})
		}
		wg.Wait()
		envsOneDefault(t, s, own)
	}
}

// TestEnvironmentsDeleteAgainstSetDefault: a delete racing a set-default never
// leaves the account without a default, and the loser gets a clean error.
func TestEnvironmentsDeleteAgainstSetDefault(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	for round := range 12 {
		own := owner(t, s)
		base := envsBase(t, s, own)
		a, err := s.CreateEnvironment(ctx, own, "a")
		if err != nil {
			t.Fatal(err)
		}
		// Alternate which one races: delete the default while the other
		// becomes the default, or delete the one that becomes the default.
		victim, successor := base.ID, a.ID
		if round%2 == 1 {
			victim, successor = a.ID, a.ID
		}
		var delErr, setErr error
		var wg sync.WaitGroup
		wg.Go(func() { _, delErr = s.DeleteEnvironment(ctx, own, victim) })
		wg.Go(func() { _, setErr = s.EditEnvironment(ctx, own, successor, db.EnvironmentEdit{MakeDefault: true}) })
		wg.Wait()

		okDelete := delErr == nil || errors.Is(delErr, db.ErrEnvironmentIsDefault) || errors.Is(delErr, db.ErrLastEnvironment)
		okSet := setErr == nil || errors.Is(setErr, db.ErrNotFound)
		if !okDelete || !okSet {
			t.Fatalf("round %d: delete %v, set default %v", round, delErr, setErr)
		}
		if n := envsOneDefault(t, s, own); n < 1 {
			t.Fatalf("round %d: the account has no environment", round)
		}
	}
}

// TestEnvironmentsMixedOperationsDoNotDeadlock runs structural operations and
// version writes against each other and checks that none ends in a deadlock or
// a timeout, and that the invariants hold at the end.
func TestEnvironmentsMixedOperationsDoNotDeadlock(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	envsBase(t, s, own)
	var ids []uuid.UUID
	for i := range 4 {
		e, err := s.CreateEnvironment(ctx, own, fmt.Sprintf("m-%d", i))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.ID)
	}
	allowed := func(err error) bool {
		return err == nil || errors.Is(err, db.ErrNotFound) || errors.Is(err, db.ErrNameTaken) ||
			errors.Is(err, db.ErrEnvironmentIsDefault) || errors.Is(err, db.ErrLastEnvironment)
	}
	var wg sync.WaitGroup
	for w := range 8 {
		wg.Go(func() {
			for i := range 25 {
				id := ids[(w+i)%len(ids)]
				var err error
				switch (w + i) % 6 {
				case 0:
					_, err = s.EditEnvironment(ctx, own, id, db.EnvironmentEdit{MakeDefault: true})
				case 1:
					_, err = s.DeleteEnvironment(ctx, own, id)
				case 2:
					name := fmt.Sprintf("m-%d", (w*7+i)%9)
					_, err = s.EditEnvironment(ctx, own, id, db.EnvironmentEdit{Name: &name})
				case 3:
					_, err = s.CreateEnvironment(ctx, own, fmt.Sprintf("m-%d", (w*5+i)%9))
				case 4:
					_, err = s.ChangeEnvironment(ctx, own, id, func(c *environments.Config) error {
						text, err := environments.SetVar(c.EnvContents, "K", fmt.Sprint(w, i))
						c.EnvContents = text
						return err
					})
				default:
					_, err = s.ListEnvironments(ctx, own)
				}
				if !allowed(err) {
					if pg, ok := errors.AsType[*pgconn.PgError](err); ok {
						t.Errorf("worker %d step %d: SQLSTATE %s", w, i, pg.Code)
					} else {
						t.Errorf("worker %d step %d: %v", w, i, err)
					}
					return
				}
			}
		})
	}
	wg.Wait()
	if n := envsOneDefault(t, s, own); n < 1 {
		t.Fatalf("%d environments left", n)
	}
	envsNumbersConsecutive(t, s, own)
}

// TestEnvironmentsOtherOwner: another account gets "not found" from every method.
func TestEnvironmentsOtherOwner(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)
	env := envsBase(t, s, own)
	dev, err := s.CreateEnvironment(ctx, own, "dev")
	if err != nil {
		t.Fatal(err)
	}
	repo := envsRepo(t, s, own, "acme/web")
	cred, err := s.PutGitCredential(ctx, own, "git.example.test", "me", envsPlantedToken)
	if err != nil {
		t.Fatal(err)
	}
	name := "x"
	calls := map[string]func() error{
		"Environment":       func() error { _, err := s.Environment(ctx, other, env.ID); return err },
		"EnvironmentAny":    func() error { _, err := s.EnvironmentAny(ctx, other, env.ID); return err },
		"EnvironmentByName": func() error { _, err := s.EnvironmentByName(ctx, other, "dev"); return err },
		"EditEnvironment rename": func() error {
			_, err := s.EditEnvironment(ctx, other, dev.ID, db.EnvironmentEdit{Name: &name})
			return err
		},
		"EditEnvironment default": func() error {
			_, err := s.EditEnvironment(ctx, other, dev.ID, db.EnvironmentEdit{MakeDefault: true})
			return err
		},
		"EditEnvironment safety": func() error {
			_, err := s.EditEnvironment(ctx, other, dev.ID, db.EnvironmentEdit{AnswerSafety: true})
			return err
		},
		"ChangeEnvironment": func() error {
			_, err := s.ChangeEnvironment(ctx, other, env.ID, func(*environments.Config) error { return nil })
			return err
		},
		"DeleteEnvironment":        func() error { _, err := s.DeleteEnvironment(ctx, other, dev.ID); return err },
		"EnvironmentVersions":      func() error { _, err := s.EnvironmentVersions(ctx, other, env.ID, 10); return err },
		"EnvironmentVersion":       func() error { _, err := s.EnvironmentVersion(ctx, other, env.LatestVersionID); return err },
		"EnvironmentVersionConfig": func() error { _, _, err := s.EnvironmentVersionConfig(ctx, other, env.LatestVersionID); return err },
		"LatestEnvironmentConfig":  func() error { _, _, err := s.LatestEnvironmentConfig(ctx, other, env.ID); return err },
		"Repository":               func() error { _, err := s.Repository(ctx, other, repo.ID); return err },
		"RepositoriesByID":         func() error { _, err := s.RepositoriesByID(ctx, other, []uuid.UUID{repo.ID}); return err },
		"DeleteGitCredential":      func() error { return s.DeleteGitCredential(ctx, other, cred.ID) },
		"GitCredentialForHost": func() error {
			_, _, err := s.GitCredentialForHost(ctx, other, "git.example.test")
			return err
		},
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, db.ErrNotFound) {
			t.Errorf("%s of another account: %v, want ErrNotFound", name, err)
		}
	}
	// A repository of the owner cannot be selected by another account.
	otherEnv := envsBase(t, s, other)
	_, err = s.ChangeEnvironment(ctx, other, otherEnv.ID, func(c *environments.Config) error {
		c.Repositories = []environments.Repository{{RepositoryID: repo.ID}}
		return nil
	})
	if _, ok := errors.AsType[*environments.ValidationError](err); !ok {
		t.Fatalf("selecting a foreign repository: %v", err)
	}
	// Nothing of the owner shows up in the other account's lists.
	if list, _ := s.ListEnvironments(ctx, other); len(list) != 1 || list[0].ID == env.ID {
		t.Fatalf("the other account lists %+v", list)
	}
	if creds, err := s.GitCredentials(ctx, other); err != nil || len(creds) != 0 {
		t.Fatalf("the other account lists credentials %+v %v", creds, err)
	}
	if repos, _, err := s.ListRepositories(ctx, other, db.ListRepositoriesParams{}); err != nil || len(repos) != 0 {
		t.Fatalf("the other account lists repositories %+v %v", repos, err)
	}
	// And nothing changed for the owner.
	if n := count(t, s, `SELECT count(*) FROM environment_versions WHERE environment_id = $1`, env.ID); n != 1 {
		t.Fatalf("%d versions of the owner's base", n)
	}
}

// TestEnvironmentVersionsAreImmutable: every UPDATE of a version is refused,
// whichever column it touches.
func TestEnvironmentVersionsAreImmutable(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	env := envsBase(t, s, own)
	for _, set := range []string{
		`pass_github = NOT pass_github`, `number = number + 1`, `created_at = now()`,
		`env_contents_sealed = secret_files_sealed`, `env_bytes = 1`, `owner_id = owner_id`,
	} {
		_, err := s.Pool().Exec(t.Context(), `UPDATE environment_versions SET `+set+` WHERE environment_id = $1`, env.ID)
		if err == nil {
			t.Fatalf("UPDATE ... SET %s was accepted", set)
		}
		if pg, ok := errors.AsType[*pgconn.PgError](err); !ok || !strings.Contains(pg.Message, "immutable") {
			t.Fatalf("UPDATE ... SET %s: %v, want the immutability error", set, err)
		}
	}
	// An UPDATE that matches no row is no error, and changes nothing.
	if _, err := s.Pool().Exec(t.Context(), `UPDATE environment_versions SET env_bytes = 1 WHERE false`); err != nil {
		t.Fatalf("UPDATE of no row: %v", err)
	}
	if _, cfg, err := s.LatestEnvironmentConfig(t.Context(), own, env.ID); err != nil || !cfg.Equal(environments.NewConfig()) {
		t.Fatalf("version after the refused updates: %v %v", cfg, err)
	}
}

// envsTamper runs statements with the immutability trigger off, for tests that
// forge rows the store would never write.
func envsTamper(t *testing.T, s *db.Store, sql string, args ...any) {
	t.Helper()
	conn, err := s.Pool().Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	tx, err := conn.Begin(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(t.Context()) //nolint:errcheck // no-op after commit
	for _, statement := range []string{
		`ALTER TABLE environment_versions DISABLE TRIGGER environment_versions_no_update`,
		sql,
		`ALTER TABLE environment_versions ENABLE TRIGGER environment_versions_no_update`,
	} {
		var a []any
		if statement == sql {
			a = args
		}
		if _, err := tx.Exec(t.Context(), statement, a...); err != nil {
			t.Fatalf("tamper: %v", err)
		}
	}
	if err := tx.Commit(t.Context()); err != nil {
		t.Fatal(err)
	}
}

// TestEnvironmentsSealedValuesAreBound: a sealed value copied to another owner,
// environment, version or field does not open, and the error shows no contents.
func TestEnvironmentsSealedValuesAreBound(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)
	repo := envsRepo(t, s, own, "acme/web")
	planted := envsPlantedConfig(repo.ID)

	a := envsBase(t, s, own)
	vA2, err := s.ChangeEnvironment(ctx, own, a.ID, func(c *environments.Config) error { *c = planted; return nil })
	if err != nil {
		t.Fatal(err)
	}
	vA3, err := s.ChangeEnvironment(ctx, own, a.ID, func(c *environments.Config) error { c.EnvContents += "MORE=1\n"; return nil })
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.CreateEnvironment(ctx, own, "b")
	if err != nil {
		t.Fatal(err)
	}
	otherBase := envsBase(t, s, other)

	opens := func(version uuid.UUID, as uuid.UUID) error {
		_, _, err := s.EnvironmentVersionConfig(ctx, as, version)
		return err
	}
	for _, v := range []uuid.UUID{a.LatestVersionID, vA2.ID, vA3.ID, b.LatestVersionID, otherBase.LatestVersionID} {
		own := own
		if v == otherBase.LatestVersionID {
			own = other
		}
		if err := opens(v, own); err != nil {
			t.Fatalf("version %s does not open before any tampering: %v", v, err)
		}
	}

	type column = string
	const (
		env   column = "env_contents_sealed"
		files column = "secret_files_sealed"
		repos column = "repositories_sealed"
	)
	cases := []struct {
		name     string
		dst      uuid.UUID // the version that gets the forged column
		dstOwner uuid.UUID
		dstCol   column
		src      uuid.UUID // the version it is copied from
		srcCol   column
	}{
		{"another version of the same environment", vA3.ID, own, env, vA2.ID, env},
		{"another environment of the same owner", b.LatestVersionID, own, env, vA2.ID, env},
		{"another owner", otherBase.LatestVersionID, other, env, vA2.ID, env},
		{"another field: files as env", vA2.ID, own, env, vA2.ID, files},
		{"another field: env as files", vA2.ID, own, files, vA2.ID, env},
		{"another field: repositories as env", vA2.ID, own, env, vA2.ID, repos},
		{"another field of another version", vA3.ID, own, repos, vA2.ID, files},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Each case forges on a throwaway copy of the row, so that they do
			// not depend on each other: copy, forge, read, restore.
			var saved []byte
			if err := s.Pool().QueryRow(ctx, `SELECT `+tc.dstCol+` FROM environment_versions WHERE id = $1`, tc.dst).Scan(&saved); err != nil {
				t.Fatal(err)
			}
			envsTamper(t, s, `UPDATE environment_versions SET `+tc.dstCol+` = (SELECT `+tc.srcCol+` FROM environment_versions WHERE id = $2) WHERE id = $1`, tc.dst, tc.src)
			_, _, err := s.EnvironmentVersionConfig(ctx, tc.dstOwner, tc.dst)
			envsTamper(t, s, `UPDATE environment_versions SET `+tc.dstCol+` = $2 WHERE id = $1`, tc.dst, saved)
			if err == nil {
				t.Fatal("a sealed value copied to another place opened")
			}
			if !strings.Contains(err.Error(), "does not open") {
				t.Fatalf("error = %v, want the fixed error of the sealing code", err)
			}
			for _, p := range []string{envsPlantedVar, envsPlantedName, envsPlantedFile, envsPlantedScript} {
				if strings.Contains(err.Error(), p) {
					t.Fatalf("the error shows contents: %v", err)
				}
			}
			if err := opens(tc.dst, tc.dstOwner); err != nil {
				t.Fatalf("the version does not open after the restore: %v", err)
			}
		})
	}
	// A version read as another owner is not found at all, not "does not open".
	if err := opens(vA2.ID, other); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a version of another owner: %v", err)
	}
	// Corrupt bytes fail closed too.
	envsTamper(t, s, `UPDATE environment_versions SET env_contents_sealed = decode(repeat('ab', 40), 'hex') WHERE id = $1`, vA3.ID)
	if err := opens(vA3.ID, own); err == nil || !strings.Contains(err.Error(), "does not open") {
		t.Fatalf("corrupt sealed bytes: %v", err)
	}
}

// TestEnvironmentsAnotherMasterKey: a store with another master key refuses to
// run (docs/environments.md: there is no rotation), and its error shows no
// contents; the right key still reads the environment.
func TestEnvironmentsAnotherMasterKey(t *testing.T) {
	s := dbtestOpen(t)
	own := owner(t, s)
	env := envsBase(t, s, own)
	envsSetVar(t, s, own, env.ID, envsPlantedName, envsPlantedVar)
	otherMaster, err := db.NewSecrets([]byte("0123456789abcdef0123456789abcdef"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := openSameSchema(t, s, otherMaster)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	err = other.Migrate(t.Context())
	if !errors.Is(err, db.ErrMasterKeyMismatch) {
		t.Fatalf("migrate with another master key: %v, want ErrMasterKeyMismatch", err)
	}
	if strings.Contains(err.Error(), envsPlantedVar) {
		t.Fatalf("the error shows contents: %v", err)
	}
	// The store that never got an install key does not seal or open anything.
	if _, _, err := other.LatestEnvironmentConfig(t.Context(), own, env.ID); err == nil {
		t.Fatal("a store without the install key opened an environment")
	}
	if _, cfg, err := s.LatestEnvironmentConfig(t.Context(), own, env.ID); err != nil || !strings.Contains(cfg.EnvContents, envsPlantedName) {
		t.Fatalf("the right key after the mismatch: %v", err)
	}
}
