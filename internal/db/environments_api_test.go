package db_test

// The store methods the environment API added: RefuseUnsetDefault of an edit,
// HasGitCredential and RepositoriesPresent. They need BBRAFT_TEST_DATABASE_URL
// and skip without it.

import (
	"errors"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// TestEnvironmentEditRefuseUnsetDefault: an edit that says the environment must
// not be the default fails before it writes anything when it is the default,
// and is a normal edit when it is not (or when it makes it the default).
func TestEnvironmentEditRefuseUnsetDefault(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)

	base := envsBase(t, s, own)
	dev, err := s.CreateEnvironment(ctx, own, "dev")
	if err != nil {
		t.Fatal(err)
	}
	rename := "renamed"

	// The default, with a rename and a configuration change: nothing is written.
	_, err = s.EditEnvironment(ctx, own, base.ID, db.EnvironmentEdit{
		RefuseUnsetDefault: true, Name: &rename, AnswerSafety: true,
		Config: func(c *environments.Config) error { c.PassSecrets = false; return nil },
	})
	if !errors.Is(err, db.ErrEnvironmentIsDefault) {
		t.Fatalf("edit of the default = %v", err)
	}
	got, err := s.Environment(ctx, own, base.ID)
	if err != nil || got.Name != "base" || got.SafetyAnsweredAt != nil || got.LatestVersionNumber != 1 || !got.IsDefault {
		t.Fatalf("a refused edit changed the default: %+v %v", got, err)
	}

	// Not the default: an ordinary edit.
	res, err := s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{RefuseUnsetDefault: true, Name: &rename})
	if err != nil || res.Environment.Name != "renamed" {
		t.Fatalf("edit of a non-default = %+v %v", res, err)
	}

	// Together with MakeDefault it is ignored: the edit makes it the default.
	res, err = s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{RefuseUnsetDefault: true, MakeDefault: true})
	if err != nil || !res.Environment.IsDefault {
		t.Fatalf("edit with MakeDefault = %+v %v", res, err)
	}
	if n := envsOneDefault(t, s, own); n != 2 {
		t.Fatalf("%d environments, want base and dev", n)
	}
	// And now `base` is not the default, so the edit goes through.
	if _, err := s.EditEnvironment(ctx, own, base.ID, db.EnvironmentEdit{RefuseUnsetDefault: true}); err != nil {
		t.Fatalf("edit of the former default: %v", err)
	}
}

// TestHasGitCredentialAndRepositoriesPresent covers the two small reads.
func TestHasGitCredentialAndRepositoriesPresent(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own, other := owner(t, s), owner(t, s)

	if has, err := s.HasGitCredential(ctx, own); err != nil || has {
		t.Fatalf("HasGitCredential before = %v %v", has, err)
	}
	if _, err := s.PutGitCredential(ctx, other, "git.example.test", "user", "fake-token-0123456789"); err != nil {
		t.Fatal(err)
	}
	if has, _ := s.HasGitCredential(ctx, own); has {
		t.Fatal("another account's credential counts")
	}
	if _, err := s.PutGitCredential(ctx, own, "git.example.test", "user", "fake-token-0123456789"); err != nil {
		t.Fatal(err)
	}
	if has, err := s.HasGitCredential(ctx, own); err != nil || !has {
		t.Fatalf("HasGitCredential after = %v %v", has, err)
	}

	mine := envsRepo(t, s, own, "acme/web")
	theirs := envsRepo(t, s, other, "acme/web")
	missing := uuid.NewV7()
	got, err := s.RepositoriesPresent(ctx, own, []uuid.UUID{mine.ID, theirs.ID, missing, mine.ID})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[mine.ID].FullName != "acme/web" {
		t.Fatalf("RepositoriesPresent = %v: only the owner's, no error for the others", got)
	}
	if got, err := s.RepositoriesPresent(ctx, own, nil); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("RepositoriesPresent(nil) = %v %v", got, err)
	}
}

// TestEditDefaultEnvironment: the edit lands on the account's default, chosen
// in its own transaction; `base` is made for an account that has none; an edit
// that names an environment is refused; a deleted former default is not picked.
func TestEditDefaultEnvironment(t *testing.T) {
	s := dbtestOpen(t)
	ctx := t.Context()
	own := owner(t, s)
	setText := func(text string) db.EnvironmentEdit {
		return db.EnvironmentEdit{Config: func(c *environments.Config) error { c.EnvContents = text; return nil }}
	}

	// An account with no environment: `base` is made and edited.
	res, err := s.EditDefaultEnvironment(ctx, own, setText("A=1\n"))
	if err != nil || res.Environment.Name != "base" || !res.Environment.IsDefault || !res.NewVersion || res.Version.Number != 2 {
		t.Fatalf("first edit = %+v %v", res, err)
	}
	if n := envsOneDefault(t, s, own); n != 1 {
		t.Fatalf("%d environments", n)
	}

	// Another environment becomes the default: the edit follows it.
	dev, err := s.CreateEnvironment(ctx, own, "dev")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.EditEnvironment(ctx, own, dev.ID, db.EnvironmentEdit{MakeDefault: true}); err != nil {
		t.Fatal(err)
	}
	res, err = s.EditDefaultEnvironment(ctx, own, setText("B=2\n"))
	if err != nil || res.Environment.ID != dev.ID || res.Version.Number != 2 {
		t.Fatalf("edit after a new default = %+v %v", res, err)
	}
	// Nothing differs: no version, and the environment is still reported.
	res, err = s.EditDefaultEnvironment(ctx, own, setText("B=2\n"))
	if err != nil || res.Environment.ID != dev.ID || res.NewVersion {
		t.Fatalf("edit without a change = %+v %v", res, err)
	}
	// The former default is deleted: the edit never reaches it.
	base := envsBase(t, s, own)
	if _, err := s.DeleteEnvironment(ctx, own, base.ID); err != nil {
		t.Fatal(err)
	}
	if res, err = s.EditDefaultEnvironment(ctx, own, setText("C=3\n")); err != nil || res.Environment.ID != dev.ID {
		t.Fatalf("edit after the delete = %+v %v", res, err)
	}

	// An edit that names an environment, or a default flag, is a programmer error.
	name := "x"
	for _, bad := range []db.EnvironmentEdit{{Name: &name}, {MakeDefault: true}, {RefuseUnsetDefault: true}} {
		if _, err := s.EditDefaultEnvironment(ctx, own, bad); !errors.Is(err, db.ErrInvalidEdit) {
			t.Fatalf("edit %+v = %v", bad, err)
		}
	}
	// A refused configuration changes nothing.
	_, err = s.EditDefaultEnvironment(ctx, own, db.EnvironmentEdit{Config: func(c *environments.Config) error {
		c.SecretFiles = []environments.SecretFile{{Path: "../escape", Contents: "x"}}
		return nil
	}})
	if _, ok := errors.AsType[*environments.ValidationError](err); !ok {
		t.Fatalf("a secret file outside /home/user: %v", err)
	}
	if got, err := s.Environment(ctx, own, dev.ID); err != nil || got.LatestVersionNumber != 3 {
		t.Fatalf("dev after the refusal = %+v %v", got, err)
	}
}
