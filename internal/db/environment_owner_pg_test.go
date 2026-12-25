package db_test

// Sandboxes of an organization that are pinned to an environment of the person
// who made them (environment_owner.go, migration 00074), and the role a change of
// an organization's environments needs. They need BBRAFT_TEST_DATABASE_URL and
// skip without it. Every helper carries the envOwner prefix.

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

const (
	envOwnerMigration = 74
	envOwnerBefore    = 73
	envOwnerAIKey     = "sk-oai-env-owner-0001"
)

// envOwnerFixture is an organization whose member, the mate, makes sandboxes from
// an environment of their own.
type envOwnerFixture struct {
	accessDBOrg
	start startFixture
	// mine is the latest version of the mate's environment.
	mine db.EnvironmentVersion
}

// envOwnerSetup gives the mate the environment "mine" with one variable, whose
// config fn changes.
func envOwnerSetup(t *testing.T, fn func(*environments.Config)) envOwnerFixture {
	t.Helper()
	f := envOwnerFixture{accessDBOrg: accessDBSetup(t)}
	f.start = startFixture{s: f.s, own: f.org}
	f.mine = credDeliveryEnv(t, f.s, f.mate, "mine", func(c *environments.Config) {
		c.EnvContents = "FROM=mine\n"
		if fn != nil {
			fn(c)
		}
	})
	return f
}

// envOwnerNothing turns every pass flag off: a sandbox of the environment holds
// nothing of its creator.
func envOwnerNothing(c *environments.Config) {
	c.PassGithub, c.PassSecrets, c.PassSandboxCredentials, c.PassAgentsCredentials = false, false, false, false
}

// choice asks for the mate's environment, as the API resolved it.
func (f envOwnerFixture) choice() db.EnvironmentChoice {
	return db.EnvironmentChoice{ID: f.mine.EnvironmentID}
}

// inMine makes a ready sandbox of the mate in the org's wallet, in their own
// environment.
func (f envOwnerFixture) inMine(t *testing.T) db.Sandbox {
	t.Helper()
	sbx := f.ready(t, f.mate, f.choice())
	startPinned(t, sbx, f.mine.ID, false)
	return sbx
}

// envOwnerRefused fails unless the database refuses the statement as a foreign key
// violation.
func envOwnerRefused(t *testing.T, s *db.Store, sql string, args ...any) {
	t.Helper()
	_, err := s.Pool().Exec(t.Context(), sql, args...)
	if refusal, ok := errors.AsType[*pgconn.PgError](err); !ok || refusal.Code != "23503" {
		t.Errorf("%s = %v, want a foreign key violation", sql, err)
	}
}

// TestEnvOwnerMigration: 00074 keeps what is pinned, down and up again; its
// rollback refuses while any of the four tables holds an environment of another
// owner; and the database never pins a sandbox to a stranger's.
func TestEnvOwnerMigration(t *testing.T) {
	f := envOwnerSetup(t, envOwnerNothing)
	kept := f.ready(t, f.creator, db.EnvironmentChoice{})
	personal := phase1CreateReady(t, f.s, f.mate, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "mine"}})
	sbx := f.ready(t, f.mate, db.EnvironmentChoice{NoEnv: true}).ID
	free := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	genComplete(t, f.s, f.org, free, time.Now())
	if _, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
		Owner: f.org, CreatedBy: f.mate, SandboxID: free, Name: "saved",
	}); err != nil {
		t.Fatal(err)
	}
	genExec(t, f.s, `INSERT INTO memory_snapshots (memory_id, owner_id, sandbox_id, node_id, key_sealed, node_key_id, state, expires_at)
		VALUES ('mem-1', $1, $2, 'node-a', decode(repeat('00', 60), 'hex'), 'k', 'kept', now() + interval '1 hour')`, f.org, sbx)

	for _, tt := range []struct{ name, table, column, key, id string }{
		{"a sandbox", "sandboxes", "environment_version_id", "id", free},
		{"a snapshot", "snapshots", "environment_version_id", "sandbox_id", free},
		{"a saved snapshot", "saved_snapshots", "environment_version_id", "sandbox_id", free},
		{"a memory snapshot's version", "memory_snapshots", "environment_version_id", "sandbox_id", sbx},
		{"a memory snapshot's environment", "memory_snapshots", "environment_id", "sandbox_id", sbx},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pin := f.mine.ID
			if tt.column == "environment_id" {
				pin = f.mine.EnvironmentID
			}
			set := `UPDATE ` + tt.table + ` SET ` + tt.column + ` = $2 WHERE ` + tt.key + ` = $1`
			genExec(t, f.s, set, tt.id, pin)
			if n := count(t, f.s, `SELECT count(*) FROM `+tt.table+` WHERE `+tt.column+` = $1 AND owner_id = $2`, pin, f.org); n == 0 {
				t.Fatal("control: no row holds the environment of another owner")
			}
			_, err := phase1Provider(t, f.s).DownTo(t.Context(), envOwnerBefore)
			if err == nil || !strings.Contains(err.Error(), "a row is pinned to an environment of another owner") {
				t.Errorf("down = %v, want a refusal naming the pinned row", err)
			}
			if version := phase1SchemaVersion(t, f.s); version < envOwnerMigration {
				t.Fatalf("schema version after the refusal: %d, want at least %d", version, envOwnerMigration)
			}
			// The migrations after 00074 were rolled back before it refused, and the
			// store needs them.
			if err := f.s.Migrate(t.Context()); err != nil {
				t.Fatalf("up after the refusal: %v", err)
			}
			genExec(t, f.s, set, tt.id, nil)
		})
	}

	theirs := envsBase(t, f.s, owner(t, f.s)).LatestVersionID
	pin := `UPDATE sandboxes SET environment_version_id = $2 WHERE id = $1`
	envOwnerRefused(t, f.s, pin, free, theirs)
	envOwnerRefused(t, f.s, pin, kept.ID, f.mine.ID) // the creator's sandbox, a teammate's environment
	envOwnerRefused(t, f.s, `UPDATE sandboxes SET created_by = $2 WHERE id = $1`, f.inMine(t).ID, f.creator)
	genExec(t, f.s, `UPDATE sandboxes SET environment_version_id = NULL WHERE owner_id = $1 AND created_by = $2`, f.org, f.mate)

	if _, err := phase1Provider(t, f.s).DownTo(t.Context(), envOwnerBefore); err != nil {
		t.Fatalf("down: %v", err)
	}
	envOwnerRefused(t, f.s, pin, free, f.mine.ID) // the old key is back
	if err := f.s.Migrate(t.Context()); err != nil {
		t.Fatalf("up again: %v", err)
	}
	startPinned(t, f.start.reload(t, kept), *kept.EnvironmentVersionID, false)
	startPinned(t, f.start.reload(t, personal), f.mine.ID, false)
	f.inMine(t)
}

// TestEnvOwnerStart: the start delivers the creator's environment, marks the
// sandbox although there is no login yet, and clones their repositories; nobody
// starts a sandbox from a teammate's environment.
func TestEnvOwnerStart(t *testing.T) {
	f := envOwnerSetup(t, nil)
	sbx, claim := f.start.provisioning(t, db.CreateSandboxParams{CreatedBy: f.mate, Environment: f.choice()})
	if !sbx.HoldsCreatorLogins {
		t.Error("an environment that passes git and AI credentials does not mark the sandbox at its admission")
	}
	plan, sbx := f.start.apply(t, sbx, claim)
	if plan.Env["FROM"] != "mine" {
		t.Error("the plan does not have the variable of the creator's environment")
	}
	// As a guest agent that is too old to hold variables leaves it.
	genExec(t, f.s, `UPDATE sandboxes SET env_delivery = $2 WHERE id = $1`, sbx.ID, string(db.EnvDeliveryCall))
	if env, err := f.s.SandboxCallEnv(t.Context(), f.org, sbx.ID); err != nil || env["FROM"] != "mine" {
		t.Errorf("the environment of a call lacks the variable (%v)", err)
	}
	labels, err := f.s.EnvironmentLabels(t.Context(), f.org, []uuid.UUID{f.mine.ID})
	if err != nil || labels[f.mine.ID].Name != "mine" {
		t.Errorf("labels = %+v, %v; want the environment's name", labels, err)
	}

	mine, other := envsRepo(t, f.s, f.mate, "acme/mine"), envsRepo(t, f.s, f.creator, "acme/theirs")
	repos, err := f.s.SandboxRepositories(t.Context(), f.org, sbx.ID, []uuid.UUID{mine.ID, other.ID})
	if _, ok := repos[mine.ID]; err != nil || !ok || len(repos) != 1 {
		t.Errorf("repositories of the sandbox: %d, %v; want the creator's own only", len(repos), err)
	}

	p := f.params(f.creator)
	p.Environment = f.choice()
	if _, err := f.s.CreateSandbox(t.Context(), p); !errors.Is(err, db.ErrUnknownEnvironment) {
		t.Errorf("a create with a teammate's environment = %v, want ErrUnknownEnvironment", err)
	}
	p = f.params(f.mate)
	p.Environment = db.EnvironmentChoice{Name: "mine"}
	if _, err := f.s.CreateSandbox(t.Context(), p); !errors.Is(err, db.ErrUnknownEnvironment) {
		t.Errorf("a name alone means the wallet's environment, got %v, want ErrUnknownEnvironment", err)
	}
}

// TestEnvOwnerLoginsNeedTheMark: the creator's logins never reach a sandbox that
// is not marked as holding them, whatever failed to mark it, nor one whose creator
// has left the organization.
func TestEnvOwnerLoginsNeedTheMark(t *testing.T) {
	f := envOwnerSetup(t, nil)
	f.s.SetAIProxy(aiPhGuest, aiPhKey(1))
	aiPhProxyOn(t, f.s, f.mate)
	credDeliveryKey(t, f.s, f.mate, "default", "openai-api-key", envOwnerAIKey)
	plan, sbx := aiPhStart(t, f.start, db.CreateSandboxParams{CreatedBy: f.mate, Environment: f.choice()})
	placeholder := plan.Env["OPENAI_API_KEY"]
	aiPhNoKey(t, plan.Env, envOwnerAIKey)
	if g := aiPhValid(t, f.s, sbx, placeholder, "openai-api-key"); g.ProfileOwner != f.mate {
		t.Errorf("the placeholder stands for a key of %s, want the creator's", g.ProfileOwner)
	}
	if pin, err := f.s.SandboxGitPin(t.Context(), f.org, sbx.ID); err != nil || pin.Pinned.OwnerID != f.mate {
		t.Fatalf("control: git pin of %s, %v; want the creator's", pin.Pinned.OwnerID, err)
	}

	// again is the plan of a repair of the running sandbox.
	again := func(when string, delivers bool) {
		t.Helper()
		env := aiPhEnv(t, f.s, sbx)
		if _, ok := env["OPENAI_API_KEY"]; ok != delivers {
			t.Errorf("%s: a new plan has the AI key's variable %v, want %v", when, ok, delivers)
		}
		if env["FROM"] != "mine" {
			t.Errorf("%s: a new plan lost the environment's variable", when)
		}
	}
	again("control", true)

	genExec(t, f.s, `UPDATE sandboxes SET holds_creator_logins = false WHERE id = $1`, sbx.ID)
	again("without the mark", false)
	aiPhGone(t, f.s, placeholder, "a sandbox without the mark")
	if _, err := f.s.SandboxGitPin(t.Context(), f.org, sbx.ID); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("git pin of a sandbox without the mark = %v, want ErrNotFound", err)
	}

	genExec(t, f.s, `UPDATE sandboxes SET holds_creator_logins = true WHERE id = $1`, sbx.ID)
	again("control with the mark back", true)
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	again("after the creator left", false)
}

// TestEnvOwnerKeyDeleted: removing a key revokes its placeholders in the
// organization's sandboxes too.
func TestEnvOwnerKeyDeleted(t *testing.T) {
	f := envOwnerSetup(t, nil)
	f.s.SetAIProxy(aiPhGuest, aiPhKey(1))
	aiPhProxyOn(t, f.s, f.mate)
	credDeliveryKey(t, f.s, f.mate, "default", "openai-api-key", envOwnerAIKey)
	plan, sbx := aiPhStart(t, f.start, db.CreateSandboxParams{CreatedBy: f.mate, Environment: f.choice()})
	placeholder := plan.Env["OPENAI_API_KEY"]
	aiPhValid(t, f.s, sbx, placeholder, "openai-api-key")
	if _, err := f.s.DeleteCredentialKey(t.Context(), f.mate, "default", "openai-api-key"); err != nil {
		t.Fatal(err)
	}
	aiPhGone(t, f.s, placeholder, "after its key was deleted")
	if n := count(t, f.s, `SELECT count(*) FROM ai_placeholders WHERE sandbox_id = $1 AND revoked_at IS NULL`, sbx.ID); n != 0 {
		t.Errorf("%d placeholders are not revoked", n)
	}
}

// TestEnvOwnerKeyRedelivery: a changed key goes to the organization's sandboxes
// of its owner's environment as jobs of the organization, and to none of them
// after its owner has left.
func TestEnvOwnerKeyRedelivery(t *testing.T) {
	f := envOwnerSetup(t, nil)
	inOrg := f.inMine(t).ID
	own := phase1CreateReady(t, f.s, f.mate, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "mine"}}).ID
	orgs := f.ready(t, f.mate, db.EnvironmentChoice{}).ID
	want := func(when, id string, jobs int) {
		t.Helper()
		if n := credDeliveryJobs(t, f.s, id); n != jobs {
			t.Errorf("%s: %d jobs for sandbox %s, want %d", when, n, id, jobs)
		}
	}
	credDeliveryKey(t, f.s, f.mate, "default", "openai-api-key", envOwnerAIKey)
	want("own wallet", own, 1)
	want("organization, own environment", inOrg, 1)
	want("organization, its environment", orgs, 0)
	if n := count(t, f.s, `SELECT count(*) FROM jobs WHERE sandbox_id = $1 AND kind = $2 AND owner_id = $3`,
		inOrg, db.JobEnvironment, f.org); n != 1 {
		t.Errorf("%d of the jobs are the organization's, want 1", n)
	}
	credDeliveryClear(t, f.s)
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	credDeliveryKey(t, f.s, f.mate, "default", "openai-api-key", envOwnerAIKey+"-new")
	want("own wallet after leaving", own, 1)
	want("organization after leaving", inOrg, 0)
}

// TestEnvOwnerMemoryErased: the RAM of a suspended sandbox of the organization
// goes with the git credential, and with the environment, of its creator that it
// may hold. One in the organization's environment holds neither.
func TestEnvOwnerMemoryErased(t *testing.T) {
	for _, tt := range []struct {
		name, reason string
		erase        func(t *testing.T, f envOwnerFixture) error
	}{
		{"git credential", db.MemoryRefusedGitCredentialDeleted, func(t *testing.T, f envOwnerFixture) error {
			cred, err := f.s.PutGitCredential(t.Context(), f.mate, "git.example.test", "me", "test-git-token")
			if err != nil {
				t.Fatal(err)
			}
			return f.s.DeleteGitCredential(t.Context(), f.mate, cred.ID)
		}},
		{"environment", db.MemoryRefusedEnvironmentDeleted, func(t *testing.T, f envOwnerFixture) error {
			_, err := f.s.DeleteEnvironment(t.Context(), f.mate, f.mine.EnvironmentID)
			return err
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := envOwnerSetup(t, nil)
			memEraseNode(t, f.s, "node-a", "key-1")
			mine, orgs := f.inMine(t).ID, f.ready(t, f.mate, db.EnvironmentChoice{}).ID
			_, _, held := memEraseKept(t, f.s, f.org, mine)
			_, _, other := memEraseKept(t, f.s, f.org, orgs)
			if err := tt.erase(t, f); err != nil {
				t.Fatal(err)
			}
			memEraseGone(t, f.s, f.org, mine, held, "node-a", tt.reason)
			memEraseKeeps(t, f.s, f.org, orgs, other)
		})
	}
}

// TestEnvOwnerMemoryResume: a sandbox in its creator's environment comes back from
// memory like any other.
func TestEnvOwnerMemoryResume(t *testing.T) {
	f := envOwnerSetup(t, nil)
	memEraseNode(t, f.s, "node-a", "key-1")
	sbx := f.inMine(t).ID
	_, _, held := memEraseKept(t, f.s, f.org, sbx)
	genExec(t, f.s, `UPDATE memory_snapshots SET stopped_by = $2 WHERE memory_id = $1`, held, f.mate)
	if _, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{
		Owner: f.org, SandboxID: sbx, MemorySnapshots: true, Person: f.mate,
	}); err != nil {
		t.Fatalf("resume: %v", err)
	}
	if n := memSRResumeJobsWith(t, f.s, held); n != 1 {
		t.Errorf("%d resume jobs took the snapshot, want 1", n)
	}
}

// TestEnvOwnerUpgradeStopped: an upgrade of a person's environment moves the
// stopped sandboxes they made from it in every wallet, and one in an organization
// only while they are in it.
func TestEnvOwnerUpgradeStopped(t *testing.T) {
	f := envOwnerSetup(t, nil)
	inOrg := f.inMine(t)
	own := phase1CreateReady(t, f.s, f.mate, db.CreateSandboxParams{Environment: db.EnvironmentChoice{Name: "mine"}})
	genExec(t, f.s, `UPDATE sandboxes SET state = 'archived' WHERE id = ANY ($1)`, []string{inOrg.ID, own.ID})
	upgrade := func(value string) db.EnvironmentVersion {
		t.Helper()
		v := envsSetVar(t, f.s, f.mate, f.mine.EnvironmentID, "FROM", value)
		if _, err := f.s.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
			Owner: f.mate, Environment: f.mine.EnvironmentID, StartWithin: time.Minute,
		}); err != nil {
			t.Fatalf("upgrade: %v", err)
		}
		return v
	}
	second := upgrade("second")
	startPinned(t, f.start.reload(t, own), second.ID, false)
	startPinned(t, f.start.reload(t, inOrg), second.ID, false)
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	third := upgrade("third")
	startPinned(t, f.start.reload(t, own), third.ID, false)
	startPinned(t, f.start.reload(t, inOrg), second.ID, false)
}

// TestEnvOwnerDeleteOrg: a deleted organization lets go of a person's environment
// and does not take it.
func TestEnvOwnerDeleteOrg(t *testing.T) {
	f := envOwnerSetup(t, nil)
	sbx := f.inMine(t).ID
	genExec(t, f.s, `UPDATE sandboxes SET deleted_at = now(), state = 'archived' WHERE id = $1`, sbx)
	if err := f.s.DeleteOrg(t.Context(), f.creator, f.org); err != nil {
		t.Fatalf("delete org: %v", err)
	}
	if n := count(t, f.s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND environment_version_id IS NOT NULL`, sbx); n != 0 {
		t.Error("the deleted organization's sandbox is still pinned")
	}
	if _, cfg, err := f.s.EnvironmentVersionConfig(t.Context(), f.mate, f.mine.ID); err != nil || cfg.EnvContents != "FROM=mine\n" {
		t.Errorf("the person's environment after the deletion: %v", err)
	}
}

// TestEnvOwnerReassign: a sandbox that is handed over leaves its old creator's
// environment, and keeps the organization's.
func TestEnvOwnerReassign(t *testing.T) {
	f := envOwnerSetup(t, envOwnerNothing)
	mine, orgs := f.inMine(t), f.ready(t, f.mate, db.EnvironmentChoice{})
	if err := f.s.RemoveMember(t.Context(), f.creator, f.org, f.mate); err != nil {
		t.Fatal(err)
	}
	for _, sbx := range []db.Sandbox{mine, orgs} {
		if err := f.s.ReassignSandbox(t.Context(), f.creator, f.org, sbx.ID, f.creator); err != nil {
			t.Fatalf("reassign: %v", err)
		}
	}
	startPinned(t, f.start.reload(t, mine), uuid.Nil(), false)
	startPinned(t, f.start.reload(t, orgs), *orgs.EnvironmentVersionID, false)
}

// TestEnvOwnerUsage: the person whose keys an organization's sandbox used pays,
// and the sandbox still shows its usage.
func TestEnvOwnerUsage(t *testing.T) {
	f := envOwnerSetup(t, nil)
	sbx := f.inMine(t).ID
	key := aiUseKey(aiUseDay, sbx, f.org, uuid.NewV7(), "openai-api-key", "m")
	key.WalletOwner = f.mate
	aiUseAdd(t, f.s, db.AIUsageAdd{AIUsageKey: key, AIUsageCounters: db.AIUsageCounters{Requests: 3}})
	for name, tt := range map[string]struct {
		read db.AIUsageRead
		want int
	}{
		"the sandbox":          {db.AIUsageRead{Wallet: f.org, Sandbox: sbx}, 1},
		"the person who pays":  {db.AIUsageRead{Wallet: f.mate}, 1},
		"the organization":     {db.AIUsageRead{Wallet: f.org}, 0},
		"a teammate's account": {db.AIUsageRead{Wallet: f.creator, Sandbox: sbx}, 0},
	} {
		tt.read.Since = aiUseDay
		if got := aiUseRead(t, f.s, tt.read); len(got) != tt.want {
			t.Errorf("%s reads %d entries, want %d", name, len(got), tt.want)
		}
	}
}

// TestEnvOwnerWriterRoles: every change of an organization's environments is
// refused, inside its transaction, to anyone but its owner and admins, and to a
// caller that names no person.
func TestEnvOwnerWriterRoles(t *testing.T) {
	f := accessDBSetup(t)
	admin, stranger := owner(t, f.s), owner(t, f.s)
	orgsDBMember(t, f.s, db.Org{ID: f.org}, admin, db.OrgAdmin)
	spare, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "spare", nil)
	if err != nil {
		t.Fatal(err)
	}
	change := func(c *environments.Config) error { c.EnvContents += "A=1\n"; return nil }
	writes := []struct {
		name string
		do   func(actor uuid.UUID) error
	}{
		{"create", func(actor uuid.UUID) error {
			_, err := f.s.CreateEnvironmentAs(t.Context(), actor, f.org, "new", nil)
			return err
		}},
		{"create restricted", func(actor uuid.UUID) error {
			_, err := f.s.CreateEnvironmentAs(t.Context(), actor, f.org, "closed", &db.ResourceAccessUpdate{Restricted: true})
			return err
		}},
		{"edit", func(actor uuid.UUID) error {
			_, err := f.s.EditEnvironmentAs(t.Context(), actor, f.org, spare.ID, db.EnvironmentEdit{Access: &db.ResourceAccessUpdate{Restricted: true}})
			return err
		}},
		{"change", func(actor uuid.UUID) error {
			_, err := f.s.ChangeEnvironmentAs(t.Context(), actor, f.org, spare.ID, change)
			return err
		}},
		{"delete", func(actor uuid.UUID) error {
			_, err := f.s.DeleteEnvironmentAs(t.Context(), actor, f.org, spare.ID)
			return err
		}},
	}
	for _, tt := range []struct {
		name  string
		actor uuid.UUID
		want  error
	}{
		{"a member", f.mate, db.ErrOrgRole},
		{"a stranger", stranger, db.ErrNotOrgMember},
		{"nobody", f.org, db.ErrNotOrgMember},
		{"an admin", admin, nil},
	} {
		for _, write := range writes {
			t.Run(tt.name+"/"+write.name, func(t *testing.T) {
				if err := write.do(tt.actor); !errors.Is(err, tt.want) {
					t.Errorf("= %v, want %v", err, tt.want)
				}
			})
		}
	}
	if _, err := f.s.EditDefaultEnvironment(t.Context(), f.org, db.EnvironmentEdit{Config: change}); !errors.Is(err, db.ErrNotOrgMember) {
		t.Errorf("a change of an organization's default without a person = %v, want ErrNotOrgMember", err)
	}
	if _, err := f.s.ChangeEnvironmentAs(t.Context(), f.creator, f.mate, envsBase(t, f.s, f.mate).ID, change); !errors.Is(err, db.ErrNotFound) {
		t.Errorf("a change of another person's environment = %v, want ErrNotFound", err)
	}
}

// TestEnvOwnerStartAndWrite: a start and an environment write of the same admin
// wait for each other's lock of the membership, in either order, and both finish.
func TestEnvOwnerStartAndWrite(t *testing.T) {
	for _, tt := range []struct{ name, pause string }{
		{"the start first", "BEFORE INSERT ON sandboxes"},
		{"the write first", "BEFORE INSERT ON environment_versions"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := accessDBSetup(t)
			base := envsBase(t, f.s, f.org)
			start := func() error {
				_, err := f.s.CreateSandbox(t.Context(), f.params(f.creator))
				return err
			}
			write := func() error {
				_, err := f.s.ChangeEnvironmentAs(t.Context(), f.creator, f.org, base.ID, func(c *environments.Config) error {
					c.EnvContents = "A=1\n"
					return nil
				})
				return err
			}
			first, second := start, write
			if tt.pause == "BEFORE INSERT ON environment_versions" {
				first, second = write, start
			}
			release := membersDBPause(t, f.s, tt.pause)
			done := []chan error{make(chan error, 1), make(chan error, 1)}
			go func() { done[0] <- first() }()
			membersDBWaitBlocked(t, f.s, 1, done[0])
			go func() { done[1] <- second() }()
			membersDBWaitBlocked(t, f.s, 2, done[1])
			if len(done[0]) > 0 || len(done[1]) > 0 {
				t.Error("control: one of the two did not wait")
			}
			release()
			for i, c := range done {
				if err := <-c; err != nil {
					t.Errorf("transaction %d: %v", i+1, err)
				}
			}
			if n := f.active(t, f.creator); n != 1 {
				t.Errorf("%d sandboxes started, want 1", n)
			}
			if got, err := f.s.Environment(t.Context(), f.org, base.ID); err != nil || got.LatestVersionNumber != base.LatestVersionNumber+1 {
				t.Errorf("the environment is at version %d, %v; want one more than %d", got.LatestVersionNumber, err, base.LatestVersionNumber)
			}
		})
	}
}
