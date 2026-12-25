package db_test

// Organization sandboxes in the store: the scope every list applies, who holds a
// saved snapshot's name, the cap of a member, who made a fork, and when a
// sandbox holds its creator's logins. They need BBRAFT_TEST_DATABASE_URL and
// skip without it. Every helper carries the accessDB prefix.

import (
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// accessDBOrg is an org without a quota and two people in it, on a store with
// room on node-a and node-b.
type accessDBOrg struct {
	s             *db.Store
	org           uuid.UUID
	creator, mate uuid.UUID
}

func accessDBSetup(t *testing.T) accessDBOrg {
	t.Helper()
	s := quotaOpen(t)
	node(t, s, "node-b", db.Resources{VCPUs: 64, MemoryMiB: 65536, DiskGiB: 1000})
	f := accessDBOrg{s: s, creator: owner(t, s), mate: owner(t, s)}
	org := orgsDBOrg(t, s, f.creator, "access-org")
	orgsDBMember(t, s, org, f.mate, db.OrgMember)
	f.org = org.ID
	return f
}

// cap sets how many active sandboxes person may have in the org.
func (f accessDBOrg) cap(t *testing.T, person uuid.UUID, limit int) {
	t.Helper()
	genExec(t, f.s, `UPDATE org_members SET max_active_sandboxes = $3 WHERE org_id = $1 AND account_id = $2`, f.org, person, limit)
}

// params is one create of person in the org's wallet.
func (f accessDBOrg) params(person uuid.UUID) db.CreateSandboxParams {
	p := quotaParams(f.org)
	p.CreatedBy = person
	return p
}

// ready makes a ready sandbox of person in the org's wallet.
func (f accessDBOrg) ready(t *testing.T, person uuid.UUID, choice db.EnvironmentChoice) db.Sandbox {
	t.Helper()
	return phase1CreateReady(t, f.s, f.org, db.CreateSandboxParams{CreatedBy: person, Environment: choice})
}

// setVar sets one variable of an environment of the org, as its owner.
func (f accessDBOrg) setVar(t *testing.T, env uuid.UUID, key, value string) db.EnvironmentVersion {
	t.Helper()
	v, err := f.s.ChangeEnvironmentAs(t.Context(), f.creator, f.org, env, func(c *environments.Config) error {
		c.EnvContents = key + "=" + value + "\n"
		return nil
	})
	if err != nil {
		t.Fatalf("set a variable of the organization's environment: %v", err)
	}
	return v
}

// active is how many active sandboxes person has in the org.
func (f accessDBOrg) active(t *testing.T, person uuid.UUID) int64 {
	t.Helper()
	return count(t, f.s, `SELECT count(*) FROM sandboxes WHERE owner_id = $1 AND created_by = $2
		AND deleted_at IS NULL AND state NOT IN ('archived', 'error', 'cancelled')`, f.org, person)
}

// TestSandboxScopeOnEveryList: one scope selects the same sandboxes in every
// list that shows sandboxes or what was made from them.
func TestSandboxScopeOnEveryList(t *testing.T) {
	f := accessDBSetup(t)
	base := envsBase(t, f.s, f.org)
	dev, err := f.s.CreateEnvironmentAs(t.Context(), f.creator, f.org, "dev", nil)
	if err != nil {
		t.Fatal(err)
	}
	inBase := f.ready(t, f.creator, db.EnvironmentChoice{Name: base.Name}).ID
	inDev := f.ready(t, f.creator, db.EnvironmentChoice{Name: "dev"}).ID
	without := f.ready(t, f.creator, db.EnvironmentChoice{NoEnv: true}).ID
	mates := f.ready(t, f.mate, db.EnvironmentChoice{Name: "dev"}).ID
	all := []string{inBase, inDev, without, mates}
	now := time.Now().UTC()
	profile := uuid.NewV7()
	for i, id := range all {
		person := f.creator
		if id == mates {
			person = f.mate
		}
		genComplete(t, f.s, f.org, id, now)
		if _, err := f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{
			Owner: f.org, CreatedBy: person, SandboxID: id, Name: "saved-" + string(rune('a'+i)),
		}); err != nil {
			t.Fatalf("save %s: %v", id, err)
		}
		genExec(t, f.s, `INSERT INTO prompt_runs (id, owner_id, sandbox_id, conversation_id, status, prompt, provider)
			VALUES ($1, $2, $3, $4, 'running', 'p', 'claude')`, uuid.NewV7().String(), f.org, id, uuid.NewV7().String())
		aiUseAdd(t, f.s, db.AIUsageAdd{
			AIUsageKey: aiUseKey(db.UTCDay(now), id, f.org, profile, "openai-api-key", "m"), AIUsageCounters: db.AIUsageCounters{Requests: 1},
		})
	}

	lists := map[string]func(db.SandboxScope) ([]string, error){
		"sandboxes": func(scope db.SandboxScope) (out []string, err error) {
			rows, _, err := f.s.ListSandboxes(t.Context(), db.SandboxListQuery{Owner: f.org, Scope: scope})
			for _, r := range rows {
				out = append(out, r.ID)
			}
			return out, err
		},
		"generations": func(scope db.SandboxScope) (out []string, err error) {
			rows, _, err := f.s.ListGenerations(t.Context(), db.GenerationListQuery{Owner: f.org, Scope: scope})
			for _, r := range rows {
				out = append(out, r.SandboxID)
			}
			return out, err
		},
		"saved snapshots": func(scope db.SandboxScope) (out []string, err error) {
			rows, err := f.s.AllSavedSnapshots(t.Context(), db.SnapshotListQuery{Owner: f.org, Scope: scope})
			for _, r := range rows {
				out = append(out, r.SandboxID)
			}
			return out, err
		},
		"agent activity": func(scope db.SandboxScope) (out []string, err error) {
			activity, err := f.s.AgentActivityOf(t.Context(), f.org, scope, time.Now())
			for _, w := range activity.Working {
				out = append(out, w.SandboxID)
			}
			// The counts cover the same sandboxes as the running prompts.
			counted := 0
			for _, h := range activity.Harnesses {
				counted += h.Sandboxes
			}
			if counted != len(out) {
				t.Errorf("agent activity counts %d sandboxes and lists %d", counted, len(out))
			}
			return out, err
		},
		"ai usage": func(scope db.SandboxScope) (out []string, err error) {
			rows, err := f.s.ReadAIUsage(t.Context(), db.AIUsageRead{Since: now.AddDate(0, 0, -1), Wallet: f.org, Scope: scope})
			for _, r := range rows {
				out = append(out, r.SandboxID)
			}
			return out, err
		},
	}
	tests := []struct {
		name  string
		scope db.SandboxScope
		want  []string
	}{
		{"everything", db.SandboxScope{}, all},
		{"creator", db.SandboxScope{CreatedBy: f.creator}, []string{inBase, inDev, without}},
		{"sandbox list", db.SandboxScope{SandboxIDs: []string{inBase, mates}}, []string{inBase, mates}},
		{"empty sandbox list", db.SandboxScope{SandboxIDs: []string{}}, nil},
		{"environment", db.SandboxScope{EnvironmentIDs: []uuid.UUID{dev.ID}}, []string{inDev, mates}},
		{"empty environment list", db.SandboxScope{EnvironmentIDs: []uuid.UUID{}}, nil},
		{"environment of the creator", db.SandboxScope{CreatedBy: f.creator, EnvironmentIDs: []uuid.UUID{dev.ID}}, []string{inDev}},
	}
	for _, tt := range tests {
		for list, read := range lists {
			t.Run(tt.name+"/"+list, func(t *testing.T) {
				got, err := read(tt.scope)
				if err != nil {
					t.Fatal(err)
				}
				slices.Sort(got)
				want := slices.Sorted(slices.Values(tt.want))
				if !slices.Equal(got, want) {
					t.Fatalf("sandboxes %q, want %q", got, want)
				}
			})
		}
	}
}

// TestSavedSnapshotNameOfATeammate: in an org's wallet a name belongs to the
// member who saved it. Another member's save and delete never touch it.
func TestSavedSnapshotNameOfATeammate(t *testing.T) {
	f := accessDBSetup(t)
	mine := f.ready(t, f.creator, db.EnvironmentChoice{})
	theirs := f.ready(t, f.mate, db.EnvironmentChoice{})
	save := func(person uuid.UUID, sandbox string) (db.SavedSnapshot, error) {
		return f.s.AcceptSnapshotSave(t.Context(), db.AcceptSnapshotSaveParams{Owner: f.org, CreatedBy: person, SandboxID: sandbox, Name: "web"})
	}
	first, err := save(f.creator, mine.ID)
	if err != nil || first.CreatedBy != f.creator {
		t.Fatalf("first save: %+v %v", first, err)
	}
	// Refused as taken also while the save runs: "in progress" would invite a retry.
	if _, err := save(f.mate, theirs.ID); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("a teammate's save during the first one: %v, want ErrNameTaken", err)
	}
	snapshotCompleteSave(t, f.s, first, 4096)
	if _, err := save(f.mate, theirs.ID); !errors.Is(err, db.ErrNameTaken) {
		t.Fatalf("a teammate's save: %v, want ErrNameTaken", err)
	}
	if _, err := f.s.AcceptSnapshotDelete(t.Context(), db.AcceptSnapshotDeleteParams{Owner: f.org, Name: "web", CreatedBy: f.mate}); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("a teammate's delete: %v, want ErrNotFound", err)
	}
	if got, err := f.s.SavedSnapshotByName(t.Context(), f.org, "web"); err != nil || got.ID != first.ID {
		t.Fatalf("the snapshot after a teammate tried: %+v %v", got, err)
	}
	// Its own member replaces and deletes it.
	second, err := save(f.creator, mine.ID)
	if err != nil {
		t.Fatalf("the member's second save: %v", err)
	}
	snapshotCompleteSave(t, f.s, second, 4096)
	if _, err := f.s.AcceptSnapshotDelete(t.Context(), db.AcceptSnapshotDeleteParams{Owner: f.org, Name: "web", CreatedBy: f.creator}); err != nil {
		t.Fatalf("the member's delete: %v", err)
	}
	// A free name is anyone's.
	if _, err := save(f.mate, theirs.ID); err != nil {
		t.Fatalf("a teammate's save after the delete: %v", err)
	}
}

// TestMemberCapCreates: a create over the member's cap is refused whole and
// leaves nothing. Other members and other wallets do not count.
func TestMemberCapCreates(t *testing.T) {
	f := accessDBSetup(t)
	f.cap(t, f.creator, 2)
	if _, err := f.s.CreateSandbox(t.Context(), f.params(f.creator)); err != nil {
		t.Fatalf("the first create: %v", err)
	}
	reserved := nodeReserved(t, f.s, "node-a")

	_, err := f.s.CreateSandboxes(t.Context(), []db.CreateSandboxParams{f.params(f.creator), f.params(f.creator)})
	if refusal := quotaRefused(t, err, quota.KindMember); refusal.Limit != 2 {
		t.Fatalf("refusal limit = %d, want 2", refusal.Limit)
	}
	if n := f.active(t, f.creator); n != 1 {
		t.Fatalf("%d active after a refused batch, want 1", n)
	}
	if got := nodeReserved(t, f.s, "node-a"); got != reserved {
		t.Fatalf("a refused batch kept a reservation: %+v, want %+v", got, reserved)
	}
	if _, err := f.s.CreateSandbox(t.Context(), f.params(f.creator)); err != nil {
		t.Fatalf("the create that reaches the cap: %v", err)
	}
	_, err = f.s.CreateSandbox(t.Context(), f.params(f.creator))
	quotaRefused(t, err, quota.KindMember)

	// A member without a cap, and the capped person's own wallet.
	if _, err := f.s.CreateSandbox(t.Context(), f.params(f.mate)); err != nil {
		t.Fatalf("a member without a cap: %v", err)
	}
	if _, err := f.s.CreateSandbox(t.Context(), quotaParams(f.creator)); err != nil {
		t.Fatalf("the personal wallet of a capped member: %v", err)
	}
	f.cap(t, f.mate, 0)
	_, err = f.s.CreateSandbox(t.Context(), f.params(f.mate))
	quotaRefused(t, err, quota.KindMember)
}

// TestMemberCapFork: a fork counts against the person who forks, not against
// the member who made its source, and is theirs.
func TestMemberCapFork(t *testing.T) {
	f := accessDBSetup(t)
	source := f.ready(t, f.creator, db.EnvironmentChoice{})
	genComplete(t, f.s, f.org, source.ID, time.Now().UTC())
	f.cap(t, f.creator, 1)

	p := forkAdmitParams(f.org, source.ID)
	p.CreatedBy = f.creator
	_, err := f.s.AdmitFork(t.Context(), p)
	quotaRefused(t, err, quota.KindMember)

	p.ID, p.CreatedBy = ids.Sandbox(), f.mate
	out, err := f.s.AdmitFork(t.Context(), p)
	if err != nil {
		t.Fatalf("a fork by a member without a cap: %v", err)
	}
	if out.Sandbox.OwnerID != f.org || out.Sandbox.CreatedBy != f.mate {
		t.Fatalf("fork of wallet %s by %s, want wallet %s by %s", out.Sandbox.OwnerID, out.Sandbox.CreatedBy, f.org, f.mate)
	}
}

// TestForkKeepsVisibilityAndLogins: a copy of a private sandbox is private, and
// a copy of a disk that holds its creator's logins holds them.
func TestForkKeepsVisibilityAndLogins(t *testing.T) {
	f := accessDBSetup(t)
	for _, tt := range []struct {
		name       string
		visibility db.SandboxVisibility
		logins     bool
	}{
		{"private", db.VisibilityPrivate, false},
		{"shared", db.VisibilityShared, false},
		{"shared holding logins", db.VisibilityShared, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			source := f.ready(t, f.creator, db.EnvironmentChoice{})
			genComplete(t, f.s, f.org, source.ID, time.Now().UTC())
			genExec(t, f.s, `UPDATE sandboxes SET visibility = $2, holds_creator_logins = $3 WHERE id = $1`,
				source.ID, string(tt.visibility), tt.logins)
			p := forkAdmitParams(f.org, source.ID)
			p.CreatedBy, p.IdempotencyKey, p.RequestSHA256 = f.creator, "", nil
			out, err := f.s.AdmitFork(t.Context(), p)
			if err != nil {
				t.Fatal(err)
			}
			if out.Sandbox.Visibility != tt.visibility || out.Sandbox.HoldsCreatorLogins != tt.logins {
				t.Fatalf("fork visibility %q, logins %v; want %q, %v",
					out.Sandbox.Visibility, out.Sandbox.HoldsCreatorLogins, tt.visibility, tt.logins)
			}
		})
	}
}

// TestMemberCapResume: both resumes count against the member who made the
// sandbox, whoever asks: a member's stopped sandbox does not start past the cap.
func TestMemberCapResume(t *testing.T) {
	f := accessDBSetup(t)
	stopped := f.ready(t, f.creator, db.EnvironmentChoice{})
	gen := genComplete(t, f.s, f.org, stopped.ID, time.Now().UTC())
	phase1Stopped(t, f.s, f.org, stopped)
	running := f.ready(t, f.creator, db.EnvironmentChoice{})
	f.cap(t, f.creator, 1)
	elsewhere := rsmArchived{s: f.s, own: f.org, sbx: stopped, gen: gen}.params("node-b")

	_, err := f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: f.org, SandboxID: stopped.ID})
	quotaRefused(t, err, quota.KindMember)
	_, err = f.s.AcceptSandboxResumeElsewhere(t.Context(), elsewhere)
	quotaRefused(t, err, quota.KindMember)
	if got, err := f.s.Sandbox(t.Context(), f.org, stopped.ID); err != nil || got.State != db.StateArchived {
		t.Fatalf("after two refused resumes: state %s %v, want archived", got.State, err)
	}

	phase1Stopped(t, f.s, f.org, running)
	if _, err := f.s.AcceptSandboxResumeElsewhere(t.Context(), elsewhere); err != nil {
		t.Fatalf("resume under the cap: %v", err)
	}
	_, err = f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: f.org, SandboxID: running.ID})
	quotaRefused(t, err, quota.KindMember)
}

// TestMemberCapLockIsPerMember: while one start holds a member's cap, a second
// start of the same member waits for it, and one of a teammate does not. It takes
// the lock alone, so no other lock of a start can stand in for it.
func TestMemberCapLockIsPerMember(t *testing.T) {
	f := accessDBSetup(t)
	const wait = 500 * time.Millisecond
	taken := func() error { return nil }
	err := f.s.WithMemberCapLockForTest(t.Context(), f.org, f.creator, wait, func() error {
		if err := f.s.WithMemberCapLockForTest(t.Context(), f.org, f.mate, wait, taken); err != nil {
			t.Errorf("the cap of a teammate while a member's is held: %v, want no wait", err)
		}
		if err := f.s.WithMemberCapLockForTest(t.Context(), f.org, f.creator, wait, taken); !db.IsLockTimeout(err) {
			t.Errorf("a second lock of the same member's cap: %v, want a lock timeout", err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.s.WithMemberCapLockForTest(t.Context(), f.org, f.creator, wait, taken); err != nil {
		t.Errorf("the cap after the first start ended: %v", err)
	}
}

// TestMemberCapParallelStartsNeverExceedIt races creates and resumes of one
// member in a wallet without a quota, which takes no wallet lock: the cap holds.
// All of them reserve on one node, whose row serializes them too, so this does
// not prove the member's own lock (TestMemberCapLockIsPerMember does).
func TestMemberCapParallelStartsNeverExceedIt(t *testing.T) {
	f := accessDBSetup(t)
	const limit = 3
	var stopped []string
	for range 5 {
		sbx := f.ready(t, f.creator, db.EnvironmentChoice{})
		phase1Stopped(t, f.s, f.org, sbx)
		stopped = append(stopped, sbx.ID)
	}
	f.cap(t, f.creator, limit)

	var wg sync.WaitGroup
	results := make([]error, 20)
	for i := range results {
		wg.Go(func() {
			if i < len(stopped) {
				_, results[i] = f.s.AcceptSandboxResume(t.Context(), db.ResumeParams{Owner: f.org, SandboxID: stopped[i]})
				return
			}
			_, results[i] = f.s.CreateSandbox(t.Context(), f.params(f.creator))
		})
	}
	wg.Wait()

	accepted := 0
	for _, err := range results {
		if err == nil {
			accepted++
			continue
		}
		quotaRefused(t, err, quota.KindMember)
	}
	if accepted != limit {
		t.Errorf("accepted %d starts, want %d", accepted, limit)
	}
	if n := f.active(t, f.creator); n != limit {
		t.Errorf("%d active sandboxes, want %d", n, limit)
	}
}

// TestHoldsCreatorLoginsPerKind: a sandbox holds its creator's logins when their
// environment is set to pass any of them, by its admission and after its first
// start, whether or not the creator has one now. An environment that passes
// nothing leaves none, and one that is safe for third parties only passes
// placeholders and repositories.
func TestHoldsCreatorLoginsPerKind(t *testing.T) {
	tests := []struct {
		name   string
		setup  func(t *testing.T, s *db.Store, own uuid.UUID)
		config func(t *testing.T, s *db.Store, own uuid.UUID, c *environments.Config)
		env    map[string]string
		want   bool
	}{
		{name: "nothing"},
		{
			name: "variables", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.PassSecrets, c.EnvContents = true, "FROM=me\n"
			},
		},
		{
			name: "secret files", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.PassSecrets, c.SecretFiles = true, []environments.SecretFile{{Path: ".me/key", Contents: "contents"}}
			},
		},
		{
			name: "variables not passed",
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.EnvContents = "FROM=me\n"
			},
		},
		{
			name: "git credential", want: true,
			setup: func(t *testing.T, s *db.Store, own uuid.UUID) {
				if _, err := s.PutGitCredential(t.Context(), own, "git.example.test", "me", "test-git-token"); err != nil {
					t.Fatal(err)
				}
			},
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) { c.PassGithub = true },
		},
		{
			name: "git without a credential", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) { c.PassGithub = true },
		},
		{
			name: "repositories without any flag", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.Repositories = []environments.Repository{{BaseBranch: "main"}}
			},
		},
		{
			name: "repositories", want: true,
			config: func(t *testing.T, s *db.Store, own uuid.UUID, c *environments.Config) {
				c.PassGithub = true
				c.Repositories = []environments.Repository{{BaseBranch: "main"}}
			},
		},
		{
			name: "AI credentials", want: true,
			setup: func(t *testing.T, s *db.Store, own uuid.UUID) {
				credDeliveryKey(t, s, own, "default", "openai-api-key", "sk-access-test-0001")
			},
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) { c.PassAgentsCredentials = true },
		},
		{
			name: "AI credentials without a key", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.PassAgentsCredentials = true
			},
		},
		{
			name: "AI placeholders for third parties", want: true,
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.SafeForThirdParties, c.ProxyAICredentials = true, true
			},
		},
		{
			name:   "secrets passed and none there",
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) { c.PassSecrets = true },
		},
		{
			name: "safe for third parties",
			config: func(_ *testing.T, _ *db.Store, _ uuid.UUID, c *environments.Config) {
				c.PassSecrets, c.EnvContents, c.SafeForThirdParties = true, "FROM=me\n", true
			},
		},
		{name: "variables of the sandbox itself", env: map[string]string{"TOKEN": "test"}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, own := genStore(t)
			if tt.setup != nil {
				tt.setup(t, s, own)
			}
			// The repository is written before the environment's transaction.
			repo := envsRepo(t, s, own, "acme/api")
			if _, err := s.ChangeEnvironment(t.Context(), own, envsBase(t, s, own).ID, func(c *environments.Config) error {
				*c = environments.Config{}
				if tt.config != nil {
					tt.config(t, s, own, c)
				}
				for i := range c.Repositories {
					c.Repositories[i].RepositoryID = repo.ID
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			f := startFixture{s: s, own: own}
			sbx, claim := f.provisioning(t, db.CreateSandboxParams{Env: tt.env})
			if sbx.HoldsCreatorLogins != tt.want {
				t.Errorf("at admission: holds logins %v, want %v", sbx.HoldsCreatorLogins, tt.want)
			}
			if _, err := s.BeginEnvironment(t.Context(), claim, own, sbx.ID, sbx.LifecycleGeneration); err != nil {
				t.Fatal(err)
			}
			if got := f.reload(t, sbx); got.HoldsCreatorLogins != tt.want {
				t.Errorf("after the delivery began: holds logins %v, want %v", got.HoldsCreatorLogins, tt.want)
			}
		})
	}
}

// TestSandboxFieldReads: the names an answer shows beside a sandbox. Unknown
// ids and revoked keys have no entry, and another account reads no variable
// names.
func TestSandboxFieldReads(t *testing.T) {
	f := accessDBSetup(t)
	unknown := uuid.NewV7()

	accounts, err := f.s.AccountLabels(t.Context(), []uuid.UUID{f.org, f.creator, unknown})
	if err != nil {
		t.Fatal(err)
	}
	if len(accounts) != 2 || accounts[f.org] != (db.AccountLabel{Name: "access-org", Org: true}) ||
		accounts[f.creator].Org || accounts[f.creator].Name == "" {
		t.Errorf("account labels = %+v", accounts)
	}

	key := func(name string) db.APIKey {
		t.Helper()
		k, _, err := f.s.CreateAPIKey(t.Context(), f.creator, db.NewAPIKey{Name: name, Prefix: "test_", OrgID: &f.org})
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	live, revoked := key("live"), key("revoked")
	if _, err := f.s.RevokeAPIKey(t.Context(), f.creator, revoked.PublicID); err != nil {
		t.Fatal(err)
	}
	keys, err := f.s.APIKeyLabels(t.Context(), []uuid.UUID{live.ID, revoked.ID, unknown})
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 1 || keys[live.ID] != (db.APIKeyLabel{PublicID: live.PublicID, Name: "live"}) {
		t.Errorf("key labels = %+v", keys)
	}

	p := f.params(f.creator)
	p.Env = map[string]string{"B_NAME": "test-value-b", "A_NAME": "test-value-a"}
	with := create(t, f.s, p).Sandbox
	without := create(t, f.s, f.params(f.creator)).Sandbox
	asked := []string{with.ID, without.ID, "bx_22222222"}
	names, err := f.s.SandboxVariableNames(t.Context(), f.org, asked)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 2 || !slices.Equal(names[with.ID], []string{"A_NAME", "B_NAME"}) || len(names[without.ID]) != 0 {
		t.Errorf("variable names = %q", names)
	}
	if names, err := f.s.SandboxVariableNames(t.Context(), f.creator, asked); err != nil || len(names) != 0 {
		t.Errorf("another wallet reads %q, %v", names, err)
	}
}

// TestHoldsCreatorLoginsAddedBeforeStart: a credential added between the
// admission and the start is delivered by the start, so the sandbox is marked from
// its admission on, before there is any credential.
func TestHoldsCreatorLoginsAddedBeforeStart(t *testing.T) {
	s, own := genStore(t)
	if _, err := s.ChangeEnvironment(t.Context(), own, envsBase(t, s, own).ID, func(c *environments.Config) error {
		*c = environments.Config{PassGithub: true}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	f := startFixture{s: s, own: own}
	sbx, claim := f.provisioning(t, db.CreateSandboxParams{})
	if !sbx.HoldsCreatorLogins {
		t.Fatal("the environment passes git credentials and the sandbox is not marked at its admission")
	}
	if _, err := s.PutGitCredential(t.Context(), own, "git.example.test", "me", "test-git-token"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.BeginEnvironment(t.Context(), claim, own, sbx.ID, sbx.LifecycleGeneration); err != nil {
		t.Fatal(err)
	}
	if !f.reload(t, sbx).HoldsCreatorLogins {
		t.Fatal("the start delivers a git credential and the sandbox does not say so")
	}
}
