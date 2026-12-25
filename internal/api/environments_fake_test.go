package api_test

// An in-memory api.EnvironmentStore with the rules of the database's: one
// default, names unique among the environments not deleted, versions that are
// written only when something differs (or always, for a single-item change),
// and an edit that is all or nothing.

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

type envFakeVersion struct {
	v   db.EnvironmentVersion
	cfg environments.Config
}

type envFakeEnv struct {
	e        db.Environment
	versions []envFakeVersion
}

type envFakeStore struct {
	mu    sync.Mutex
	envs  []*envFakeEnv
	repos map[uuid.UUID]db.Repository
	creds map[uuid.UUID]bool
	// orgs are the owners that are organizations: only their environments take
	// an access list. The fake does not check that a listed id is a member.
	orgs map[uuid.UUID]bool

	// err, when set, fails every call; it echoes the input like a driver may.
	err error
	// openCalls counts EnvironmentVersionConfig calls; failOpen, when set, fails
	// the call whose number (from 1) it returns true for.
	openCalls int
	failOpen  func(call int) bool
	// config, when set, builds the configuration EnvironmentVersionConfig
	// returns instead of the stored one (the memory test keeps nothing).
	config func(db.EnvironmentVersion) environments.Config
	// afterEdit runs inside EditEnvironment after the write, before it returns.
	afterEdit func(db.EnvironmentEditResult)
	// beforeEdit, when set, runs once at the start of the next edit (of an
	// environment or of the default), before it takes the mutex.
	beforeEdit func()
	// repositoryLookups counts RepositoriesByID calls.
	repositoryLookups atomic.Int32
}

var _ api.EnvironmentStore = (*envFakeStore)(nil)

func (s *envFakeStore) find(owner, id uuid.UUID, deleted bool) (*envFakeEnv, error) {
	for _, e := range s.envs {
		if e.e.ID == id && e.e.OwnerID == owner && (deleted || e.e.DeletedAt == nil) {
			return e, nil
		}
	}
	return nil, db.ErrNotFound
}

func (s *envFakeStore) active(owner uuid.UUID) []*envFakeEnv {
	var out []*envFakeEnv
	for _, e := range s.envs {
		if e.e.OwnerID == owner && e.e.DeletedAt == nil {
			out = append(out, e)
		}
	}
	return out
}

func (s *envFakeStore) lastVersion(e *envFakeEnv) envFakeVersion {
	return e.versions[len(e.versions)-1]
}

func (s *envFakeStore) touch(e *envFakeEnv) {
	last := s.lastVersion(e)
	e.e.LatestVersionID, e.e.LatestVersionNumber = last.v.ID, last.v.Number
}

func (s *envFakeStore) addVersion(e *envFakeEnv, cfg environments.Config) db.EnvironmentVersion {
	v := db.EnvironmentVersion{
		ID: uuid.NewV7(), EnvironmentID: e.e.ID, OwnerID: e.e.OwnerID, Number: len(e.versions) + 1,
		SafeForThirdParties: cfg.SafeForThirdParties, PassGithub: cfg.PassGithub, PassSecrets: cfg.PassSecrets,
		PassSandboxCredentials: cfg.PassSandboxCredentials, PassAgentsCredentials: cfg.PassAgentsCredentials,
		EnvBytes: len(cfg.EnvContents), SecretFileCount: len(cfg.SecretFiles), RepositoryCount: len(cfg.Repositories),
		CreatedAt: coreCompatTime.Add(time.Duration(len(e.versions)) * time.Second),
	}
	e.versions = append(e.versions, envFakeVersion{v: v, cfg: cfg.Clone()})
	s.touch(e)
	return v
}

func (s *envFakeStore) create(owner uuid.UUID, name string, isDefault bool) *envFakeEnv {
	e := &envFakeEnv{e: db.Environment{ID: uuid.NewV7(), OwnerID: owner, Name: name, IsDefault: isDefault, CreatedAt: coreCompatTime, UpdatedAt: coreCompatTime}}
	s.addVersion(e, environments.NewConfig())
	s.envs = append(s.envs, e)
	return e
}

func (s *envFakeStore) ensureBase(owner uuid.UUID) {
	if len(s.active(owner)) == 0 {
		s.create(owner, db.BaseEnvironmentName, true)
	}
}

func (s *envFakeStore) fail(input string) error {
	if s.err == nil {
		return nil
	}
	// An error that echoes what it was given: it must not reach a log.
	return fmt.Errorf("driver: %q: %w", input, s.err)
}

func (s *envFakeStore) ListEnvironments(_ context.Context, owner uuid.UUID) ([]db.Environment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("list"); err != nil {
		return nil, err
	}
	s.ensureBase(owner)
	var out []db.Environment
	for _, e := range s.active(owner) {
		out = append(out, e.e)
	}
	return out, nil
}

func (s *envFakeStore) DefaultEnvironment(_ context.Context, owner uuid.UUID) (db.Environment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("default"); err != nil {
		return db.Environment{}, err
	}
	s.ensureBase(owner)
	for _, e := range s.active(owner) {
		if e.e.IsDefault {
			return e.e, nil
		}
	}
	return db.Environment{}, fmt.Errorf("no default")
}

func (s *envFakeStore) CreateEnvironment(_ context.Context, owner uuid.UUID, name string) (db.Environment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail(name); err != nil {
		return db.Environment{}, err
	}
	if err := environments.ValidateName(name); err != nil {
		return db.Environment{}, err
	}
	s.ensureBase(owner)
	if slices.ContainsFunc(s.active(owner), func(e *envFakeEnv) bool { return e.e.Name == name }) {
		return db.Environment{}, db.ErrNameTaken
	}
	return s.create(owner, name, false).e, nil
}

// CreateEnvironmentAs and the other writes on behalf of a person: the role check
// is the database's and is tested there.
func (s *envFakeStore) CreateEnvironmentAs(ctx context.Context, _, owner uuid.UUID, name string, update *db.ResourceAccessUpdate) (db.Environment, error) {
	if update == nil {
		return s.CreateEnvironment(ctx, owner, name)
	}
	access, err := s.nextAccess(owner, db.ResourceAccess{}, *update)
	if err != nil {
		return db.Environment{}, err
	}
	env, err := s.CreateEnvironment(ctx, owner, name)
	if err != nil {
		return db.Environment{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	created, err := s.find(owner, env.ID, false)
	if err != nil {
		return db.Environment{}, err
	}
	created.e.Access = access
	return created.e, nil
}

// nextAccess is what update leaves of current, or the database's refusal.
func (s *envFakeStore) nextAccess(owner uuid.UUID, current db.ResourceAccess, update db.ResourceAccessUpdate) (db.ResourceAccess, error) {
	switch {
	case !s.orgs[owner]:
		return current, &db.AccessError{Reason: "only an organization's resources have an access list"}
	case !update.Restricted && update.Members != nil && len(*update.Members) > 0:
		return current, &db.AccessError{Reason: "members needs restricted to be true"}
	case !update.Restricted:
		return db.ResourceAccess{}, nil
	case update.Members != nil:
		return db.ResourceAccess{Restricted: true, Members: slices.Clone(*update.Members)}, nil
	}
	return db.ResourceAccess{Restricted: true, Members: current.Members}, nil
}

func (s *envFakeStore) DeleteEnvironment(_ context.Context, owner, id uuid.UUID) (db.Environment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("delete"); err != nil {
		return db.Environment{}, err
	}
	e, err := s.find(owner, id, false)
	if err != nil {
		return db.Environment{}, err
	}
	if len(s.active(owner)) <= 1 {
		return db.Environment{}, db.ErrLastEnvironment
	}
	if e.e.IsDefault {
		return db.Environment{}, db.ErrEnvironmentIsDefault
	}
	e.e.DeletedAt = new(coreCompatTime)
	return e.e, nil
}

func (s *envFakeStore) DeleteEnvironmentAs(ctx context.Context, _, owner, id uuid.UUID) (db.Environment, error) {
	return s.DeleteEnvironment(ctx, owner, id)
}

func (s *envFakeStore) EditEnvironmentAs(ctx context.Context, _, owner, id uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error) {
	return s.EditEnvironment(ctx, owner, id, edit)
}

func (s *envFakeStore) EditEnvironment(_ context.Context, owner, id uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error) {
	s.race()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("edit"); err != nil {
		return db.EnvironmentEditResult{}, err
	}
	return s.editLocked(owner, id, edit)
}

// EditDefaultEnvironment finds the default and edits it under the one mutex, as
// the database does under the account's lock.
func (s *envFakeStore) EditDefaultEnvironment(_ context.Context, owner uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error) {
	if edit.Name != nil || edit.MakeDefault || edit.RefuseUnsetDefault {
		return db.EnvironmentEditResult{}, db.ErrInvalidEdit
	}
	s.race()
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("edit default"); err != nil {
		return db.EnvironmentEditResult{}, err
	}
	s.ensureBase(owner)
	for _, e := range s.active(owner) {
		if e.e.IsDefault {
			return s.editLocked(owner, e.e.ID, edit)
		}
	}
	return db.EnvironmentEditResult{}, fmt.Errorf("no default")
}

// race runs beforeEdit once, with the mutex free: another request that wins the
// race against the edit that is about to start.
func (s *envFakeStore) race() {
	if f := s.beforeEdit; f != nil {
		s.beforeEdit = nil
		f()
	}
}

// editLocked is the edit; the mutex is held.
func (s *envFakeStore) editLocked(owner, id uuid.UUID, edit db.EnvironmentEdit) (db.EnvironmentEditResult, error) {
	if edit.Name != nil {
		if err := environments.ValidateName(*edit.Name); err != nil {
			return db.EnvironmentEditResult{}, err
		}
	}
	real, err := s.find(owner, id, false)
	if err != nil {
		return db.EnvironmentEditResult{}, err
	}
	// Work on copies; commit only at the end (all or nothing).
	work := *real
	work.versions = slices.Clone(real.versions)
	if edit.RefuseUnsetDefault && !edit.MakeDefault && work.e.IsDefault {
		return db.EnvironmentEditResult{}, db.ErrEnvironmentIsDefault
	}
	var res db.EnvironmentEditResult
	if edit.Name != nil && *edit.Name != work.e.Name {
		for _, o := range s.active(owner) {
			if o != real && o.e.Name == *edit.Name {
				return db.EnvironmentEditResult{}, db.ErrNameTaken
			}
		}
		work.e.Name = *edit.Name
	}
	clearDefault := edit.MakeDefault && !work.e.IsDefault
	if edit.MakeDefault {
		work.e.IsDefault = true
	}
	if edit.AnswerSafety {
		work.e.SafetyAnsweredAt = new(coreCompatTime)
	}
	if edit.Access != nil {
		access, err := s.nextAccess(owner, work.e.Access, *edit.Access)
		if err != nil {
			return db.EnvironmentEditResult{}, err
		}
		work.e.Access = access
	}
	if edit.Config != nil {
		latest := work.versions[len(work.versions)-1]
		after := latest.cfg.Clone()
		if err := edit.Config(&after); err != nil {
			return db.EnvironmentEditResult{}, err
		}
		after.Normalize()
		if err := environments.ValidateConfig(after); err != nil {
			return db.EnvironmentEditResult{}, err
		}
		if edit.Always || !after.Equal(latest.cfg) {
			for i, r := range after.Repositories {
				if repo, ok := s.repos[r.RepositoryID]; !ok || repo.OwnerID != owner {
					return db.EnvironmentEditResult{}, &environments.ValidationError{
						Field: fmt.Sprintf("repositories[%d].repositoryId", i), Rule: "unknown repository"}
				}
			}
			tmp := &envFakeEnv{e: work.e, versions: work.versions}
			res.Version = s.addVersion(tmp, after)
			work.e, work.versions = tmp.e, tmp.versions
			res.NewVersion = true
		}
	}
	// Commit.
	*real = work
	if clearDefault {
		for _, o := range s.active(owner) {
			if o != real {
				o.e.IsDefault = false
			}
		}
	}
	if !res.NewVersion {
		res.Version = s.lastVersion(real).v
	}
	res.Environment = real.e
	if s.afterEdit != nil {
		s.afterEdit(res)
	}
	return res, nil
}

func (s *envFakeStore) ChangeEnvironmentAs(ctx context.Context, _, owner, id uuid.UUID, fn func(*environments.Config) error) (db.EnvironmentVersion, error) {
	res, err := s.EditEnvironment(ctx, owner, id, db.EnvironmentEdit{Config: fn, Always: true})
	return res.Version, err
}

func (s *envFakeStore) EnvironmentVersions(_ context.Context, owner, environment uuid.UUID, limit int) ([]db.EnvironmentVersion, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("versions"); err != nil {
		return nil, err
	}
	e, err := s.find(owner, environment, true)
	if err != nil {
		return nil, err
	}
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	var out []db.EnvironmentVersion
	for i := len(e.versions) - 1; i >= 0 && len(out) < limit; i-- {
		out = append(out, e.versions[i].v)
	}
	return out, nil
}

func (s *envFakeStore) EnvironmentVersionConfig(_ context.Context, owner, versionID uuid.UUID) (db.EnvironmentVersion, environments.Config, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.openCalls++
	if err := s.fail("open"); err != nil {
		return db.EnvironmentVersion{}, environments.Config{}, err
	}
	if s.failOpen != nil && s.failOpen(s.openCalls) {
		return db.EnvironmentVersion{}, environments.Config{}, fmt.Errorf("open failed")
	}
	for _, e := range s.envs {
		for _, v := range e.versions {
			if v.v.ID == versionID && v.v.OwnerID == owner {
				if s.config != nil {
					return v.v, s.config(v.v), nil
				}
				return v.v, v.cfg.Clone(), nil
			}
		}
	}
	return db.EnvironmentVersion{}, environments.Config{}, db.ErrNotFound
}

func (s *envFakeStore) Repository(_ context.Context, owner, id uuid.UUID) (db.Repository, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.fail("repository"); err != nil {
		return db.Repository{}, err
	}
	if r, ok := s.repos[id]; ok && r.OwnerID == owner {
		return r, nil
	}
	return db.Repository{}, db.ErrNotFound
}

func (s *envFakeStore) RepositoriesByID(_ context.Context, owner uuid.UUID, ids []uuid.UUID) ([]db.Repository, error) {
	s.repositoryLookups.Add(1)
	var out []db.Repository
	for _, id := range ids {
		r, err := s.Repository(context.Background(), owner, id)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, nil
}

func (s *envFakeStore) RepositoriesPresent(_ context.Context, owner uuid.UUID, ids []uuid.UUID) (map[uuid.UUID]db.Repository, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := map[uuid.UUID]db.Repository{}
	for _, id := range ids {
		if r, ok := s.repos[id]; ok && r.OwnerID == owner {
			out[id] = r
		}
	}
	return out, nil
}

func (s *envFakeStore) HasGitCredential(_ context.Context, owner uuid.UUID) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.creds[owner], nil
}

// addRepo registers a repository of owner by URL, with no listing data.
func (s *envFakeStore) addRepo(owner uuid.UUID, fullName string) db.Repository {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.repos == nil {
		s.repos = map[uuid.UUID]db.Repository{}
	}
	r := db.Repository{ID: uuid.NewV7(), OwnerID: owner, URL: "https://git.example.test/" + fullName, URLKey: fullName,
		Host: "git.example.test", FullName: fullName, Name: fullName[len(fullName)-3:]}
	s.repos[r.ID] = r
	return r
}

func (s *envFakeStore) setCredential(owner uuid.UUID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.creds == nil {
		s.creds = map[uuid.UUID]bool{}
	}
	s.creds[owner] = true
}

// envFakeUsage returns fixed counts.
type envFakeUsage struct {
	counts map[uuid.UUID]int
	err    error
}

func (u envFakeUsage) SandboxCounts(context.Context, uuid.UUID, uuid.UUID) (map[uuid.UUID]int, error) {
	return u.counts, u.err
}

// envFakePusher records what it was asked to push.
type envFakePusher struct {
	mu     sync.Mutex
	calls  []db.EnvironmentVersion
	result api.SecretsPushResult
	// check runs inside the call, to see the state at that moment.
	check func(db.EnvironmentVersion)
}

func (p *envFakePusher) PushSecrets(_ context.Context, _ uuid.UUID, _ db.Environment, v db.EnvironmentVersion) api.SecretsPushResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, v)
	if p.check != nil {
		p.check(v)
	}
	return p.result
}
