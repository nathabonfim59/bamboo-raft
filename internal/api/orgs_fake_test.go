package api_test

// An in-memory api.OrgStore for the tests of wallet resolution and the limits
// and org routes that do not need PostgreSQL. It models membership and names
// the way the schema does (names unique among people only, any case for
// lookups) and nothing else: the role rules of UpdateOrg are PostgreSQL's, and
// have their tests there. Helpers carry the orgsFake prefix.

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// orgsFakeStore holds people and orgs.
type orgsFakeStore struct {
	mu     sync.Mutex
	people map[uuid.UUID]*db.Person
	orgs   map[uuid.UUID]*db.Org
	// members maps an org to its people and their roles.
	members map[uuid.UUID]map[uuid.UUID]db.OrgRole
	// err, when set, fails every call: the storage is down.
	err error
	// updateErr, when set, is what UpdateOrg and SetActiveWallet answer.
	updateErr error
	// calls counts the reads, to prove a source that wins never reads lower
	// ones.
	calls int
}

var _ api.OrgStore = (*orgsFakeStore)(nil)

func orgsFakeNew() *orgsFakeStore {
	return &orgsFakeStore{
		people:  map[uuid.UUID]*db.Person{},
		orgs:    map[uuid.UUID]*db.Org{},
		members: map[uuid.UUID]map[uuid.UUID]db.OrgRole{},
	}
}

// person adds a person.
func (s *orgsFakeStore) person(name string) uuid.UUID {
	id := uuid.NewV7()
	s.personWithID(id, name)
	return id
}

// personWithID adds a person with a known id.
func (s *orgsFakeStore) personWithID(id uuid.UUID, name string) {
	s.people[id] = &db.Person{ID: id, Name: name, CreatedAt: time.Now()}
}

// org adds an org named name with the given members.
func (s *orgsFakeStore) org(name string, members map[uuid.UUID]db.OrgRole) uuid.UUID {
	id := uuid.NewV7()
	s.orgs[id] = &db.Org{ID: id, Name: name, CreatedAt: time.Now()}
	s.members[id] = members
	return id
}

// membership is the org as person sees it.
func (s *orgsFakeStore) membership(person, org uuid.UUID) (db.OrgMembership, bool) {
	role, ok := s.members[org][person]
	if !ok {
		return db.OrgMembership{}, false
	}
	return db.OrgMembership{Org: *s.orgs[org], Role: role, MemberCount: len(s.members[org])}, true
}

func (s *orgsFakeStore) Person(_ context.Context, id uuid.UUID) (db.Person, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return db.Person{}, s.err
	}
	p, ok := s.people[id]
	if !ok {
		return db.Person{}, db.ErrNotFound
	}
	return *p, nil
}

func (s *orgsFakeStore) PersonOrg(_ context.Context, person, org uuid.UUID) (db.OrgMembership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return db.OrgMembership{}, s.err
	}
	m, ok := s.membership(person, org)
	if !ok {
		return db.OrgMembership{}, db.ErrNotFound
	}
	return m, nil
}

func (s *orgsFakeStore) PersonOrgs(_ context.Context, person uuid.UUID) ([]db.OrgMembership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	var out []db.OrgMembership
	for org := range s.orgs {
		if m, ok := s.membership(person, org); ok {
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b db.OrgMembership) int {
		if c := strings.Compare(strings.ToLower(a.Name), strings.ToLower(b.Name)); c != 0 {
			return c
		}
		return a.ID.Compare(b.ID)
	})
	return out, nil
}

func (s *orgsFakeStore) PersonOrgsByName(_ context.Context, person uuid.UUID, name string) ([]db.OrgMembership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.err != nil {
		return nil, s.err
	}
	var out []db.OrgMembership
	for org := range s.orgs {
		if m, ok := s.membership(person, org); ok && strings.EqualFold(m.Name, name) {
			out = append(out, m)
		}
	}
	slices.SortFunc(out, func(a, b db.OrgMembership) int { return a.ID.Compare(b.ID) })
	return out, nil
}

func (s *orgsFakeStore) UpdateOrg(_ context.Context, person, org uuid.UUID, patch db.OrgPatch) (db.OrgMembership, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return db.OrgMembership{}, s.err
	}
	if s.updateErr != nil {
		return db.OrgMembership{}, s.updateErr
	}
	if _, ok := s.membership(person, org); !ok {
		return db.OrgMembership{}, db.ErrNotFound
	}
	if patch.Name != nil {
		s.orgs[org].Name = *patch.Name
	}
	if patch.NewSandboxesPrivate != nil {
		s.orgs[org].NewSandboxesPrivate = *patch.NewSandboxesPrivate
	}
	m, _ := s.membership(person, org)
	return m, nil
}

func (s *orgsFakeStore) SetActiveWallet(_ context.Context, person uuid.UUID, org *uuid.UUID) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	if s.updateErr != nil {
		return s.updateErr
	}
	p, ok := s.people[person]
	if !ok {
		return db.ErrNotFound
	}
	if org != nil {
		if _, ok := s.membership(person, *org); !ok {
			return db.ErrNotFound
		}
	}
	p.ActiveOrgID, p.ActiveWalletChosen = org, true
	return nil
}
