package db

import (
	"slices"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// TestSetupRepositoryMissing: only a repository that a later start may still
// clone keeps its directory free.
func TestSetupRepositoryMissing(t *testing.T) {
	cases := []struct {
		status         CloneStatus
		reason         string
		needs, missing bool
	}{
		{ClonePending, "", true, true},
		{CloneRunning, "", true, true},
		{CloneMoving, "", true, true},
		{CloneCloned, "", false, false},
		{ClonePresent, "", false, false},
		{CloneFailed, "auth", false, true},
		{CloneFailed, CloneReasonNotFound, false, true},
		{CloneFailed, CloneReasonExists, false, false},
		{CloneFailed, CloneReasonInvalidName, false, false},
	}
	for _, tc := range cases {
		r := SetupRepository{Status: tc.status, Reason: tc.reason}
		if r.NeedsClone() != tc.needs || r.Missing() != tc.missing {
			t.Errorf("%s %s: needs=%v missing=%v, want %v %v", tc.status, tc.reason, r.NeedsClone(), r.Missing(), tc.needs, tc.missing)
		}
	}
}

// TestFirstCloneStatus: what the account's list alone says.
func TestFirstCloneStatus(t *testing.T) {
	const url = "https://git.example.test/acme/web"
	taken := map[string]bool{"web": true}
	cases := []struct {
		r      selectedRepository
		status CloneStatus
		reason string
	}{
		{selectedRepository{name: "api", url: url}, ClonePending, ""},
		{selectedRepository{name: ".github", url: url}, ClonePending, ""},
		{selectedRepository{name: "web", url: url}, CloneFailed, CloneReasonExists},
		{selectedRepository{name: ".ssh", url: url}, CloneFailed, CloneReasonInvalidName},
		{selectedRepository{name: "..", url: url}, CloneFailed, CloneReasonInvalidName},
		{selectedRepository{name: uuid.NewV7().String()}, CloneFailed, CloneReasonNotFound},
	}
	for _, tc := range cases {
		if status, reason := firstCloneStatus(tc.r, taken); status != tc.status || reason != tc.reason {
			t.Errorf("%s: %s %q, want %s %q", tc.r.name, status, reason, tc.status, tc.reason)
		}
	}
}

// TestEnvironmentPlanSplitFiles: a file is judged by whole path elements, however
// its path is written.
func TestEnvironmentPlanSplitFiles(t *testing.T) {
	var p EnvironmentPlan
	for _, name := range []string{"web/.env", "./web/a", "website/.env", "x/web/.env", "api/key", "api", ".env"} {
		p.Files = append(p.Files, environments.SecretFile{Path: name, Contents: name})
	}
	p.splitFiles([]repositoryDirectory{{name: "web", missing: true}, {name: "api"}})
	var kept []string
	for _, f := range p.Files {
		kept = append(kept, f.Path)
	}
	if want := []string{"website/.env", "x/web/.env", "api/key", "api", ".env"}; !slices.Equal(kept, want) {
		t.Errorf("kept %q, want %q", kept, want)
	}
	if want := []SetupResult{{Path: "web/.env", Reason: FileReasonNotCloned}, {Path: "./web/a", Reason: FileReasonNotCloned}}; !slices.Equal(p.LeftOut, want) {
		t.Errorf("left out %+v", p.LeftOut)
	}
	if want := []string{"api/key", "api"}; !slices.Equal(p.InRepositories, want) {
		t.Errorf("in repositories %q", p.InRepositories)
	}
}
