package api

// The wire form of a repository, shared by the environment routes (this file's
// package) and GET /repos. A repository holds no secret.

import (
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// MessageNoGitCredential is the message of the 409 conflict that POST /repos and
// GET /repos answer when the account has no git credential.
const MessageNoGitCredential = "no git credential is registered; add one before selecting or listing repositories"

// Repository is one repository on the wire (schema Repository of the v1
// document). A repository registered by its URL has no listing data: its id,
// private and permissions are left out (the schema allows no null there), its
// description and pushedAt are null. lastUserCommitAt is reserved and always
// null.
type Repository struct {
	// ID is the GitHub repository id, for a repository that came from a listing.
	ID *int64 `json:"id,omitzero"`
	// DatabaseID is the internal id that GET /repos returns and the selection
	// routes take as repositoryId.
	DatabaseID       string     `json:"databaseId"`
	Name             string     `json:"name"`
	FullName         string     `json:"fullName"`
	Description      *string    `json:"description"`
	URL              string     `json:"url"`
	Private          *bool      `json:"private,omitzero"`
	Permissions      *string    `json:"permissions,omitzero"`
	PushedAt         *time.Time `json:"pushedAt"`
	LastUserCommitAt *time.Time `json:"lastUserCommitAt"`
}

// SelectedRepository is a repository an environment selects, with the base
// branch and the setup script of the selection. setupRoutineId is reserved and
// always null.
type SelectedRepository struct {
	Repository
	BaseBranch     string  `json:"baseBranch"`
	SetupRoutineID *string `json:"setupRoutineId"`
	SetupScript    string  `json:"setupScript"`
	SetupBlocking  bool    `json:"setupBlocking"`
}

// NewRepository builds the wire form of a stored repository.
func NewRepository(r db.Repository) Repository {
	out := Repository{
		ID:          r.GithubID,
		DatabaseID:  r.ID.String(),
		Name:        r.Name,
		FullName:    r.FullName,
		Description: r.Description,
		URL:         r.URL,
		Private:     r.Private,
		Permissions: r.Permissions,
	}
	if r.PushedAt != nil {
		out.PushedAt = new(r.PushedAt.UTC())
	}
	return out
}

// NewSelectedRepository builds the wire form of a repository an environment
// selects: r is the stored repository, s the selection (branch, script).
func NewSelectedRepository(r db.Repository, s environments.Repository) SelectedRepository {
	return SelectedRepository{
		Repository:    NewRepository(r),
		BaseBranch:    s.BaseBranch,
		SetupScript:   s.SetupScript,
		SetupBlocking: s.SetupBlocking,
	}
}
