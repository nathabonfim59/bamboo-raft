package scheduler

import (
	"context"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

// startNeeds is the environment part of a test store: every start needs the
// environment feature or none does. It records what placement asked.
type startNeeds struct {
	needs    bool
	needsErr error
	asked    []db.StartRequest
}

func (n *startNeeds) StartNeedsEnvironment(_ context.Context, r db.StartRequest) (bool, error) {
	n.asked = append(n.asked, r)
	return n.needs, n.needsErr
}
