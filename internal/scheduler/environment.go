package scheduler

// Nodes without the environment feature (an older bbraft-node) cannot put an
// environment in force after the boot, nor scrub a disk before anyone gets in.
// They take only the sandboxes that need neither; the others go elsewhere, or
// the admission is refused for capacity with nothing written.

import (
	"fmt"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// errNoEnvironmentNode is the [ErrNoCapacity] of a start whose only node lacks
// the environment feature.
var errNoEnvironmentNode = fmt.Errorf("%w: the node cannot apply an environment", ErrNoCapacity)

// takesEnvironment reports whether a node can take a start that needs the
// environment feature when needs is true.
func takesEnvironment(info *nodev1.InfoResponse, needs bool) bool {
	return !needs || info.GetEnvironment()
}

// createStart is what placement asks the store about a create.
func createStart(req AdmitRequest) db.StartRequest {
	r := db.StartRequest{Owner: req.Owner, Environment: req.Environment}
	switch {
	case req.Source != nil:
		r.GenerationID = new(req.Source.GenerationID)
	case req.Restore != nil && req.Restore.RowID != uuid.Nil():
		r.SavedSnapshotID = new(req.Restore.RowID)
	}
	return r
}

// resumeStart is what placement asks the store about a resume. A non-nil gen is
// the generation another node would restore.
func resumeStart(req ResumeRequest, gen *db.Generation) db.StartRequest {
	r := db.StartRequest{Owner: req.Owner, SandboxID: req.SandboxID, Environment: req.Environment}
	if gen != nil {
		r.GenerationID = new(gen.ID)
	}
	return r
}
