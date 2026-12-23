package scheduler

// The saved snapshot a generation-backed create was resolved from reaches the
// store: SnapshotSource.RowID -> GenerationSource.SavedSnapshotID ->
// CreateSandboxParams.SavedSnapshotID, so the sandbox records which name's
// prefetch list its restores use and teach. A fork's source carries none.

import (
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

func TestSavedSnapshotIDReachesCreateParams(t *testing.T) {
	row, gen := uuid.NewV7(), uuid.NewV7()
	source := db.SnapshotSource{
		RowID: row, GenerationID: &gen, ManifestKey: "chains/c/manifests/0", Image: "img", NodeID: "node-a",
	}
	gs := generationSourceFromSnapshot(source)
	if gs == nil || gs.SavedSnapshotID == nil || *gs.SavedSnapshotID != row {
		t.Fatalf("generation source = %+v, want SavedSnapshotID %s", gs, row)
	}
	p := createParams(AdmitRequest{Source: gs}, "node-a")
	if p.SavedSnapshotID == nil || *p.SavedSnapshotID != row {
		t.Fatalf("create params SavedSnapshotID = %v, want %s", p.SavedSnapshotID, row)
	}
	if p.SourceGenerationID == nil || *p.SourceGenerationID != gen {
		t.Fatalf("create params source generation = %v, want %s", p.SourceGenerationID, gen)
	}

	fork := createParams(AdmitRequest{Source: &GenerationSource{GenerationID: gen, ManifestKey: "chains/c/manifests/0"}}, "node-a")
	if fork.SavedSnapshotID != nil {
		t.Fatalf("a source that is not a saved snapshot carries SavedSnapshotID %v", fork.SavedSnapshotID)
	}
}
