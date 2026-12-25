package server

// The operator's switch of the snapshot download (-api.snapshot-download),
// through the server's configuration. It skips unless BBRAFT_TEST_DATABASE_URL is
// set.

import (
	"context"
	"encoding/json/v2"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/memstore"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

// m4aSigningStore is a memory store that signs and counts what it signed.
type m4aSigningStore struct {
	*memstore.Store
	signed atomic.Int64
}

func (s *m4aSigningStore) Presign(_ context.Context, _, key string, _ time.Duration) (string, error) {
	s.signed.Add(1)
	return "https://store.example/m4a-bucket/" + key + "?X-Amz-Signature=m4a-planted-signature", nil
}

// TestM4aSnapshotDownloadSwitch: with a store that can sign, only the switch
// decides. Off, nothing is signed; on, the URLs are of the snapshot's objects.
// Neither state logs one.
func TestM4aSnapshotDownloadSwitch(t *testing.T) {
	for _, tt := range []struct {
		name   string
		on     bool
		status int
	}{
		{"off", false, http.StatusConflict},
		{"on", true, http.StatusOK},
	} {
		t.Run(tt.name, func(t *testing.T) {
			objects := &m4aSigningStore{Store: memstore.New()}
			env := newRunEnv(t)
			env.cfg.API.SnapshotDownload = tt.on
			v1, _ := runTestValidators(t)
			env.p2snapStart(objects)
			env.startNode(0)
			env.node.Store = objects
			env.waitNodeFresh()
			env.waitAPI()
			id := env.createSandbox(`{"type":"small"}`)
			env.waitReady(id)
			env.p2snapWrite(v1, id, "download")
			env.p2snapStop(v1, id)
			latest := env.p2snapLatest(v1, id)
			if latest == nil {
				t.Fatal("the stop left no snapshot")
			}

			response := env.do(http.MethodGet, "/api/v1/snapshots/"+latest.ID+"/download", env.key, "", nil)
			if response.status != tt.status {
				t.Fatalf("switch %s: status = %d, want %d", tt.name, response.status, tt.status)
			}
			runTestCheck(t, v1, "getSnapshotDownload", response)
			if strings.Contains(env.logs.String(), "m4a-planted-signature") {
				t.Error("log holds a signed URL")
			}
			if !tt.on {
				if got := objects.signed.Load(); got != 0 {
					t.Errorf("switch off: %d URLs were signed, want none", got)
				}
				if code := m2exitErrorCode(t, response); code != "download_unavailable" {
					t.Errorf("code = %q, want download_unavailable", code)
				}
				return
			}
			var body api.SnapshotDownloadResponse
			if err := json.Unmarshal(response.body, &body); err != nil {
				t.Fatal(err)
			}
			chunks := p2snapKeys(t, objects, snapformat.ChunkPrefix)
			if len(body.Chunks) == 0 || body.Inventory == nil {
				t.Fatalf("%d chunks, inventory %v; want both", len(body.Chunks), body.Inventory != nil)
			}
			for _, chunk := range body.Chunks {
				if !slices.Contains(chunks, chunk.Key) {
					t.Errorf("chunk %d names %s, which the store does not hold", chunk.ChunkIndex, chunk.Key)
				}
			}
			if manifests := p2snapKeys(t, objects, snapformat.ManifestPrefix); !slices.Contains(manifests, body.Inventory.Key) {
				t.Errorf("the inventory names %s, which the store does not hold", body.Inventory.Key)
			}
		})
	}
}
