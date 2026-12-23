package api

// Tests of the fork from a named snapshot (POST
// /api/bbraft/snapshots/{snapshotId}/fork): the pinned generation in every
// source state, the refusals, the idempotency hash and the keyed replay
// after a purge. They use fakes, so they need no database.

import (
	"context"
	"crypto/sha256"
	"encoding/json/v2"
	"errors"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/compat"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
)

const forkSnapGiB = 1 << 30

// forkSnapLookup serves generations by id, owner-scoped like the store.
type forkSnapLookup struct {
	snaps map[uuid.UUID]db.Generation
	err   error
	calls int
}

func (l *forkSnapLookup) ForkGeneration(_ context.Context, owner, id uuid.UUID) (db.Generation, error) {
	l.calls++
	if l.err != nil {
		return db.Generation{}, l.err
	}
	gen, ok := l.snaps[id]
	if !ok || gen.OwnerID != owner {
		return db.Generation{}, db.ErrNotFound
	}
	return gen, nil
}

// forkSnapAdmission is the fake admission with the keyed replay.
type forkSnapAdmission struct {
	forkFakeAdmission
	replayResult ForkResult
	replayFound  bool
	replayErr    error
	replays      []ForkRequest
}

func (a *forkSnapAdmission) Replay(_ context.Context, request ForkRequest) (ForkResult, bool, error) {
	a.replays = append(a.replays, request)
	return a.replayResult, a.replayFound, a.replayErr
}

// forkSnapGeneration is one completed generation of sandboxID.
func forkSnapGeneration(sandboxID string, number uint32, diskGiB uint64) db.Generation {
	cut := coreFixedNow.Add(time.Duration(number) * time.Hour)
	return db.Generation{
		ID: uuid.NewV7(), OwnerID: coreTestOwner, SandboxID: sandboxID, ChainID: uuid.NewV7(),
		Number: number, Status: db.GenerationCompleted, ManifestKey: "manifests/" + sandboxID,
		NodeID: "node-a", Image: "base-1", DiskBytes: diskGiB * forkSnapGiB, CutAt: &cut,
	}
}

// forkSnapFixture is a sandbox with three completed generations: 0 (disk 10
// GiB), 1 and 2 (the latest, 60 GiB).
type forkSnapFixture struct {
	source db.Sandbox
	gens   [3]db.Generation
	lookup *forkSnapLookup
	store  *forkFakeStore
}

func newForkSnapFixture(state db.SandboxState) *forkSnapFixture {
	source := forkReadySource(coreTestOwner)
	source.State = state
	// A small data disk: the type rules are judged against the generation.
	source.Reserved.DiskGiB, source.Desired.DiskGiB = 10, 10
	f := &forkSnapFixture{source: source, lookup: &forkSnapLookup{snaps: map[uuid.UUID]db.Generation{}}}
	disks := [3]uint64{10, 20, 60}
	for i := range f.gens {
		f.gens[i] = forkSnapGeneration(source.ID, uint32(i), disks[i])
	}
	for _, gen := range f.gens {
		f.lookup.snaps[gen.ID] = gen
	}
	f.store = &forkFakeStore{row: source, gen: f.gens[2], hasGen: true}
	return f
}

func forkSnapHandler(t *testing.T, store ForkStore, lookup SnapshotLookup, admission ForkAdmission, objectStore bool) http.HandlerFunc {
	t.Helper()
	handler, err := NewSnapshotForkHandler(ForkOptions{Store: store, Admission: admission, ObjectStore: objectStore}, lookup)
	if err != nil {
		t.Fatalf("NewSnapshotForkHandler: %v", err)
	}
	return handler
}

// forkSnapRequest builds one fork-from-snapshot request.
func forkSnapRequest(snapshot, body string) *http.Request {
	request := coreTestRequest(http.MethodPost, "/api/bbraft/snapshots/"+snapshot+"/fork", strings.NewReader(body), coreTestOwner)
	request.Header.Set("Content-Type", "application/json")
	request.SetPathValue(ParamSnapshotID, snapshot)
	return request
}

func forkSnapExtValidator(t *testing.T) *compat.Validator {
	t.Helper()
	return compat.LoadFile(t, filepath.Join(compat.Root(t), "api", "bbraft-ext.yaml"))
}

// TestSnapshotForkPinsTheNamedGeneration: every completed generation of a
// sandbox with three can be forked from, in every state a fork may start from;
// the admission request carries the named generation and never the latest.
func TestSnapshotForkPinsTheNamedGeneration(t *testing.T) {
	validator := forkSnapExtValidator(t)
	// The source's state does not matter: a generation never changes and the
	// fork does not touch the source.
	states := []struct {
		name  string
		state db.SandboxState
	}{
		{"ready", db.StateReady},
		{"idle", db.StateIdle},
		{"running", db.StateRunning},
		{"archiving", db.StateArchiving},
		{"archived", db.StateArchived},
		{"provisioning", db.StateProvisioning},
		{"error", db.StateError},
	}
	for _, state := range states {
		for number := range 3 {
			t.Run(state.name+"/generation "+string(rune('0'+number)), func(t *testing.T) {
				f := newForkSnapFixture(state.state)
				admission := &forkSnapAdmission{}
				handler := forkSnapHandler(t, f.store, f.lookup, admission, true)
				want := f.gens[number]
				// The large type's disk holds the 60 GiB generation too.
				recorder := coreServe(handler, forkSnapRequest(want.ID.String(), `{"type":"large"}`))
				if recorder.Code != http.StatusAccepted {
					t.Fatalf("status = %d, want 202 (%s)", recorder.Code, recorder.Body)
				}
				if err := validator.Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
					t.Fatalf("202 failed validation: %v", err)
				}
				if len(admission.calls) != 1 {
					t.Fatalf("admission calls = %d, want 1", len(admission.calls))
				}
				got := admission.calls[0]
				if got.Pinned == nil || got.Pinned.ID != want.ID {
					t.Fatalf("pinned = %+v, want %s", got.Pinned, want.ID)
				}
				if got.Latest != nil {
					t.Fatalf("latest = %+v, want none (the named generation is the only one)", got.Latest)
				}
				if got.SourceID != f.source.ID || got.Source.ID != f.source.ID {
					t.Fatalf("source = %q/%q, want %q (the snapshot's sandbox)", got.SourceID, got.Source.ID, f.source.ID)
				}
				var body struct {
					ID      string `json:"id"`
					Sandbox struct {
						ID string `json:"id"`
					} `json:"sandbox"`
				}
				if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if body.ID != got.SandboxID || body.ID == f.source.ID || body.Sandbox.ID != body.ID {
					t.Fatalf("response ids = %q/%q, want the new fork %q", body.ID, body.Sandbox.ID, got.SandboxID)
				}
			})
		}
	}
}

// TestSnapshotForkJudgesTheDiskAgainstThePinnedGeneration: the machine type
// rule uses the named generation's disk alone: not the latest one's, and not
// the disk the source has grown to since.
func TestSnapshotForkJudgesTheDiskAgainstThePinnedGeneration(t *testing.T) {
	tests := []struct {
		name       string
		generation int // 0 is 10 GiB, 2 is 60 GiB (the latest)
		body       string
		wantStatus int
		wantDisk   uint64
	}{
		{"old small generation fits a small type though the latest does not", 0, `{"type":"small"}`, http.StatusAccepted, 51},
		{"latest generation does not fit a small type", 2, `{"type":"small"}`, http.StatusConflict, 0},
		{"the large type keeps its own disk for the 60 GiB generation", 2, `{"type":"large"}`, http.StatusAccepted, 111},
		{"a source disk grown past the type does not matter", 0, `{"type":"small"}`, http.StatusAccepted, 51},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newForkSnapFixture(db.StateRunning)
			if test.name == "a source disk grown past the type does not matter" {
				f.store.row.Reserved.DiskGiB, f.store.row.Desired.DiskGiB = 120, 120
			}
			admission := &forkSnapAdmission{}
			handler := forkSnapHandler(t, f.store, f.lookup, admission, true)
			recorder := coreServe(handler, forkSnapRequest(f.gens[test.generation].ID.String(), test.body))
			if recorder.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", recorder.Code, test.wantStatus, recorder.Body)
			}
			if test.wantStatus == http.StatusConflict {
				if code := forkSnapErrorCode(t, recorder.Body.Bytes()); code != "type_too_small" {
					t.Fatalf("code = %q, want type_too_small", code)
				}
				if len(admission.calls) != 0 {
					t.Fatal("a refused fork reached admission")
				}
				return
			}
			if got := admission.calls[0].Resources.DiskGiB; got != test.wantDisk {
				t.Fatalf("reserved disk = %d GiB, want %d", got, test.wantDisk)
			}
		})
	}
}

func forkSnapErrorCode(t *testing.T, body []byte) string {
	t.Helper()
	var envelope coreErrorBody
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	return envelope.Code
}

// TestSnapshotForkRefusals: every refusal answers before admission and
// validates against the extension document.
func TestSnapshotForkRefusals(t *testing.T) {
	validator := forkSnapExtValidator(t)
	now := coreFixedNow
	tests := []struct {
		name        string
		mutate      func(f *forkSnapFixture) string // returns the snapshot path value
		objectStore bool
		wantStatus  int
		wantCode    string
		wantMessage string // substring; empty skips the check
	}{
		{
			name:        "unknown snapshot",
			mutate:      func(*forkSnapFixture) string { return uuid.NewV7().String() },
			objectStore: true,
			wantStatus:  http.StatusNotFound, wantCode: apierr.CodeNotFound,
		},
		{
			name:        "malformed snapshot id",
			mutate:      func(*forkSnapFixture) string { return "not-a-snapshot" },
			objectStore: true,
			wantStatus:  http.StatusNotFound, wantCode: apierr.CodeNotFound,
		},
		{
			name:        "nil uuid",
			mutate:      func(*forkSnapFixture) string { return uuid.Nil().String() },
			objectStore: true,
			wantStatus:  http.StatusNotFound, wantCode: apierr.CodeNotFound,
		},
		{
			name: "another account's snapshot",
			mutate: func(f *forkSnapFixture) string {
				id := f.gens[1].ID
				gen := f.lookup.snaps[id]
				gen.OwnerID = uuid.NewV7()
				f.lookup.snaps[id] = gen
				return id.String()
			},
			objectStore: true,
			wantStatus:  http.StatusNotFound, wantCode: apierr.CodeNotFound,
		},
		{
			name: "snapshot of a deleted sandbox",
			mutate: func(f *forkSnapFixture) string {
				f.store.err = db.ErrNotFound // the live sandbox read finds nothing
				return f.gens[1].ID.String()
			},
			objectStore: true,
			wantStatus:  http.StatusNotFound, wantCode: apierr.CodeNotFound,
		},
		{
			name: "purged snapshot",
			mutate: func(f *forkSnapFixture) string {
				id := f.gens[1].ID
				gen := f.lookup.snaps[id]
				gen.PurgedAt = &now
				f.lookup.snaps[id] = gen
				return id.String()
			},
			objectStore: true,
			wantStatus:  http.StatusConflict, wantCode: apierr.CodeSnapshotDataExpired,
			wantMessage: "snapshot's data is gone",
		},
		{
			name: "data of the sandbox expired",
			mutate: func(f *forkSnapFixture) string {
				f.store.row.DataExpiredAt = &now
				return f.gens[1].ID.String()
			},
			objectStore: true,
			wantStatus:  http.StatusConflict, wantCode: apierr.CodeSnapshotDataExpired,
			wantMessage: "sandbox data expired",
		},
		{
			name: "snapshot not completed",
			mutate: func(f *forkSnapFixture) string {
				id := f.gens[1].ID
				gen := f.lookup.snaps[id]
				gen.Status = db.GenerationFailed
				f.lookup.snaps[id] = gen
				return id.String()
			},
			objectStore: true,
			wantStatus:  http.StatusConflict, wantCode: codeForkFailed,
		},
		{
			name: "snapshots off",
			mutate: func(f *forkSnapFixture) string {
				f.store.row.SnapshotsEnabled = false
				return f.gens[1].ID.String()
			},
			objectStore: true,
			wantStatus:  http.StatusConflict, wantCode: apierr.CodeSnapshotsDisabled,
		},
		{
			name:        "no object store",
			mutate:      func(f *forkSnapFixture) string { return f.gens[1].ID.String() },
			objectStore: false,
			wantStatus:  http.StatusConflict, wantCode: apierr.CodeSnapshotsDisabled,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newForkSnapFixture(db.StateRunning)
			snapshot := test.mutate(f)
			admission := &forkSnapAdmission{}
			handler := forkSnapHandler(t, f.store, f.lookup, admission, test.objectStore)
			recorder := coreServe(handler, forkSnapRequest(snapshot, ""))
			if recorder.Code != test.wantStatus {
				t.Fatalf("status = %d, want %d (%s)", recorder.Code, test.wantStatus, recorder.Body)
			}
			if code := forkSnapErrorCode(t, recorder.Body.Bytes()); code != test.wantCode {
				t.Fatalf("code = %q, want %q", code, test.wantCode)
			}
			if err := validator.Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatalf("response failed validation: %v", err)
			}
			if test.wantMessage != "" && !strings.Contains(recorder.Body.String(), test.wantMessage) {
				t.Fatalf("body %s does not say %q", recorder.Body, test.wantMessage)
			}
			if len(admission.calls) != 0 {
				t.Fatal("a refused fork reached admission")
			}
		})
	}
}

// TestSnapshotForkAdmissionRaceWithPurge: a generation that a purge removed
// between the read and the admission transaction is stored data that expired,
// 409 snapshot_data_expired, never a 404 and never a fork.
func TestSnapshotForkAdmissionRaceWithPurge(t *testing.T) {
	validator := forkSnapExtValidator(t)
	f := newForkSnapFixture(db.StateRunning)
	admission := &forkSnapAdmission{}
	admission.err = db.ErrSnapshotNotFound
	handler := forkSnapHandler(t, f.store, f.lookup, admission, true)
	recorder := coreServe(handler, forkSnapRequest(f.gens[1].ID.String(), ""))
	if recorder.Code != http.StatusConflict || forkSnapErrorCode(t, recorder.Body.Bytes()) != apierr.CodeSnapshotDataExpired ||
		!strings.Contains(recorder.Body.String(), "snapshot's data is gone") {
		t.Fatalf("answer = %d %s, want 409 snapshot_data_expired saying the snapshot's data is gone", recorder.Code, recorder.Body)
	}
	if err := validator.Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
		t.Fatalf("409 failed validation: %v", err)
	}
	// The v1 fork keeps its own answer for the same admission error.
	v1 := forkTestHandler(t, &forkFakeStore{row: forkReadySource(coreTestOwner)}, &forkFakeAdmission{err: db.ErrSnapshotNotFound}, true)
	if got := coreServe(v1, forkRequestBody("bx_23456789", "")).Code; got != http.StatusNotFound {
		t.Fatalf("v1 fork status = %d, want 404 as before", got)
	}
}

// TestSnapshotForkReplayAfterPurge: a retry with the same key and request
// answers the first result even though the snapshot was purged since; a key
// with another request is a conflict; a purged snapshot with no accepted fork
// under the key is 409.
func TestSnapshotForkReplayAfterPurge(t *testing.T) {
	now := coreFixedNow
	purged := func() (*forkSnapFixture, uuid.UUID) {
		f := newForkSnapFixture(db.StateRunning)
		id := f.gens[1].ID
		gen := f.lookup.snaps[id]
		gen.PurgedAt = &now
		f.lookup.snaps[id] = gen
		return f, id
	}
	first := ForkResult{Sandbox: db.Sandbox{
		ID: "bx_77777777", OwnerID: coreTestOwner, State: db.StateProvisioning, MachineType: "default",
		SnapshotsEnabled: true, CreatedAt: coreFixedNow, UpdatedAt: coreFixedNow,
	}, Replayed: true}

	t.Run("first result", func(t *testing.T) {
		f, id := purged()
		admission := &forkSnapAdmission{replayResult: first, replayFound: true}
		recorder := coreServe(forkSnapHandler(t, f.store, f.lookup, admission, true), forkSnapRequestKeyed(id.String(), `{"type":"default"}`, "key-1"))
		if recorder.Code != http.StatusAccepted {
			t.Fatalf("status = %d, want 202 (%s)", recorder.Code, recorder.Body)
		}
		if err := forkSnapExtValidator(t).Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
			t.Fatalf("202 failed validation: %v", err)
		}
		var body struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil || body.ID != first.Sandbox.ID {
			t.Fatalf("id = %q (%v), want the first fork %q", body.ID, err, first.Sandbox.ID)
		}
		if len(admission.calls) != 0 {
			t.Fatal("the replay placed a new fork")
		}
		if len(admission.replays) != 1 || admission.replays[0].IdempotencyKey != "key-1" ||
			admission.replays[0].RequestSHA256 != forkSnapshotRequestHash(id, sha256.Sum256([]byte(`{"type":"default"}`))) {
			t.Fatalf("replay request = %+v", admission.replays)
		}
	})
	t.Run("another request under the key", func(t *testing.T) {
		f, id := purged()
		admission := &forkSnapAdmission{replayErr: db.ErrIdempotencyReused}
		recorder := coreServe(forkSnapHandler(t, f.store, f.lookup, admission, true), forkSnapRequestKeyed(id.String(), `{}`, "key-1"))
		if recorder.Code != http.StatusConflict || forkSnapErrorCode(t, recorder.Body.Bytes()) != apierr.CodeIdempotencyKeyReused {
			t.Fatalf("answer = %d %s, want 409 idempotency_key_reused", recorder.Code, recorder.Body)
		}
	})
	t.Run("no fork under the key", func(t *testing.T) {
		f, id := purged()
		admission := &forkSnapAdmission{}
		recorder := coreServe(forkSnapHandler(t, f.store, f.lookup, admission, true), forkSnapRequestKeyed(id.String(), `{}`, "key-1"))
		if recorder.Code != http.StatusConflict || forkSnapErrorCode(t, recorder.Body.Bytes()) != apierr.CodeSnapshotDataExpired {
			t.Fatalf("answer = %d %s, want 409 snapshot_data_expired", recorder.Code, recorder.Body)
		}
	})
	t.Run("no key asks nothing", func(t *testing.T) {
		f, id := purged()
		admission := &forkSnapAdmission{replayResult: first, replayFound: true}
		recorder := coreServe(forkSnapHandler(t, f.store, f.lookup, admission, true), forkSnapRequest(id.String(), ""))
		if recorder.Code != http.StatusConflict || len(admission.replays) != 0 {
			t.Fatalf("answer = %d, replays = %d, want 409 and none", recorder.Code, len(admission.replays))
		}
	})
}

func forkSnapRequestKeyed(snapshot, body, key string) *http.Request {
	request := forkSnapRequest(snapshot, body)
	request.Header.Set("Idempotency-Key", key)
	return request
}

// TestSnapshotForkIdempotencyHashCoversTheSnapshot: the hash the admission
// stores differs per snapshot and from the v1 fork's for the same body, so one
// key never answers another snapshot's fork or a v1 fork.
func TestSnapshotForkIdempotencyHashCoversTheSnapshot(t *testing.T) {
	f := newForkSnapFixture(db.StateRunning)
	admission := &forkSnapAdmission{}
	handler := forkSnapHandler(t, f.store, f.lookup, admission, true)
	body := `{"type":"default"}`
	for _, gen := range f.gens[:2] {
		if got := coreServe(handler, forkSnapRequestKeyed(gen.ID.String(), body, "key-1")).Code; got != http.StatusAccepted {
			t.Fatalf("status = %d, want 202", got)
		}
	}
	// An omitted body hashes like an empty object, per snapshot.
	if got := coreServe(handler, forkSnapRequest(f.gens[0].ID.String(), "")).Code; got != http.StatusAccepted {
		t.Fatalf("omitted body status = %d, want 202", got)
	}
	a, b, empty := admission.calls[0].RequestSHA256, admission.calls[1].RequestSHA256, admission.calls[2].RequestSHA256
	v1 := sha256.Sum256([]byte(body))
	if a == b {
		t.Fatal("two snapshots with one body and key share a hash")
	}
	if a == v1 || b == v1 {
		t.Fatal("a snapshot fork hashes like the v1 fork with the same body")
	}
	if empty == sha256.Sum256([]byte("{}")) {
		t.Fatal("an omitted body hashes like the v1 fork's omitted body")
	}
	if want := forkSnapshotRequestHash(f.gens[0].ID, v1); a != want {
		t.Fatalf("hash = %x, want %x", a, want)
	}
}

// TestSnapshotForkSharesTheV1Parser: the body is the v1 fork's, so the same
// refusals answer before the source is read.
func TestSnapshotForkSharesTheV1Parser(t *testing.T) {
	validator := forkSnapExtValidator(t)
	for _, body := range []string{`{"type":"huge"}`, `{"unknown":1}`, `[]`, `{"environment":"no such name"}`} {
		f := newForkSnapFixture(db.StateRunning)
		admission := &forkSnapAdmission{}
		handler := forkSnapHandler(t, f.store, f.lookup, admission, true)
		recorder := coreServe(handler, forkSnapRequest(f.gens[0].ID.String(), body))
		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("body %s: status = %d, want 400", body, recorder.Code)
		}
		if err := validator.Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
			t.Fatalf("body %s: 400 failed validation: %v", body, err)
		}
		if f.lookup.calls != 0 {
			t.Fatalf("body %s: the snapshot was read before the body was refused", body)
		}
	}
}

// TestSnapshotForkAdmissionFailuresMatchV1: capacity and quota refusals are the
// v1 fork's answers.
func TestSnapshotForkAdmissionFailuresMatchV1(t *testing.T) {
	validator := forkSnapExtValidator(t)
	for _, test := range []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"no capacity", db.ErrNoCapacity, http.StatusServiceUnavailable, "out_of_capacity"},
		{"key reused", db.ErrIdempotencyReused, http.StatusConflict, apierr.CodeIdempotencyKeyReused},
		{"internal", errors.New("boom"), http.StatusInternalServerError, "http_500"},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newForkSnapFixture(db.StateRunning)
			admission := &forkSnapAdmission{}
			admission.err = test.err
			recorder := coreServe(forkSnapHandler(t, f.store, f.lookup, admission, true), forkSnapRequest(f.gens[0].ID.String(), ""))
			if recorder.Code != test.wantStatus || forkSnapErrorCode(t, recorder.Body.Bytes()) != test.wantCode {
				t.Fatalf("answer = %d %s, want %d %s", recorder.Code, recorder.Body, test.wantStatus, test.wantCode)
			}
			if err := validator.Response("bbraftForkSnapshot", recorder.Code, recorder.Header(), recorder.Body.Bytes()); err != nil {
				t.Fatalf("response failed validation: %v", err)
			}
		})
	}
}

// TestSnapshotForkRequiresDependencies keeps the constructor strict.
func TestSnapshotForkRequiresDependencies(t *testing.T) {
	options := ForkOptions{Store: &forkFakeStore{}, Admission: &forkSnapAdmission{}}
	if _, err := NewSnapshotForkHandler(options, nil); err == nil {
		t.Error("NewSnapshotForkHandler accepted a nil lookup")
	}
	if _, err := NewSnapshotForkHandler(ForkOptions{Store: &forkFakeStore{}, Admission: &forkFakeAdmission{}}, &forkSnapLookup{}); err == nil {
		t.Error("NewSnapshotForkHandler accepted an admission that cannot replay")
	}
	if _, err := NewSnapshotForkHandler(ForkOptions{Store: &forkFakeStore{}}, &forkSnapLookup{}); err == nil {
		t.Error("NewSnapshotForkHandler accepted a nil admission")
	}
	if _, err := NewSnapshotForkHandler(ForkOptions{Admission: &forkSnapAdmission{}}, &forkSnapLookup{}); err == nil {
		t.Error("NewSnapshotForkHandler accepted a nil store")
	}
}
