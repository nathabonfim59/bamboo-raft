package db

// The rules of the start's store that need no database.

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/environments"
)

// startIDs returns n distinct version ids.
func startIDs(n int) []uuid.UUID {
	out := make([]uuid.UUID, n)
	for i := range out {
		out[i] = uuid.NewV7()
	}
	return out
}

func TestDiskRecordAdd(t *testing.T) {
	ids := startIDs(maxDiskVersions + 2)
	cases := []struct {
		name string
		have []uuid.UUID
		add  uuid.UUID
		want []uuid.UUID
	}{
		{"not recorded", nil, ids[0], ids[:1]},
		{"empty", []uuid.UUID{}, ids[0], ids[:1]},
		{"a second one", ids[:1], ids[1], ids[:2]},
		{"one it has becomes the newest", ids[:3], ids[0], []uuid.UUID{ids[1], ids[2], ids[0]}},
		{"at the bound", ids[:maxDiskVersions-1], ids[maxDiskVersions-1], ids[:maxDiskVersions]},
		{"one over drops the oldest", ids[:maxDiskVersions], ids[maxDiskVersions], ids[1 : maxDiskVersions+1]},
		{"at the bound, one it has", ids[:maxDiskVersions], ids[0], append(slices.Clone(ids[1:maxDiskVersions]), ids[0])},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			before := slices.Clone(tc.have)
			got := DiskRecord{Versions: tc.have, Foreign: true}.add(tc.add)
			if !slices.Equal(got.Versions, tc.want) {
				t.Fatalf("got %d versions, want %d in another order or number", len(got.Versions), len(tc.want))
			}
			if !got.Foreign {
				t.Fatal("add dropped the foreign mark")
			}
			if !slices.Equal(tc.have, before) {
				t.Fatal("add changed the record it was called on")
			}
		})
	}
}

// TestDiskRecordMerge: two readings of one disk are joined, and "not recorded"
// never becomes "nothing on the disk".
func TestDiskRecordMerge(t *testing.T) {
	ids := startIDs(3)
	cases := []struct {
		name    string
		a, b    DiskRecord
		want    []uuid.UUID
		unknown bool
		foreign bool
	}{
		{name: "both unknown", unknown: true},
		{name: "unknown then empty", b: DiskRecord{Versions: []uuid.UUID{}}, want: []uuid.UUID{}, unknown: true},
		{name: "empty then unknown", a: DiskRecord{Versions: []uuid.UUID{}}, unknown: true},
		{name: "both empty", a: DiskRecord{Versions: []uuid.UUID{}}, b: DiskRecord{Versions: []uuid.UUID{}}, want: []uuid.UUID{}},
		{name: "union", a: DiskRecord{Versions: ids[:2]}, b: DiskRecord{Versions: ids[1:]}, want: ids},
		{name: "foreign in the first", a: DiskRecord{Versions: ids[:1], Foreign: true}, b: DiskRecord{Versions: ids[:1]}, want: ids[:1], foreign: true},
		{name: "foreign in the second", a: DiskRecord{Versions: ids[:1]}, b: DiskRecord{Versions: ids[:1], Foreign: true}, want: ids[:1], foreign: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := tc.a.merge(tc.b)
			if got.Foreign != tc.foreign {
				t.Fatalf("foreign %v, want %v", got.Foreign, tc.foreign)
			}
			if tc.unknown != (got.Versions == nil) {
				t.Fatalf("unknown %v, want %v", got.Versions == nil, tc.unknown)
			}
			if !tc.unknown && !slices.Equal(got.Versions, tc.want) {
				t.Fatalf("versions %v, want %v", got.Versions, tc.want)
			}
		})
	}
}

// TestUUIDTexts: NULL and an empty array stay apart on the way to the database
// and back.
func TestUUIDTexts(t *testing.T) {
	if uuidTexts(nil) != nil {
		t.Fatal("nil became an array")
	}
	if got := uuidTexts([]uuid.UUID{}); got == nil || len(got) != 0 {
		t.Fatalf("empty became %v", got)
	}
	if got, err := parseUUIDs(nil); err != nil || got != nil {
		t.Fatalf("parse nil: %v %v", got, err)
	}
	if got, err := parseUUIDs([]string{}); err != nil || got == nil || len(got) != 0 {
		t.Fatalf("parse empty: %v %v", got, err)
	}
	ids := startIDs(3)
	if got, err := parseUUIDs(uuidTexts(ids)); err != nil || !slices.Equal(got, ids) {
		t.Fatalf("round trip: %v %v", got, err)
	}
	if _, err := parseUUIDs([]string{"no-id"}); err == nil {
		t.Fatal("a corrupt id was accepted")
	}
}

// TestStartingState: every state is either starting, ready-ish, or one in which
// no environment may be applied.
func TestStartingState(t *testing.T) {
	starting := []SandboxState{StateInit, StateProvisioning, StateProvisioned, StateCloning}
	ready := []SandboxState{StateReady, StateIdle, StateRunning}
	none := []SandboxState{StateArchiving, StateArchived, StateError, StateCancelled}
	for _, state := range starting {
		if !StartingState(state) || !environmentState(state) {
			t.Errorf("%s is not starting", state)
		}
	}
	for _, state := range ready {
		if StartingState(state) || !environmentState(state) {
			t.Errorf("%s is starting, or takes no environment", state)
		}
	}
	for _, state := range none {
		if StartingState(state) || environmentState(state) {
			t.Errorf("%s takes an environment", state)
		}
	}
}

// TestSetupStepEnvironmentApplied names every step, so a new one needs a
// decision here.
func TestSetupStepEnvironmentApplied(t *testing.T) {
	for step, want := range map[SetupStep]bool{
		SetupPending: false, SetupApplying: false, SetupFailed: false,
		SetupApplied: true, SetupFiles: true, SetupCloning: true, SetupDone: true,
	} {
		if got := (SandboxSetup{LifecycleGeneration: 3, Step: step}).EnvironmentInForce(3); got != want {
			t.Errorf("step %s: in force %v, want %v", step, got, want)
		}
		if (SandboxSetup{LifecycleGeneration: 2, Step: step}).EnvironmentInForce(3) {
			t.Errorf("step %s of an older boot counts as in force", step)
		}
	}
}

// TestStartTypesDoNotPrintSecrets: no verb writes a name, path or value of the
// types that carry contents.
func TestStartTypesDoNotPrintSecrets(t *testing.T) {
	const planted = "PLANTED-START-6f1d"
	values := []any{
		EnvironmentPlan{
			Revision: 7, Env: map[string]string{planted: planted}, Scrub: true, ScrubPaths: []string{planted},
			Files: []environments.SecretFile{{Path: planted, Contents: planted}},
		},
		SetupInput{Files: []SetupFile{{Path: planted, Content: []byte(planted)}}, Script: planted},
		SetupFile{Path: planted, Content: []byte(planted)},
	}
	for _, v := range values {
		for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
			out := fmt.Sprintf(verb, v)
			if strings.Contains(out, planted) || strings.Contains(out, fmt.Sprintf("%x", planted)) {
				t.Errorf("%T printed a planted value with %s", v, verb)
			}
		}
	}
}
