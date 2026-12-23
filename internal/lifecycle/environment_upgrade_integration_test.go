package lifecycle_test

// The upgrade of a running sandbox's environment and the hot push
// (environment_upgrade.go): a probed worker runs the upgrade job of a sandbox on a
// nodefake reached through nodelink and the gateway, and every case ends with the
// same check, that the pin, the row and the VM tell one story. PostgreSQL plus
// nodefakes; they skip unless BBRAFT_TEST_DATABASE_URL is set (dbtest.Open).

import (
	"context"
	"encoding/json/v2"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/environments"
	"github.com/nathabonfim59/bamboo-raft/internal/lifecycle"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// upgradeSet is the set an environment version passes in these tests.
type upgradeSet struct {
	from     string // value of FROM
	extra    bool   // NEW is set too
	file     string
	contents string
	git      bool
	safe     bool // the version is safe for third parties: it passes nothing
}

var (
	// upgradeOld is what base has when the sandbox boots: the rig's own set.
	upgradeOld = upgradeSet{from: "base", file: ".base/key", contents: "contents of base", git: true}
	// upgradeNew drops the git helper, one variable and the old file.
	upgradeNew = upgradeSet{from: "base-2", extra: true, file: ".base/key2", contents: "contents of base-2"}
)

func (s upgradeSet) variables() map[string]string {
	out := map[string]string{"FROM": s.from}
	if s.extra {
		out["NEW"] = "1"
	}
	return out
}

// upgradeRig is a start rig with an upgrade to run.
type upgradeRig struct {
	*startRig
	environment db.Environment
	oldV, newV  uuid.UUID
	// applied are the ApplyEnvironment requests the node got in the last attempt.
	applied []*nodev1.ApplyEnvironmentRequest
}

// upgradeRecorder writes down the requests the node gets.
type upgradeRecorder struct {
	lifecycle.NodeClient
	u *upgradeRig
}

func (r upgradeRecorder) ApplyEnvironment(ctx context.Context, req *nodev1.ApplyEnvironmentRequest, opts ...grpc.CallOption) (*nodev1.ApplyEnvironmentResponse, error) {
	r.u.applied = append(r.u.applied, req)
	return r.NodeClient.ApplyEnvironment(ctx, req, opts...)
}

func newUpgradeRig(t *testing.T) *upgradeRig {
	t.Helper()
	r := newStartRig(t)
	env, err := r.store.DefaultEnvironment(t.Context(), r.own)
	if err != nil {
		t.Fatal(err)
	}
	return &upgradeRig{startRig: r, environment: env}
}

// setBase makes a version of base with the set and returns it.
func (u *upgradeRig) setBase(t *testing.T, s upgradeSet) uuid.UUID {
	t.Helper()
	v, err := u.store.ChangeEnvironment(t.Context(), u.own, u.environment.ID, func(c *environments.Config) error {
		c.PassGithub, c.PassSecrets = s.git, true
		c.SafeForThirdParties = s.safe
		var b strings.Builder
		for _, name := range slices.Sorted(maps.Keys(s.variables())) {
			b.WriteString(name + "=" + s.variables()[name] + "\n")
		}
		c.EnvContents = b.String()
		c.SecretFiles = []environments.SecretFile{{Path: s.file, Contents: s.contents}}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return v.ID
}

// prepare is a booted sandbox on the old version of base, with a newer one made.
func (u *upgradeRig) prepare(t *testing.T) db.Sandbox {
	return u.prepareSets(t, upgradeOld, upgradeNew)
}

// prepareSets is prepare for other sets.
func (u *upgradeRig) prepareSets(t *testing.T, old, next upgradeSet) db.Sandbox {
	t.Helper()
	u.clear(t)
	u.oldV = u.setBase(t, old)
	sbx := u.booted(t)
	u.newV = u.setBase(t, next)
	return sbx
}

// accept asks for the upgrade of the caller's sandboxes of base.
func (u *upgradeRig) accept(t *testing.T) db.UpgradeAccepted {
	t.Helper()
	acc, err := u.store.AcceptEnvironmentUpgrade(t.Context(), db.UpgradeRequest{
		Owner: u.own, Environment: u.environment.ID, StartWithin: time.Minute,
	})
	if err != nil {
		t.Fatalf("accept: %v", err)
	}
	if acc.Target.ID != u.newV {
		t.Fatalf("the target is %s, not the new version", acc.Target.ID)
	}
	return acc
}

// BeginUpgrade is a step of the probed worker like the begin of a start.
func (s *probeStore) BeginUpgrade(ctx context.Context, claim db.JobClaim, owner uuid.UUID, id string, generation int64, up db.UpgradeTarget) (db.EnvironmentPlan, error) {
	return step2(s.p, stepBegin, func() (db.EnvironmentPlan, error) {
		return s.Store.BeginUpgrade(ctx, claim, owner, id, generation, up)
	})
}

// attempt runs the next job through one probed worker. Between every two steps the
// ingress of the VM must be open: an upgrade never closes it.
func (u *upgradeRig) attempt(t *testing.T, sbx db.Sandbox, probe *startProbe, opts lifecycle.Options) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	u.applied = nil
	probe.kill = cancel
	probe.dialNode = func(id string) (lifecycle.NodeClient, io.Closer, error) {
		c, closer, err := u.dial(id)
		if err != nil {
			return nil, nil, err
		}
		return upgradeRecorder{c, u}, closer, nil
	}
	probe.watch = func() {
		if env, ok := u.nodes["node-a"].Node.Environment(sbx.ID); ok && env.IngressHeld {
			t.Errorf("the ingress was held during an upgrade, after %q", probe.steps)
		}
	}
	opts.Dial, opts.Placer, opts.Handlers = probe.dial, u.sched, probe.handlers
	opts.Logger = slog.New(slog.NewTextHandler(u.logs, nil))
	w := genWorker(t, u.lifecycleEnv, &probeStore{u.store, probe}, u.mem, opts)
	if worked, err := w.ProcessNext(ctx); !worked || err != nil && !probe.dead {
		t.Fatalf("the attempt: worked=%v, %v", worked, err)
	}
	for _, step := range []string{stepStop, stepStart, stepCreate, stepReset, stepDelete} {
		if slices.Contains(probe.steps, step) {
			t.Errorf("an upgrade did %q: %q", step, probe.steps)
		}
	}
}

// consistent fails unless the pin, the row and the VM are one story: the set of the
// pinned version is in force at the revision of the row, nothing is marked, the
// sandbox is ready with its ingress open, and the user's files are untouched.
func (u *upgradeRig) consistent(t *testing.T, id string) (pinned uuid.UUID) {
	t.Helper()
	got := u.sandbox(t, u.own, id)
	var want upgradeSet
	switch {
	case got.EnvironmentVersionID == nil:
		t.Fatal("the sandbox lost its pin")
	case *got.EnvironmentVersionID == u.oldV:
		want = upgradeOld
	case *got.EnvironmentVersionID == u.newV:
		want = upgradeNew
	default:
		t.Fatalf("pinned to a version of neither kind: %s", got.EnvironmentVersionID)
	}
	n := u.nodes["node-a"]
	env, _ := n.Node.Environment(id)
	switch {
	case got.State != db.StateReady || got.StopOperationID != nil:
		t.Errorf("%s (%q), stop %v: an upgrade must not end the sandbox", got.State, got.ErrorReason, got.StopOperationID)
	case got.EnvApplyingVersionID != nil:
		t.Error("the mark of an applying version is still set")
	case env.IngressHeld:
		t.Error("the ingress is held")
	case env.Revision == 0 || env.Revision != uint64(got.EnvironmentRevision):
		t.Errorf("revision %d in force, %d stored", env.Revision, got.EnvironmentRevision)
	}
	if !maps.Equal(env.Env, want.variables()) || env.GitCredentials != want.git ||
		len(env.Files) != 1 || string(env.Files[want.file].GetContents()) != want.contents {
		t.Errorf("not the set of the pinned version: %d variables, %d files, git=%v, want %q", len(env.Env), len(env.Files), env.GitCredentials, want.from)
	}
	if !startExists(startHome(n, id, startPlanted)) {
		t.Error("an upgrade removed the user's key")
	}
	return *got.EnvironmentVersionID
}

// inForce fails unless the pinned version is want.
func (u *upgradeRig) pinnedTo(t *testing.T, id string, want uuid.UUID) {
	t.Helper()
	if got := u.consistent(t, id); got != want {
		t.Errorf("pinned to %s, want %s", got, want)
	}
}

func (u *upgradeRig) failures(t *testing.T, id string) []string {
	t.Helper()
	events, err := u.store.SandboxEvents(t.Context(), u.own, id, 50)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range events {
		if e.Type == db.EventEnvironmentUpgradeFailed {
			out = append(out, e.Data)
		}
	}
	return out
}

// failureIs reports whether the data of a failure event is exactly the reason and
// the number of the version the sandbox did not get.
func failureIs(t *testing.T, data, reason string, version int) bool {
	t.Helper()
	var d struct {
		Reason  string `json:"reason"`
		Version int    `json:"version"`
	}
	if err := json.Unmarshal([]byte(data), &d); err != nil {
		t.Fatalf("event data %q: %v", data, err)
	}
	return d.Reason == reason && d.Version == version
}

// targetNumber is the number of the version the upgrades of the case move to.
func (u *upgradeRig) targetNumber(t *testing.T) int {
	t.Helper()
	v, err := u.store.EnvironmentVersion(t.Context(), u.own, u.newV)
	if err != nil {
		t.Fatal(err)
	}
	return v.Number
}

func (u *upgradeRig) wantFailure(t *testing.T, id, reason string) {
	t.Helper()
	got := u.failures(t, id)
	if len(got) != 1 || !failureIs(t, got[0], reason, u.targetNumber(t)) {
		t.Errorf("failure events %v, want one with %q and version %d", got, reason, u.targetNumber(t))
	}
}

// undisturbed runs the case once and returns the steps the worker did.
func (u *upgradeRig) undisturbed(t *testing.T) []string {
	t.Helper()
	sbx := u.prepare(t)
	u.accept(t)
	probe := &startProbe{at: -1}
	u.attempt(t, sbx, probe, lifecycle.Options{})
	u.pinnedTo(t, sbx.ID, u.newV)
	return slices.Clone(probe.steps)
}

// TestUpgradeLive (U1, U3, U5): a running sandbox gets the new set in place. What the
// new version no longer passes is gone (a variable, a file, the git helper), the pin
// moves only now that the node answered, the VM is never stopped, started or reset,
// the ingress stays open, and the user's own files stay.
func TestUpgradeLive(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	before, _ := u.nodes["node-a"].Node.Environment(sbx.ID)
	if got := u.sandbox(t, u.own, sbx.ID); *got.EnvironmentVersionID != u.oldV {
		t.Fatal("the sandbox is not on the old version before the upgrade")
	}
	u.accept(t)
	if got := u.sandbox(t, u.own, sbx.ID); *got.EnvironmentVersionID != u.oldV {
		t.Fatal("the accept moved the pin of a running sandbox: only the node's answer does")
	}
	probe := &startProbe{at: -1}
	u.attempt(t, sbx, probe, lifecycle.Options{})
	u.pinnedTo(t, sbx.ID, u.newV)
	after, _ := u.nodes["node-a"].Node.Environment(sbx.ID)
	if after.Revision <= before.Revision {
		t.Fatalf("revision %d after, %d before", after.Revision, before.Revision)
	}
	if _, old := after.Files[upgradeOld.file]; old || len(after.Env) != 2 || after.GitCredentials {
		t.Errorf("something of the old set is left: %d variables, old file %v, git %v", len(after.Env), old, after.GitCredentials)
	}
	if f := u.failures(t, sbx.ID); len(f) != 0 {
		t.Errorf("a successful upgrade has events %v", f)
	}
	u.settle(t)
	u.pinnedTo(t, sbx.ID, u.newV)
}

// TestUpgradeCrashPoints (U2): the worker dies before and after every step. Whatever
// the node was told, a healthy server ends with the pin, the row and the VM telling
// one story, and the user's files are there.
func TestUpgradeCrashPoints(t *testing.T) {
	u := newUpgradeRig(t)
	steps := u.undisturbed(t)
	for _, want := range []string{stepBegin, stepApply, stepRecord} {
		if !slices.Contains(steps, want) {
			t.Fatalf("an upgrade did %q, which has no %q", steps, want)
		}
	}
	for i, step := range steps {
		for _, after := range []bool{false, true} {
			when := map[bool]string{false: "before", true: "after"}[after]
			t.Run(when+" "+step, func(t *testing.T) {
				sbx := u.prepare(t)
				u.accept(t)
				probe := &startProbe{at: i, after: after}
				u.attempt(t, sbx, probe, lifecycle.Options{})
				if !probe.dead {
					t.Fatalf("the worker lived: %q", probe.steps)
				}
				u.settle(t)
				u.consistent(t, sbx.ID)
			})
		}
	}
}

// TestUpgradeMarkerCatchesALostAnswer (U2): the worker dies after the node took the
// new set and before the row says so. The row's revision equals the VM's, and only
// the mark tells that the VM holds another version than the pin. The job that comes
// next is too late to be an upgrade, so the repair has to see it: the old set is back.
func TestUpgradeMarkerCatchesALostAnswer(t *testing.T) {
	u := newUpgradeRig(t)
	steps := u.undisturbed(t)
	sbx := u.prepare(t)
	u.accept(t)
	probe := &startProbe{at: slices.Index(steps, stepApply), after: true}
	u.attempt(t, sbx, probe, lifecycle.Options{})
	if !probe.dead {
		t.Fatal("the worker lived")
	}
	row := u.sandbox(t, u.own, sbx.ID)
	env, _ := u.nodes["node-a"].Node.Environment(sbx.ID)
	if row.EnvApplyingVersionID == nil || *row.EnvironmentVersionID != u.oldV || env.Revision != uint64(row.EnvironmentRevision) ||
		env.Env["FROM"] != upgradeNew.from {
		t.Fatalf("the case is not the one meant: marker %v, revision %d against %d, FROM=%q",
			row.EnvApplyingVersionID, env.Revision, row.EnvironmentRevision, env.Env["FROM"])
	}
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET payload = jsonb_set(payload, '{NotAfterMs}', '1') WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running')`)
	u.settle(t)
	u.pinnedTo(t, sbx.ID, u.oldV)
}

// TestUpgradeLateJobIsARepair: a job that begins after its time is not an upgrade.
// It repairs a stale VM like any job of its kind, and moves nothing for a healthy one.
func TestUpgradeLateJobIsARepair(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET payload = jsonb_set(payload, '{NotAfterMs}', '1') WHERE kind = 'sandbox.environment' AND state = 'queued'`)
	probe := &startProbe{at: -1}
	u.attempt(t, sbx, probe, lifecycle.Options{})
	u.pinnedTo(t, sbx.ID, u.oldV)
	if slices.Contains(probe.steps, stepApply) {
		t.Fatalf("a late job applied something: %q", probe.steps)
	}
	// A guest that lost its environment gets the old set back from the same late job.
	u.rebootGuest(t, sbx)
	u.accept(t)
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET payload = jsonb_set(payload, '{NotAfterMs}', '1') WHERE kind = 'sandbox.environment' AND state = 'queued'`)
	u.attempt(t, sbx, &startProbe{at: -1}, lifecycle.Options{})
	u.pinnedTo(t, sbx.ID, u.oldV)
}

// TestUpgradeNodeAnswers (U2): the node refuses, the answer is lost, or the link
// breaks, each with the way back open and shut. The pin stays and the old set is
// in force, or is put back by the repair; the sandbox is never stopped.
func TestUpgradeNodeAnswers(t *testing.T) {
	cases := []struct {
		name string
		// answer builds the worker's view of the node calls to ApplyEnvironment.
		answer func() func(step string, call func() error) error
		reason string
		// rollsBack is whether the worker itself puts the old set back.
		rollsBack bool
	}{
		{"refused", func() func(string, func() error) error {
			n := 0
			return func(step string, call func() error) error {
				if step == stepApply {
					if n++; n == 1 {
						return status.Error(codes.Internal, "no space left on device")
					}
				}
				return call()
			}
		}, db.UpgradeReasonFailed, true},
		{"answer lost", func() func(string, func() error) error {
			n := 0
			return func(step string, call func() error) error {
				if step == stepApply {
					if n++; n == 1 {
						_ = call()
						return status.Error(codes.Unavailable, "the link broke")
					}
				}
				return call()
			}
		}, db.UpgradeReasonUnavailable, true},
		{"answer lost and no way back", func() func(string, func() error) error {
			n := 0
			return func(step string, call func() error) error {
				if step == stepApply {
					if n++; n == 1 {
						_ = call()
					}
					return status.Error(codes.Unavailable, "the link broke")
				}
				return call()
			}
		}, db.UpgradeReasonUnavailable, false},
		{"link down", func() func(string, func() error) error { return unreachable(stepApply) }, db.UpgradeReasonUnavailable, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			u := newUpgradeRig(t)
			sbx := u.prepare(t)
			u.accept(t)
			u.attempt(t, sbx, &startProbe{at: -1, answer: c.answer()}, lifecycle.Options{})
			row := u.sandbox(t, u.own, sbx.ID)
			if row.State != db.StateReady || row.StopOperationID != nil || *row.EnvironmentVersionID != u.oldV {
				t.Fatalf("%s (%q), pinned to %s: the pin stays and the sandbox runs", row.State, row.ErrorReason, row.EnvironmentVersionID)
			}
			if c.rollsBack {
				u.pinnedTo(t, sbx.ID, u.oldV)
			} else if row.EnvApplyingVersionID == nil {
				t.Fatal("the way back is shut and nothing is marked")
			}
			if f := u.failures(t, sbx.ID); len(f) != 1 || !failureIs(t, f[0], c.reason, u.targetNumber(t)) {
				t.Errorf("failure events %v, want one with %q", f, c.reason)
			}
			// A healthy server puts the old set back, or upgrades; either is one story.
			u.settle(t)
			u.consistent(t, sbx.ID)
		})
	}
}

// TestUpgradeTimeLimit (U1, U2): a node that answers after the budget does not move
// the pin. The old set is put back, the mark ends with it.
func TestUpgradeTimeLimit(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	slow := true
	u.attempt(t, sbx, &startProbe{at: -1, answer: func(step string, call func() error) error {
		if step == stepApply && slow {
			slow = false
			time.Sleep(600 * time.Millisecond)
		}
		return call()
	}}, lifecycle.Options{UpgradeBudget: 300 * time.Millisecond})
	u.pinnedTo(t, sbx.ID, u.oldV)
	if f := u.failures(t, sbx.ID); len(f) != 1 {
		t.Errorf("failure events %v", f)
	}
}

// TestUpgradeRollbackScrubs: a rollback is a begin like any other, so it scrubs when
// the disk record says it must. The pinned version is safe for third parties (it
// passes nothing) and the target is not: after the forward call that took the
// target, the way back names the target's files in its scrub paths and they are
// gone in the VM. The forward call does not scrub.
func TestUpgradeRollbackScrubs(t *testing.T) {
	u := newUpgradeRig(t)
	old := upgradeOld
	old.safe = true
	sbx := u.prepareSets(t, old, upgradeNew)
	u.accept(t)
	n := 0
	u.attempt(t, sbx, &startProbe{at: -1, answer: func(step string, call func() error) error {
		if step == stepApply {
			if n++; n == 1 {
				_ = call() // the node took the target; the answer is lost
				return status.Error(codes.Unavailable, "the link broke")
			}
		}
		return call()
	}}, lifecycle.Options{})
	row := u.sandbox(t, u.own, sbx.ID)
	if *row.EnvironmentVersionID != u.oldV || row.State != db.StateReady || row.EnvApplyingVersionID != nil {
		t.Fatalf("pinned to %s, %s, mark %v", row.EnvironmentVersionID, row.State, row.EnvApplyingVersionID)
	}
	if len(u.applied) < 2 {
		t.Fatalf("%d apply calls, want the forward one and the way back", len(u.applied))
	}
	forward, back := u.applied[0], u.applied[len(u.applied)-1]
	if forward.GetScrub() {
		t.Error("the forward call scrubbed: the pinned version is the safe one")
	}
	if !back.GetScrub() || !slices.Contains(back.GetScrubPaths(), upgradeNew.file) {
		t.Errorf("the way back: scrub=%v, paths %q, want the target's file %q", back.GetScrub(), back.GetScrubPaths(), upgradeNew.file)
	}
	n0 := u.nodes["node-a"]
	if startExists(startHome(n0, sbx.ID, upgradeNew.file)) {
		t.Error("a file of the failed target is left in the VM")
	}
	env, _ := n0.Node.Environment(sbx.ID)
	if len(env.Env) != 0 || len(env.Files) != 0 || env.Revision != uint64(row.EnvironmentRevision) {
		t.Errorf("%d variables, %d files, revision %d against %d: the pinned version passes nothing",
			len(env.Env), len(env.Files), env.Revision, row.EnvironmentRevision)
	}
}

// TestUpgradeSlowPush: a job whose target is older than the pin (a slow push of a
// version that the sandbox has been moved past) leaves the pin, the mark, the
// revision and the VM alone.
func TestUpgradeSlowPush(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	u.attempt(t, sbx, &startProbe{at: -1}, lifecycle.Options{})
	u.pinnedTo(t, sbx.ID, u.newV)
	before := u.sandbox(t, u.own, sbx.ID)
	envBefore, _ := u.nodes["node-a"].Node.Environment(sbx.ID)

	payload, err := json.Marshal(db.EnvironmentPayload{
		NodeID: "node-a", Generation: before.LifecycleGeneration, Target: &u.oldV, NotAfterMs: time.Now().Add(time.Minute).UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := u.store.EnqueueJob(t.Context(), db.JobInput{
		Kind: db.JobEnvironment, OwnerID: u.own, SandboxID: &sbx.ID, Payload: string(payload),
	}); err != nil {
		t.Fatal(err)
	}
	probe := &startProbe{at: -1}
	u.attempt(t, sbx, probe, lifecycle.Options{})
	if slices.Contains(probe.steps, stepApply) || len(u.applied) != 0 {
		t.Fatalf("a job for an older version applied something: %q", probe.steps)
	}
	after := u.sandbox(t, u.own, sbx.ID)
	envAfter, _ := u.nodes["node-a"].Node.Environment(sbx.ID)
	if *after.EnvironmentVersionID != u.newV || after.EnvironmentRevision != before.EnvironmentRevision ||
		after.EnvApplyingVersionID != nil || envAfter.Revision != envBefore.Revision {
		t.Fatalf("pin %s, revision %d (was %d), mark %v, VM revision %d (was %d)", after.EnvironmentVersionID,
			after.EnvironmentRevision, before.EnvironmentRevision, after.EnvApplyingVersionID, envAfter.Revision, envBefore.Revision)
	}
}

// TestUpgradeOldGuest: a guest that predates ApplyEnvironment gets the pin and the
// next call carries the new variables.
func TestUpgradeOldGuest(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	u.attempt(t, sbx, &startProbe{at: -1, answer: func(step string, call func() error) error {
		if step == stepApply {
			return status.Error(codes.Unimplemented, "no such method")
		}
		return call()
	}}, lifecycle.Options{})
	row := u.sandbox(t, u.own, sbx.ID)
	if *row.EnvironmentVersionID != u.newV || row.EnvDelivery != db.EnvDeliveryCall || row.EnvApplyingVersionID != nil {
		t.Fatalf("pinned to %s, delivery %s, mark %v", row.EnvironmentVersionID, row.EnvDelivery, row.EnvApplyingVersionID)
	}
	if f := u.failures(t, sbx.ID); len(f) != 0 {
		t.Errorf("events %v", f)
	}
}

// TestUpgradeNodeWithoutFeature: a node that cannot apply environments leaves the
// sandbox on its version, with one event.
func TestUpgradeNodeWithoutFeature(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	u.environmentFeature(t, false)
	u.attempt(t, sbx, &startProbe{at: -1, oldNode: true}, lifecycle.Options{})
	row := u.sandbox(t, u.own, sbx.ID)
	if *row.EnvironmentVersionID != u.oldV || row.State != db.StateReady || row.EnvApplyingVersionID != nil {
		t.Fatalf("pinned to %s, %s, mark %v", row.EnvironmentVersionID, row.State, row.EnvApplyingVersionID)
	}
	u.wantFailure(t, sbx.ID, db.UpgradeReasonUnsupported)
}

// TestUpgradeStopDuringTheNodeCall (U5, U6): a stop accepted while the node call hangs
// is not held up by the upgrade: the call ends at its own limit, no way back is tried
// for a sandbox that is no longer running, and the stop completes.
func TestUpgradeStopDuringTheNodeCall(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	probe := &startProbe{at: -1}
	calls := 0
	probe.answer = func(step string, call func() error) error {
		if step != stepApply {
			return call()
		}
		calls++
		u.acceptStop(t, u.own, sbx.ID, false)
		time.Sleep(300 * time.Millisecond) // the call hangs until its limit
		return status.Error(codes.DeadlineExceeded, "the guest does not answer")
	}
	started := time.Now()
	u.attempt(t, sbx, probe, lifecycle.Options{UpgradeApplyTimeout: 300 * time.Millisecond})
	if took := time.Since(started); took > 10*time.Second {
		t.Fatalf("the attempt took %v", took)
	}
	if calls != 1 {
		t.Fatalf("%d apply calls: a sandbox that is stopping gets no way back", calls)
	}
	u.settle(t)
	u.off(t, sbx, false)
}

// TestUpgradeStoppedAfterAccept: a sandbox that stopped between the accept and its job
// is moved as a stopped one, and the next resume applies the new set by the disk record.
func TestUpgradeStoppedAfterAccept(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	// The stop is the next job, not the upgrade's: the order of the queue is not the test's.
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET run_after = now() + interval '1 hour' WHERE kind = 'sandbox.environment'`)
	u.stop(t, sbx.ID)
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET run_after = now() WHERE kind = 'sandbox.environment' AND state = 'queued'`)
	u.settle(t)
	row := u.sandbox(t, u.own, sbx.ID)
	if row.State != db.StateArchived || *row.EnvironmentVersionID != u.newV {
		t.Fatalf("%s, pinned to %s: the job of a stopped sandbox moves its pin", row.State, row.EnvironmentVersionID)
	}
	u.resume(t, sbx.ID)
	u.settle(t)
	env, _ := u.nodes["node-a"].Node.Environment(sbx.ID)
	if !maps.Equal(env.Env, upgradeNew.variables()) || env.GitCredentials || len(env.Files) != 1 || env.IngressHeld {
		t.Fatalf("after the resume: %d variables, git %v, %d files, held %v", len(env.Env), env.GitCredentials, len(env.Files), env.IngressHeld)
	}
	if !startExists(startHome(u.nodes["node-a"], sbx.ID, startPlanted)) {
		t.Error("the resume removed the user's key")
	}
}

// TestUpgradePoolKeepsToItsKind: with an environment pool the main loops never take
// a job of the pool's kind, and the pool takes nothing else.
func TestUpgradePoolKeepsToItsKind(t *testing.T) {
	u := newUpgradeRig(t)
	u.prepare(t)
	u.accept(t)
	w := genWorker(t, u.lifecycleEnv, u.store, u.mem, lifecycle.Options{
		Placer: u.sched, EnvironmentWorkers: 2, EnvironmentAccountMax: 2,
		Logger: slog.New(slog.NewTextHandler(u.logs, nil)),
	})
	if worked, err := w.ProcessNext(t.Context()); worked || err != nil {
		t.Fatalf("a main worker took the pool's job: worked=%v, %v", worked, err)
	}
	if n := u.count(t, `SELECT count(*) FROM jobs WHERE kind = 'sandbox.environment' AND state = 'queued'`); n != 1 {
		t.Fatalf("%d jobs left queued", n)
	}
	if worked, err := w.ProcessNextEnvironment(t.Context()); !worked || err != nil {
		t.Fatalf("the pool did not take its job: worked=%v, %v", worked, err)
	}
	if worked, _ := w.ProcessNextEnvironment(t.Context()); worked {
		t.Fatal("the pool worked with nothing queued")
	}
	// A job of another kind is the main workers'.
	pathProvision.prepare(t, u.startRig)
	if worked, err := w.ProcessNextEnvironment(t.Context()); worked || err != nil {
		t.Fatalf("the pool took a job of another kind: worked=%v, %v", worked, err)
	}
	if worked, err := w.ProcessNext(t.Context()); !worked || err != nil {
		t.Fatalf("a main worker did not take it: worked=%v, %v", worked, err)
	}
}

// TestUpgradePoolDrainsOneAccount (R1): the real loop, one account with 40 jobs, an
// allowance of 6 running at once and a poll of 15 s. A job that ends wakes the
// loop, so all 40 are done in a fraction of the poll, and never more than 6 run at
// the same time. Without the wake-up the loop sleeps the whole poll after the first
// six.
func TestUpgradePoolDrainsOneAccount(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	rsmExec(t, u.rsmEnv, `UPDATE jobs SET state = 'cancelled' WHERE state <> 'done'`)
	const jobs = 40
	for range jobs {
		if _, err := u.store.EnqueueJob(t.Context(), db.JobInput{
			Kind: db.JobEnvironment, OwnerID: u.own, SandboxID: &sbx.ID, Payload: `{"NodeID":"node-a"}`,
		}); err != nil {
			t.Fatal(err)
		}
	}
	var (
		mu                 sync.Mutex
		active, peak, done int
	)
	handler := func(ctx context.Context, _ db.Job, _ *lifecycle.Lease) error {
		mu.Lock()
		active++
		peak = max(peak, active)
		mu.Unlock()
		select {
		case <-time.After(100 * time.Millisecond):
		case <-ctx.Done():
		}
		mu.Lock()
		active--
		done++
		mu.Unlock()
		return nil
	}
	w := genWorker(t, u.lifecycleEnv, u.store, u.mem, lifecycle.Options{
		Placer: u.sched, JobPoll: 15 * time.Second,
		EnvironmentWorkers: 8, EnvironmentAccountMax: 6,
		Handlers: map[db.JobKind]lifecycle.Handler{db.JobEnvironment: handler},
		Logger:   slog.New(slog.NewTextHandler(u.logs, nil)),
	})
	ctx, cancel := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	go func() { ended <- w.Run(ctx) }()
	t.Cleanup(func() { cancel(); <-ended })

	start := time.Now()
	for time.Since(start) < 10*time.Second {
		mu.Lock()
		finished := done >= jobs
		mu.Unlock()
		if finished {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	defer mu.Unlock()
	if done < jobs {
		t.Fatalf("%d of %d jobs done after %v: the loop waited for its poll", done, jobs, time.Since(start))
	}
	if peak > 6 || peak < 2 {
		t.Fatalf("%d jobs at once, want between 2 and the allowance of 6", peak)
	}
}

// TestUpgradeJobWithoutTheGuard (R4, R5): a sandbox that other work holds does not
// hold a place of the pool for longer than a reconciliation item waits; the upgrade
// is a failure with the event `busy`, the pin stays, and the job is done. A job whose
// lease is lost writes nothing.
func TestUpgradeJobWithoutTheGuard(t *testing.T) {
	u := newUpgradeRig(t)
	sbx := u.prepare(t)
	u.accept(t)
	held, err := u.store.AcquireSandboxGuard(t.Context(), u.own, sbx.ID)
	if err != nil {
		t.Fatal(err)
	}
	released := false
	release := func() {
		if !released {
			released = true
			held.Release(context.WithoutCancel(t.Context()))
		}
	}
	t.Cleanup(release)
	started := time.Now()
	u.attempt(t, sbx, &startProbe{at: -1}, lifecycle.Options{ReapGuardWait: 300 * time.Millisecond})
	if took := time.Since(started); took > 5*time.Second {
		t.Fatalf("the job waited %v for a guard", took)
	}
	release()
	if row := u.sandbox(t, u.own, sbx.ID); *row.EnvironmentVersionID != u.oldV {
		t.Fatal("the pin moved without the guard")
	}
	u.wantFailure(t, sbx.ID, db.UpgradeReasonBusy)
	if n := u.count(t, `SELECT count(*) FROM jobs WHERE kind = 'sandbox.environment' AND state IN ('queued', 'running')`); n != 0 {
		t.Fatalf("%d jobs left: the job must end, the request has counted it", n)
	}
}
