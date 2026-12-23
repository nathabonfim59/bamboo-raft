package db_test

// populate00023 is the shared fixture of the migration upgrade tests of
// Phase 4: a database as a server at migration version 23 holds it, with plain
// SQL rows in every table that a deployed install fills, so a migration after
// it is proven against real data (a dogfood server upgrades with real rows).
// Later migrations extend it, never copy it: add rows in populate00023 and
// checks in verifyThroughStore.

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

// populatedCommand is one detached command row of the fixture.
type populatedCommand struct {
	id        string
	processID uint32
	status    db.CommandStatus
}

// populated describes the rows populate00023 wrote.
type populated struct {
	ownerA, ownerB uuid.UUID
	// sandboxes maps a state (and "deleted", "other") to a sandbox id.
	sandboxes map[string]string
	// detached maps a status to the detached command of the "running" sandbox.
	detached map[string]populatedCommand
	// webhookID, savedSnapshotID and deletionID name rows read back later.
	webhookID       string
	savedSnapshotID uuid.UUID
	deletionID      string
	// goodGenerationID is the good generation of the "running" sandbox.
	goodGenerationID uuid.UUID
}

// populatedTables are the tables the fixture fills and the upgrade must keep.
var populatedTables = []string{
	"accounts", "nodes", "sandboxes", "sandbox_events", "command_process_counters",
	"command_records", "snapshots", "saved_snapshots", "snapshot_shares", "vm_evictions",
	"jobs", "stop_operations", "deletion_operations", "webhooks", "webhook_deliveries",
	"hosted_ports", "raw_ports",
}

// populatedCounts counts the rows of every fixture table.
func populatedCounts(t *testing.T, s *db.Store) map[string]int64 {
	t.Helper()
	out := make(map[string]int64, len(populatedTables))
	for _, table := range populatedTables {
		out[table] = count(t, s, "SELECT count(*) FROM "+table)
	}
	return out
}

// populateHex returns n (at most 32) lowercase hex digits. They are the last
// ones of a version 7 id, its random part: the first ones are the time, which
// two calls in a row can share.
func populateHex(n int) string {
	return strings.ReplaceAll(uuid.NewV7().String(), "-", "")[32-n:]
}

// populate00023 rolls the schema back to migration 00023 and writes the rows.
// It leaves the database at that version; the caller upgrades it.
func populate00023(t *testing.T, s *db.Store) *populated {
	t.Helper()
	if _, err := phase1Provider(t, s).DownTo(t.Context(), 23); err != nil {
		t.Fatalf("down to 23: %v", err)
	}
	if version := phase1SchemaVersion(t, s); version != 23 {
		t.Fatalf("the fixture starts at version %d, want 23", version)
	}
	exec := func(label, sql string, args ...any) {
		t.Helper()
		if _, err := s.Pool().Exec(t.Context(), sql, args...); err != nil {
			t.Fatalf("populate %s: %v", label, err)
		}
	}

	fx := &populated{
		ownerA:    uuid.NewV7(),
		ownerB:    uuid.NewV7(),
		sandboxes: map[string]string{},
		detached:  map[string]populatedCommand{},
	}
	exec("accounts", `INSERT INTO accounts (id, name) VALUES ($1, 'fixture-a'), ($2, 'fixture-b')`, fx.ownerA, fx.ownerB)
	exec("nodes", `
		INSERT INTO nodes (id, cpu_model, qemu_version, default_image, total_vcpus, total_memory_mib,
			total_disk_gib, reserved_vcpus, reserved_memory_mib, reserved_disk_gib, features)
		VALUES ('node-a', 'cpu', '9.2', 'img', 32, 32768, 1000, 4, 4096, 40, '{guest_calls,health}'),
		       ('node-b', 'cpu', '9.2', 'img', 32, 32768, 1000, 0, 0, 0, '{}')`)

	// A sandbox in every state, a deleted one and one of the other account.
	states := []string{"init", "provisioning", "provisioned", "cloning", "ready", "idle",
		"running", "archiving", "archived", "error", "cancelled"}
	for _, state := range states {
		id := ids.Sandbox()
		fx.sandboxes[state] = id
		var node any = "node-a"
		if state == "init" {
			node = nil
		}
		exec("sandbox "+state, `
			INSERT INTO sandboxes (id, owner_id, state, machine_type, name, labels, env_sealed, node_id,
				reserved_vcpus, reserved_memory_mib, reserved_disk_gib,
				desired_vcpus, desired_memory_mib, desired_disk_gib, subdomain, stopped_at, error_reason)
			VALUES ($1, $2, $3, 'default', $4, '{"team": "fixture"}', '\x0102', $5,
				1, 1024, 10, 1, 1024, 10, $6,
				CASE WHEN $3 = 'archived' THEN now() - interval '1 hour' END,
				CASE WHEN $3 IN ('error', 'cancelled') THEN 'fixture failure' ELSE '' END)`,
			id, fx.ownerA, state, "fx "+state, node, "fx-"+state)
	}
	fx.sandboxes["deleted"] = ids.Sandbox()
	exec("sandbox deleted", `
		INSERT INTO sandboxes (id, owner_id, state, name, node_id, deleted_at)
		VALUES ($1, $2, 'ready', 'fx deleted', 'node-a', now() - interval '2 hours')`, fx.sandboxes["deleted"], fx.ownerA)
	fx.sandboxes["other"] = ids.Sandbox()
	exec("sandbox other", `
		INSERT INTO sandboxes (id, owner_id, state, name, node_id)
		VALUES ($1, $2, 'ready', 'fx other', 'node-b')`, fx.sandboxes["other"], fx.ownerB)

	// Detached commands of every status, with the counter a server leaves.
	running := fx.sandboxes["running"]
	exec("counter", `INSERT INTO command_process_counters (sandbox_id, last_process_id) VALUES ($1, 8)`, running)
	detached := []struct {
		status string
		code   *int32
		signal *string
		ends   bool
	}{
		{"starting", nil, nil, false},
		{"running", nil, nil, false},
		{"exited", new(int32(0)), nil, true},
		{"timed_out", new(int32(124)), nil, true},
		{"killed", nil, new("SIGKILL"), true},
		{"failed", nil, nil, true},
		{"lost", nil, nil, false},
		{"exited2", new(int32(2)), nil, true},
	}
	for i, d := range detached {
		status := strings.TrimSuffix(d.status, "2")
		id := ids.New("cmd_", 12)
		var finished any
		if d.ends {
			finished = time.Now().Add(-time.Duration(8-i) * time.Minute)
		}
		exec("command "+d.status, `
			INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status, pid,
				exit_code, signal, started_at, finished_at, stdout_bytes, stderr_bytes, output_truncated)
			VALUES ($1, $2, $3, $4, 'detached', $5, $6, $7, $8, $9, now() - interval '1 day', $10, $11, $12, $13)`,
			id, fx.ownerA, running, i+1, "run "+d.status, status, 100+i, d.code, d.signal, finished,
			int64(i*10), int64(i), status == "lost")
		fx.detached[d.status] = populatedCommand{id: id, processID: uint32(i + 1), status: db.CommandStatus(status)}
	}
	idle := fx.sandboxes["idle"]
	exec("counter idle", `INSERT INTO command_process_counters (sandbox_id, last_process_id) VALUES ($1, 1)`, idle)
	exec("command idle", `
		INSERT INTO command_records (id, owner_id, sandbox_id, process_id, mode, command, status, pid)
		VALUES ($1, $2, $3, 1, 'detached', 'sleep 100', 'running', 7)`, ids.New("cmd_", 12), fx.ownerA, idle)

	// Snapshot chains: base and incremental completed, one failed; one pending
	// on another sandbox.
	chain := uuid.NewV7()
	generations := make([]uuid.UUID, 3)
	for gen := range generations {
		generations[gen] = uuid.NewV7()
		kind, status := "incremental", "completed"
		if gen == 0 {
			kind = "base"
		}
		if gen == 2 {
			status = "failed"
		}
		manifest := fmt.Sprintf("snapshots/%s/%d", chain, gen)
		if status == "completed" {
			exec(fmt.Sprintf("snapshot %d", gen), `
				INSERT INTO snapshots (id, owner_id, sandbox_id, chain_id, generation, kind, status, manifest_key,
					node_id, image, disk_bytes, chunks, chunks_uploaded, bytes_uploaded, content_bytes, frozen,
					cut_at, completed_at, deadline_at)
				VALUES ($1, $2, $3, $4, $5, $6, 'completed', $7, 'node-a', 'img', 1073741824, 100, 10, 1048576,
					536870912, true, now() - interval '1 hour', now() - interval '59 minutes', now() + interval '1 hour')`,
				generations[gen], fx.ownerA, running, chain, gen, kind, manifest)
			continue
		}
		exec(fmt.Sprintf("snapshot %d", gen), `
			INSERT INTO snapshots (id, owner_id, sandbox_id, chain_id, generation, kind, status, manifest_key,
				node_id, error, deadline_at)
			VALUES ($1, $2, $3, $4, $5, $6, 'failed', $7, 'node-a', 'fixture failure', now() + interval '1 hour')`,
			generations[gen], fx.ownerA, running, chain, gen, kind, manifest)
	}
	exec("snapshot pending", `
		INSERT INTO snapshots (id, owner_id, sandbox_id, chain_id, generation, kind, status, manifest_key, node_id, deadline_at)
		VALUES ($1, $2, $3, $4, 0, 'base', 'pending', 'snapshots/pending/0', 'node-a', now() + interval '10 minutes')`,
		uuid.NewV7(), fx.ownerA, idle, uuid.NewV7())

	// Saved snapshots (generation-backed and node-local), a share, evictions.
	fx.savedSnapshotID = uuid.NewV7()
	exec("saved snapshot", `
		INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, machine_type, generation_id, ready_at)
		VALUES ($1, $2, 'fixture-save', $3, 'ready', $4, 'default', $5, now())`,
		fx.savedSnapshotID, fx.ownerA, running, "snap-"+populateHex(32), generations[1])
	exec("saved snapshot local", `
		INSERT INTO saved_snapshots (id, owner_id, name, sandbox_id, status, artifact_id, machine_type, node_id, disk_gib)
		VALUES ($1, $2, 'fixture-local', $3, 'ready', $4, 'default', 'node-a', 51)`,
		uuid.NewV7(), fx.ownerA, running, "snap-"+populateHex(32))
	exec("share", `
		INSERT INTO snapshot_shares (id, owner_id, name, code_sha256, code_prefix)
		VALUES ($1, $2, 'fixture-save', decode(repeat('ab', 32), 'hex'), 'bsh_ab')`, "shr_"+populateHex(32), fx.ownerA)
	exec("evictions", `
		INSERT INTO vm_evictions (id, node_id, sandbox_id, reason, done_at)
		VALUES ($1, 'node-b', $3, 'resumed_elsewhere', NULL), ($2, 'node-b', $4, 'node_lost', now())`,
		uuid.NewV7(), uuid.NewV7(), running, fx.sandboxes["archived"])

	// The columns of 00023: a disk that is the only copy, and a good generation.
	exec("kept_disk_unsaved", `UPDATE sandboxes SET kept_disk_unsaved = true WHERE id = $1`, fx.sandboxes["archived"])
	fx.goodGenerationID = generations[1]
	exec("good_generation_id", `UPDATE sandboxes SET good_generation_id = $2 WHERE id = $1`, running, fx.goodGenerationID)

	// Jobs in every state, stop operations, events, deletions.
	for _, state := range []string{"queued", "running", "done", "failed", "cancelled"} {
		exec("job "+state, `
			INSERT INTO jobs (id, kind, owner_id, sandbox_id, payload, state, attempts, leased_by, leased_until, lease_token)
			VALUES ($1::uuid, 'sandbox.provision', $2, $3, '{"fixture": true}', $4::text, 1,
				CASE WHEN $4::text = 'running' THEN 'worker-1' ELSE '' END,
				CASE WHEN $4::text = 'running' THEN now() + interval '1 minute' END,
				CASE WHEN $4::text = 'running' THEN $1::uuid END)`,
			uuid.NewV7(), fx.ownerA, running, state)
	}
	exec("stop operations", `
		INSERT INTO stop_operations (id, owner_id, sandbox_id, status, ended_at, node_id)
		VALUES ($1, $3, $4, 'completed', now(), 'node-a'),
		       ($2, $3, $5, 'pending', NULL, 'node-a')`,
		"stop_"+populateHex(16), "stop_"+populateHex(16), fx.ownerA, fx.sandboxes["archived"], fx.sandboxes["archiving"])
	for i, kind := range []string{"sandbox.ready", "sandbox.stopped", "sandbox.error"} {
		exec("event "+kind, `
			INSERT INTO sandbox_events (sandbox_id, owner_id, type, data, webhook_fanout_at)
			VALUES ($1, $2, $3, '{"fixture": true}', CASE WHEN $4 THEN now() END)`, running, fx.ownerA, kind, i < 2)
	}
	fx.deletionID = "bdop_" + populateHex(32)
	exec("deletion operations", `
		INSERT INTO deletion_operations (id, owner_id, kind, target_id, reason, status, stage, completed_at)
		VALUES ($1, $3, 'sandbox', $4, 'explicit', 'completed', 'completed', now()),
		       ($2, $3, 'snapshot', $5, 'explicit', 'processing', 'removing', NULL)`,
		fx.deletionID, "bdop_"+populateHex(32), fx.ownerA, fx.sandboxes["deleted"], generations[0].String())

	// Webhooks, deliveries, hosted and raw ports.
	fx.webhookID = "wh_" + populateHex(24)
	exec("webhook", `
		INSERT INTO webhooks (id, owner_id, name, url, events, secret_sealed)
		VALUES ($1, $2, 'fixture hook', 'https://hooks.example.test/fixture', '{sandbox.ready,sandbox.stopped}', '\x00112233')`,
		fx.webhookID, fx.ownerA)
	for i, status := range []string{"pending", "delivered", "failed"} {
		exec("delivery "+status, `
			INSERT INTO webhook_deliveries (id, webhook_id, owner_id, event_id, event_type, payload, status, attempt)
			VALUES ($1, $2, $3, $4, 'sandbox.ready', '{}', $5, $6)`,
			"evt_"+populateHex(32), fx.webhookID, fx.ownerA, 1000+i, status, i)
	}
	exec("hosted ports", `
		INSERT INTO hosted_ports (owner_id, sandbox_id, port, title, public, token_sha256, token_epoch, hidden_at)
		VALUES ($1, $2, 3000, 'web', false, decode(repeat('cd', 32), 'hex'), 1, NULL),
		       ($1, $2, 8080, NULL, true, NULL, 2, now())`, fx.ownerA, running)
	exec("raw ports", `
		INSERT INTO raw_ports (owner_id, sandbox_id, guest_port, protocol)
		VALUES ($1, $2, 5432, 'tcp')`, fx.ownerA, running)
	return fx
}

// verifyThroughStore reads the fixture back through the Store, which checks the
// upgraded schema against the code, not only against row counts.
func (fx *populated) verifyThroughStore(t *testing.T, s *db.Store) {
	t.Helper()
	ctx := t.Context()
	for state, id := range fx.sandboxes {
		if state == "deleted" {
			if _, err := s.Sandbox(ctx, fx.ownerA, id); err == nil {
				t.Fatalf("deleted sandbox reads as live")
			}
			continue
		}
		owner := fx.ownerA
		if state == "other" {
			owner = fx.ownerB
			state = "ready"
		}
		sbx, err := s.Sandbox(ctx, owner, id)
		if err != nil || string(sbx.State) != state {
			t.Fatalf("sandbox %s (%s): %+v %v", id, state, sbx, err)
		}
	}
	if kept, err := s.Sandbox(ctx, fx.ownerA, fx.sandboxes["archived"]); err != nil || !kept.KeptDiskUnsaved {
		t.Fatalf("the only copy of a disk is no longer marked: %+v %v", kept, err)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE kept_disk_unsaved`); n != 1 {
		t.Fatalf("%d sandboxes with an unsaved kept disk, want 1", n)
	}
	if n := count(t, s, `SELECT count(*) FROM sandboxes WHERE id = $1 AND good_generation_id = $2`,
		fx.sandboxes["running"], fx.goodGenerationID); n != 1 {
		t.Fatal("the good generation is lost")
	}
	for status, want := range fx.detached {
		rec, err := s.CommandRecord(ctx, fx.ownerA, fx.sandboxes["running"], want.processID)
		if err != nil || rec.CommandID != want.id || rec.Status != want.status || rec.Mode != db.CommandModeDetached ||
			rec.ProcessID != want.processID || rec.Command != "run "+status {
			t.Fatalf("command %s: %+v %v", status, rec, err)
		}
		if rec.Captured || rec.NodeStatus != "" || rec.StoredStdout != 0 || rec.StoredStderr != 0 || rec.OutputCompleteAt != nil {
			t.Fatalf("command %s claims captured output: %+v", status, rec)
		}
		byID, err := s.CommandByID(ctx, fx.ownerA, fx.sandboxes["running"], want.id)
		if err != nil || byID.ProcessID != want.processID {
			t.Fatalf("command %s by id: %+v %v", status, byID, err)
		}
	}
	// History lists every command but the one that is still starting.
	page, next, err := s.CommandHistory(ctx, fx.ownerA, db.CommandHistoryParams{SandboxID: fx.sandboxes["running"], Limit: 100})
	if err != nil || len(page) != len(fx.detached)-1 || next != nil {
		t.Fatalf("history of the upgraded sandbox: %d rows, next %v, %v", len(page), next, err)
	}
	if events, err := s.SandboxEvents(ctx, fx.ownerA, fx.sandboxes["running"], 10); err != nil || len(events) != 3 {
		t.Fatalf("events: %d %v", len(events), err)
	}
	if ports, err := s.HostedPorts(ctx, fx.ownerA, fx.sandboxes["running"]); err != nil || len(ports) == 0 {
		t.Fatalf("hosted ports: %d %v", len(ports), err)
	}
	if ports, err := s.RawPorts(ctx, fx.ownerA, fx.sandboxes["running"]); err != nil || len(ports) != 1 {
		t.Fatalf("raw ports: %d %v", len(ports), err)
	}
	if hooks, err := s.Webhooks(ctx, fx.ownerA); err != nil || len(hooks) != 1 || hooks[0].ID != fx.webhookID {
		t.Fatalf("webhooks: %+v %v", hooks, err)
	}
	if saved, err := s.SavedSnapshot(ctx, fx.ownerA, fx.savedSnapshotID); err != nil || saved.ID != fx.savedSnapshotID {
		t.Fatalf("saved snapshot: %+v %v", saved, err)
	}
	if op, err := s.DeletionOperation(ctx, fx.ownerA, fx.deletionID); err != nil || op.Status != db.DeletionCompleted {
		t.Fatalf("deletion operation: %+v %v", op, err)
	}
	if open, err := s.OpenEvictions(ctx, "node-b"); err != nil || len(open) != 1 {
		t.Fatalf("open evictions: %d %v", len(open), err)
	}
	if node, err := s.Node(ctx, "node-a"); err != nil || !node.Has(db.FeatureGuestCalls) || node.Has("command_output") {
		t.Fatalf("node-a: %+v %v", node, err)
	}
	// The one open collector query works on upgraded nodes: none has the feature.
	if gaps, err := s.CollectorGaps(ctx, time.Minute, time.Hour); err != nil || len(gaps) != 0 {
		t.Fatalf("collector gaps on upgraded nodes: %+v %v", gaps, err)
	}
	// Environments (00025): the tables are empty after an upgrade, and an
	// upgraded account gets its base on first use.
	if n := count(t, s, `SELECT count(*) FROM environments`); n != 0 {
		t.Fatalf("%d environments right after the upgrade", n)
	}
	if envs, err := s.ListEnvironments(ctx, fx.ownerA); err != nil || len(envs) != 1 || envs[0].Name != "base" || !envs[0].IsDefault {
		t.Fatalf("environments of an upgraded account: %+v %v", envs, err)
	}
}
