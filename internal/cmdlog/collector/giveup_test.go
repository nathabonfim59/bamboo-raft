package collector

// The output of every captured command ends: the sweep that gives up what a
// node will not deliver (cmdlog.GiveUp), together with a collector, a node and
// the reader of the history API. E1 to E5 are the rules the feature has to
// keep:
//
//	E1 every captured command's output is complete in the end;
//	E2 no byte a node still holds is given up;
//	E3 a delivery after that is acknowledged and dropped;
//	E4 the sweep and a collector at the same moment: one wins;
//	E5 the first final status stays, and truncated means that something is or
//	   may be missing.
//
// Every scenario runs on memIndex and, with BBRAFT_TEST_DATABASE_URL, on
// Postgres.

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/outsegment"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	// old is past both age limits: the grace, and the grace after the longest
	// timeout.
	old       = 30 * time.Hour
	otherNode = "node-b"
)

// sweepNode is the fake node as the sweep dials it.
type sweepNode struct{ nodev1.NodeClient }

func (sweepNode) Close() error { return nil }

// sweeper returns the sweep over the index. testNode is the fake node; any other
// node can't be reached.
func (e *env) sweeper() *cmdlog.GiveUp {
	e.t.Helper()
	g, err := cmdlog.NewGiveUp(cmdlog.GiveUpOptions{
		Store: e.ix, FreshWithin: 90 * time.Second,
		Dial: func(node string) (cmdlog.GiveUpNode, error) {
			if node != testNode {
				return nil, errors.New("no link")
			}
			client, err := e.node()
			return sweepNode{client}, err
		},
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return g
}

// sweepNow is one round, which is enough for a node that can be asked.
func (e *env) sweepNow() cmdlog.GiveUpResult {
	e.t.Helper()
	res, err := e.sweeper().Round(e.t.Context(), cmdlog.SweepParams{})
	if err != nil {
		e.t.Fatalf("round: %v", err)
	}
	return res
}

// sweepConfirmed is rounds over the time it takes to believe that a node is
// away or deleted.
func (e *env) sweepConfirmed() (ended int) {
	e.t.Helper()
	g, now := e.sweeper(), time.Now()
	for at := time.Duration(0); at <= cmdlog.DefaultConfirmAway; at += 5 * time.Minute {
		res, err := g.Round(e.t.Context(), cmdlog.SweepParams{Now: now.Add(at)})
		if err != nil {
			e.t.Fatalf("round: %v", err)
		}
		ended += res.Ended
	}
	return ended
}

// logs reads a stream to its end as the history API does, and fails when the
// answers never say done. skipped is the number of bytes that were not kept.
func (e *env) logsOf(owner uuid.UUID, sandbox, command string, stream db.OutputStream) (data []byte, skipped int64) {
	e.t.Helper()
	rd, err := reader.New(reader.Config{Store: e.ix, Objects: e.mem})
	if err != nil {
		e.t.Fatal(err)
	}
	var offset int64
	for range 1000 {
		res, err := rd.Read(e.t.Context(), owner, sandbox, command, stream, offset, reader.MaxRead)
		if err != nil {
			e.t.Fatalf("read at %d: %v", offset, err)
		}
		data, skipped = append(data, res.Data...), skipped+res.Offset-offset
		if res.Done {
			if res.Next() != res.Size || res.Size != int64(len(data))+skipped {
				e.t.Fatalf("done at %d, size %d, with %d bytes and %d skipped", res.Next(), res.Size, len(data), skipped)
			}
			return data, skipped
		}
		if res.Next() == offset {
			e.t.Fatalf("the logs stop at %d without done", offset)
		}
		offset = res.Next()
	}
	e.t.Fatal("the logs never end")
	return nil, 0
}

// store appends a segment as a collector does.
func (e *env) store(sandbox, command string, stream db.OutputStream, from int64, raw []byte) error {
	e.t.Helper()
	encoded, err := outsegment.Encode(raw)
	if err != nil {
		e.t.Fatal(err)
	}
	_, err = e.ix.AppendSegment(e.t.Context(), db.AppendSegmentParams{
		SandboxID: sandbox, CommandID: command, Stream: stream, Start: from, End: from + int64(len(raw)),
		Kind: db.SegmentData, Inline: encoded, Limits: db.OutputLimits{HourlyBudget: -1},
	})
	return err
}

// finish ends a command's output as a collector does.
func (e *env) finish(sandbox, command string, size int64) error {
	_, err := e.ix.FinishOutput(e.t.Context(), db.FinishOutputParams{
		SandboxID: sandbox, CommandID: command, NodeStatus: "exited",
		Observation: db.CommandObservation{Status: db.CommandExited, ExitCode: new(int32(0)), StdoutBytes: size},
	})
	return err
}

// exited is what the API records of a command that ended.
func exited(stdout, stderr int64) db.CommandObservation {
	return db.CommandObservation{Status: db.CommandExited, ExitCode: new(int32(3)), StdoutBytes: stdout, StderrBytes: stderr}
}

// TestFinishKeepsFirstStatus (E5): the end the collector brings does not change a
// status that is final, and truncation stays.
func TestFinishKeepsFirstStatus(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := ix.sandbox(own)
		id := ix.command(own, sb, true)
		ix.observe(id, db.CommandObservation{Status: db.CommandLost, OutputTruncated: true})
		if err := e.finish(sb, id, 0); err != nil {
			t.Fatal(err)
		}
		rec := ix.record(id)
		if rec.Status != db.CommandLost || rec.ExitCode != nil || !rec.OutputTruncated || rec.NodeStatus != "exited" || rec.OutputCompleteAt == nil {
			t.Errorf("record: %+v, want lost, no exit, truncated, node status exited, complete", rec)
		}
	})
}

// TestE1EveryCapturedCommandEnds: whatever died, the logs say done in the end, what
// is missing is a gap with reason lost, and the status is what was known.
func TestE1EveryCapturedCommandEnds(t *testing.T) {
	away := func(e *env) { e.ix.setNode(testNode, 25*time.Hour, true) }
	for _, tc := range []struct {
		name    string
		mode    db.CommandMode
		prepare func(e *env, sandbox, id string) // the command's row is there
		sweep   func(e *env) int                 // nil: the row is complete without
		status  db.CommandStatus
		stdout  string
		lost    [2]int64
		// whole: nothing is missing.
		whole bool
	}{
		{name: "start refused, sync", mode: db.CommandModeSync, status: db.CommandFailed, whole: true,
			prepare: func(e *env, _, id string) { e.ix.observe(id, db.CommandObservation{Status: db.CommandFailed}) }},
		{name: "start refused, stream", mode: db.CommandModeStream, status: db.CommandFailed, whole: true,
			prepare: func(e *env, _, id string) { e.ix.observe(id, db.CommandObservation{Status: db.CommandFailed}) }},
		{name: "start refused, detached", mode: db.CommandModeDetached, status: db.CommandFailed, whole: true,
			prepare: func(e *env, _, id string) { e.ix.observe(id, db.CommandObservation{Status: db.CommandFailed}) }},

		// The call never reached the node: the link was down before Exec, the api
		// process was killed or the client left between the insert and Exec.
		{name: "never called, node connected", mode: db.CommandModeSync, sweep: sweepOnce, status: db.CommandLost},
		{name: "never called, stream", mode: db.CommandModeStream, sweep: sweepOnce, status: db.CommandLost},
		{name: "never called, process", mode: db.CommandModeProcess, sweep: sweepOnce, status: db.CommandLost},
		{name: "never called, node away", mode: db.CommandModeSync, sweep: (*env).sweepConfirmed, status: db.CommandLost,
			prepare: func(e *env, _, _ string) { away(e) }},

		{name: "journal gone on a connected node", mode: db.CommandModeSync, sweep: sweepOnce,
			status: db.CommandExited, stdout: "some", lost: [2]int64{96, 7},
			prepare: func(e *env, sb, id string) {
				e.mustStore(sb, id, "some")
				e.ix.observe(id, exited(100, 7))
			}},
		{name: "journal gone, everything was stored", mode: db.CommandModeDetached, sweep: sweepOnce,
			status: db.CommandExited, stdout: "all", whole: true,
			prepare: func(e *env, sb, id string) {
				e.mustStore(sb, id, "all")
				e.ix.observe(id, exited(3, 0))
			}},
		{name: "journal gone while it ran", mode: db.CommandModeStream, sweep: sweepOnce, status: db.CommandLost, stdout: "some",
			prepare: func(e *env, sb, id string) {
				e.mustStore(sb, id, "some")
				e.ix.observe(id, db.CommandObservation{Status: db.CommandRunning})
			}},
		{name: "more stored than the api counted", mode: db.CommandModeSync, sweep: sweepOnce,
			status: db.CommandExited, stdout: "some more", whole: true,
			prepare: func(e *env, sb, id string) {
				e.mustStore(sb, id, "some more")
				e.ix.observe(id, exited(4, 0))
			}},
		{name: "a command without output", mode: db.CommandModeSync, sweep: sweepOnce, status: db.CommandExited, whole: true,
			prepare: func(e *env, _, id string) { e.ix.observe(id, exited(0, 0)) }},

		{name: "node away", mode: db.CommandModeSync, sweep: (*env).sweepConfirmed,
			status: db.CommandExited, lost: [2]int64{100, 7},
			prepare: func(e *env, _, id string) { e.ix.observe(id, exited(100, 7)); away(e) }},
		{name: "node connected without command_output for a day", mode: db.CommandModeSync, sweep: (*env).sweepConfirmed,
			status: db.CommandExited, lost: [2]int64{100, 0},
			prepare: func(e *env, _, id string) {
				e.ix.observe(id, exited(100, 0))
				e.ix.setNode(testNode, 25*time.Hour, false)
			}},
		{name: "node deleted", mode: db.CommandModeSync, sweep: (*env).sweepConfirmed,
			status: db.CommandExited, lost: [2]int64{100, 0},
			prepare: func(e *env, _, id string) { e.ix.observe(id, exited(100, 0)); e.ix.deleteNode(testNode) }},
		{name: "node deleted, detached still running", mode: db.CommandModeDetached, sweep: (*env).sweepConfirmed,
			status: db.CommandLost, stdout: "some",
			prepare: func(e *env, sb, id string) {
				e.mustStore(sb, id, "some")
				e.ix.observe(id, db.CommandObservation{Status: db.CommandRunning})
				e.ix.deleteNode(testNode)
			}},
		{name: "node deleted, detached never confirmed", mode: db.CommandModeDetached, sweep: (*env).sweepConfirmed,
			status: db.CommandLost, prepare: func(e *env, _, _ string) { e.ix.deleteNode(testNode) }},
		{name: "sandbox moved while the old node is away", mode: db.CommandModeSync, sweep: (*env).sweepConfirmed,
			status: db.CommandExited, lost: [2]int64{100, 0},
			prepare: func(e *env, sb, id string) {
				e.ix.observe(id, exited(100, 0))
				e.ix.setNode(otherNode, 0, true)
				e.ix.move(sb, otherNode)
				away(e)
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := ix.sandbox(own)
				id := ix.start(own, sb, tc.mode)
				if tc.prepare != nil {
					tc.prepare(e, sb, id)
				}
				ix.age(id, old)
				if tc.sweep != nil {
					if ended := tc.sweep(e); ended != 1 {
						t.Errorf("%d commands ended, want 1", ended)
					}
				}
				rec := ix.record(id)
				if rec.OutputCompleteAt == nil {
					t.Fatalf("the output is not complete: %+v", rec)
				}
				if rec.Status != tc.status || rec.OutputTruncated != !tc.whole || rec.NodeStatus != "" {
					t.Errorf("status %s truncated %t node status %q, want %s %t and none", rec.Status, rec.OutputTruncated, rec.NodeStatus, tc.status, !tc.whole)
				}
				if tc.status == db.CommandLost && (rec.ExitCode != nil || rec.FinishedAt != nil) {
					t.Errorf("a lost command has an exit or a finish time: %+v", rec)
				}
				if tc.status == db.CommandExited && (rec.ExitCode == nil || *rec.ExitCode != 3) {
					t.Errorf("exit code %v, want 3", rec.ExitCode)
				}
				for i, want := range []string{tc.stdout, ""} {
					stream := db.OutputStream(i + 1)
					if data, skipped := e.logsOf(own, sb, id, stream); string(data) != want || skipped != tc.lost[i] {
						t.Errorf("stream %d: %q and %d bytes missing, want %q and %d", stream, data, skipped, want, tc.lost[i])
					}
					_, gaps := e.read(id, stream)
					if len(gaps) > 1 || len(gaps) == 1 && gaps[0].GapReason != db.GapLost {
						t.Errorf("stream %d: %s", stream, describe(gaps))
					}
				}
			})
		})
	}
}

func sweepOnce(e *env) int { return e.sweepNow().Ended }

func (e *env) mustStore(sandbox, command, stdout string) {
	e.t.Helper()
	if err := e.store(sandbox, command, db.StreamStdout, 0, []byte(stdout)); err != nil {
		e.t.Fatal(err)
	}
}

// TestE2NodeStillHoldsTheOutput: a connected node whose output is far behind,
// because the database does not take it, loses nothing however old the command is.
func TestE2NodeStillHoldsTheOutput(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		data := noise(60, 300_000)
		id := e.output(own, sb, data) // nothing collects yet
		ix.observe(id, exited(int64(len(data)), 0))
		ix.age(id, 10*old)
		for range 3 {
			if res := e.sweepNow(); res.Ended != 0 || res.Unanswered != 0 {
				t.Fatalf("round: %+v", res)
			}
		}
		e.process(nil).start()
		if rec := e.complete(id); rec.OutputTruncated || rec.Status != db.CommandExited {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
		e.drained()
	})
}

// TestE2SpoolAtItsCap: the same while the spool is full, so that the collector
// waits with what it has.
func TestE2SpoolAtItsCap(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		p := e.process(func(o *Options) { o.SegmentMax = 50_000 })
		full := make(chan struct{})
		p.beforeAppend = func(context.Context, db.AppendSegmentParams) error {
			select {
			case <-full:
				return nil
			default:
				return db.ErrSpoolCapped
			}
		}
		p.start()
		data := noise(61, 200_000)
		id := e.output(own, sb, data)
		ix.observe(id, exited(int64(len(data)), 0))
		ix.age(id, old)
		if res := e.sweepNow(); res.Ended != 0 {
			t.Fatalf("round: %+v", res)
		}
		close(full)
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
	})
}

// TestE2NodeBackInTime: a node that was away for 23 hours still has everything,
// and delivers it.
func TestE2NodeBackInTime(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		data := noise(62, 200_000)
		id := e.output(own, sb, data)
		ix.observe(id, exited(int64(len(data)), 0))
		ix.age(id, old)
		ix.setNode(testNode, 23*time.Hour, true)
		if n := e.sweepConfirmed(); n != 0 {
			t.Fatalf("%d commands given up", n)
		}
		ix.setNode(testNode, 0, true)
		if res := e.sweepNow(); res.Ended != 0 {
			t.Fatalf("round after the return: %+v", res)
		}
		e.process(nil).start()
		if rec := e.complete(id); rec.OutputTruncated {
			t.Errorf("record: %+v", rec)
		}
		e.wantStream(id, db.StreamStdout, data)
	})
}

// TestE2OpenDetachedIsKept: 30 hours without a link are no proof that a detached
// process ended, and a lost record would take away the way to stop it. The row
// stays as it is, its late output is stored in full, and stopping it works.
func TestE2OpenDetachedIsKept(t *testing.T) {
	for _, status := range []db.CommandStatus{db.CommandRunning, db.CommandStarting} {
		t.Run(string(status), func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				id := ix.start(own, sb, db.CommandModeDetached)
				data := noise(63, 100_000)
				e.file(sb, "data", data)
				e.detach(sb, 1, id, "cat data; exec sleep 60")
				waitUntil(t, "its output", func() bool { return e.journal() == uint64(len(data)) })
				if status == db.CommandRunning {
					ix.observe(id, db.CommandObservation{Status: status})
				}
				ix.age(id, 10*old)
				before := ix.record(id)

				ix.setNode(testNode, old, true)
				if n := e.sweepConfirmed(); n != 0 {
					t.Errorf("away: %d commands given up", n)
				}
				ix.setNode(testNode, 0, true)
				if res := e.sweepNow(); res.Ended != 0 {
					t.Errorf("back: %+v", res)
				}
				if rec := ix.record(id); rec.Status != status || rec.OutputCompleteAt != nil || !rec.StartedAt.Equal(before.StartedAt) {
					t.Fatalf("record: %+v, want it untouched", rec)
				}

				e.process(nil).start()
				waitUntil(t, "the late output", func() bool { return ix.record(id).StoredStdout == int64(len(data)) })
				client, err := e.node()
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.KillProcess(t.Context(), &nodev1.KillProcessRequest{SandboxId: sb, ProcessId: 1}); err != nil {
					t.Fatalf("stop: %v", err)
				}
				if rec := e.complete(id); rec.Status == db.CommandLost || rec.OutputTruncated {
					t.Errorf("record of the stopped process: %+v", rec)
				}
				e.wantStream(id, db.StreamStdout, data)
			})
		})
	}
	t.Run("without a journal on a connected node", func(t *testing.T) {
		eachIndex(t, func(t *testing.T, ix index) {
			e := newEnv(t, ix)
			own := ix.account()
			id := ix.start(own, ix.sandbox(own), db.CommandModeDetached)
			ix.age(id, 10*old)
			if res := e.sweepNow(); res.Ended != 0 || ix.record(id).Status != db.CommandStarting {
				t.Errorf("round %+v, record %+v", res, ix.record(id))
			}
		})
	})
}

// TestE3LateDelivery: a node that comes back after its output was given up
// delivers everything. It is acknowledged and dropped: the journal goes, and
// neither the record nor the index changes.
func TestE3LateDelivery(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := e.vm(own)
		data := noise(64, 300_000)
		known := e.output(own, sb, data)
		ix.observe(known, exited(int64(len(data)), 0))
		unknown := e.output(own, sb, data) // its end was never recorded
		silent := ix.command(own, sb, true)
		e.exec(sb, silent, "true")
		ids := []string{known, unknown, silent}
		for _, id := range ids {
			ix.age(id, old)
		}
		ix.setNode(testNode, 25*time.Hour, true)
		if n := e.sweepConfirmed(); n != len(ids) {
			t.Fatalf("%d commands ended, want %d", n, len(ids))
		}
		before := map[string]string{}
		for _, id := range ids {
			before[id] = summary(ix.record(id)) + describe(ix.segments(id))
		}

		ix.setNode(testNode, 0, true)
		e.process(func(o *Options) { o.SegmentMax = 50_000 }).start()
		e.drained()
		for _, id := range ids {
			waitUntil(t, "the node to forget the journal", func() bool { return !e.holds(sb, id) })
			if after := summary(ix.record(id)) + describe(ix.segments(id)); after != before[id] {
				t.Errorf("the late delivery changed %s\nfrom %s\nto   %s", id, before[id], after)
			}
		}
		if got := e.objects(); len(got) != 0 {
			t.Errorf("objects left: %v", got)
		}
	})
}

// summary is what a late delivery must not change.
func summary(rec db.CommandRecord) string {
	exit := "none"
	if rec.ExitCode != nil {
		exit = fmt.Sprint(*rec.ExitCode)
	}
	return fmt.Sprintf("%s node=%q exit=%s stored=%d/%d size=%d/%d truncated=%t complete=%v", rec.Status, rec.NodeStatus,
		exit, rec.StoredStdout, rec.StoredStderr, rec.StdoutBytes, rec.StderrBytes, rec.OutputTruncated, rec.OutputCompleteAt.UTC())
}

// TestE3EndedDuringPut: the output ends while the collector uploads a segment of
// it. The object goes away, the node is told that everything is taken, and the
// index keeps the gap.
func TestE3EndedDuringPut(t *testing.T) {
	for name, size := range map[string]int{"last segment": 100_000, "more to come": 250_000} {
		t.Run(name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := e.vm(own)
				id := e.output(own, sb, noise(65, size))
				ix.observe(id, exited(int64(size), 0))
				p := e.process(func(o *Options) { o.SegmentMax = 100_000 })
				var once sync.Once
				p.afterPut = func(string) {
					once.Do(func() {
						if ended, err := e.giveUp(sb, id); err != nil || !ended {
							t.Errorf("give up: %t, %v", ended, err)
						}
					})
				}
				p.start()
				rec := e.complete(id)
				e.drained()
				waitUntil(t, "the node to forget the journal", func() bool { return !e.holds(sb, id) })
				if got, want := summary(ix.record(id)), summary(rec); got != want || !rec.OutputTruncated || rec.NodeStatus != "" {
					t.Errorf("record %s, then %s", want, got)
				}
				if _, gaps := e.read(id, db.StreamStdout); len(gaps) != 1 || gaps[0].Start != 0 || gaps[0].End != int64(size) {
					t.Errorf("segments:%s", describe(ix.segments(id)))
				}
				waitUntil(t, "the object to go", func() bool { return len(e.objects()) == 0 })
			})
		})
	}
}

// giveUp ends a command's output as the sweep does after the node said it has no
// journal, whatever the node really has.
func (e *env) giveUp(sandbox, command string) (bool, error) {
	rec := e.ix.record(command)
	return e.ix.GiveUpOutput(e.t.Context(), db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: listed(sandbox, command, rec)})
}

func listed(sandbox, command string, rec db.CommandRecord) db.UndeliveredCommand {
	return db.UndeliveredCommand{
		CommandID: command, SandboxID: sandbox, Status: rec.Status, StoredStdout: rec.StoredStdout, StoredStderr: rec.StoredStderr,
	}
}

// TestConditionBCheckedUnderTheLock: between the node's answer and the lock, a
// collector stores more, ends the output, or the status changes. Then nothing is
// given up.
func TestConditionBCheckedUnderTheLock(t *testing.T) {
	for name, between := range map[string]func(e *env, sandbox, id string) error{
		"stdout appended": func(e *env, sb, id string) error { return e.store(sb, id, db.StreamStdout, 4, []byte("more")) },
		"stderr appended": func(e *env, sb, id string) error { return e.store(sb, id, db.StreamStderr, 0, []byte("more")) },
		"finished":        func(e *env, sb, id string) error { return e.finish(sb, id, 4) },
		"status changed": func(e *env, _, id string) error {
			e.ix.observe(id, exited(100, 0))
			return nil
		},
		"sandbox deleted": func(e *env, sb, _ string) error { e.ix.erase(sb); return nil },
	} {
		t.Run(name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				e := newEnv(t, ix)
				own := ix.account()
				sb := ix.sandbox(own)
				id := ix.command(own, sb, true)
				ix.observe(id, db.CommandObservation{Status: db.CommandRunning})
				e.mustStore(sb, id, "some")
				seen := listed(sb, id, ix.record(id))
				if err := between(e, sb, id); err != nil {
					t.Fatal(err)
				}
				before := describe(ix.segments(id))
				ended, err := ix.GiveUpOutput(t.Context(), db.GiveUpParams{Reason: db.GiveUpNoJournal, Command: seen})
				if err != nil || ended {
					t.Errorf("GiveUpOutput = %t, %v, want false", ended, err)
				}
				if name != "finished" && ix.record(id).OutputCompleteAt != nil {
					t.Error("the output was ended")
				}
				if after := describe(ix.segments(id)); after != before {
					t.Errorf("segments%s, were%s", after, before)
				}
			})
		})
	}
}

// TestE4SweepAgainstCollector: a collector that stores and ends a command's output
// and sweeps that give it up, all at once, many times. The streams are
// contiguous, the end is there once, stored bytes are never covered by a gap.
func TestE4SweepAgainstCollector(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := ix.sandbox(own)
		var bySweep, byCollector int
		for i := range 40 {
			id := ix.command(own, sb, true)
			ix.observe(id, exited(30, 0))
			var (
				wg     sync.WaitGroup
				ended  [2]bool
				stored int64
				done   bool
				// The sweeps begin once the collector has done this many of its
				// four steps. In every other run of five the collector then
				// waits for one of them, so a sweep ends the command in between;
				// in the others they race with its next step. After the fourth
				// step the collector has won.
				after = i % 5
				wait  = i/5%2 == 1
				start = make(chan struct{})
				begin = sync.OnceFunc(func() { close(start) })
				swept = make(chan struct{}, len(ended))
			)
			step := func(n int) {
				if n == after {
					begin()
					if wait {
						<-swept
					}
				}
			}
			wg.Go(func() {
				defer begin() // also when it fails
				step(0)
				for n := range int64(3) {
					if err := e.store(sb, id, db.StreamStdout, n*10, bytes.Repeat([]byte("x"), 10)); errors.Is(err, db.ErrOutputOffset) {
						return
					} else if err != nil {
						t.Errorf("append: %v", err)
						return
					}
					stored += 10
					step(int(n) + 1)
				}
				if err := e.finish(sb, id, 30); err != nil {
					t.Errorf("finish: %v", err)
				}
				done = true
				step(4)
			})
			for n := range ended {
				wg.Go(func() {
					<-start
					defer func() { swept <- struct{}{} }()
					var err error
					if ended[n], err = e.giveUp(sb, id); err != nil {
						t.Errorf("give up: %v", err)
					}
				})
			}
			wg.Wait()

			rec := ix.record(id)
			data, gaps := e.read(id, db.StreamStdout)
			switch {
			case ended[0] && ended[1]:
				t.Fatalf("both sweeps ended %s", id)
			case ended[0] || ended[1]:
				bySweep++
				if rec.NodeStatus != "" || len(data) != 30 || rec.StoredStdout != 30 {
					t.Fatalf("ended by the sweep at %d: %+v", stored, rec)
				}
				if stored < 30 && (len(gaps) != 1 || gaps[0].Start != stored || gaps[0].End != 30 || !rec.OutputTruncated) ||
					stored == 30 && (len(gaps) != 0 || rec.OutputTruncated) {
					t.Fatalf("the collector stored %d, the index has%s, truncated %t", stored, describe(ix.segments(id)), rec.OutputTruncated)
				}
			case done:
				byCollector++
				if rec.NodeStatus != "exited" || len(gaps) != 0 || stored != 30 || rec.OutputTruncated || rec.OutputCompleteAt == nil {
					t.Fatalf("ended by the collector: %+v, %s", rec, describe(ix.segments(id)))
				}
			default:
				t.Fatalf("nobody ended %s: %+v", id, rec)
			}
		}
		t.Logf("%d ended by a sweep, %d by the collector", bySweep, byCollector)
		if bySweep == 0 || byCollector == 0 {
			t.Error("one side never won: the race was not tested")
		}
	})
}

// TestE4TwoSweeps: two processes sweep the same rows. Every command ends once.
func TestE4TwoSweeps(t *testing.T) {
	eachIndex(t, func(t *testing.T, ix index) {
		e := newEnv(t, ix)
		own := ix.account()
		sb := ix.sandbox(own)
		const n = 30
		var ids []string
		for range n {
			id := ix.command(own, sb, true)
			ix.observe(id, exited(10, 0))
			ix.age(id, old)
			ids = append(ids, id)
		}
		var (
			wg    sync.WaitGroup
			ended [2]int
		)
		for i := range ended {
			g := e.sweeper()
			wg.Go(func() {
				res, err := g.Round(t.Context(), cmdlog.SweepParams{})
				if err != nil {
					t.Errorf("round: %v", err)
				}
				ended[i] = res.Ended
			})
		}
		wg.Wait()
		if ended[0]+ended[1] != n {
			t.Errorf("ended %d and %d, want %d together", ended[0], ended[1], n)
		}
		for _, id := range ids {
			if segs := ix.segments(id); len(segs) != 1 || segs[0].Start != 0 || segs[0].End != 10 {
				t.Errorf("%s:%s", id, describe(segs))
			}
		}
	})
}

// TestConditionAAwayOrDeleted: what the node's state at the moment of the write
// means for a decision made before: away and back, deleted and registered again.
func TestConditionAAwayOrDeleted(t *testing.T) {
	for _, tc := range []struct {
		name    string
		reason  db.GiveUpReason
		prepare func(ix index)
		want    bool
	}{
		{"away", db.GiveUpNodeAway, func(ix index) { ix.setNode(testNode, 25*time.Hour, true) }, true},
		{"away and back", db.GiveUpNodeAway, func(ix index) { ix.setNode(testNode, 0, true) }, false},
		{"away less long than was thought", db.GiveUpNodeAway, func(ix index) { ix.setNode(testNode, 23*time.Hour, true) }, false},
		{"deleted", db.GiveUpNodeGone, func(ix index) { ix.deleteNode(testNode) }, true},
		{"deleted and registered again", db.GiveUpNodeGone, func(ix index) {
			ix.deleteNode(testNode)
			ix.setNode(testNode, 0, true)
		}, false},
		{"deleted and registered again by a build without the feature", db.GiveUpNodeAway, func(ix index) {
			ix.deleteNode(testNode)
			ix.setNode(testNode, 0, false)
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				own := ix.account()
				sb := ix.sandbox(own)
				id := ix.command(own, sb, true)
				ix.observe(id, exited(10, 0))
				tc.prepare(ix)
				ended, err := ix.GiveUpOutput(t.Context(), db.GiveUpParams{
					Reason: tc.reason, DeliveredBefore: time.Now().Add(-24 * time.Hour), Command: listed(sb, id, ix.record(id)),
				})
				if err != nil || ended != tc.want || (ix.record(id).OutputCompleteAt != nil) != tc.want {
					t.Errorf("GiveUpOutput = %t, %v, complete %v, want %t", ended, err, ix.record(id).OutputCompleteAt, tc.want)
				}
			})
		})
	}
}

// TestGiveUpOutputKeepsOpenDetached: the store itself refuses an open detached
// command, also when it is handed one that no listing would return. Each reason
// holds when it is tried: the sync command beside it ends, so nothing but the
// detached rule refuses. Only the node's row being deleted ends it, as lost.
func TestGiveUpOutputKeepsOpenDetached(t *testing.T) {
	for _, status := range []db.CommandStatus{db.CommandRunning, db.CommandStarting} {
		t.Run(string(status), func(t *testing.T) {
			eachIndex(t, func(t *testing.T, ix index) {
				own := ix.account()
				sb := ix.sandbox(own)
				start := func(mode db.CommandMode) string {
					id := ix.start(own, sb, mode)
					if status == db.CommandRunning {
						ix.observe(id, db.CommandObservation{Status: status, StdoutBytes: 10})
					}
					ix.age(id, 10*old)
					return id
				}
				giveUp := func(id string, reason db.GiveUpReason) bool {
					t.Helper()
					ended, err := ix.GiveUpOutput(t.Context(), db.GiveUpParams{
						Reason: reason, DeliveredBefore: time.Now().Add(-24 * time.Hour), Command: listed(sb, id, ix.record(id)),
					})
					if err != nil {
						t.Fatalf("reason %d: %v", reason, err)
					}
					return ended
				}
				id := start(db.CommandModeDetached)
				before := ix.record(id)
				if before.Status != status {
					t.Fatalf("the command is %s, want %s", before.Status, status)
				}

				for _, reason := range []db.GiveUpReason{db.GiveUpNoJournal, db.GiveUpNodeAway} {
					control := start(db.CommandModeSync)
					if reason == db.GiveUpNodeAway {
						ix.setNode(testNode, 25*time.Hour, true)
					}
					if giveUp(id, reason) {
						t.Errorf("reason %d: the detached command was given up", reason)
					}
					if rec := ix.record(id); !reflect.DeepEqual(rec, before) || len(ix.segments(id)) != 0 {
						t.Errorf("reason %d: record %+v with%s, want it unchanged: %+v", reason, rec, describe(ix.segments(id)), before)
					}
					if !giveUp(control, reason) {
						t.Errorf("reason %d: the sync command was not given up, so the reason did not hold", reason)
					}
				}

				ix.deleteNode(testNode)
				if !giveUp(id, db.GiveUpNodeGone) {
					t.Error("node deleted: not given up")
				}
				if rec := ix.record(id); rec.Status != db.CommandLost || rec.OutputCompleteAt == nil || !rec.OutputTruncated {
					t.Errorf("node deleted: %+v, want lost and complete", rec)
				}
			})
		})
	}
}
