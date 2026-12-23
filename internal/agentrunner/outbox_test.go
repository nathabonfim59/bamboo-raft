package agentrunner

import (
	"encoding/json/v2"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// coreRunItem is a small valid item.
func coreRunItem(prompt string) agentwire.Item {
	return agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: prompt, Status: agentwire.PromptRunning}}
}

func coreOpenOutbox(t *testing.T, dir string) *outbox {
	t.Helper()
	o, err := openOutbox(dir, slog.New(slog.DiscardHandler))
	if err != nil {
		t.Fatalf("openOutbox: %v", err)
	}
	t.Cleanup(func() { o.close() })
	return o
}

// corePendingSeqs returns the seqs of every waiting item.
func corePendingSeqs(t *testing.T, o *outbox) []uint64 {
	t.Helper()
	lines, err := o.pending(1<<20, 1<<30)
	if err != nil {
		t.Fatal(err)
	}
	var seqs []uint64
	for _, l := range lines {
		var it agentwire.Item
		mustUnmarshal(t, l, &it)
		seqs = append(seqs, it.Seq)
	}
	return seqs
}

func coreSegments(t *testing.T, dir string) []string {
	t.Helper()
	names, err := filepath.Glob(filepath.Join(dir, segmentPrefix+"*"))
	if err != nil {
		t.Fatal(err)
	}
	return names
}

// TestOutboxSeqAndRestart numbers items from 1, keeps them across a
// restart, continues the numbering above them and above the acknowledged
// seq, and removes acknowledged segments.
func TestOutboxSeqAndRestart(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	for i := range 5 {
		if err := o.append(coreRunItem("p" + string(rune('a'+i)))); err != nil {
			t.Fatal(err)
		}
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{1, 2, 3, 4, 5}) {
		t.Fatalf("seqs = %v", got)
	}
	if _, err := o.adopt("bx_one", 0); err != nil {
		t.Fatal(err)
	}
	if err := o.ack(3); err != nil {
		t.Fatal(err)
	}
	if got := o.outboxRange(); got != (agentwire.OutboxRange{FirstSeq: 4, LastSeq: 5}) {
		t.Fatalf("range = %+v", got)
	}
	o.close()

	o = coreOpenOutbox(t, dir)
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{4, 5}) {
		t.Fatalf("after a restart seqs = %v, want [4 5]", got)
	}
	if o.nextSeq() != 6 || o.ackedSeq() != 3 {
		t.Fatalf("next %d acked %d, want 6 and 3", o.nextSeq(), o.ackedSeq())
	}
	if err := o.append(coreRunItem("pz")); err != nil {
		t.Fatal(err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{4, 5, 6}) {
		t.Fatalf("seqs = %v", got)
	}
	if err := o.ack(6); err != nil {
		t.Fatal(err)
	}
	if segs := coreSegments(t, dir); len(segs) != 0 {
		t.Fatalf("segments left after every item was acknowledged: %v", segs)
	}
	if got := o.outboxRange(); got != (agentwire.OutboxRange{}) {
		t.Fatalf("empty range = %+v", got)
	}
	o.close()

	// Nothing on disk but the head: the numbering still continues.
	o = coreOpenOutbox(t, dir)
	if o.nextSeq() != 7 {
		t.Fatalf("next after an empty restart = %d, want 7", o.nextSeq())
	}
	// The control plane has applied more than this disk made (an older
	// snapshot): the next item goes above its acknowledged seq.
	if _, err := o.adopt("bx_one", 40); err != nil {
		t.Fatal(err)
	}
	if err := o.append(coreRunItem("pq")); err != nil {
		t.Fatal(err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{41}) {
		t.Fatalf("seqs = %v, want [41]", got)
	}
}

// TestOutboxRangeAfterLostTail: an ack writes the head's next seq past items
// that were appended but not synced; the VM is reset and the tail is lost.
// The hello's range ends at the highest seq on disk, not at next-1, while new
// items still get seqs above everything ever used.
func TestOutboxRangeAfterLostTail(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	for _, p := range []string{"pa", "pb"} {
		if err := o.append(coreRunItem(p)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := o.pending(10, 1<<20); err != nil { // fsyncs seqs 1 and 2
		t.Fatal(err)
	}
	segs := coreSegments(t, dir)
	if len(segs) != 1 {
		t.Fatalf("segments = %v", segs)
	}
	st, err := os.Stat(segs[0])
	if err != nil {
		t.Fatal(err)
	}
	synced := st.Size()
	// Non-urgent deltas wait for the next batch: appended, not synced.
	for range 2 {
		d := agentwire.Item{Kind: agentwire.ItemDelta, Delta: &agentwire.Delta{EventID: "m", MessageID: "m", ConversationID: "0198a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b", PromptID: "p1", Text: "x"}}
		if err := o.append(d); err != nil {
			t.Fatal(err)
		}
	}
	if err := o.ack(1); err != nil { // head.NextSeq = 5
		t.Fatal(err)
	}
	o.close()
	// The reset: the unsynced tail never reached the disk.
	if err := os.Truncate(segs[0], synced); err != nil {
		t.Fatal(err)
	}

	o = coreOpenOutbox(t, dir)
	if got := o.outboxRange(); got != (agentwire.OutboxRange{FirstSeq: 2, LastSeq: 2}) {
		t.Fatalf("range = %+v, want 2..2 (the disk holds only seq 2)", got)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{2}) {
		t.Fatalf("seqs = %v, want [2]", got)
	}
	if o.nextSeq() != 5 {
		t.Fatalf("next = %d, want 5 (seqs never repeat)", o.nextSeq())
	}
}

// TestOutboxPartialLine survives a crash in the middle of a write: the
// partial line is dropped and later items go to a new segment.
func TestOutboxPartialLine(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	for _, p := range []string{"pa", "pb"} {
		if err := o.append(coreRunItem(p)); err != nil {
			t.Fatal(err)
		}
	}
	o.close()
	segs := coreSegments(t, dir)
	if len(segs) != 1 {
		t.Fatalf("segments = %v", segs)
	}
	f, err := os.OpenFile(segs[0], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.WriteString(`{"seq":3,"kind":"run","run":{"prom`)
	f.Close()

	o = coreOpenOutbox(t, dir)
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("seqs = %v", got)
	}
	if err := o.append(coreRunItem("pc")); err != nil {
		t.Fatal(err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{1, 2, 3}) {
		t.Fatalf("seqs = %v", got)
	}
	if n := len(coreSegments(t, dir)); n != 2 {
		t.Fatalf("segments = %d, want 2 (appends after a start go to a new one)", n)
	}
}

// TestOutboxOtherSandbox drops the outbox when a hello names another
// sandbox, and keeps it for the same one.
func TestOutboxOtherSandbox(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	if _, err := o.adopt("bx_one", 0); err != nil {
		t.Fatal(err)
	}
	for _, p := range []string{"pa", "pb"} {
		if err := o.append(coreRunItem(p)); err != nil {
			t.Fatal(err)
		}
	}
	if dropped, err := o.adopt("bx_one", 1); err != nil || dropped {
		t.Fatalf("same sandbox: dropped %v, %v", dropped, err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{2}) {
		t.Fatalf("seqs = %v", got)
	}
	o.close()

	o = coreOpenOutbox(t, dir)
	dropped, err := o.adopt("bx_copy", 0)
	if err != nil || !dropped {
		t.Fatalf("other sandbox: dropped %v, %v", dropped, err)
	}
	if got := corePendingSeqs(t, o); len(got) != 0 || len(coreSegments(t, dir)) != 0 {
		t.Fatalf("items left after the drop: %v", got)
	}
	if err := o.append(coreRunItem("pc")); err != nil {
		t.Fatal(err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{3}) {
		t.Fatalf("seqs after the drop = %v, want [3] (seqs never repeat)", got)
	}
	data, err := os.ReadFile(filepath.Join(dir, outboxHeadName))
	if err != nil || !strings.Contains(string(data), "bx_copy") {
		t.Fatalf("head = %s, %v", data, err)
	}
}

// TestOutboxRefusesInvalidItems refuses an item that breaks a wire rule
// without using a seq.
func TestOutboxRefusesInvalidItems(t *testing.T) {
	o := coreOpenOutbox(t, t.TempDir())
	bad := agentwire.Item{Kind: agentwire.ItemRun, Run: &agentwire.RunUpdate{PromptID: "has space", Status: agentwire.PromptRunning}}
	if err := o.append(bad); err == nil {
		t.Fatal("an invalid item was queued")
	}
	if err := o.append(coreRunItem("ok")); err != nil {
		t.Fatal(err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{1}) {
		t.Fatalf("seqs = %v", got)
	}
}

// TestOutboxPendingLimits cuts what pending returns at the item count and
// the byte budget, always returning at least one item.
func TestOutboxPendingLimits(t *testing.T) {
	o := coreOpenOutbox(t, t.TempDir())
	for range 10 {
		if err := o.append(coreRunItem("p")); err != nil {
			t.Fatal(err)
		}
	}
	lines, err := o.pending(3, 1<<20)
	if err != nil || len(lines) != 3 {
		t.Fatalf("items limit: %d, %v", len(lines), err)
	}
	one := len(lines[0])
	lines, _ = o.pending(100, 2*one+1)
	if len(lines) != 2 {
		t.Fatalf("byte budget of two items and a comma gave %d", len(lines))
	}
	lines, _ = o.pending(100, 1)
	if len(lines) != 1 {
		t.Fatalf("a budget below one item gave %d, want 1", len(lines))
	}
	if st := o.state(); st.count != 10 || !st.urgent {
		t.Fatalf("state = %+v", st)
	}
	if err := o.ack(10); err != nil {
		t.Fatal(err)
	}
	if st := o.state(); st.count != 0 || st.urgent {
		t.Fatalf("state after ack = %+v", st)
	}
}

// TestOutboxStandIn sends a stand-in in place of an item, in memory only.
func TestOutboxStandIn(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("pa")); err != nil {
		t.Fatal(err)
	}
	stand, _ := json.Marshal(&agentwire.Item{Seq: 1, Kind: agentwire.ItemRun,
		Run: &agentwire.RunUpdate{PromptID: "pa", Status: agentwire.PromptFailed, Error: rejectedRun}})
	o.setStandIn(1, stand)
	lines, _ := o.pending(10, 1<<20)
	if len(lines) != 1 || string(lines[0]) != string(stand) || !o.isStandIn(1) {
		t.Fatalf("pending = %s", lines)
	}
	o.close()
	o = coreOpenOutbox(t, dir)
	if o.isStandIn(1) {
		t.Fatal("a stand-in survived a restart")
	}
}

// TestOutboxSegmentNameTaken starts a segment under a new name when the
// name of its first seq is taken (a segment whose first write failed), and
// prefers the newer segment's items after a restart.
func TestOutboxSegmentNameTaken(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("p1")); err != nil {
		t.Fatal(err)
	}
	// What a failed write whose cut also failed leaves: the segment is
	// given up, and a stale line for seq 2 sits under seq 2's name.
	o.mu.Lock()
	o.closeActive()
	o.mu.Unlock()
	stale, err := json.Marshal(&agentwire.Item{Seq: 2, Kind: agentwire.ItemRun,
		Run: &agentwire.RunUpdate{PromptID: "stale", Status: agentwire.PromptRunning}})
	if err != nil {
		t.Fatal(err)
	}
	taken := filepath.Join(dir, segmentPrefix+"00000000000000000002"+segmentSuffix)
	if err := os.WriteFile(taken, append(stale, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := o.append(coreRunItem("p2")); err != nil {
		t.Fatalf("append after a taken segment name: %v", err)
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{1, 2}) {
		t.Fatalf("pending = %v", got)
	}
	o.close()

	o = coreOpenOutbox(t, dir)
	lines, err := o.pending(10, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var prompts []string
	for _, l := range lines {
		var it agentwire.Item
		mustUnmarshal(t, l, &it)
		prompts = append(prompts, it.Run.PromptID)
	}
	if !slices.Equal(prompts, []string{"p1", "p2"}) {
		t.Fatalf("after a restart = %v, want the retried item, not the stale one", prompts)
	}
}

// TestOutboxQuarantine gives up a segment that cannot be read after a few
// tries, counts its items and sends the rest.
func TestOutboxQuarantine(t *testing.T) {
	dir := t.TempDir()
	o := coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("p1"), coreRunItem("p2")); err != nil {
		t.Fatal(err)
	}
	o.close()
	o = coreOpenOutbox(t, dir)
	if err := o.append(coreRunItem("p3")); err != nil {
		t.Fatal(err)
	}
	if len(o.segs) != 2 {
		t.Fatalf("segments = %d, want 2", len(o.segs))
	}
	o.segs[0].f.Close() // reads of the first segment fail from now on
	for i := range maxReadFailures - 1 {
		if _, err := o.pending(10, 1<<20); err == nil {
			t.Fatalf("read %d of a broken segment did not fail", i+1)
		}
	}
	if got := corePendingSeqs(t, o); !slices.Equal(got, []uint64{3}) {
		t.Fatalf("pending after quarantine = %v, want [3]", got)
	}
	if n := o.lost.Load(); n != 2 {
		t.Fatalf("lost = %d, want 2", n)
	}
	if got := coreSegments(t, dir); len(got) != 1 {
		t.Fatalf("segments on disk = %v, want one", got)
	}
	quarantined, err := filepath.Glob(filepath.Join(dir, quarantinePrefix+segmentPrefix+"*"))
	if err != nil || len(quarantined) != 1 {
		t.Fatalf("quarantined = %v, %v", quarantined, err)
	}
}
