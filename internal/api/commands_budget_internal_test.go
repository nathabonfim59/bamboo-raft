package api

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"uuid"
)

func budgetTestOwner(n byte) uuid.UUID { return uuid.UUID{15: n} }

// budgetTestLog collects what a logger writes.
type budgetTestLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *budgetTestLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *budgetTestLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func TestCommandMemoryLeaseLimits(t *testing.T) {
	b := NewCommandMemoryBudget(1000, nil)
	a1, a2, other := b.lease(budgetTestOwner(1)), b.lease(budgetTestOwner(1)), b.lease(budgetTestOwner(2))

	if !a1.reserve(300) || !a1.reserve(200) {
		t.Fatal("an owner could not take its half (500 of 1000)")
	}
	if a2.reserve(1) {
		t.Fatal("the same owner went past half of the budget through a second command")
	}
	if !other.reserve(500) {
		t.Fatal("another owner was refused the room that is left")
	}
	if got := b.InUse(); got != 1000 {
		t.Fatalf("in use = %d, want 1000", got)
	}
	if other.reserve(1) {
		t.Fatal("a reservation went past the whole budget")
	}

	// give returns part of a lease; release the rest, twice.
	a1.give(200)
	if got := b.InUse(); got != 800 {
		t.Fatalf("after give: in use = %d, want 800", got)
	}
	a1.release()
	a1.release()
	a2.release()
	if got := b.InUse(); got != 500 {
		t.Fatalf("after release: in use = %d, want 500 (only the other owner)", got)
	}
	other.release()
	other.release()
	if got := b.InUse(); got != 0 {
		t.Fatalf("in use = %d after every release, want 0", got)
	}
	if len(b.byOwner) != 0 {
		t.Fatalf("accounts kept after release: %v", b.byOwner)
	}
	// A released lease can be reused without going negative or double counting.
	if !a1.reserve(10) || b.InUse() != 10 {
		t.Fatalf("reserve after release: in use = %d", b.InUse())
	}
	a1.release()
	if b.InUse() != 0 {
		t.Fatalf("in use = %d, want 0", b.InUse())
	}
}

func TestCommandMemoryNilLease(t *testing.T) {
	var l *commandMemoryLease
	if !l.reserve(1 << 40) {
		t.Fatal("a nil lease refused")
	}
	l.give(5)
	l.release()
}

func TestCommandMemoryBudgetWarning(t *testing.T) {
	var logs budgetTestLog
	b := NewCommandMemoryBudget(100, slog.New(slog.NewTextHandler(&logs, nil)))
	now := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	b.now = func() time.Time { return now }

	// Command one: the owner's half. Commands two and three: the whole budget.
	one := b.lease(budgetTestOwner(1))
	if one.reserve(60) {
		t.Fatal("60 of 100 is more than half")
	}
	if got := strings.Count(logs.String(), "level=WARN"); got != 1 {
		t.Fatalf("first cut: %d warnings, want 1\n%s", got, logs.String())
	}
	if !strings.Contains(logs.String(), "commands_cut=1") || !strings.Contains(logs.String(), "account_half_reached=true") ||
		!strings.Contains(logs.String(), "budget_reached=false") || !strings.Contains(logs.String(), "budget_mib=0") {
		t.Fatalf("first warning lacks its fields:\n%s", logs.String())
	}

	two, three := b.lease(budgetTestOwner(2)), b.lease(budgetTestOwner(3))
	if !two.reserve(50) || !three.reserve(50) {
		t.Fatal("setup reserve failed")
	}
	one.release()
	for range 3 {
		now = now.Add(10 * time.Second)
		if b.lease(budgetTestOwner(4)).reserve(1) {
			t.Fatal("reserved past the whole budget")
		}
	}
	if got := strings.Count(logs.String(), "level=WARN"); got != 1 {
		t.Fatalf("cuts within a minute: %d warnings, want still 1\n%s", got, logs.String())
	}
	now = now.Add(time.Minute)
	b.lease(budgetTestOwner(4)).reserve(1)
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("after a minute: %d lines, want 2\n%s", len(lines), logs.String())
	}
	if !strings.Contains(lines[1], "commands_cut=4") || !strings.Contains(lines[1], "budget_reached=true") ||
		!strings.Contains(lines[1], "account_half_reached=false") {
		t.Fatalf("second warning = %s", lines[1])
	}
	// One command cut on both its streams counts once, and its second
	// refusal, a minute later, writes no line of its own.
	four := b.lease(budgetTestOwner(5))
	now = now.Add(time.Minute)
	four.reserve(1)
	if got := strings.Count(logs.String(), "\n"); got != 3 {
		t.Fatalf("a third cut: %d lines, want 3\n%s", got, logs.String())
	}
	now = now.Add(time.Hour)
	if four.reserve(1) {
		t.Fatal("the second stream of a command already cut was granted room")
	}
	lines = strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("the second refusal of one command wrote a line: %d lines, want 3\n%s", len(lines), logs.String())
	}
	if !strings.Contains(lines[2], "commands_cut=1 ") || !strings.Contains(lines[2], "budget_reached=true") {
		t.Fatalf("third warning = %s", lines[2])
	}
	// The next command cut after that reports exactly itself.
	now = now.Add(time.Minute)
	b.lease(budgetTestOwner(6)).reserve(1)
	lines = strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 4 || !strings.HasSuffix(lines[3], "commands_cut=1 account_half_reached=false budget_reached=true") {
		t.Fatalf("last line = %v", lines)
	}
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		for _, field := range []string{"command=", "stdout=", "stderr=", "owner=", "sandbox"} {
			if strings.Contains(line, field) {
				t.Fatalf("the warning carries %q:\n%s", field, line)
			}
		}
	}
}

// budgetTestBuffer is a buffer with a small floor and chunk in front of a
// budget of total bytes.
func budgetTestBuffer(total int64, limit, floor, chunk int) (*commandCappedBuffer, *CommandMemoryBudget, *commandMemoryLease) {
	b := NewCommandMemoryBudget(total, nil)
	b.floor, b.chunk = floor, chunk
	lease := b.lease(budgetTestOwner(1))
	return newCommandCappedBuffer(limit, lease), b, lease
}

func bufferTestKept(b *commandCappedBuffer) []byte {
	var out []byte
	for _, c := range b.chunks {
		out = append(out, c...)
	}
	return out
}

func TestCommandCappedBufferFloorAndChunks(t *testing.T) {
	buf, budget, lease := budgetTestBuffer(1<<20, 1000, 64, 100)
	defer lease.release()
	data := bytes.Repeat([]byte("0123456789"), 100) // 1000 bytes
	for i := 0; i < len(data); i += 7 {
		buf.Write(data[i:min(len(data), i+7)])
		if c := cap(buf.chunks[0]); c > 64 {
			t.Fatalf("the floor chunk grew to %d bytes after %d written, floor is 64", c, i+7)
		}
	}
	if buf.truncated || buf.overLimit() {
		t.Fatal("output of exactly the limit was reported as cut")
	}
	if !bytes.Equal(bufferTestKept(buf), data) {
		t.Fatal("kept bytes differ")
	}
	// 64 floor, then 100-byte chunks, the last one what is left of the limit.
	var sizes []int
	for _, c := range buf.chunks {
		sizes = append(sizes, cap(c))
	}
	want := []int{64, 100, 100, 100, 100, 100, 100, 100, 100, 100, 36}
	if len(sizes) != len(want) {
		t.Fatalf("chunk sizes = %v, want %v", sizes, want)
	}
	for i := range want {
		if sizes[i] != want[i] {
			t.Fatalf("chunk sizes = %v, want %v", sizes, want)
		}
	}
	if got, want := budget.InUse(), int64(1000-64); got != want {
		t.Fatalf("reserved = %d, want %d (everything above the floor)", got, want)
	}
	buf.Write([]byte("x"))
	if !buf.truncated || !buf.overLimit() || buf.total != 1001 || buf.n != 1000 {
		t.Fatalf("one byte over: truncated %v over %v total %d kept %d", buf.truncated, buf.overLimit(), buf.total, buf.n)
	}
}

func TestCommandCappedBufferRefusalIsFinal(t *testing.T) {
	// 10 bytes of room above a floor of 8: the first chunk above the floor
	// (16 bytes) is refused.
	buf, budget, lease := budgetTestBuffer(10, 1000, 8, 16)
	defer lease.release()
	buf.Write([]byte("0123456789")) // 8 in the floor, then refused
	if !buf.truncated || !buf.stopped {
		t.Fatalf("truncated %v stopped %v after a refusal", buf.truncated, buf.stopped)
	}
	if got := string(bufferTestKept(buf)); got != "01234567" {
		t.Fatalf("kept %q, want the room that was left in the floor chunk, 01234567", got)
	}
	if buf.overLimit() {
		t.Fatal("a budget refusal made the output over its limit")
	}

	// Room comes back; the stream stays stopped: no prefix with a hole.
	if !budget.lease(budgetTestOwner(2)).reserve(1) || budget.InUse() != 1 {
		t.Fatalf("room did not come back: %d in use", budget.InUse())
	}
	budget.byOwner = map[uuid.UUID]int64{}
	budget.used = 0
	buf.Write([]byte("later"))
	if got := string(bufferTestKept(buf)); got != "01234567" {
		t.Fatalf("kept %q after room came back, want the same prefix", got)
	}
	if buf.total != 15 {
		t.Fatalf("total = %d, want 15 (every byte counted)", buf.total)
	}
}

func TestCommandCappedBufferSmallLimit(t *testing.T) {
	// A limit under the floor: the first chunk is no bigger than the limit.
	buf, _, lease := budgetTestBuffer(0, 5, 64, 100)
	defer lease.release()
	buf.Write([]byte("abc"))
	buf.Write([]byte("defgh"))
	if got := string(bufferTestKept(buf)); got != "abcde" || !buf.truncated || cap(buf.chunks[0]) != 5 {
		t.Fatalf("kept %q truncated %v cap %d", got, buf.truncated, cap(buf.chunks[0]))
	}
}

func TestCommandCappedBufferEncodedLen(t *testing.T) {
	// "é€😀" cut inside each rune: the partial rune is dropped when the
	// output was cut, and kept (to be replaced) when it was not.
	data := []byte("aé€\U0001F600")
	for cut := 1; cut < len(data); cut++ {
		buf, _, lease := budgetTestBuffer(1<<20, cut, 3, 4)
		buf.Write(data)
		whole := bytes.Clone(bufferTestKept(buf))
		want := len(trimIncompleteRune(whole))
		if got := buf.encodedLen(); got != want {
			t.Errorf("cut at %d: encoded %d, want %d", cut, got, want)
		}
		lease.release()
	}
	buf, _, lease := budgetTestBuffer(1<<20, 100, 3, 4)
	defer lease.release()
	buf.Write([]byte("ab\xe2\x82"))
	if got := buf.encodedLen(); got != 4 {
		t.Fatalf("uncut output ending in a partial rune: encoded %d, want 4 (the replacement is made when written)", got)
	}
}

func TestCommandCappedBufferDropBefore(t *testing.T) {
	buf, budget, lease := budgetTestBuffer(1<<20, 1000, 10, 100)
	buf.Write(bytes.Repeat([]byte("x"), 350))
	if got := budget.InUse(); got != 400 {
		t.Fatalf("reserved = %d, want 400 (four chunks of 100, the last one whole)", got)
	}
	buf.dropBefore(2) // the floor chunk (never reserved) and one 100-byte chunk
	if got := budget.InUse(); got != 300 {
		t.Fatalf("after dropping two chunks: reserved = %d, want 300", got)
	}
	buf.dropBefore(2)
	if got := budget.InUse(); got != 300 {
		t.Fatalf("dropping again gave back %d more", 300-budget.InUse())
	}
	lease.release()
	lease.release()
	if got := budget.InUse(); got != 0 {
		t.Fatalf("in use = %d after release, want 0", got)
	}
}
