package api

import (
	"log/slog"
	"sync"
	"time"

	"uuid"
)

// Sync answer memory. A synchronous command keeps its output in memory until the
// answer is written, and the server shares its machine with the VMs, so the
// memory all answers may hold is one bounded budget per api process.
const (
	// DefaultCommandSyncMemoryBytes is the default budget (256 MiB).
	DefaultCommandSyncMemoryBytes = 256 << 20
	// MinCommandSyncMemoryBytes is the smallest budget a server accepts.
	MinCommandSyncMemoryBytes = 16 << 20
	// MaxCommandSyncMemoryBytes is the largest budget a server accepts (1 TiB),
	// so that a value in MiB can never overflow when it is turned into bytes.
	MaxCommandSyncMemoryBytes = 1 << 40

	// commandStreamFloor is what each stream of each sync command may hold
	// outside the budget, so that a small command never notices it.
	commandStreamFloor = 64 << 10
	// commandOutputChunk is the allocation step of a stream above its floor:
	// every chunk is reserved before it is allocated.
	commandOutputChunk = 128 << 10
	// commandBudgetLogEvery is the shortest time between two budget warnings.
	commandBudgetLogEvery = time.Minute
)

// CommandMemoryBudget bounds the memory that the output of synchronous
// commands holds, in bytes, for one api process. It counts what is allocated
// for output (every chunk, whole), not only what is used. Each stream of each
// command has a floor outside the budget, and one account draws at most half of
// the budget above its floors. A command that finds no room is not refused or
// slowed: its answer stops growing and says so (stdoutTruncated).
//
// The zero value is not usable; make one with NewCommandMemoryBudget. It is a
// plain value passed to the handler: nothing here is package state.
type CommandMemoryBudget struct {
	total  int64
	logger *slog.Logger
	// Fields set by tests only.
	floor int
	chunk int
	now   func() time.Time

	mu      sync.Mutex
	used    int64
	byOwner map[uuid.UUID]int64
	// Counters of the warning, reset each time one is written.
	cut      int
	hitOwner bool
	hitTotal bool
	lastLog  time.Time
}

// NewCommandMemoryBudget returns a budget of total bytes. A nil logger discards
// the warning that tells an operator answers are being cut.
func NewCommandMemoryBudget(total int64, logger *slog.Logger) *CommandMemoryBudget {
	if logger == nil {
		logger = slog.New(slog.DiscardHandler)
	}
	return &CommandMemoryBudget{
		total:   total,
		logger:  logger,
		floor:   commandStreamFloor,
		chunk:   commandOutputChunk,
		now:     time.Now,
		byOwner: map[uuid.UUID]int64{},
	}
}

// InUse returns the bytes reserved now. It is 0 when no command holds output.
func (b *CommandMemoryBudget) InUse() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

// Total returns the budget in bytes.
func (b *CommandMemoryBudget) Total() int64 { return b.total }

// lease starts the reservation of one command. The caller defers release
// right away.
func (b *CommandMemoryBudget) lease(owner uuid.UUID) *commandMemoryLease {
	return &commandMemoryLease{budget: b, owner: owner}
}

// commandMemoryLease is what one command holds of the budget. reserve, give and
// release take the budget's lock, so a lease may be used from any goroutine; a
// nil lease reserves without limit (a buffer outside any budget).
type commandMemoryLease struct {
	budget *CommandMemoryBudget
	owner  uuid.UUID
	// held and cut are guarded by budget.mu.
	held int64
	cut  bool
}

// reserve asks for n bytes. It is granted when the whole budget and the
// owner's half both have room; a refusal is noted for the warning. Once a
// lease was refused, every later reserve on it is refused too: the command is
// cut for good.
func (l *commandMemoryLease) reserve(n int64) bool {
	if l == nil {
		return true
	}
	b := l.budget
	b.mu.Lock()
	if l.cut {
		// A command already counted as cut stays cut: the buffers of a
		// command that was refused stop asking, and a second stream that
		// asks anyway adds nothing to the warning.
		b.mu.Unlock()
		return false
	}
	var hitOwner, hitTotal bool
	switch {
	case b.used+n > b.total:
		hitTotal = true
	case b.byOwner[l.owner]+n > b.total/2:
		hitOwner = true
	default:
		b.used += n
		b.byOwner[l.owner] += n
		l.held += n
		b.mu.Unlock()
		return true
	}
	l.cut = true
	b.cut++
	b.hitTotal = b.hitTotal || hitTotal
	b.hitOwner = b.hitOwner || hitOwner
	warn, cut, owner, whole := b.warnDue()
	b.mu.Unlock()
	if warn {
		b.logger.Warn("api: sync command answers cut, the memory budget for answers is used up",
			"budget_mib", b.total>>20, "commands_cut", cut, "account_half_reached", owner, "budget_reached", whole)
	}
	return false
}

// warnDue decides, under the lock, whether a warning goes out now (at most one
// a minute) and takes the counters it reports.
func (b *CommandMemoryBudget) warnDue() (warn bool, cut int, owner, whole bool) {
	now := b.now()
	if !b.lastLog.IsZero() && now.Sub(b.lastLog) < commandBudgetLogEvery {
		return false, 0, false, false
	}
	b.lastLog = now
	cut, owner, whole = b.cut, b.hitOwner, b.hitTotal
	b.cut, b.hitOwner, b.hitTotal = 0, false, false
	return true, cut, owner, whole
}

// give returns n of the bytes the lease holds, for a chunk that was written out.
func (l *commandMemoryLease) give(n int64) {
	if l == nil || n <= 0 {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	n = min(n, l.held)
	l.held -= n
	b.used -= n
	b.drop(l.owner, n)
}

// release returns everything the lease still holds. It is safe to call more
// than once: only the first call after a reservation returns anything.
func (l *commandMemoryLease) release() {
	if l == nil {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	b.used -= l.held
	b.drop(l.owner, l.held)
	l.held = 0
}

// drop takes n from the owner's account and forgets an account that is back to
// zero.
func (b *CommandMemoryBudget) drop(owner uuid.UUID, n int64) {
	left := b.byOwner[owner] - n
	if left <= 0 {
		delete(b.byOwner, owner)
		return
	}
	b.byOwner[owner] = left
}
