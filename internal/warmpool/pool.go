// Package warmpool keeps a few VMs booted in advance, so that a create from
// the base image at a standard size can take one instead of waiting for a
// boot.
//
// A pool VM is a VM that really booted from its node's default image at a
// standard machine type, with no owner, no hostname and its SSH ingress held,
// so nobody's code runs in it and it holds no secret. It is billed to nobody
// but holds capacity: its row (db.PoolVM) reserves its resources on the node,
// and the reservation moves to a sandbox when a create takes the VM (the take
// is not here).
//
// [Pool.RunOnce] is one round: it recovers and deletes what needs it (a
// creating row whose filler died, a deleting row, a ready VM that is too old
// or has another image than its node's default), trims a type that is over
// its target, and fills each type up to it. Several lifecycle replicas may run
// it at once: the store counts and inserts behind a lock per type, so a type
// never holds more than its target, and claims rows with SKIP LOCKED, so no
// two workers act on one row.
//
// With [Options].Agents a pool VM also gets those agent harnesses installed
// (bbraft-agents install, as the sandbox user, no credentials) between its
// boot and being marked ready, so a sandbox that takes it prompts at once. A
// VM is ready only after its installs; a failed or timed-out install retires
// the VM (deleted, row dropped). The set is kept on the row, so a take and the
// replacer only treat as good a VM installed with the current set.
//
// Every dependency is passed in; nothing here is global.
package warmpool

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"uuid"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/scheduler"
)

// Defaults of [Options].
const (
	// DefaultInterval is the pause between two rounds.
	DefaultInterval = 10 * time.Second
	// DefaultMaxAge is how old a ready VM may get.
	DefaultMaxAge = 24 * time.Hour
	// DefaultFresh is how recent a node's inventory must be (the scheduler's
	// default).
	DefaultFresh = scheduler.DefaultFreshWithin
	// DefaultCreateTimeout bounds one CreateVM (a boot).
	DefaultCreateTimeout = 5 * time.Minute
	// DefaultLease is how long a worker holds a row before another may claim
	// it; the holder renews it while it works.
	DefaultLease = time.Minute
	// DefaultParallel bounds the VMs created or deleted at once by one round.
	DefaultParallel = 4
	// DefaultInstallParallel bounds the installs one instance runs at once
	// (they run apart from the rounds, see [Pool.RunOnce]).
	DefaultInstallParallel = 4
	// installCommand is what a pool VM runs per provider.
	installCommand = "bbraft-agents install "
	// backoffMin and backoffMax bound the pause after a failed install on a
	// node: it doubles from the first to the second.
	backoffMin = time.Minute
	backoffMax = 30 * time.Minute
	// giveUpAfter is how old a creating row may get before a VM that is still
	// not ready is deleted.
	giveUpAfter = 15 * time.Minute
	// claimBatch is the number of rows one round claims for recovery.
	claimBatch = 20
)

// Store is the database surface the pool uses; *db.Store implements it.
type Store interface {
	InsertPoolVM(ctx context.Context, p db.InsertPoolVMParams) (db.PoolVM, error)
	RenewPoolLease(ctx context.Context, id string, token uuid.UUID, lease time.Duration) error
	MarkPoolVMReady(ctx context.Context, id string, token uuid.UUID, image string) error
	MarkPoolVMDeleting(ctx context.Context, id string, token uuid.UUID, lease time.Duration) error
	MarkPoolVMReleased(ctx context.Context, id string, token uuid.UUID) error
	DropPoolVM(ctx context.Context, id string, token uuid.UUID) error
	ClaimPoolWork(ctx context.Context, p db.ClaimPoolWorkParams) ([]db.PoolVM, error)
	TrimPoolVMs(ctx context.Context, machineType string, target int, fresh time.Duration, token uuid.UUID, lease time.Duration) ([]db.PoolVM, error)
	PoolCounts(ctx context.Context, fresh time.Duration) ([]db.PoolCount, error)
	// SweepTakenPoolVMs drops the taken rows whose sandbox no longer boots
	// (the provision job drops its own; this catches one that ended first).
	SweepTakenPoolVMs(ctx context.Context) (int, error)
}

// Placer ranks nodes for a request; *scheduler.Scheduler implements it.
type Placer interface {
	Place(ctx context.Context, req scheduler.PlaceRequest) ([]scheduler.Candidate, error)
}

// Dial opens a client for one node and returns its closer.
type Dial func(nodeID string) (nodev1.NodeClient, io.Closer, error)

// Options configures a [Pool]. Store, Placer, Dial and Logger are required.
type Options struct {
	Store  Store
	Placer Placer
	Dial   Dial
	Logger *slog.Logger

	// Size is the number of VMs kept per machine type name; a type that is
	// absent or 0 has no pool.
	Size map[string]int
	// MaxAge, Interval, Fresh, CreateTimeout, Lease and Parallel default as
	// the constants above when zero.
	MaxAge        time.Duration
	Interval      time.Duration
	Fresh         time.Duration
	CreateTimeout time.Duration
	Lease         time.Duration
	Parallel      int
	// DiskLowPercent is the installation's disk-pressure threshold
	// (-lifecycle.disk-low-percent, 0 for none): a node that would fall below
	// it with one more pool VM is not given one, so the pool does not refill
	// what disk pressure just cleared.
	DiskLowPercent int
	// NewID makes the id of a new pool VM; ids.Sandbox when nil.
	NewID func() string

	// Agents are the providers installed in every new pool VM before it is
	// ready (-pool.agents), canonical names or aliases; empty for none. An
	// unknown name is an error from [New].
	Agents []string
	// AgentsTimeout bounds all the installs of one VM;
	// [agentwire.DefaultPoolAgentsTimeout] when zero.
	AgentsTimeout time.Duration
	// InstallParallel bounds the installs this instance runs at once;
	// DefaultInstallParallel when zero.
	InstallParallel int
	// Now is the clock of the install backoff; time.Now when nil.
	Now func() time.Time
	// AgentsDeny is the server's own BBRAFT_AGENTS_DENY, passed to every
	// install command as a second guard (empty: not passed).
	AgentsDeny string
}

// Pool fills and replaces the warm pool.
type Pool struct {
	store          Store
	placer         Placer
	dial           Dial
	log            *slog.Logger
	size           map[string]int
	maxAge         time.Duration
	interval       time.Duration
	fresh          time.Duration
	createTimeout  time.Duration
	lease          time.Duration
	parallel       int
	diskLowPercent int
	newID          func() string
	agents         []agentwire.Provider // canonical, sorted
	agentsKey      string               // agents joined by commas: the row's set
	agentsTimeout  time.Duration
	agentsDeny     string
	now            func() time.Time

	// Installs run apart from the rounds: bg tracks them, installSem bounds
	// them, and backoff holds, per node, the pause after a failed install.
	bg         sync.WaitGroup
	installSem chan struct{}
	mu         sync.Mutex
	backoff    map[string]*installBackoff
}

// installBackoff is the pause a node is under after failed installs.
type installBackoff struct {
	until time.Time
	delay time.Duration
}

// New validates opts and returns the pool.
func New(opts Options) (*Pool, error) {
	if opts.Store == nil || opts.Placer == nil || opts.Dial == nil || opts.Logger == nil {
		return nil, errors.New("warmpool: New needs a Store, a Placer, a Dial and a logger")
	}
	for name, n := range opts.Size {
		if _, ok := machinetype.Lookup(name); !ok {
			return nil, errors.New("warmpool: unknown machine type " + name)
		}
		if n < 0 {
			return nil, errors.New("warmpool: size of " + name + " is negative")
		}
	}
	if opts.MaxAge < 0 || opts.Interval < 0 || opts.Fresh < 0 || opts.CreateTimeout < 0 ||
		opts.Lease < 0 || opts.Parallel < 0 || opts.AgentsTimeout < 0 || opts.InstallParallel < 0 || opts.DiskLowPercent < 0 || opts.DiskLowPercent > 100 {
		return nil, errors.New("warmpool: durations, counts and the percent must not be negative")
	}
	agents, err := agentwire.PoolAgentSet(opts.Agents)
	if err != nil {
		return nil, fmt.Errorf("warmpool: agents: %w", err)
	}
	p := &Pool{
		agents:         agents,
		agentsKey:      agentwire.PoolAgentKey(agents),
		agentsTimeout:  cmp.Or(opts.AgentsTimeout, agentwire.DefaultPoolAgentsTimeout),
		agentsDeny:     opts.AgentsDeny,
		now:            opts.Now,
		installSem:     make(chan struct{}, cmp.Or(opts.InstallParallel, DefaultInstallParallel)),
		backoff:        map[string]*installBackoff{},
		store:          opts.Store,
		placer:         opts.Placer,
		dial:           opts.Dial,
		log:            opts.Logger,
		size:           opts.Size,
		maxAge:         cmp.Or(opts.MaxAge, DefaultMaxAge),
		interval:       cmp.Or(opts.Interval, DefaultInterval),
		fresh:          cmp.Or(opts.Fresh, DefaultFresh),
		createTimeout:  cmp.Or(opts.CreateTimeout, DefaultCreateTimeout),
		lease:          cmp.Or(opts.Lease, DefaultLease),
		parallel:       cmp.Or(opts.Parallel, DefaultParallel),
		diskLowPercent: opts.DiskLowPercent,
		newID:          opts.NewID,
	}
	if p.newID == nil {
		p.newID = ids.Sandbox
	}
	if p.now == nil {
		p.now = time.Now
	}
	return p, nil
}

// Run does a round now and then every interval until ctx ends.
func (p *Pool) Run(ctx context.Context) error {
	t := time.NewTicker(p.interval)
	defer t.Stop()
	for {
		p.RunOnce(ctx)
		select {
		case <-ctx.Done():
			p.bg.Wait()
			return nil
		case <-t.C:
		}
	}
}

// Wait returns when the installs this instance started apart from its rounds
// have ended (they end with their context, a lost lease or their bound).
func (p *Pool) Wait() { p.bg.Wait() }

// RunOnce does one round: recover and replace, trim, fill. Failures are
// logged and left to the next round. A round never waits for an install: a VM
// that booted (or a recovered one) is installed apart, holding its lease, and
// the next round sees its row as creating and leaves it alone.
func (p *Pool) RunOnce(ctx context.Context) {
	token := uuid.NewV7()
	var wg sync.WaitGroup
	sem := make(chan struct{}, p.parallel)
	run := func(fn func()) {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			fn()
		})
	}

	p.sweepTaken(ctx)
	p.work(ctx, token, run)
	wg.Wait()
	if ctx.Err() != nil {
		return
	}
	p.fill(ctx, token, run)
	wg.Wait()
}

// sweepTaken drops the taken rows a create left behind: its sandbox was
// deleted or failed before its provision job dropped the row. The VM is the
// sandbox's, so it is never deleted from here.
func (p *Pool) sweepTaken(ctx context.Context) {
	n, err := p.store.SweepTakenPoolVMs(ctx)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			p.log.Warn("warm pool: sweeping taken rows failed", "reason", reason(err))
		}
	case n > 0:
		p.log.Info("warm pool: dropped taken rows whose sandbox no longer boots", "rows", n)
	}
}

// work claims the rows that need action and handles each.
func (p *Pool) work(ctx context.Context, token uuid.UUID, run func(func())) {
	rows, err := p.store.ClaimPoolWork(ctx, db.ClaimPoolWorkParams{
		Token: token, Lease: p.lease, MaxAge: p.maxAge, Agents: p.agentsKey, Limit: claimBatch,
	})
	if err != nil {
		if ctx.Err() == nil {
			p.log.Warn("warm pool: claim failed", "reason", reason(err))
		}
		return
	}
	for _, row := range rows {
		run(func() { p.handle(ctx, token, row) })
	}
}

// handle acts on one claimed row (the caller holds its lease).
func (p *Pool) handle(ctx context.Context, token uuid.UUID, row db.PoolVM) {
	switch row.State {
	case db.PoolDeleting:
		p.deleteAndDrop(ctx, token, row)
	case db.PoolCreating:
		p.recoverCreating(ctx, token, row)
	}
}

// recoverCreating decides a creating row whose lease ran out: its filler died
// or hung between the insert and the answer. GetVM says what happened.
func (p *Pool) recoverCreating(ctx context.Context, token uuid.UUID, row db.PoolVM) {
	vm, err := p.getVM(ctx, row)
	switch {
	case err == nil && vm.GetState() == nodev1.VMState_VM_STATE_READY && vm.GetPool():
		p.recoverReady(ctx, token, row, vm)
	case err == nil && vm.GetState() == nodev1.VMState_VM_STATE_BOOTING && time.Since(row.CreatedAt) < giveUpAfter:
		// Still booting: keep the row and look again later.
		if err := p.store.RenewPoolLease(ctx, row.ID, token, p.lease); err != nil && ctx.Err() == nil {
			p.log.Debug("warm pool: renew failed", "vmid", row.ID, "reason", reason(err))
		}
	case err == nil || status.Code(err) == codes.NotFound:
		// Not ready and not going to be, or not there: delete (idempotent) and drop.
		p.markDeletingAndDelete(ctx, token, row)
	default:
		// The node did not answer: release the row, so that the next round tries again.
		p.release(ctx, token, row)
	}
}

// recoverReady finishes a creating row whose VM booted. Its installs may not
// have finished (or not started): a row for another agent set is retired, one
// for this set runs them again (bbraft-agents install is idempotent) before it
// is ready.
func (p *Pool) recoverReady(ctx context.Context, token uuid.UUID, row db.PoolVM, vm *nodev1.VM) {
	if row.Agents != p.agentsKey {
		p.log.Info("warm pool: retiring a recovered VM with another agent set", "vmid", row.ID, "node", row.NodeID)
		p.markDeletingAndDelete(ctx, token, row)
		return
	}
	p.finish(ctx, token, row, vm.GetImage(), "recovered a VM")
}

// finish makes a booted VM ready: at once without agents, otherwise after its
// installs, which run apart from the round (see [Pool.RunOnce]).
func (p *Pool) finish(ctx context.Context, token uuid.UUID, row db.PoolVM, image, what string) {
	if len(p.agents) == 0 {
		p.markReady(ctx, token, row, image, what)
		return
	}
	p.bg.Go(func() {
		lctx, cancelLease := context.WithCancel(ctx)
		defer cancelLease()
		stop := p.keepLease(lctx, token, row.ID, cancelLease)
		defer stop()
		select {
		case p.installSem <- struct{}{}:
			defer func() { <-p.installSem }()
		case <-lctx.Done():
			return
		}
		if p.install(lctx, ctx, token, row) {
			p.markReady(ctx, token, row, image, what)
		}
	})
}

// markReady marks the row ready and logs what.
func (p *Pool) markReady(ctx context.Context, token uuid.UUID, row db.PoolVM, image, what string) {
	switch err := p.store.MarkPoolVMReady(ctx, row.ID, token, image); {
	case err == nil:
		p.log.Info("warm pool: "+what, "vmid", row.ID, "node", row.NodeID, "type", row.MachineType)
	case errors.Is(err, db.ErrConflict):
		// Lost the lease: its new holder decides.
	case ctx.Err() == nil:
		p.log.Warn("warm pool: mark ready failed", "vmid", row.ID, "reason", reason(err))
	}
}

// getVM asks the row's node about its VM.
func (p *Pool) getVM(ctx context.Context, row db.PoolVM) (*nodev1.VM, error) {
	client, closer, err := p.dial(row.NodeID)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	gctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return client.GetVM(gctx, &nodev1.GetVMRequest{SandboxId: row.ID})
}

// markDeletingAndDelete turns the row into deleting, then deletes.
func (p *Pool) markDeletingAndDelete(ctx context.Context, token uuid.UUID, row db.PoolVM) {
	if err := p.store.MarkPoolVMDeleting(ctx, row.ID, token, p.lease); err != nil {
		if !errors.Is(err, db.ErrConflict) && ctx.Err() == nil {
			p.log.Warn("warm pool: mark deleting failed", "vmid", row.ID, "reason", reason(err))
		}
		return
	}
	p.deleteAndDrop(ctx, token, row)
}

// deleteAndDrop deletes a VM on its node (idempotent) and drops its row with
// the reservation. A failed DeleteVM releases the row for the next round.
func (p *Pool) deleteAndDrop(ctx context.Context, token uuid.UUID, row db.PoolVM) {
	if err := p.deleteVM(ctx, row); err != nil {
		if ctx.Err() == nil {
			p.log.Warn("warm pool: delete failed; retrying next round", "vmid", row.ID, "node", row.NodeID, "reason", reason(err))
			p.release(ctx, token, row)
		}
		return
	}
	switch err := p.store.DropPoolVM(ctx, row.ID, token); {
	case err == nil:
		p.log.Info("warm pool: VM deleted", "vmid", row.ID, "node", row.NodeID, "type", row.MachineType)
	case !errors.Is(err, db.ErrConflict) && ctx.Err() == nil:
		p.log.Warn("warm pool: drop failed", "vmid", row.ID, "reason", reason(err))
	}
}

func (p *Pool) deleteVM(ctx context.Context, row db.PoolVM) error {
	client, closer, err := p.dial(row.NodeID)
	if err != nil {
		return err
	}
	defer closer.Close()
	dctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	_, err = client.DeleteVM(dctx, &nodev1.DeleteVMRequest{SandboxId: row.ID})
	if status.Code(err) == codes.NotFound {
		return nil
	}
	return err
}

// release ends the lease on a row we cannot finish now.
func (p *Pool) release(ctx context.Context, token uuid.UUID, row db.PoolVM) {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	if err := p.store.MarkPoolVMReleased(rctx, row.ID, token); err != nil {
		p.log.Debug("warm pool: release failed", "vmid", row.ID, "reason", reason(err))
	}
}

// fill trims types over their target and adds the missing VMs of the others.
func (p *Pool) fill(ctx context.Context, token uuid.UUID, run func(func())) {
	counts, err := p.store.PoolCounts(ctx, p.fresh)
	if err != nil {
		p.log.Warn("warm pool: count failed", "reason", reason(err))
		return
	}
	have := map[string]int{}   // per type: creating + ready
	onNode := map[string]int{} // per node: creating + ready, all types
	for _, c := range counts {
		have[c.MachineType] += c.Creating + c.Ready
		onNode[c.NodeID] += c.Creating + c.Ready
	}
	for _, t := range machinetype.All {
		if ctx.Err() != nil {
			return
		}
		target := p.size[t.Name]
		switch missing := target - have[t.Name]; {
		case missing < 0:
			p.trim(ctx, token, t.Name, target, run)
		case missing > 0:
			p.add(ctx, token, t, target, missing, onNode, run)
		}
	}
}

// trim marks the VMs above target for deletion.
func (p *Pool) trim(ctx context.Context, token uuid.UUID, name string, target int, run func(func())) {
	rows, err := p.store.TrimPoolVMs(ctx, name, target, p.fresh, token, p.lease)
	if err != nil {
		p.log.Warn("warm pool: trim failed", "type", name, "reason", reason(err))
		return
	}
	for _, row := range rows {
		run(func() { p.deleteAndDrop(ctx, token, row) })
	}
}

// add places and inserts up to missing VMs of type t, then boots them.
func (p *Pool) add(ctx context.Context, token uuid.UUID, t machinetype.Type, target, missing int, onNode map[string]int, run func(func())) {
	reserve := db.Resources{VCPUs: t.VCPUs, MemoryMiB: t.MemoryMiB, DiskGiB: t.DiskGiB}
	for range missing {
		if ctx.Err() != nil {
			return
		}
		row, ok := p.insertOne(ctx, token, t.Name, reserve, target, onNode)
		if !ok {
			return
		}
		run(func() { p.create(ctx, token, t, row) })
	}
}

// insertOne chooses a node for one more VM of type name and inserts its
// creating row (with the reservation). ok is false when no row was made: the
// type is full, no node fits, or the store failed.
func (p *Pool) insertOne(ctx context.Context, token uuid.UUID, name string, reserve db.Resources, target int, onNode map[string]int) (db.PoolVM, bool) {
	cands, err := p.placer.Place(ctx, scheduler.PlaceRequest{Reserve: reserve, NeedEnvironment: true})
	if err != nil {
		if ctx.Err() == nil {
			p.log.Debug("warm pool: no node for a pool VM", "type", name, "reason", reason(err))
		}
		return db.PoolVM{}, false
	}
	cands = slices.DeleteFunc(cands, func(c scheduler.Candidate) bool { return !p.usable(c, reserve) || p.backingOff(c.Node.ID) })
	// Fewer pool VMs first; the scheduler's order breaks ties.
	slices.SortStableFunc(cands, func(a, b scheduler.Candidate) int { return onNode[a.Node.ID] - onNode[b.Node.ID] })
	for _, c := range cands {
		row, err := p.store.InsertPoolVM(ctx, db.InsertPoolVMParams{
			ID: p.newID(), NodeID: c.Node.ID, MachineType: name, Reserve: reserve,
			Target: target, Agents: p.agentsKey, Fresh: p.fresh, Lease: p.lease + p.createTimeout, Token: token,
		})
		switch {
		case err == nil:
			onNode[c.Node.ID]++
			return row, true
		case errors.Is(err, db.ErrPoolFull):
			return db.PoolVM{}, false
		case errors.Is(err, db.ErrNoCapacity), errors.Is(err, db.ErrNodeGone):
			continue // another node
		default:
			if ctx.Err() == nil {
				p.log.Warn("warm pool: insert failed", "type", name, "reason", reason(err))
			}
			return db.PoolVM{}, false
		}
	}
	return db.PoolVM{}, false
}

// usable reports whether a placement candidate may hold a pool VM: its live
// Info has assign and environment, it is not forgotten, and the VM would not
// leave it short of disk.
func (p *Pool) usable(c scheduler.Candidate, reserve db.Resources) bool {
	if c.Node.ForgottenAt != nil || !c.Info.GetAssign() || !c.Info.GetEnvironment() {
		return false
	}
	if p.diskLowPercent > 0 && c.Node.Total.DiskGiB > 0 {
		free := c.Node.Free().DiskGiB
		if free < reserve.DiskGiB || (free-reserve.DiskGiB)*100 < c.Node.Total.DiskGiB*uint64(p.diskLowPercent) {
			return false
		}
	}
	return true
}

// create boots the VM of a row this round inserted: CreateVM blocks until the
// VM is READY. It keeps the row's lease alive meanwhile. An error ends in
// DeleteVM (idempotent) and a dropped row; a shutdown leaves the row to be
// recovered when its lease runs out.
func (p *Pool) create(ctx context.Context, token uuid.UUID, t machinetype.Type, row db.PoolVM) {
	// lctx ends when the lease is lost; the boot and the installs each have
	// their own bound under it.
	lctx, cancelLease := context.WithCancel(ctx)
	defer cancelLease()
	stop := p.keepLease(lctx, token, row.ID, cancelLease)
	defer stop()
	cctx, cancel := context.WithTimeout(lctx, p.createTimeout)
	defer cancel()

	vm, err := p.createVM(cctx, t, row)
	if err == nil && (vm.GetState() != nodev1.VMState_VM_STATE_READY || !vm.GetPool()) {
		err = errors.New("the node did not return a READY pool VM")
	}
	if err != nil {
		if ctx.Err() != nil {
			return // shutting down: lease expiry recovers the row
		}
		p.log.Warn("warm pool: creating a VM failed", "vmid", row.ID, "node", row.NodeID, "type", row.MachineType, "reason", reason(err))
		p.markDeletingAndDelete(ctx, token, row)
		return
	}
	p.finish(ctx, token, row, vm.GetImage(), "VM ready")
}

// install runs the installs of the pool's agent set in the VM of row, one
// provider after another, within the installs' own bound, and reports whether
// the VM may be marked ready. ctx ends with the lease; parent is the pool's
// own context (a shutdown leaves the row for lease expiry to recover). A
// failed install (any exit but 0, a timeout, a lost stream) logs the provider,
// the exit code and the duration, never the output, and retires the VM:
// deleted and its row dropped, so a half-installed VM is never handed out. It
// also puts the node under a backoff ([Pool.installFailed]) so that a harness
// that cannot install does not boot, install and retire VMs in a hot loop.
func (p *Pool) install(ctx, parent context.Context, token uuid.UUID, row db.PoolVM) bool {
	ictx, cancel := context.WithTimeout(ctx, p.agentsTimeout)
	defer cancel()
	for _, provider := range p.agents {
		start := time.Now()
		code, err := p.installOne(ictx, row, provider)
		if err == nil && code == 0 {
			p.log.Info("warm pool: agent installed", "vmid", row.ID, "provider", provider, "duration", time.Since(start).Round(time.Millisecond))
			continue
		}
		if ctx.Err() != nil {
			return false // shutting down or the lease is lost: its holder decides
		}
		attrs := []any{"vmid", row.ID, "node", row.NodeID, "provider", provider,
			"duration", time.Since(start).Round(time.Millisecond)}
		switch {
		case ictx.Err() != nil:
			attrs = append(attrs, "reason", "timeout")
		case err != nil:
			attrs = append(attrs, "reason", reason(err))
		default:
			attrs = append(attrs, "exit", code)
		}
		p.log.Warn("warm pool: installing an agent failed; retiring the VM", attrs...)
		p.installFailed(row.NodeID)
		p.markDeletingAndDelete(parent, token, row)
		return false
	}
	p.installSucceeded(row.NodeID)
	return true
}

// installFailed puts a node under a backoff: no pool VM is placed on it until
// the pause has passed. The pause starts at [backoffMin], doubles with each
// failure after an expired pause up to [backoffMax] and ends with a success
// ([Pool.installSucceeded]). A failure inside a pause (a VM that was already
// installing) changes nothing, so each step is logged once.
func (p *Pool) installFailed(nodeID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	now := p.now()
	st := p.backoff[nodeID]
	if st != nil && now.Before(st.until) {
		return
	}
	if st == nil {
		st = &installBackoff{}
		p.backoff[nodeID] = st
	}
	st.delay = min(max(2*st.delay, backoffMin), backoffMax)
	st.until = now.Add(st.delay)
	p.log.Warn("warm pool: installs fail on this node; no pool VM is placed on it for a while", "node", nodeID, "pause", st.delay)
}

// installSucceeded ends a node's backoff.
func (p *Pool) installSucceeded(nodeID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.backoff, nodeID)
}

// backingOff reports whether a node is under a backoff.
func (p *Pool) backingOff(nodeID string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.backoff[nodeID]
	return st != nil && p.now().Before(st.until)
}

// installOne runs `bbraft-agents install <name>` as the sandbox user in the
// pool VM and answers its exit code (-1 when a signal ended it). The name is
// the provider's installer ([agentwire.Provider.Installer]). Its output is
// read and dropped. The server's deny list goes into the command's
// environment; nothing else does, so no credential of any kind reaches the VM.
func (p *Pool) installOne(ctx context.Context, row db.PoolVM, provider agentwire.Provider) (int, error) {
	client, closer, err := p.dial(row.NodeID)
	if err != nil {
		return 0, err
	}
	defer closer.Close()
	req := &nodev1.ExecRequest{SandboxId: row.ID, Command: installCommand + provider.InstallerName()}
	if dl, ok := ctx.Deadline(); ok {
		// The node kills the command at the same bound (rounded up).
		req.TimeoutSeconds = uint32(max(1, int(time.Until(dl).Seconds()+1)))
	}
	if p.agentsDeny != "" {
		req.Env = map[string]string{agentwire.DenyEnv: p.agentsDeny}
	}
	stream, err := client.Exec(ctx, req)
	if err != nil {
		return 0, err
	}
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return 0, errors.New("the install ended without an exit")
		}
		if err != nil {
			return 0, err
		}
		if exit := ev.GetExit(); exit != nil {
			switch {
			case exit.GetTimedOut():
				return 0, context.DeadlineExceeded
			case exit.ExitCode == nil:
				return -1, nil
			}
			return int(exit.GetExitCode()), nil
		}
	}
}

func (p *Pool) createVM(ctx context.Context, t machinetype.Type, row db.PoolVM) (*nodev1.VM, error) {
	client, closer, err := p.dial(row.NodeID)
	if err != nil {
		return nil, err
	}
	defer closer.Close()
	// No hostname (the contract refuses one for a pool VM) and no image: the
	// node's default one.
	return client.CreateVM(ctx, &nodev1.CreateVMRequest{
		SandboxId:   row.ID,
		Resources:   t.Resources(),
		Pool:        true,
		HoldIngress: true,
		MachineId:   row.MachineID,
	})
}

// keepLease renews the row's lease every third of it until the returned stop
// is called. It calls cancel when another worker owns the row (a conflict) and
// when the last renewal that worked is older than the lease: the holder stops
// at a local deadline, before anyone else can claim the row (a database
// outage longer than the lease), so that no two instances act on one VM.
func (p *Pool) keepLease(ctx context.Context, token uuid.UUID, id string, cancel context.CancelFunc) (stop func()) {
	ctx, end := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Go(func() {
		every := max(p.lease/3, time.Millisecond)
		t := time.NewTicker(every)
		defer t.Stop()
		lastOK := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				rctx, stopRenew := context.WithTimeout(ctx, every)
				err := p.store.RenewPoolLease(rctx, id, token, p.lease+p.createTimeout)
				stopRenew()
				switch {
				case err == nil:
					lastOK = time.Now()
				case errors.Is(err, db.ErrConflict):
					cancel()
					return
				case time.Since(lastOK) >= p.lease:
					p.log.Warn("warm pool: the lease could not be renewed in time; giving up the VM", "vmid", id)
					cancel()
					return
				}
			}
		}
	})
	return func() { end(); wg.Wait() }
}

// reason is a log-safe name of an error: its gRPC code, or its text for the
// errors this package and the store make. Driver and node text may carry
// addresses, so it is not repeated.
func reason(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, db.ErrNoCapacity):
		return "no capacity"
	case errors.Is(err, scheduler.ErrNoNode):
		return "no connected node"
	case errors.Is(err, scheduler.ErrNoCapacity):
		return "no node with capacity"
	}
	if s, ok := status.FromError(err); ok {
		return "node " + s.Code().String()
	}
	return "error"
}
