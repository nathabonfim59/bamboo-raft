package nodenet

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/netip"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

var (
	// ErrPoolExhausted reports that Config.Prefix has no free guest address.
	ErrPoolExhausted = errors.New("nodenet: guest address pool exhausted")
	// ErrPortExhausted reports that an ingress port pool, Config.SSHPorts or
	// Config.RawPorts, has no free port. The wrapping error names the pool.
	ErrPortExhausted = errors.New("nodenet: ingress port pool exhausted")
	// ErrClosed reports use of a Manager after Close.
	ErrClosed = errors.New("nodenet: manager is closed")
)

// cleanupTimeout bounds rollback and release commands. They run with a context
// detached from the caller's cancellation, so a cancelled boot still frees
// what it created.
const cleanupTimeout = 5 * time.Second

// Lease is one sandbox's live network attachment: the durable [Allocation]
// plus the descriptors and guest parameters needed to launch QEMU.
//
// The caller owns Tap and Vhost and must Close the lease once QEMU has the
// descriptors (QEMU duplicates them into the child). Releasing the sandbox is
// Release, not Close.
type Lease struct {
	Allocation
	// Resolvers are the guest's DNS servers; they are configuration, not part
	// of the durable identity.
	Resolvers []netip.Addr
	// SSHEndpoint is the externally reachable SSH address:port, or the zero
	// value when SSH ingress is not configured.
	SSHEndpoint netip.AddrPort
	// Tap is the pre-opened TAP descriptor for "-netdev tap,fd=N".
	Tap *os.File
	// Vhost is the pre-opened /dev/vhost-net descriptor, or nil.
	Vhost *os.File
}

// Close closes the lease's descriptors. It is idempotent and never touches the
// host network state.
func (l *Lease) Close() error {
	if l == nil {
		return nil
	}
	var errs []error
	if l.Tap != nil {
		errs = append(errs, l.Tap.Close())
		l.Tap = nil
	}
	if l.Vhost != nil {
		errs = append(errs, l.Vhost.Close())
		l.Vhost = nil
	}
	return errors.Join(errs...)
}

// Manager owns a node's VM network. All methods are safe for concurrent use;
// mutations are serialized because every one of them rewrites the nftables
// tables from the current allocation set.
//
// One Manager owns one state directory. Node roles share nothing in-process,
// so a second manager for the same directory is an operator error, not a
// supported mode.
type Manager struct {
	cfg  Config
	deps Deps
	log  *slog.Logger
	root *os.Root

	// readSysctl and now are seams for tests; production reads /proc/sys in the
	// manager's own namespace (the node's) and uses the host clock.
	readSysctl func(context.Context, string) ([]byte, error)
	now        func() time.Time
	// dialControl, when set, replaces the SO_MARK control DialGuest installs
	// on its net.Dialer; tests substitute it to dial without CAP_NET_ADMIN or
	// to observe the call.
	dialControl func(network, address string, c syscall.RawConn) error
	// state is the durable allocation store; tests replace it to inject commit
	// faults.
	state stateStore

	mu     sync.Mutex
	allocs map[string]Allocation
	// held is the set of sandboxes whose SSH ingress is held, an immutable
	// snapshot replaced (publishHeldLocked) where the outcome of New, Setup,
	// OpenIngress, Release and Reconcile is decided. IngressHeld reads it
	// without m.mu, so it never waits for a ruleset.
	held atomic.Pointer[map[string]struct{}]
}

// publishHeldLocked replaces the held snapshot with what m.allocs says now.
// Callers hold m.mu and run it when the operation is over, so the snapshot
// never says open before an open has succeeded, record included, and says
// held again once a failed open was rolled back.
func (m *Manager) publishHeldLocked() {
	set := make(map[string]struct{})
	for id, a := range m.allocs {
		if a.IngressHeld {
			set[id] = struct{}{}
		}
	}
	m.held.Store(&set)
}

// New validates cfg, opens the state directory and loads the persisted
// allocations. A state file that disagrees with cfg is ErrStateMismatch: the
// node refuses to start with guests it cannot describe rather than
// re-addressing them.
func New(cfg Config, deps Deps) (*Manager, error) {
	cfg = cfg.normalize()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
		return nil, fmt.Errorf("nodenet: create state directory %s: %w", cfg.StateDir, err)
	}
	root, err := os.OpenRoot(cfg.StateDir)
	if err != nil {
		return nil, fmt.Errorf("nodenet: open state directory %s: %w", cfg.StateDir, err)
	}
	allocs, err := loadAllocations(root, cfg)
	if err != nil {
		root.Close()
		return nil, err
	}
	m := &Manager{
		cfg:        cfg,
		deps:       deps,
		log:        deps.logger(),
		root:       root,
		readSysctl: readSysctl,
		now:        time.Now,
		state:      fileStates{},
		allocs:     allocs,
	}
	m.publishHeldLocked()
	m.log.Debug("nodenet: manager ready", "bridge", cfg.Bridge, "prefix", cfg.Prefix, "allocations", len(allocs))
	return m, nil
}

// Close releases the state directory handle. The manager must not be used
// afterwards; host resources are unaffected (Release owns those).
func (m *Manager) Close() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return nil
	}
	err := m.root.Close()
	m.root = nil
	return err
}

// Setup allocates and applies the sandbox's network, or adopts the existing
// allocation when one is persisted for it. Called again after the first lease
// was closed (a retry or a node restart), it returns the same address, MAC, TAP
// and SSH port and re-applies the rules.
//
// holdIngress is the value of this start: true leaves the sandbox's SSH
// ingress closed (no DNAT, forward or reply rule) until OpenIngress. An
// adopted allocation takes it, in the ruleset and on disk, before Setup
// returns; raw ports are never held.
//
// Setup returns before QEMU starts. The descriptors in the lease are already
// usable; the TAP is brought up only after the rules that constrain it exist,
// so no frame can escape unvalidated. The caller owns the descriptors and must
// Close the lease once QEMU has them: a second TUNSETIFF on a TAP that another
// descriptor still holds fails with EBUSY by design.
func (m *Manager) Setup(ctx context.Context, sandboxID string, holdIngress bool) (*Lease, error) {
	return m.SetupIngress(ctx, sandboxID, IngressState{Held: holdIngress})
}

// IngressState is what a start decides about the sandbox's SSH ingress.
type IngressState struct {
	// Held is the start's hold (hold_ingress): no SSH rule until OpenIngress.
	Held bool
	// Closed is the closed state the node keeps for the VM
	// (SetIngressClosed): the DNAT and the reset rules from the first
	// ruleset that names the sandbox.
	Closed bool
}

// SetupIngress is Setup with the whole ingress state of the start. An adopted
// allocation takes Held as it is; it takes Closed only to close: a closed
// allocation is opened by SetIngressClosed alone, which deletes the flows of
// the closed ingress first.
func (m *Manager) SetupIngress(ctx context.Context, sandboxID string, ingress IngressState) (*Lease, error) {
	holdIngress := ingress.Held
	if !ids.ValidSandbox(sandboxID) {
		return nil, fmt.Errorf("nodenet: invalid sandbox id %q", sandboxID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.publishHeldLocked()
	if m.root == nil {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if existing, ok := m.allocs[sandboxID]; ok {
		adopted := existing.clone()
		adopted.IngressHeld = holdIngress
		adopted.IngressClosed = existing.IngressClosed || ingress.Closed
		m.allocs[sandboxID] = adopted
		lease, err := m.activate(ctx, adopted, true)
		if err != nil {
			if existing.IngressHeld != adopted.IngressHeld || existing.IngressClosed != adopted.IngressClosed {
				// Back to what the record on disk says, in memory and in
				// the rules, so the three never disagree for long.
				m.allocs[sandboxID] = existing
				cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
				defer cancel()
				if rerr := m.applyRules(cleanupCtx); rerr != nil {
					err = errors.Join(err, fmt.Errorf("restore rules: %w", rerr))
				}
			}
			return nil, fmt.Errorf("nodenet: adopt %s: %w", sandboxID, err)
		}
		return lease, nil
	}
	// A guest must never be given an address the host itself holds, even when
	// the interface appeared after CheckHost ran.
	local, err := m.hostAddrs(ctx)
	if err != nil {
		return nil, err
	}
	alloc, err := m.allocate(sandboxID, local)
	if err != nil {
		return nil, err
	}
	alloc.IngressHeld = holdIngress
	alloc.IngressClosed = ingress.Closed
	lease, err := m.activate(ctx, alloc, false)
	if err != nil {
		return nil, fmt.Errorf("nodenet: setup %s: %w", sandboxID, err)
	}
	m.log.Info("nodenet: allocated",
		"sandbox", sandboxID, "ip", alloc.GuestIP, "tap", alloc.TAPName, "sshPort", alloc.SSHPort)
	return lease, nil
}

// activate performs the bridge/TAP/rules/state transaction. existed selects
// whether the allocation came from the state directory: an adopted allocation
// is never deleted by a failed retry, and its durable record is never removed.
func (m *Manager) activate(ctx context.Context, a Allocation, existed bool) (*Lease, error) {
	if err := m.ensureBridge(ctx); err != nil {
		return nil, err
	}
	// Refuse to take over any existing same-name link that does not carry this
	// sandbox's ownership alias. TAPs are only made persistent after the alias
	// exists, so an unmarked same-name link is never ours: it is reported and
	// left untouched.
	if err := m.checkTapAdoptable(ctx, a); err != nil {
		return nil, err
	}
	tap, err := m.deps.taps().OpenTap(ctx, a.TAPName)
	if err != nil {
		return nil, err
	}
	// abandon releases what this call created, or restores an adopted
	// allocation, always closes the descriptor, and joins every error.
	abandon := func(cause error, adopted bool) (*Lease, error) {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		var errs []error
		if adopted {
			// Never delete or leave down a resource that existed before this
			// call. Restore the link so an adopt retry (or the running QEMU)
			// finds it usable.
			if err := m.setLinkUp(cleanupCtx, a.TAPName); err != nil {
				errs = append(errs, fmt.Errorf("restore tap: %w", err))
			}
		} else {
			ruleErr := m.removeFromRules(cleanupCtx, a.SandboxID)
			linkErr := m.deleteOwnedTap(cleanupCtx, a.SandboxID)
			if ruleErr != nil {
				errs = append(errs, ruleErr)
			}
			if linkErr != nil {
				errs = append(errs, linkErr)
			}
			if ruleErr != nil || linkErr != nil {
				// Rollback could not finish. Hold the reservation so the
				// address and port cannot be handed to another sandbox while
				// rules or an owned TAP may still exist; Release or Reconcile
				// finishes the cleanup and is retryable.
				if _, ok := m.allocs[a.SandboxID]; !ok {
					m.allocs[a.SandboxID] = a
				}
			}
		}
		if err := tap.Close(); err != nil {
			errs = append(errs, err)
		}
		if len(errs) == 0 {
			return nil, cause
		}
		return nil, errors.Join(cause, fmt.Errorf("nodenet: rollback: %w", errors.Join(errs...)))
	}

	if err := m.configureTap(ctx, a); err != nil {
		return abandon(err, existed)
	}
	if !existed {
		m.allocs[a.SandboxID] = a
	}
	if err := m.applyRules(ctx); err != nil {
		return abandon(err, existed)
	}
	if err := m.upTap(ctx, a.TAPName); err != nil {
		return abandon(err, existed)
	}
	vhost, err := m.openVhost(ctx)
	if err != nil {
		return abandon(err, existed)
	}
	// Persist only now: the TAP is marked with its ownership alias and its rules
	// exist, so a crash from here on leaves a link Reconcile can sweep. Before
	// this point the device dies with the descriptor, which is what removes the
	// "unmarked same-name link" ambiguity.
	if err := m.deps.taps().PersistTap(ctx, tap); err != nil {
		vhost.Close()
		return abandon(err, existed)
	}
	if err := m.state.Write(m.root, a); err != nil {
		if existed {
			// The durable record predates this call and still describes the
			// same allocation: keep the link and rules, only drop the new
			// descriptors.
			vhost.Close()
			tap.Close()
			return nil, fmt.Errorf("nodenet: refresh state for %s: %w", a.SandboxID, err)
		}
		// The rename may already have committed. Resolve the uncertainty
		// durably: remove the record, and only then roll back. If removal also
		// fails, keep the reservation so a retry adopts it instead of handing
		// the address and port to another sandbox.
		if rmErr := m.state.Remove(m.root, a.SandboxID); rmErr != nil {
			vhostErr := vhost.Close()
			tapErr := tap.Close()
			uncertain := fmt.Errorf("nodenet: state commit for %s is uncertain; the reservation was kept for an adopt retry: %w", a.SandboxID, rmErr)
			return nil, errors.Join(err, uncertain, vhostErr, tapErr)
		}
		vhost.Close()
		return abandon(err, false)
	}
	return m.lease(a, tap, vhost), nil
}

// removeFromRules drops an allocation from the in-memory set and re-renders.
// A failed render restores the entry so a committed rule set and the
// reservation never disagree.
func (m *Manager) removeFromRules(ctx context.Context, sandboxID string) error {
	a, ok := m.allocs[sandboxID]
	delete(m.allocs, sandboxID)
	if err := m.applyRules(ctx); err != nil {
		if ok {
			m.allocs[sandboxID] = a
		}
		return err
	}
	return nil
}

// checkTapAdoptable refuses to touch an existing link unless its ownership
// alias is exactly this sandbox's. A missing link is fine (it will be created
// non-persistently, marked with the alias, and only then persisted, so a crash
// can never leave an unmarked TAP behind and an unmarked same-name link is
// always someone else's).
func (m *Manager) checkTapAdoptable(ctx context.Context, a Allocation) error {
	state, err := m.linkInfo(ctx, a.TAPName)
	if err != nil {
		return err
	}
	switch {
	case state.Kind == "":
		return nil
	case state.Kind == "bridge":
		return fmt.Errorf("nodenet: link %q is a bridge, refusing to use it as a tap", a.TAPName)
	case state.Alias != aliasFor(a.SandboxID):
		return fmt.Errorf("nodenet: link %q exists without this sandbox's ownership alias (found %q); refusing to take it over",
			a.TAPName, state.Alias)
	default:
		return nil
	}
}

// openVhost opens the /dev/vhost-net descriptor every production TAP uses
// (virtio-net with vhost-net). There is no production opt-out:
// a host without the device fails CheckHost and Setup, because falling back to
// userspace virtio networking would be a silent performance and isolation
// regression. Tests substitute Deps.Taps instead of weakening this.
func (m *Manager) openVhost(ctx context.Context) (*os.File, error) {
	f, err := m.deps.taps().OpenVhostNet(ctx)
	if err != nil {
		return nil, err
	}
	if f == nil {
		return nil, errors.New("nodenet: the TAP implementation returned no /dev/vhost-net descriptor")
	}
	return f, nil
}

func (m *Manager) lease(a Allocation, tap, vhost *os.File) *Lease {
	lease := &Lease{
		Allocation: a.clone(),
		Resolvers:  slices.Clone(m.cfg.Resolvers),
		Tap:        tap,
		Vhost:      vhost,
	}
	if a.SSHPort != 0 && a.IngressAddr.IsValid() {
		lease.SSHEndpoint = netip.AddrPortFrom(a.IngressAddr, a.SSHPort)
	}
	return lease
}

// Release removes the sandbox's rules, TAP, state and port, in that order:
// the TAP is quiesced while the original rules still exist, then deleted, then
// removed from the rules, and the durable record goes last. Every step is
// idempotent, so a failed release can be retried. The address, port and state
// stay reserved until the link is gone and the record is durably removed, which
// is what stops a crash from handing a live stale TAP's identity to a new
// sandbox.
//
// Releasing an unknown sandbox succeeds when nothing is left; a same-name link
// that does not carry this package's ownership alias is reported and never
// touched.
func (m *Manager) Release(ctx context.Context, sandboxID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.publishHeldLocked()
	if m.root == nil {
		return ErrClosed
	}
	if !ids.ValidSandbox(sandboxID) {
		return fmt.Errorf("nodenet: invalid sandbox id %q", sandboxID)
	}
	return m.release(ctx, sandboxID)
}

func (m *Manager) release(ctx context.Context, sandboxID string) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()

	a, ok := m.allocs[sandboxID]
	if !ok {
		// No reservation in memory: delete only a link that proves ownership
		// (the alias) and then any durable record.
		var errs []error
		if err := m.deleteOwnedTap(ctx, sandboxID); err != nil {
			errs = append(errs, err)
		}
		if err := m.state.Remove(m.root, sandboxID); err != nil {
			errs = append(errs, err)
		}
		if err := errors.Join(errs...); err != nil {
			return fmt.Errorf("nodenet: release %s: %w", sandboxID, err)
		}
		return nil
	}

	// 1. Prove ownership before touching anything: a foreign same-name link must
	// not be quiesced, even though a down/up would not delete it.
	owned, err := m.ownedTap(ctx, sandboxID)
	if err != nil {
		return fmt.Errorf("nodenet: release %s: %w", sandboxID, err)
	}
	// 2. Quiesce the TAP while the rules that constrain it are still installed.
	if owned.Kind != "" {
		if err := m.setLinkDown(ctx, a.TAPName); err != nil {
			return fmt.Errorf("nodenet: release %s: quiesce tap: %w", sandboxID, err)
		}
	}
	// 3. Delete the owned link. The reservation, the rules and the durable
	// record all survive a failure here.
	if err := m.deleteOwnedTap(ctx, sandboxID); err != nil {
		if upErr := m.setLinkUp(ctx, a.TAPName); upErr != nil {
			err = errors.Join(err, fmt.Errorf("restore tap: %w", upErr))
		}
		return fmt.Errorf("nodenet: release %s: delete tap: %w", sandboxID, err)
	}
	// 4. Remove it from the rules.
	delete(m.allocs, sandboxID)
	if err := m.applyRules(ctx); err != nil {
		m.allocs[sandboxID] = a
		return fmt.Errorf("nodenet: release %s: remove rules: %w", sandboxID, err)
	}
	// 5. Remove the durable record last; until it is gone the address and port
	// remain reserved for this sandbox.
	if err := m.state.Remove(m.root, sandboxID); err != nil {
		m.allocs[sandboxID] = a
		if applyErr := m.applyRules(ctx); applyErr != nil {
			err = errors.Join(err, fmt.Errorf("restore rules: %w", applyErr))
		}
		return fmt.Errorf("nodenet: release %s: remove state: %w", sandboxID, err)
	}
	m.log.Info("nodenet: released", "sandbox", sandboxID, "tap", a.TAPName)
	return nil
}

// Leftovers counts what the host still holds for sandboxID, read again from
// the host and not from the manager's maps: the TAP of its name, whatever
// owns it, its state file and a temporary file of it. Release removes all
// three for a sandbox whose TAP is its own.
func (m *Manager) Leftovers(ctx context.Context, sandboxID string) (int, error) {
	if !ids.ValidSandbox(sandboxID) {
		return 0, fmt.Errorf("nodenet: invalid sandbox id %q", sandboxID)
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return 0, ErrClosed
	}
	left := 0
	link, err := m.linkInfo(ctx, tapFor(sandboxID))
	if err != nil {
		return 0, fmt.Errorf("nodenet: leftovers of %s: %w", sandboxID, err)
	}
	if link.Kind != "" {
		left++
	}
	for _, name := range []string{stateName(sandboxID), tmpPrefix + stateName(sandboxID)} {
		switch _, err := m.root.Lstat(name); {
		case err == nil:
			left++
		case !errors.Is(err, fs.ErrNotExist):
			return 0, fmt.Errorf("nodenet: leftovers of %s: %w", sandboxID, err)
		}
	}
	return left, nil
}

// ReconcileReport lists what Reconcile released or swept.
type ReconcileReport struct {
	// Released holds sandbox ids with a durable allocation that were released,
	// in address order.
	Released []string
	// SweptOrphans holds sandbox ids whose TAP carried our ownership alias but
	// had no durable allocation (a crash before the state commit).
	SweptOrphans []string
}

// Reconcile releases every allocation that is not in live, deletes owned TAPs
// left by a crash before their state commit, and re-renders the rules for the
// rest. It is what a node restart calls before accepting work: with an empty
// live list it releases everything, and it always leaves the owned tables
// installed, even when nothing else changed.
func (m *Manager) Reconcile(ctx context.Context, live []string) (ReconcileReport, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.publishHeldLocked()
	if m.root == nil {
		return ReconcileReport{}, ErrClosed
	}
	keep := make(map[string]struct{}, len(live))
	for _, id := range live {
		keep[id] = struct{}{}
	}
	var report ReconcileReport
	var errs []error
	for _, a := range sortedAllocations(m.allocs) {
		if _, ok := keep[a.SandboxID]; ok {
			continue
		}
		if err := m.release(ctx, a.SandboxID); err != nil {
			errs = append(errs, err)
			continue
		}
		report.Released = append(report.Released, a.SandboxID)
	}
	swept, sweepErr := m.sweepOwnedOrphans(ctx, keep)
	if sweepErr != nil {
		errs = append(errs, sweepErr)
	}
	report.SweptOrphans = swept
	// Always replace the owned tables once the allocation set is final. A
	// release above renders too, but a sweep never does, and a restart may find
	// the tables absent or stale; re-rendering unconditionally is the idempotent
	// way to leave one invariant for every path, including an orphan-only sweep.
	if err := m.applyRules(ctx); err != nil {
		errs = append(errs, err)
	}
	if err := errors.Join(errs...); err != nil {
		return report, fmt.Errorf("nodenet: reconcile: %w", err)
	}
	return report, nil
}

// IngressHeld reports whether the sandbox's SSH ingress is held. A sandbox
// without an allocation is not held.
//
// It never waits: it reads a snapshot published when each operation ended, not
// m.mu, which Setup, Release, OpenIngress and Reconcile hold while nft and ip
// run. It is safe to call under any other lock.
func (m *Manager) IngressHeld(sandboxID string) bool {
	set := m.held.Load()
	if set == nil {
		return false
	}
	_, ok := (*set)[sandboxID]
	return ok
}

// OpenIngress ends the hold of the sandbox's SSH ingress. The ruleset changes
// first and the durable record second: if the ruleset fails nothing changed;
// if the record cannot be written the ruleset is closed again and the error
// returned, so a crash in between comes back closed and the caller repeats.
// A sandbox that is not held, or unknown, is success and changes nothing: no
// ruleset is rendered.
func (m *Manager) OpenIngress(ctx context.Context, sandboxID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	defer m.publishHeldLocked()
	if m.root == nil {
		return ErrClosed
	}
	held, ok := m.allocs[sandboxID]
	if !ok || !held.IngressHeld {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	open := held.clone()
	open.IngressHeld = false
	m.allocs[sandboxID] = open
	if err := m.applyRules(ctx); err != nil {
		m.allocs[sandboxID] = held
		return fmt.Errorf("nodenet: open ingress of %s: %w", sandboxID, err)
	}
	if err := m.state.Write(m.root, open); err != nil {
		m.allocs[sandboxID] = held
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		errs := []error{fmt.Errorf("nodenet: record the open ingress of %s: %w", sandboxID, err)}
		if rerr := m.applyRules(cleanupCtx); rerr != nil {
			errs = append(errs, fmt.Errorf("close the ruleset again: %w", rerr))
		}
		// The rename may have committed before the error: write the held
		// record again so the disk and the ruleset agree on closed.
		if werr := m.state.Write(m.root, held); werr != nil {
			errs = append(errs, fmt.Errorf("restore the held record: %w", werr))
		}
		return errors.Join(errs...)
	}
	m.log.Info("nodenet: ingress opened", "sandbox", sandboxID)
	return nil
}

// IngressClosed reports whether the sandbox's allocation has its SSH ingress
// closed. A sandbox without an allocation is not closed.
func (m *Manager) IngressClosed(sandboxID string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.allocs[sandboxID].IngressClosed
}

// SetIngressClosed closes the sandbox's SSH ingress (closed true) or opens it
// again (false). It is apart from the hold (OpenIngress): a closed ingress
// stays closed when its hold ends, and an open here leaves a hold as it is. A
// sandbox without an allocation is success and changes nothing: the caller
// passes its state to the next SetupIngress.
//
// A close marks the allocation closed in memory, writes the record and
// renders, every time it is called, so a repeat finishes what a failed call
// left. Whatever fails, the allocation stays closed in memory, so every later
// ruleset is closed too, and the error is returned for the caller to repeat.
//
// An open deletes the conntrack entries of the forwarded port first, while
// the closed ruleset still resets each of their packets, then renders the
// open ruleset and writes the record last: a failed delete or ruleset changes
// nothing, and a failed record closes the ruleset again. An open of a sandbox
// that is not closed changes nothing and renders nothing.
func (m *Manager) SetIngressClosed(ctx context.Context, sandboxID string, closed bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.root == nil {
		return ErrClosed
	}
	cur, ok := m.allocs[sandboxID]
	if !ok || (!closed && !cur.IngressClosed) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if closed {
		return m.closeIngressLocked(ctx, cur)
	}
	return m.reopenIngressLocked(ctx, cur)
}

// closeIngressLocked is the close of SetIngressClosed. The caller holds m.mu.
func (m *Manager) closeIngressLocked(ctx context.Context, cur Allocation) error {
	next := cur.clone()
	next.IngressClosed = true
	m.allocs[cur.SandboxID] = next
	if err := m.state.Write(m.root, next); err != nil {
		return fmt.Errorf("nodenet: record the closed ingress of %s: %w", cur.SandboxID, err)
	}
	if err := m.applyRules(ctx); err != nil {
		return fmt.Errorf("nodenet: close the ingress of %s: %w", cur.SandboxID, err)
	}
	m.log.Info("nodenet: ingress closed", "sandbox", cur.SandboxID)
	return nil
}

// reopenIngressLocked is the open of SetIngressClosed. The caller holds m.mu.
func (m *Manager) reopenIngressLocked(ctx context.Context, closed Allocation) error {
	deleted := 0
	if closed.SSHPort != 0 {
		n, err := m.deps.flows().DeleteTCPFlows(ctx, netip.AddrPortFrom(closed.IngressAddr, closed.SSHPort))
		if err != nil {
			return fmt.Errorf("nodenet: open the ingress of %s: %w", closed.SandboxID, err)
		}
		deleted = n
	}
	open := closed.clone()
	open.IngressClosed = false
	m.allocs[closed.SandboxID] = open
	if err := m.applyRules(ctx); err != nil {
		m.allocs[closed.SandboxID] = closed
		return fmt.Errorf("nodenet: open the ingress of %s: %w", closed.SandboxID, err)
	}
	if err := m.state.Write(m.root, open); err != nil {
		m.allocs[closed.SandboxID] = closed
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
		defer cancel()
		errs := []error{fmt.Errorf("nodenet: record the opened ingress of %s: %w", closed.SandboxID, err)}
		if rerr := m.applyRules(cleanupCtx); rerr != nil {
			errs = append(errs, fmt.Errorf("close the ruleset again: %w", rerr))
		}
		// The rename may have committed before the error: write the closed
		// record again so the disk and the ruleset agree on closed.
		if werr := m.state.Write(m.root, closed); werr != nil {
			errs = append(errs, fmt.Errorf("restore the closed record: %w", werr))
		}
		return errors.Join(errs...)
	}
	m.log.Info("nodenet: ingress reopened", "sandbox", closed.SandboxID, "flowsDeleted", deleted)
	return nil
}

// Allocation returns a copy of the sandbox's durable allocation and whether it
// exists.
func (m *Manager) Allocation(sandboxID string) (Allocation, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.allocs[sandboxID]
	return a.clone(), ok
}

// Allocations returns every allocation ordered by guest address. It is the
// inspection path for restart and reconciliation, and it never mutates state.
func (m *Manager) Allocations() []Allocation {
	m.mu.Lock()
	defer m.mu.Unlock()
	return sortedAllocations(m.allocs)
}

// SSHEndpoint returns the externally reachable SSH address:port for the
// sandbox, or ok=false when SSH ingress is not configured or the sandbox has
// no allocation. The address comes from the persisted allocation, so a
// configuration change cannot silently re-point a running sandbox.
func (m *Manager) SSHEndpoint(sandboxID string) (netip.AddrPort, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	a, ok := m.allocs[sandboxID]
	if !ok || a.SSHPort == 0 || !a.IngressAddr.IsValid() {
		return netip.AddrPort{}, false
	}
	return netip.AddrPortFrom(a.IngressAddr, a.SSHPort), true
}

// allocate picks the lowest free address and port for a new sandbox and
// derives its MAC and TAP name from the id, so the identity is reproducible
// after a restart. Addresses held by host interfaces are never handed out.
func (m *Manager) allocate(sandboxID string, hostLocal []hostAddr) (Allocation, error) {
	used := make(map[netip.Addr]struct{}, len(m.allocs)+len(hostLocal))
	for _, h := range hostLocal {
		used[h.Addr.Addr()] = struct{}{}
	}
	usedPorts := make(map[uint16]struct{}, len(m.allocs))
	usedTaps := make(map[string]struct{}, len(m.allocs))
	usedMACs := make(map[string]struct{}, len(m.allocs))
	for _, a := range m.allocs {
		used[a.GuestIP] = struct{}{}
		usedTaps[a.TAPName] = struct{}{}
		usedMACs[a.MAC] = struct{}{}
		if a.SSHPort != 0 {
			usedPorts[a.SSHPort] = struct{}{}
		}
	}
	ip, ok := freeAddr(m.cfg.Prefix, m.cfg.Gateway, used)
	if !ok {
		return Allocation{}, fmt.Errorf("%w: %s", ErrPoolExhausted, m.cfg.Prefix)
	}
	// Every identity component is checked against the existing allocations
	// before the caller touches the host, so a clash can never create a state
	// file that the next start refuses to load.
	tap := tapFor(sandboxID)
	if _, clash := usedTaps[tap]; clash {
		return Allocation{}, fmt.Errorf("nodenet: tap name %q is derived from another sandbox", tap)
	}
	mac := macForAddr(ip)
	if _, clash := usedMACs[mac]; clash {
		return Allocation{}, fmt.Errorf("nodenet: MAC %s derived for %s is already in use", mac, sandboxID)
	}
	var port uint16
	var ingress netip.Addr
	var ingressIface string
	if m.cfg.IngressAddr.IsValid() {
		port, ok = freePort(m.cfg.SSHPorts, usedPorts)
		if !ok {
			return Allocation{}, fmt.Errorf("%w: %d-%d", ErrPortExhausted, m.cfg.SSHPorts.Min, m.cfg.SSHPorts.Max)
		}
		ingress = m.cfg.IngressAddr
		ingressIface = m.cfg.IngressIface
	}
	a := Allocation{
		SandboxID:    sandboxID,
		GuestIP:      ip,
		Prefix:       m.cfg.Prefix,
		Gateway:      m.cfg.Gateway,
		Bridge:       m.cfg.Bridge,
		MAC:          mac,
		TAPName:      tap,
		IngressAddr:  ingress,
		IngressIface: ingressIface,
		SSHPort:      port,
		CreatedAt:    m.now().UTC(),
	}
	if err := a.Validate(); err != nil {
		return Allocation{}, err
	}
	return a, nil
}

// freeAddr returns the lowest free guest address: the first host address after
// the network address up to (excluding) the broadcast address, skipping the
// gateway.
func freeAddr(prefix netip.Prefix, gateway netip.Addr, used map[netip.Addr]struct{}) (netip.Addr, bool) {
	prefix = prefix.Masked()
	last := lastAddr(prefix)
	for addr := prefix.Addr().Next(); addr.IsValid() && addr.Compare(last) < 0; addr = addr.Next() {
		if addr == gateway {
			continue
		}
		if _, taken := used[addr]; taken {
			continue
		}
		return addr, true
	}
	return netip.Addr{}, false
}

func freePort(ports PortRange, used map[uint16]struct{}) (uint16, bool) {
	if ports.Min > ports.Max {
		return 0, false
	}
	for p := ports.Min; ; p++ {
		if _, taken := used[p]; !taken {
			return p, true
		}
		if p == ports.Max {
			return 0, false
		}
	}
}

// hostMACForAddr derives the host-side TAP MAC from the guest address, in a
// separate locally administered prefix (02:54:00) from the guest's 52:54:00, so
// the host end of a TAP can never share the guest's address. It is distinct per
// guest (addresses are unique) and deterministic across a restart.
func hostMACForAddr(ip netip.Addr) string {
	if !ip.Is4() || ip.Is4In6() {
		return ""
	}
	v4 := ip.As4()
	hw := net.HardwareAddr{0x02, 0x54, 0x00, v4[1], v4[2], v4[3]}
	return hw.String()
}

// macForAddr derives the guest MAC from its address: QEMU's 52:54:00 OUI plus
// the low three octets of the IPv4 address. Two guests on one bridged prefix
// can never share a MAC because their addresses are unique, the result is
// stable across a restart because the address is persisted, and the first octet
// has the locally-administered bit set and the multicast bit clear. The previous
// id hash had only 24 bits and could collide; deriving from the address removes
// that possibility instead of rejecting a boot later.
func macForAddr(ip netip.Addr) string {
	if !ip.Is4() || ip.Is4In6() {
		return ""
	}
	v4 := ip.As4()
	hw := net.HardwareAddr{0x52, 0x54, 0x00, v4[1], v4[2], v4[3]}
	return hw.String()
}

// tapFor derives the TAP name from the sandbox id: "bt" plus 8 hex digits,
// inside the 15-byte IFNAMSIZ limit and stable across restarts.
func tapFor(sandboxID string) string {
	sum := sha256.Sum256([]byte("tap:" + sandboxID))
	return fmt.Sprintf("bt%x", sum[:4])
}
