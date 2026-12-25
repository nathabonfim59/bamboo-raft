package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
)

// The work registry: what can still write for a sandbox.
//
// EraseSandbox may answer only when nothing that began before it can write
// anything of the sandbox any more, on this node or to the object store. A
// call that writes outside the guest's disk therefore registers here for as
// long as it can write, also when it finds no VM. The erase raises the fence
// of the id, which refuses new work, cancels the work that is there and waits
// for it. Nothing an erase runs itself may register: it would wait for itself.
//
// These register:
//
//   - SnapshotVM and SaveSnapshot, StopVM, ApplyEnvironment, PublishPort and
//     UnpublishPort, for the whole call;
//   - a captured StartProcess, until its journal is left to a follower. That
//     is after the RPC when the caller leaves, so the start holds it;
//   - a captured Exec, only until its journal exists. From there on the
//     journal is in the store, where Erase drops it, and a dropped journal
//     takes nothing. The rest of the RPC can wait for a caller that does not
//     read, for ever: waiting for it would let that caller stop every erase;
//   - the self-fence, one entry per VM. It is never refused, only delayed: a
//     VM must not go on running because an erase was tried (see fenceVM).
//
// These need not:
//
//   - CreateVM, StartVM and ResetVM are counted in Manager.creating and their
//     boots are waited for by the delete; they look at the fence themselves;
//   - an Exec and a StartProcess without a journal, PutFile, the other file
//     calls, KillProcess, EnsureDesktop and AddSSHKey write only through the
//     guest, to the guest's disk. The delete ends the guest's connection and
//     proves its QEMU gone before anything is removed. Exec and PutFile can
//     also wait for their caller for ever, like a captured Exec;
//   - followers and the other writers of journals: a dropped journal refuses;
//   - the console's writer ends with its QEMU, and the delete waits for it
//     before the directory goes (vm.joinConsole);
//   - the exit watcher takes the VM operation gate and then finds the record
//     gone; hydration and its persister are joined by closeLazy;
//   - calls that only read, OpenPort, GuestCalls and the health probe keep
//     nothing; DeleteSnapshot is about a snapshot, not a sandbox.

// errSandboxErased is the cancellation cause of work that EraseSandbox ends.
var errSandboxErased = errors.New("node: sandbox is being erased")

// unansweredPutWait is how long after a Put that ended without an answer an
// erase still expects the object store to carry it out. It is a bound we
// chose, not a proof: S3 promises nothing about a request that was cut off.
const unansweredPutWait = 30 * time.Second

// sandboxWork is the registry. The zero value is ready to use. Its mutex is a
// leaf: nothing is called with it held.
type sandboxWork struct {
	mu  sync.Mutex
	ids map[string]*workEntry
	// putWait replaces unansweredPutWait; tests only, set before the first
	// call.
	putWait time.Duration
}

// workEntry is one sandbox id with work, a fence or an unanswered Put.
type workEntry struct {
	items map[*workItem]struct{}
	// idle is closed when the last item leaves; nil while nobody waits.
	idle chan struct{}
	// lifted is closed when the fence goes; nil without one.
	lifted chan struct{}
	// unanswered is when the last Put without an answer ended, zero for none;
	// expire forgets it.
	unanswered time.Time
	expire     *time.Timer
}

// workItem is one registered piece of work.
type workItem struct {
	what   string
	cancel context.CancelCauseFunc // nil: runs to its end
}

// entryLocked returns the entry of id, made if needed. w.mu must be held.
func (w *sandboxWork) entryLocked(id string) *workEntry {
	e := w.ids[id]
	if e == nil {
		if w.ids == nil {
			w.ids = map[string]*workEntry{}
		}
		e = &workEntry{}
		w.ids[id] = e
	}
	return e
}

// forgetLocked drops an entry that holds nothing. w.mu must be held.
func (w *sandboxWork) forgetLocked(id string, e *workEntry) {
	if len(e.items) == 0 && e.lifted == nil && e.unanswered.IsZero() && w.ids[id] == e {
		delete(w.ids, id)
	}
}

// enter registers a piece of work for id, which what names in errors. cancel,
// if not nil, is called when an erase wants it to end. The caller calls leave
// on every path, once it can write nothing more; repeating it is harmless.
// While the id is fenced the work is refused with NOT_FOUND.
func (w *sandboxWork) enter(id, what string, cancel context.CancelCauseFunc) (leave func(), err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if e := w.ids[id]; e != nil && e.lifted != nil {
		return nil, status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	e, it := w.entryLocked(id), &workItem{what: what, cancel: cancel}
	if e.items == nil {
		e.items = map[*workItem]struct{}{}
	}
	e.items[it] = struct{}{}
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(e.items, it)
		if len(e.items) == 0 && e.idle != nil {
			close(e.idle)
			e.idle = nil
		}
		w.forgetLocked(id, e)
	}, nil
}

// enterLater is enter for work that must happen even so: while the id is
// fenced it waits for the fence to go.
func (w *sandboxWork) enterLater(ctx context.Context, id, what string) (leave func(), err error) {
	for {
		if leave, err := w.enter(id, what, nil); err == nil {
			return leave, nil
		}
		if err := w.unfenced(ctx, id); err != nil {
			return nil, err
		}
	}
}

// unfenced waits until id has no fence.
func (w *sandboxWork) unfenced(ctx context.Context, id string) error {
	w.mu.Lock()
	var lifted chan struct{}
	if e := w.ids[id]; e != nil {
		lifted = e.lifted
	}
	w.mu.Unlock()
	if lifted == nil {
		return nil
	}
	select {
	case <-lifted:
		return nil
	case <-ctx.Done():
		return context.Cause(ctx)
	}
}

// fenced reports whether an erase of id is running.
func (w *sandboxWork) fenced(id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	e := w.ids[id]
	return e != nil && e.lifted != nil
}

// fence refuses new work for id until lift is called. One erase of an id runs
// at a time: the next one waits here. The caller calls lift on every path.
func (w *sandboxWork) fence(ctx context.Context, id string) (lift func(), err error) {
	for {
		w.mu.Lock()
		e := w.entryLocked(id)
		if e.lifted == nil {
			e.lifted = make(chan struct{})
			w.mu.Unlock()
			return sync.OnceFunc(func() {
				w.mu.Lock()
				defer w.mu.Unlock()
				close(e.lifted)
				e.lifted = nil
				w.forgetLocked(id, e)
			}), nil
		}
		w.mu.Unlock()
		if err := w.unfenced(ctx, id); err != nil {
			return nil, fmt.Errorf("waiting for another erase: %w", err)
		}
	}
}

// drain cancels the work of a fenced id and waits until all of it has left.
func (w *sandboxWork) drain(ctx context.Context, id string) error {
	w.mu.Lock()
	e := w.ids[id]
	if e == nil || len(e.items) == 0 {
		w.mu.Unlock()
		return nil
	}
	items := slices.Collect(maps.Keys(e.items))
	if e.idle == nil {
		e.idle = make(chan struct{})
	}
	idle := e.idle
	w.mu.Unlock()
	for _, it := range items {
		if it.cancel != nil {
			it.cancel(errSandboxErased)
		}
	}
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for %s: %w", w.names(id), context.Cause(ctx))
	}
}

// names lists what is registered for id.
func (w *sandboxWork) names(id string) string {
	w.mu.Lock()
	defer w.mu.Unlock()
	var names []string
	if e := w.ids[id]; e != nil {
		for it := range e.items {
			names = append(names, it.what)
		}
	}
	slices.Sort(names)
	return strings.Join(names, ", ")
}

// putHold is how long an unanswered Put counts.
func (w *sandboxWork) putHold() time.Duration {
	if w.putWait > 0 {
		return w.putWait
	}
	return unansweredPutWait
}

// putUnanswered notes that a Put for id ended now without an answer from the
// object store, which may still carry it out. The note outlives the call and
// the VM, and goes away by itself.
func (w *sandboxWork) putUnanswered(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	e := w.entryLocked(id)
	e.unanswered = time.Now()
	if e.expire != nil {
		e.expire.Reset(w.putHold())
		return
	}
	e.expire = time.AfterFunc(w.putHold(), func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		if time.Since(e.unanswered) < w.putHold() {
			return // noted again meanwhile, which set the timer again
		}
		e.unanswered, e.expire = time.Time{}, nil
		w.forgetLocked(id, e)
	})
}

// putsSettled waits until every unanswered Put for id is old enough. The id is
// fenced and drained, so none can be added.
func (w *sandboxWork) putsSettled(ctx context.Context, id string) error {
	w.mu.Lock()
	var left time.Duration
	if e := w.ids[id]; e != nil && !e.unanswered.IsZero() {
		left = w.putHold() - time.Since(e.unanswered)
	}
	w.mu.Unlock()
	if left <= 0 {
		return nil
	}
	timer := time.NewTimer(left)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for an upload without an answer: %w", context.Cause(ctx))
	}
}

// beginWork registers an RPC for the sandbox. The returned context ends with
// ctx or when an erase cuts the call off. The caller defers end(&err), which
// unregisters the call and turns a cancellation by the erase into the
// NOT_FOUND of a VM being deleted; other codes stay.
func (m *Manager) beginWork(ctx context.Context, id, what string) (_ context.Context, end func(*error), err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	leave, err := m.work.enter(id, what, cancel)
	if err != nil {
		cancel(nil)
		return nil, nil, err
	}
	return ctx, func(err *error) {
		leave()
		*err = erasedError(ctx, id, *err)
		cancel(nil)
	}, nil
}

// erasedError is NOT_FOUND for a call on ctx that failed with CANCELLED
// because an erase cut it off, else err.
func erasedError(ctx context.Context, id string, err error) error {
	if status.Code(err) == codes.Canceled && errors.Is(context.Cause(ctx), errSandboxErased) {
		return status.Errorf(codes.NotFound, "sandbox %s not found", id)
	}
	return err
}

// fencedLocked reports whether the id is being deleted or erased: no boot for
// it may begin. m.mu must be held, so a boot is either counted in m.creating
// before the delete looks there, or finds the fence.
func (m *Manager) fencedLocked(id string) bool {
	_, deleting := m.fence[id]
	return deleting || m.work.fenced(id)
}

// noteInterruptedUploads notes an unanswered Put for every sandbox whose
// snapshot the end of the last node process cut off: the store may still carry
// out an upload of it. A snapshot whose VM was deleted just before that end
// left no mark, and nothing here knows of it.
func (m *Manager) noteInterruptedUploads() {
	entries, err := m.store.ListVMDirs()
	if err != nil {
		m.log.Warn("node: can't look for snapshots the restart cut off; erases don't wait for their uploads", "error", err)
		return
	}
	for _, e := range entries {
		if e.Kind != storage.VMKindOwned {
			continue
		}
		// A state that can't be read may hold the mark: it counts.
		if st, err := m.store.ReadPhase2(e.Name); err != nil || st.SnapshotInProgress {
			m.work.putUnanswered(e.Name)
		}
	}
}
