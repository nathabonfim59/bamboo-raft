package node

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/ids"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// EraseSandbox removes everything the node holds of a sandbox (node.proto):
// it fences and deletes like DeleteVM (quiesce), proves that no process
// uses the sandbox's files, removes the rest, and then looks again from the
// disk and the kernel (erase_scan.go). remaining_items is what that look
// found; only 0 proves the erase. Every step is safe to repeat, also after a
// crash in the middle: the next call finishes it.
func (m *Manager) EraseSandbox(ctx context.Context, req *nodev1.EraseSandboxRequest) (*nodev1.EraseSandboxResponse, error) {
	id := req.GetSandboxId()
	if !ids.ValidSandbox(id) {
		return nil, status.Errorf(codes.InvalidArgument, "invalid sandbox id %q", id)
	}
	if err := m.beginNodeOperation(); err != nil {
		return nil, err
	}
	defer m.wg.Done()
	lift, err := m.quiesce(ctx, id)
	if err != nil {
		return nil, err
	}
	defer lift()
	held, err := m.eraseRemove(ctx, id)
	if err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	left, err := m.eraseLook(ctx, id)
	if err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	if held > 0 {
		left["stage"] += held
	}
	total := 0
	for _, n := range left {
		total += n
	}
	if total > 0 {
		m.log.Warn("node: erase left items; the next erase tries again", "sandbox", id,
			"remaining", total, "kinds", strings.Join(slices.Sorted(maps.Keys(left)), ","))
		return &nodev1.EraseSandboxResponse{RemainingItems: uint32(total)}, nil
	}
	m.mu.Lock()
	delete(m.quarantined, id)
	m.mu.Unlock()
	return &nodev1.EraseSandboxResponse{}, nil
}

// eraseRemove removes what a quiesced sandbox left: it proves first that no
// process uses its files, then removes its jail leftovers, its network, its
// copies, its abandoned snapshot stages, its output journals and its recent
// manifests. A copy or stage a jailed tool still holds stays for the look to
// count; held is the number of such stages the look can't attribute to the
// sandbox. Any other failure is the call's error.
func (m *Manager) eraseRemove(ctx context.Context, id string) (held int, err error) {
	if err := m.eraseProveGone(ctx, id); err != nil {
		return 0, err
	}
	if m.jail != nil {
		if err := m.eraseStep(ctx, "jail"); err != nil {
			return 0, err
		}
		if err := m.jail.EraseLeftovers(ctx, id); err != nil {
			return 0, err
		}
	}
	if m.net != nil {
		if err := m.eraseStep(ctx, "network"); err != nil {
			return 0, err
		}
		if err := m.net.Release(ctx, id); err != nil {
			return 0, err
		}
	}
	copies, unparseable, err := m.store.Copies(id)
	if err != nil {
		return 0, err
	}
	m.eraseNames.note(m, unparseable)
	for _, c := range copies {
		if err := m.eraseStep(ctx, "copy"); err != nil {
			return 0, err
		}
		if err := m.store.RemoveCopy(ctx, c); err != nil && !errors.Is(err, storage.ErrToolRetained) {
			return 0, err
		}
	}
	if held, err = m.eraseStages(ctx, id); err != nil {
		return 0, err
	}
	if m.output.store != nil {
		if err := m.eraseStep(ctx, "journals"); err != nil {
			return 0, err
		}
		// What stays is counted by the look.
		if _, err := m.output.store.Erase(ctx, id); err != nil {
			return 0, err
		}
	}
	if err := m.eraseStep(ctx, "recent manifests"); err != nil {
		return 0, err
	}
	if err := m.recent.erase(id); err != nil {
		return 0, err
	}
	return held, nil
}

// eraseStep runs the test seam Config.eraseFault before one step of an
// erase; nil in production.
func (m *Manager) eraseStep(ctx context.Context, step string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if m.cfg.eraseFault == nil {
		return nil
	}
	return m.cfg.eraseFault(step)
}

// eraseProveGone proves that no process uses the sandbox's files: a jail
// reservation of the id is released, which proves its process dead and its
// cgroup empty; then /proc must show no process whose command line names a
// path of the sandbox below the data directory (a QEMU, also a maintenance
// one, names its disk and its QMP socket there). A process that can't be
// read, or a scan that fails, is an error: nothing is proven.
func (m *Manager) eraseProveGone(ctx context.Context, id string) error {
	if m.jail != nil {
		if rec, ok := m.jail.Record(id); ok {
			if err := m.jail.ReleaseAttempt(ctx, rec.Ref()); err != nil {
				return fmt.Errorf("release the jail of %s: %w", id, err)
			}
		}
	}
	pid, err := procUsing(ctx, m.store.DataDir(), id)
	if err != nil {
		return err
	}
	if pid != 0 {
		return fmt.Errorf("process %d still uses the files of sandbox %s", pid, id)
	}
	return nil
}

// procUsing returns a process whose command line names a path of sandbox id
// below dataDir, or 0. It reads command lines only, which needs no
// privilege; a process that ends during the scan is skipped.
func procUsing(ctx context.Context, dataDir, id string) (int, error) {
	entries, err := os.ReadDir("/proc")
	if err != nil {
		return 0, fmt.Errorf("scan /proc: %w", err)
	}
	prefix := filepath.Clean(dataDir) + string(filepath.Separator)
	for _, e := range entries {
		pid, err := strconv.Atoi(e.Name())
		if err != nil || pid <= 0 {
			continue
		}
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		raw, err := os.ReadFile(filepath.Join("/proc", e.Name(), "cmdline"))
		if errors.Is(err, os.ErrNotExist) || errors.Is(err, syscall.ESRCH) {
			continue
		}
		if err != nil {
			return 0, fmt.Errorf("read the command line of process %d: %w", pid, err)
		}
		for arg := range strings.SplitSeq(string(raw), "\x00") {
			for {
				i := strings.Index(arg, prefix)
				if i < 0 {
					break
				}
				arg = arg[i+len(prefix):]
				if hasToken(arg, id) {
					return pid, nil
				}
			}
		}
	}
	return 0, nil
}

// eraseStages removes the snapshot stages a failed or crashed SaveSnapshot
// left that may hold the sandbox's disk: a stage whose snapshot.json names
// it, or that can't tell. A stage that names another sandbox is neither
// removed nor counted. A stage some SaveSnapshot owns stays: the decision
// is made under m.mu, where the stage is claimed so that a SaveSnapshot of
// the same key can't begin it again until the removal is done
// (stageClaimedLocked). held counts the stages of unknown source that a
// jailed tool keeps.
func (m *Manager) eraseStages(ctx context.Context, id string) (held int, err error) {
	stages, err := m.store.Stages()
	if err != nil {
		return 0, err
	}
	var claimed []storage.StageInfo
	m.mu.Lock()
	owned := make(map[string]struct{}, len(m.snapshotOps))
	for sid := range m.snapshotOps {
		owned[storage.SnapshotKey(sid)] = struct{}{}
	}
	for _, st := range stages {
		if st.Source != "" && st.Source != id {
			continue
		}
		if _, busy := owned[st.Key]; busy {
			continue
		}
		if m.stageClaims == nil {
			m.stageClaims = map[string]int{}
		}
		m.stageClaims[st.Key]++
		claimed = append(claimed, st)
	}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		for _, st := range claimed {
			if m.stageClaims[st.Key]--; m.stageClaims[st.Key] == 0 {
				delete(m.stageClaims, st.Key)
			}
		}
		m.mu.Unlock()
	}()
	for _, st := range claimed {
		if err := m.eraseStep(ctx, "stage"); err != nil {
			return 0, err
		}
		err := m.store.RemoveStage(ctx, st.Key)
		switch {
		case errors.Is(err, storage.ErrToolRetained):
			if st.Source == "" {
				held++
			}
		case err != nil:
			return 0, err
		}
	}
	return held, nil
}

// stageClaimedLocked reports whether an erase is removing the stage of
// snapshotID. A SaveSnapshot holding the id checks it under m.mu before it
// begins its stage, and answers as if the stage existed.
func (m *Manager) stageClaimedLocked(snapshotID string) bool {
	_, claimed := m.stageClaims[storage.SnapshotKey(snapshotID)]
	return claimed
}

// eraseNamesLog logs a name under orphans/ or removing/ that names no
// sandbox once per process: such names stay where they are.
type eraseNamesLog struct {
	mu   sync.Mutex
	seen map[string]struct{}
}

func (l *eraseNamesLog) note(m *Manager, names []string) {
	l.mu.Lock()
	var fresh []string
	for _, name := range names {
		if _, ok := l.seen[name]; !ok {
			if l.seen == nil {
				l.seen = map[string]struct{}{}
			}
			l.seen[name] = struct{}{}
			fresh = append(fresh, name)
		}
	}
	l.mu.Unlock()
	for _, name := range fresh {
		m.log.Warn("node: a name that belongs to no sandbox; leaving it alone", "name", name)
	}
}

// quiesce is the first half of an erase: it ends everything that began before
// it and can write for the sandbox, deletes the VM if there is one, and keeps
// new work out until lift is called. After it only the output journals can
// change, and those refuse once their store erased them. An unknown id is
// fenced and waited for like any other.
//
// Every wait for another call ends with ctx; stopping QEMU, the jail and the
// network keep the bounds they have in DeleteVM. No lock is held while it
// waits. After an error the fence is lifted and nothing is proven.
func (m *Manager) quiesce(ctx context.Context, id string) (lift func(), err error) {
	unfence, err := m.work.fence(ctx, id)
	if err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	defer func() {
		if err != nil {
			unfence()
		}
	}()
	// Before the delete: a self-fence has taken the VM's process handle, so
	// until it is done the delete can't prove that QEMU is gone.
	if err := m.work.drain(ctx, id); err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	for {
		m.mu.Lock()
		v := m.vms[id]
		m.mu.Unlock()
		if v == nil {
			break
		}
		if err := m.deleteKnown(ctx, v, context.WithCancel); err != nil {
			return nil, quiesceError(ctx, id, err)
		}
	}
	// A create that began before the fence and has no record yet.
	if err := m.waitCreateFence(ctx, id, context.WithCancel); err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	if err := m.work.putsSettled(ctx, id); err != nil {
		return nil, quiesceError(ctx, id, err)
	}
	return unfence, nil
}

// quiesceError gives a failed quiesce its code: the caller's own when its
// context ended, the delete's, or INTERNAL.
func quiesceError(ctx context.Context, id string, err error) error {
	err = fmt.Errorf("erase %s: %w", id, err)
	if cerr := ctx.Err(); cerr != nil {
		return status.Error(status.FromContextError(cerr).Code(), err.Error())
	}
	code := status.Code(err)
	if code == codes.Unknown {
		code = codes.Internal
	}
	return status.Error(code, err.Error())
}
