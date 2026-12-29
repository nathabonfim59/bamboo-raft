package lifecycle

// Who can get into a sandbox over the network, made what it should be now. The
// rows say what is due (db/ssh_keys.go, db/rawports.go); nothing here remembers
// anything, so a repeat is harmless and a lost attempt is made up for by the next.
//
//   - A running sandbox: the sandbox.access job, queued with the change that ends
//     somebody's use or suspends an account. What it could not do it tries again,
//     and VM reconciliation queues another job for as long as something is due.
//   - A stopped sandbox: its next start, which removes the due SSH keys before
//     each call that opens the ingress. While that fails the ingress stays shut.
//
// # A guest that cannot remove one key
//
// An older guest agent, a node without the call, and a ~/.ssh or authorized_keys
// that is a symbolic link all refuse RemoveSSHKeys. Then a command removes the
// whole file, everyone's keys with it: people who may use the sandbox add theirs
// again, and nobody who may not is left in. When that fails too the sandbox is
// stopped with its disk kept, and does not start while the key is due.
//
// A session that is open already is not ended by any of this.
//
// # Quick tunnels
//
// A tunnel (package quicktunnel) of someone who may not have it is ended by the
// job alone: it goes out of the sandbox, so holding the ingress would not stop it.
// Only a sandbox that is resumed from its memory comes back with one, until
// reconciliation has queued the job.
//
// # The SSH ingress of a suspended account
//
// A sandbox whose wallet (its owner: a person or an org) is suspended has its
// SSH ingress closed on its node, which also ends the sessions that are open;
// the lift opens it again. A suspended member of an org changes nothing here:
// their keys leave the org's sandboxes, as above. The running sandbox gets it
// from the sandbox.access job, every start before its hold ends, and VM
// reconciliation queues a job for a VM whose node says otherwise. A node
// without SetSSHIngress keeps SSH open, as docs/accounts.md says, with a
// warning that names the sandbox and the node.

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/quicktunnel"
)

const (
	// removeSSHKeysTimeout bounds one RemoveSSHKeys.
	removeSSHKeysTimeout = 15 * time.Second
	// maxRemovedSSHKeys is the node's limit of fingerprints in one call.
	maxRemovedSSHKeys = 1024
	// reasonSSHKeysNotRemoved is the fixed reason of a sandbox that is stopped,
	// or does not start, because a key of someone who may not use it is still in.
	reasonSSHKeysNotRemoved = "ssh_keys_not_removed"
	// setSSHIngressTimeout bounds one SetSSHIngress. An open deletes the VM's
	// old connections on the node first.
	setSSHIngressTimeout = 15 * time.Second
)

// accessStore is the persistence of who can get in.
type accessStore interface {
	DueSSHKeys(ctx context.Context, owner uuid.UUID, sandboxID string) (db.SSHKeyRemoval, error)
	SSHKeysRemoved(ctx context.Context, owner uuid.UUID, sandboxID string, r db.SSHKeyRemoval, all bool) error
	DueTunnels(ctx context.Context, owner uuid.UUID, sandboxID string) ([]db.Tunnel, error)
	TunnelsEnded(ctx context.Context, owner uuid.UUID, sandboxID string, ended []db.Tunnel) error
	AccessDue(ctx context.Context, nodeID string, rawPorts, sshIngress bool, closed []string) ([]db.Sandbox, error)
	AccountSuspended(ctx context.Context, id uuid.UUID) (bool, error)
}

// removeSSHKeyFileScript removes the file that the guest reads keys from, or the
// symbolic link that stands in its place, never what a link points to. It runs as
// root, as the scrub of an old guest does, and ends with the same line.
const removeSSHKeyFileScript = `
set -u
home=$(cd -P -- "$1" && pwd) || exit 91
cd -P -- "$home" || exit 91
if [ -L ./.ssh ]; then
	rm -f -- ./.ssh
elif [ -d ./.ssh ]; then
	cd -P -- ./.ssh || exit 92
	[ "$PWD" = "$home/.ssh" ] || exit 92
	rm -f -- ./authorized_keys
	[ ! -L ./authorized_keys ] && [ ! -f ./authorized_keys ] || exit 93
fi
[ ! -L "$home/.ssh" ] || exit 93
echo ` + oldGuestScrubbed + `
`

// removeDueSSHKeys removes from a READY VM the keys of people who may not use the
// sandbox. Nil means that none is left, as far as the rows know.
func (w *Worker) removeDueSSHKeys(ctx context.Context, client NodeClient, sbx db.Sandbox) error {
	due, err := w.store.DueSSHKeys(ctx, sbx.OwnerID, sbx.ID)
	if err != nil {
		return err
	}
	if len(due.Fingerprints) == 0 {
		return nil
	}
	for keys := range slices.Chunk(due.Fingerprints, maxRemovedSSHKeys) {
		rctx, cancel := context.WithTimeout(ctx, removeSSHKeysTimeout)
		_, err = client.RemoveSSHKeys(rctx, &nodev1.RemoveSSHKeysRequest{SandboxId: sbx.ID, Fingerprints: keys})
		cancel()
		if err != nil {
			break
		}
	}
	all := false
	if status.Code(err) == codes.Unimplemented || environmentRefused(err) {
		w.log.Warn("the guest cannot remove single SSH keys; removing all of them", "sandbox", sbx.ID,
			"keys", len(due.Fingerprints), "code", status.Code(err).String())
		ectx, cancel := context.WithTimeout(ctx, environmentApplyTimeout)
		err = execOldGuest(ectx, client, sbx.ID, map[string]string{"BBRAFT_SCRIPT": removeSSHKeyFileScript})
		cancel()
		all = true
	}
	if err != nil {
		return err
	}
	w.log.Info("removed the SSH keys of people who may not use the sandbox", "sandbox", sbx.ID,
		"keys", len(due.Fingerprints), "all", all)
	return w.store.SSHKeysRemoved(ctx, sbx.OwnerID, sbx.ID, due, all)
}

// removeKeysBeforeOpen is removeDueSSHKeys in a start whose ingress is about to be
// opened. Its error is one of startEnvironment's.
func (w *Worker) removeKeysBeforeOpen(ctx, opCtx context.Context, b environmentBoot) error {
	for try := 1; ; try++ {
		err := w.removeDueSSHKeys(opCtx, b.client, b.sbx)
		if stop := w.interrupted(ctx, b); stop != nil {
			return stop
		}
		switch code := status.Code(err); {
		case err == nil:
			return nil
		case code == codes.FailedPrecondition || code == codes.NotFound:
			return w.bootLost(ctx, opCtx, b)
		case environmentRefused(err):
			return &environmentError{reasonSSHKeysNotRemoved}
		}
		w.log.Warn("removing SSH keys failed; the ingress stays shut", "sandbox", b.sbx.ID, "try", try,
			"code", status.Code(err).String())
		if try == environmentTries {
			return retry(classify(err), w.backoff(b.job.Attempts))
		}
		if !sleepCtx(opCtx, w.backoff(try)) {
			return w.interruptedOrRetry(ctx, b)
		}
	}
}

// enforceAccess is the sandbox.access job. A sandbox that does not run is left to
// its next start.
func (w *Worker) enforceAccess(ctx context.Context, job db.Job, lease *Lease) error {
	if job.SandboxID == nil || *job.SandboxID == "" {
		return permanent("missing sandbox id")
	}
	guard, opCtx, stopGuard, err := w.acquireReapGuard(lease.Context(), job.OwnerID, *job.SandboxID)
	if err != nil {
		return retry("sandbox is busy", w.backoff(job.Attempts))
	}
	defer func() {
		stopGuard()
		guard.Release(ctx)
	}()
	sbx, err := w.store.SandboxAny(ctx, job.OwnerID, *job.SandboxID)
	if errors.Is(err, db.ErrNotFound) {
		return nil
	}
	if err != nil {
		return retry("sandbox read failed", w.backoff(job.Attempts))
	}
	if sbx.DeletedAt != nil || !readyState(sbx.State) || sbx.NodeID == nil {
		return nil
	}
	client, closer, err := w.dial(*sbx.NodeID)
	if err != nil {
		return retry("node gateway unavailable", w.backoff(job.Attempts))
	}
	defer closer.Close()

	keysErr := w.removeDueSSHKeys(opCtx, client, sbx)
	if keysErr != nil && opCtx.Err() == nil && w.keysStay(opCtx, client, sbx, job, keysErr) {
		w.archiveKept(ctx, guard, opCtx, sbx, reasonSSHKeysNotRemoved)
		return nil // the stop ends every other way in as well
	}
	suspended, err := w.store.AccountSuspended(ctx, sbx.OwnerID)
	if err != nil {
		return retry("account read failed", w.backoff(job.Attempts))
	}
	portsErr := w.enforceRawPorts(opCtx, client, sbx, suspended)
	ingressErr := w.enforceSSHIngress(opCtx, client, sbx, suspended)
	tunnelsErr := w.endDueTunnels(opCtx, client, sbx)
	if err := cmp.Or(keysErr, portsErr, ingressErr, tunnelsErr); err != nil {
		return retry(classify(err), w.backoff(job.Attempts))
	}
	return nil
}

// endDueTunnels ends the quick tunnels that a running sandbox may not have.
func (w *Worker) endDueTunnels(ctx context.Context, client NodeClient, sbx db.Sandbox) error {
	due, err := w.store.DueTunnels(ctx, sbx.OwnerID, sbx.ID)
	if err != nil || len(due) == 0 {
		return err
	}
	ports := make([]int, len(due))
	for i, t := range due {
		ports[i] = t.Port
	}
	if err := quicktunnel.Stop(ctx, client, sbx.ID, ports...); err != nil {
		return err
	}
	w.log.Info("ended quick tunnels that are not allowed", "sandbox", sbx.ID, "tunnels", len(due))
	return w.store.TunnelsEnded(ctx, sbx.OwnerID, sbx.ID, due)
}

// keysStay reports whether a running sandbox has to be stopped because a key
// cannot be removed: the guest refused both ways, or it still gives no answer at
// the job's last attempt although its node does. A node that cannot be reached
// says nothing about the sandbox: reconciliation goes on when it is back.
func (w *Worker) keysStay(ctx context.Context, client NodeClient, sbx db.Sandbox, job db.Job, err error) bool {
	if environmentRefused(err) {
		return true
	}
	if _, ok := status.FromError(err); !ok || job.Attempts < job.MaxAttempts {
		return false // the database, or another attempt follows
	}
	vctx, cancel := context.WithTimeout(ctx, nodeInventoryTimeout)
	defer cancel()
	vm, err := client.GetVM(vctx, &nodev1.GetVMRequest{SandboxId: sbx.ID})
	return err == nil && vm.GetState() == nodev1.VMState_VM_STATE_READY
}

// enforceSSHIngress closes the SSH ingress of a running sandbox whose wallet is
// suspended, and the connections that are open with it, and opens it otherwise.
// The job that calls it is queued for every sandbox of the account at the
// suspension and at its lift. A VM that is not there has no ingress; a node
// without the call keeps SSH open, with a warning when that matters. Any other
// error, a VM that boots or stops among them, is the job's to try again.
func (w *Worker) enforceSSHIngress(ctx context.Context, client NodeClient, sbx db.Sandbox, suspended bool) error {
	err := setSSHIngress(ctx, client, sbx.ID, suspended)
	switch status.Code(err) {
	case codes.OK, codes.NotFound:
		return nil
	case codes.Unimplemented:
		if suspended {
			w.warnSSHIngressOpen(sbx)
		}
		return nil
	}
	return err
}

// setSSHIngressBeforeOpen sets the SSH ingress of a held VM as its wallet's
// suspension says, before openIngress ends the hold: closed for a suspended
// account, a person or an org, and open for any other. It is sent at every
// start: a VM made anew (on another node, by a recover, a fork or a restore)
// starts open on its node, and one closed while its account was suspended
// stays closed there over its stops and starts until it is opened.
//
// A node without SetSSHIngress keeps SSH open, as docs/accounts.md says: the
// start goes on, with one warning per opening (*warned) when the account is
// suspended. A node without ApplyEnvironment boots its VMs open and never comes
// here; such a node never reports ssh_ingress either, so that is the same
// fallback, and VM reconciliation would close a VM of one that ever did. The
// error is one of startEnvironment's; while it is not nil the ingress stays held.
func (w *Worker) setSSHIngressBeforeOpen(ctx, opCtx context.Context, b environmentBoot, warned *bool) error {
	suspended, err := w.store.AccountSuspended(ctx, b.sbx.OwnerID)
	if err != nil {
		return w.storeFailure(b, err, "account read failed")
	}
	for try := 1; ; try++ {
		err := setSSHIngress(opCtx, b.client, b.sbx.ID, suspended)
		if stop := w.interrupted(ctx, b); stop != nil {
			return stop
		}
		switch code := status.Code(err); {
		case err == nil:
			return nil
		case code == codes.Unimplemented:
			if suspended && !*warned {
				*warned = true
				w.warnSSHIngressOpen(b.sbx)
			}
			return nil
		case code == codes.FailedPrecondition || code == codes.NotFound:
			return w.bootLost(ctx, opCtx, b)
		}
		w.log.Warn("setting the SSH ingress failed; the ingress stays held", "sandbox", b.sbx.ID, "try", try,
			"suspended", suspended, "code", status.Code(err).String())
		if try == environmentTries {
			return retry(classify(err), w.backoff(b.job.Attempts))
		}
		if !sleepCtx(opCtx, w.backoff(try)) {
			return w.interruptedOrRetry(ctx, b)
		}
	}
}

// setSSHIngress asks the node to close the SSH ingress of a VM (suspended) or
// to open it.
func setSSHIngress(ctx context.Context, client NodeClient, sandboxID string, suspended bool) error {
	sctx, cancel := context.WithTimeout(ctx, setSSHIngressTimeout)
	defer cancel()
	_, err := client.SetSSHIngress(sctx, &nodev1.SetSSHIngressRequest{SandboxId: sandboxID, Open: !suspended})
	return err
}

// warnSSHIngressOpen says that SSH into a suspended account's sandbox stays open
// because its node cannot close it.
func (w *Worker) warnSSHIngressOpen(sbx db.Sandbox) {
	w.log.Warn("the node cannot close the SSH ingress; SSH into the suspended account's sandbox stays open",
		"sandbox", sbx.ID, "node", derefNode(sbx.NodeID))
}

// reconcileAccess queues a job for each running sandbox of a node on which
// something is still due. closed are the sandboxes whose VM the node's list
// shows with its SSH ingress closed.
func (w *Worker) reconcileAccess(ctx context.Context, node db.Node, closed []string) {
	due, err := w.store.AccessDue(ctx, node.ID, node.Has(db.FeatureRawPorts), node.Has(db.FeatureSSHIngress), closed)
	if err != nil {
		w.log.Warn("VM reconciliation access list failed", "node", node.ID, "reason", classify(err))
		return
	}
	for _, sbx := range due {
		if _, _, err := w.store.EnqueueJobIfAbsent(ctx, db.JobInput{
			Kind: db.JobAccess, OwnerID: sbx.OwnerID, SandboxID: &sbx.ID,
		}); err != nil {
			w.log.Warn("access job enqueue failed", "sandbox", sbx.ID, "node", node.ID, "reason", classify(err))
		}
	}
}
