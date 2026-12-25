package node

// The snapshot inspector on the real thing: the production unit's Direct
// helper, jailed QEMU, the built image's own inspector initramfs, and a snapshot
// in a real Garage. Same requirements as TestKVMJailAcceptance, plus
// BBRAFT_TEST_INSPECTORPROBE, the static testdata/inspectorprobe
// (jail-acceptance.sh builds it).

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/nathabonfim59/bamboo-raft/internal/node/jailer"
	"github.com/nathabonfim59/bamboo-raft/internal/node/qemu"
	"github.com/nathabonfim59/bamboo-raft/internal/node/storage"
	"github.com/nathabonfim59/bamboo-raft/internal/nodetest"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore"
	"github.com/nathabonfim59/bamboo-raft/internal/objstore/s3/s3test"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
	"github.com/nathabonfim59/bamboo-raft/internal/snapformat"
)

const (
	jailKVMInspectorProbeEnv = "BBRAFT_TEST_INSPECTORPROBE"
	jailKVMInspectorSandbox  = "bx_7nspaaaa"
	// The disk is larger than the base image's, as most sandboxes' are.
	jailKVMInspectorDiskGiB = 12
	// jailKVMInspectorOpen bounds one OpenInspector: the unit's boot timeout
	// is 2 minutes.
	jailKVMInspectorOpen = 4 * time.Minute
)

// jailKVMInspectorPlant writes one of each thing the walk must tell apart.
// Files of the base are changed in every way that leaves a trace.
const jailKVMInspectorPlant = `set -e
mkdir -p ~/insp/sub
printf 'new1' > ~/insp/new1.txt
printf 'new two' > ~/insp/sub/new2.txt
ln -s new1.txt ~/insp/link
mkfifo ~/insp/fifo
cd ~/insp; printf 'x' > "$(printf 'bad-\377')"
echo changed | sudo tee -a /etc/issue > /dev/null
mode=$(stat -c %a /etc/shells); sudo chmod 0600 /etc/shells; sudo chmod "$mode" /etc/shells
ref=$(mktemp); touch -r /etc/lsb-release "$ref"
printf 'X' | sudo dd of=/etc/lsb-release bs=1 count=1 conv=notrunc status=none
sudo touch -r "$ref" /etc/lsb-release; rm -f "$ref"
sudo rm /etc/issue.net
sync`

// jailKVMInspectorPlanted are the paths of the plant that must be listed: new
// ones, a changed one, one whose mode was changed and put back (only its
// change time differs) and one whose content changed with its size and
// modification time put back.
var jailKVMInspectorPlanted = []string{
	"/etc/issue", "/etc/lsb-release", "/etc/shells",
	"/home/user/insp/link", "/home/user/insp/new1.txt", "/home/user/insp/sub/new2.txt",
}

// jailKVMFirstBootPath reports whether a first boot, the grow of the root file
// system and a user's session write p.
func jailKVMFirstBootPath(p string) bool {
	return slices.ContainsFunc([]string{"/var/log", "/var/lib", "/var/cache", "/tmp", "/run", "/home/user"}, func(d string) bool {
		return p == d || strings.HasPrefix(p, d+"/")
	})
}

// TestKVMJailInspector opens inspectors of one planted snapshot. Its subtests
// run in order and share the node: the last ones need the restart that
// NodeKilled does, which also changes the node's default image.
func TestKVMJailInspector(t *testing.T) {
	env := jailKVMRequire(t)
	probe, err := os.ReadFile(os.Getenv(jailKVMInspectorProbeEnv))
	if err != nil {
		t.Fatalf("%s must name the built testdata/inspectorprobe: %v", jailKVMInspectorProbeEnv, err)
	}
	s3cfg := s3test.StartGarage(t)
	upstream, err := jailKVMGarageUpstream(s3cfg)
	if err != nil {
		t.Fatal(err)
	}
	store := jailKVMS3Store(t, s3cfg)
	tp := kvmNetNewTopology(t, "ji")
	tp.createNamespaces(t, true)
	a := env.attempt(t, "inspector", tp)
	a.stage(t)
	a.startS3Forwarder(t, upstream)
	a.writeS3(t, s3cfg)

	production := filepath.Join(a.rendered.ImageDir, env.imageID)
	initramfs, err := os.ReadFile(filepath.Join(production, storage.InspectorArtifact))
	if err != nil {
		t.Fatalf("the image under test has no inspector: %v", err)
	}
	// An image from before the inspector, and one whose inspector is hostile.
	// Both have the production base.
	a.addImage(t, "kt-old", jailKVMImageEdit{drop: storage.InspectorArtifact})
	hostile := filepath.Join(a.rendered.StageDir, "hostile.cpio")
	jailKVMWriteExcl(t, hostile, jailKVMProbeInitramfs(initramfs, probe), 0o644)
	a.addImage(t, "kt-probe", jailKVMImageEdit{files: map[string]string{storage.InspectorArtifact: hostile}})
	before := jailKVMImageState(t, production)

	a.install(t, a.directExec(t))
	a.assertStartupLog(t, a.start(t))
	client := a.dialDirect(t)

	const sandbox = jailKVMInspectorSandbox
	jailKVMCreate(t, client, sandbox, jailKVMInspectorDiskGiB)
	jailKVMExec(t, client, sandbox, jailKVMInspectorPlant)
	planted := jailKVMInspectorStat(t, client, sandbox, jailKVMInspectorPlanted)
	changed := jailKVMExec(t, client, sandbox, "cat /etc/lsb-release")
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Minute)
	defer cancel()
	g, err := client.SnapshotVM(ctx, &nodev1.SnapshotVMRequest{SandboxId: sandbox, ChainId: uuid.NewV7().String()})
	if err != nil {
		t.Fatalf("SnapshotVM: %v", err)
	}
	key := g.GetManifestKey()
	oldKey := jailKVMManifestOn(t, store, key, "kt-old")
	probeKey := jailKVMManifestOn(t, store, key, "kt-probe")
	objects := jailKVMObjectState(t, store, key, oldKey, probeKey)

	var tree []*nodev1.InspectEntry // the Tree subtest's, for the later ones
	t.Run("Tree", func(t *testing.T) {
		start := time.Now()
		ins := jailKVMOpenInspector(t, client, "kt-tree", key)
		t.Logf("inspector ready in %v", time.Since(start))
		if ins.GetImage() != env.imageID || ins.GetManifestKey() != key {
			t.Errorf("OpenInspector = %v, want manifest %s on image %s", ins, key, env.imageID)
		}
		if list, err := client.ListVMs(t.Context(), &nodev1.ListVMsRequest{}); err != nil || len(list.GetVms()) != 1 {
			t.Errorf("ListVMs with an inspector open = %v, %v; want the sandbox alone", list.GetVms(), err)
		}
		start = time.Now()
		entries, sum, err := jailKVMInspectTree(t.Context(), client, "kt-tree")
		if err != nil {
			t.Fatalf("InspectTree: %v", err)
		}
		t.Logf("walk took %v: %v", time.Since(start), sum)
		jailKVMCheckPlantedTree(t, entries, planted)
		// The fifo and the name that is not UTF-8, at least; the base holds
		// others. Every file of the system must have been found equal.
		if sum.GetSkippedOther() < 2 || sum.GetSkippedBase() < 10_000 || sum.GetUnreadable() != 0 || sum.GetTruncated() {
			t.Errorf("summary %v, want at least 2 skipped_other and 10000 skipped_base, none unreadable, not truncated", sum)
		}
		jailKVMCloseInspector(t, client, "kt-tree")
		if !t.Failed() {
			tree = entries
		}
	})
	t.Run("Read", func(t *testing.T) {
		if tree == nil {
			t.Fatal("the Tree subtest left no tree to compare with")
		}
		jailKVMOpenInspector(t, client, "kt-read", key)
		t.Run("Range", func(t *testing.T) { jailKVMInspectRange(t, client, "kt-read", changed) })
		t.Run("Tar", func(t *testing.T) { jailKVMInspectTar(t, client, "kt-read", tree) })
		t.Run("Refusals", func(t *testing.T) { jailKVMInspectRefusals(t, client, "kt-read") })
		jailKVMCloseInspector(t, client, "kt-read")
	})
	t.Run("API", func(t *testing.T) {
		if tree == nil {
			t.Fatal("the Tree subtest left no tree to compare with")
		}
		jailKVMSnapshotAPI(t, client, g, tree, changed)
	})
	t.Run("CommandLine", func(t *testing.T) {
		jailKVMOpenInspector(t, client, "kt-argv", key)
		rec := a.inspectorRecord(t)
		a.assertInspectorJailed(t, rec, sandbox)
		jailKVMCloseInspector(t, client, "kt-argv")
		a.assertInspectorGone(t, rec)
	})
	t.Run("ReadOnlyAndNoNetwork", func(t *testing.T) {
		opened := jailKVMOpenAsync(t, client, "kt-probe", probeKey)
		rec := a.inspectorRecord(t)
		jailKVMCheckProbeReport(t, jailKVMProbeReport(t, a.inspectorSerial(rec)))
		// The guest never answers, so this close meets the boot.
		jailKVMCloseInspector(t, client, "kt-probe")
		if err := <-opened; status.Code(err) != codes.Aborted {
			t.Errorf("OpenInspector closed while booting = %v, want ABORTED", err)
		}
		a.assertInspectorGone(t, rec)
	})
	t.Run("FullLog", func(t *testing.T) {
		opened := jailKVMOpenAsync(t, client, "kt-flood", probeKey)
		rec := a.inspectorRecord(t)
		// Held open, the log can still be measured once it is removed.
		serial, err := os.Open(a.inspectorSerial(rec))
		if err != nil {
			t.Fatal(err)
		}
		defer serial.Close()
		if err := <-opened; status.Code(err) != codes.Internal || !strings.Contains(err.Error(), errInspectorLogFull.Error()) {
			t.Errorf("OpenInspector of a guest that fills its log = %v, want INTERNAL: %v", err, errInspectorLogFull)
		}
		if info, err := serial.Stat(); err != nil {
			t.Error(err)
		} else if info.Size() != 256<<10 {
			t.Errorf("the serial log ended with %d bytes, want exactly 256 KiB", info.Size())
		}
		// Without a close: it ended by itself, before the answer. The Limit
		// subtest shows that its capacity is back.
		a.assertInspectorGone(t, rec)
	})

	// The sandbox has no further use but its disk: the base of a new default
	// image that holds the planted files.
	stopCtx, stopCancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer stopCancel()
	if _, err := client.StopVM(stopCtx, &nodev1.StopVMRequest{SandboxId: sandbox, GraceSeconds: 30}); err != nil {
		t.Fatalf("StopVM: %v", err)
	}
	flat := filepath.Join(a.rendered.StageDir, "flat.qcow2")
	a.flatten(t, sandbox, flat)
	if _, err := client.DeleteVM(stopCtx, &nodev1.DeleteVMRequest{SandboxId: sandbox}); err != nil {
		t.Fatalf("DeleteVM: %v", err)
	}
	a.addImage(t, "kt-flat", jailKVMImageEdit{files: map[string]string{"root.qcow2": flat}, diskGiB: jailKVMInspectorDiskGiB})
	a.setDefaultImage(t, "kt-flat")

	t.Run("Limit", func(t *testing.T) { a.inspectorLimit(t, client, key) })
	t.Run("NodeKilled", func(t *testing.T) {
		jailKVMOpenInspector(t, client, "kt-killed", key)
		rec := a.inspectorRecord(t)
		if err := a.restartDirect(t.Context(), t, client); err != nil {
			t.Fatal(err)
		}
		a.assertInspectorGone(t, rec)
		_, _, err := jailKVMInspectTree(t.Context(), client, "kt-killed")
		if status.Code(err) != codes.NotFound || jailKVMInspectReason(err) != nodev1.InspectReason_INSPECT_REASON_UNKNOWN_INSPECTOR {
			t.Errorf("InspectTree after the restart = %v, want NOT_FOUND with UNKNOWN_INSPECTOR", err)
		}
		info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
		if err != nil || info.GetDefaultImage() != "kt-flat" {
			t.Fatalf("Info after the restart: default image %q, %v; want kt-flat", info.GetDefaultImage(), err)
		}
		a.inspectorLimit(t, client, key)
	})
	// Against kt-flat as the base, every planted file would be a base file.
	for _, tc := range []struct{ name, key, image string }{
		{"RightBase", key, env.imageID},
		{"OldImage", oldKey, "kt-old"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tree == nil {
				t.Fatal("the Tree subtest left no tree to compare with")
			}
			ins := jailKVMOpenInspector(t, client, "kt-base", tc.key)
			if ins.GetImage() != tc.image {
				t.Errorf("the inspector's image is %q, want the manifest's %q", ins.GetImage(), tc.image)
			}
			entries, _, err := jailKVMInspectTree(t.Context(), client, "kt-base")
			if err != nil {
				t.Fatalf("InspectTree: %v", err)
			}
			if !slices.EqualFunc(entries, tree, func(a, b *nodev1.InspectEntry) bool { return proto.Equal(a, b) }) {
				t.Errorf("the tree has %d entries, not the %d it had with the default image %s", len(entries), len(tree), env.imageID)
				jailKVMCheckPlantedTree(t, entries, planted)
			}
			jailKVMCloseInspector(t, client, "kt-base")
		})
	}
	t.Run("ImagesUnchanged", func(t *testing.T) {
		after := jailKVMImageState(t, production)
		for name, want := range before {
			if after[name] != want {
				t.Errorf("image file %s is %s, was %s", name, after[name], want)
			}
		}
		if len(after) != len(before) || len(before) != 6 {
			t.Errorf("the image has %d files, had %d; want 6", len(after), len(before))
		}
		for key, want := range objects {
			if got := jailKVMObjectState(t, store, key)[key]; got != want {
				t.Errorf("object %s is %s, was %s", key, got, want)
			}
		}
	})
}

// inspectorLimit opens as many inspectors as the unit allows, and shows that
// one more fits only after a close and after an idle expiry.
func (a *jailKVMAttempt) inspectorLimit(t *testing.T, client nodev1.NodeClient, key string) {
	t.Helper()
	limit, err := strconv.Atoi(jailKVMExecFlags(a.unit.ExecStart)["-node.inspectors-max"])
	if err != nil || limit < 2 {
		t.Fatalf("the unit's inspector limit is %d (%v), the test needs 2", limit, err)
	}
	info, err := client.Info(t.Context(), &nodev1.InfoRequest{})
	if err != nil {
		t.Fatal(err)
	}
	// There is room for one more, so only the limit can refuse it.
	if room := uint64(limit) + 1; uint64(info.GetVcpus()) < room*qemu.InspectorVCPUs || info.GetMemoryMib() < room*qemu.InspectorMemoryMiB {
		t.Fatalf("this machine offers %d vCPUs and %d MiB, too little for %d inspectors", info.GetVcpus(), info.GetMemoryMib(), room)
	}
	jailKVMCloseLater(t, client, "kt-more")
	jailKVMCloseLater(t, client, "kt-idle")
	var wg sync.WaitGroup
	for i := range limit {
		jailKVMCloseLater(t, client, fmt.Sprintf("kt-%d", i))
		wg.Go(func() {
			if _, err := jailKVMTryOpen(t.Context(), client, fmt.Sprintf("kt-%d", i), key, 0); err != nil {
				t.Errorf("OpenInspector %d of %d: %v", i+1, limit, err)
			}
		})
	}
	wg.Wait()
	if t.Failed() {
		return
	}
	full := func(when string) {
		want := fmt.Sprintf("at most %d", limit)
		if _, err := jailKVMTryOpen(t.Context(), client, "kt-more", key, 0); status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), want) {
			t.Errorf("OpenInspector %s = %v, want RESOURCE_EXHAUSTED: %s", when, err, want)
		}
	}
	full("above the limit")
	records := a.inspectorRecords(t)
	if len(records) != limit {
		t.Errorf("%d inspector jails with %d open", len(records), limit)
	}
	jailKVMCloseInspector(t, client, "kt-0")
	const idle = 20 // seconds: longer than the call below takes
	if _, err := jailKVMTryOpen(t.Context(), client, "kt-idle", key, idle); err != nil {
		t.Fatalf("OpenInspector after a close: %v", err)
	}
	full("with the closed one replaced")
	deadline := time.Now().Add(2 * time.Minute)
	for {
		_, err := jailKVMTryOpen(t.Context(), client, "kt-more", key, 0)
		if err == nil {
			break
		}
		if status.Code(err) != codes.ResourceExhausted || time.Now().After(deadline) {
			t.Fatalf("OpenInspector after an idle expiry = %v", err)
		}
		time.Sleep(time.Second)
	}
	if _, _, err := jailKVMInspectTree(t.Context(), client, "kt-idle"); status.Code(err) != codes.NotFound {
		t.Errorf("InspectTree of the idle inspector = %v, want NOT_FOUND", err)
	}
	for i := range limit {
		jailKVMCloseInspector(t, client, fmt.Sprintf("kt-%d", i))
	}
	jailKVMCloseInspector(t, client, "kt-more")
	if left := a.inspectorRecords(t); len(left) != 0 {
		t.Errorf("%d inspector jails with none open", len(left))
	}
}

// --- calls ---------------------------------------------------------------------

func jailKVMTryOpen(ctx context.Context, client nodev1.NodeClient, id, key string, idle uint32) (*nodev1.Inspector, error) {
	ctx, cancel := context.WithTimeout(ctx, jailKVMInspectorOpen)
	defer cancel()
	return client.OpenInspector(ctx, &nodev1.OpenInspectorRequest{InspectorId: id, ManifestKey: key, IdleSeconds: idle})
}

func jailKVMOpenInspector(t *testing.T, client nodev1.NodeClient, id, key string) *nodev1.Inspector {
	t.Helper()
	ins, err := jailKVMTryOpen(t.Context(), client, id, key, 0)
	if err != nil {
		t.Fatalf("OpenInspector %s: %v", id, err)
	}
	jailKVMCloseLater(t, client, id)
	return ins
}

// jailKVMCloseLater closes an inspector that a subtest which ended early left:
// it must not hold a place in the next one.
func jailKVMCloseLater(t *testing.T, client nodev1.NodeClient, id string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if _, err := client.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: id}); err != nil {
			t.Errorf("CloseInspector %s at the end: %v", id, err)
		}
	})
}

// jailKVMOpenAsync starts an OpenInspector and returns where its error goes.
func jailKVMOpenAsync(t *testing.T, client nodev1.NodeClient, id, key string) <-chan error {
	t.Helper()
	opened := make(chan error, 1)
	jailKVMCloseLater(t, client, id)
	ctx := t.Context()
	go func() {
		_, err := jailKVMTryOpen(ctx, client, id, key, 0)
		opened <- err
	}()
	return opened
}

func jailKVMCloseInspector(t *testing.T, client nodev1.NodeClient, id string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	if _, err := client.CloseInspector(ctx, &nodev1.CloseInspectorRequest{InspectorId: id}); err != nil {
		t.Fatalf("CloseInspector %s: %v", id, err)
	}
}

func jailKVMInspectTree(ctx context.Context, client nodev1.NodeClient, id string) ([]*nodev1.InspectEntry, *nodev1.InspectSummary, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	stream, err := client.InspectTree(ctx, &nodev1.InspectTreeRequest{InspectorId: id})
	if err != nil {
		return nil, nil, err
	}
	var entries []*nodev1.InspectEntry
	var sum *nodev1.InspectSummary
	for {
		msg, err := stream.Recv()
		switch {
		case errors.Is(err, io.EOF) && sum != nil:
			return entries, sum, nil
		case errors.Is(err, io.EOF):
			return nil, nil, errors.New("the tree ended without a summary")
		case err != nil:
			return nil, nil, err
		case sum != nil:
			return nil, nil, errors.New("a message after the summary")
		}
		if e := msg.GetEntry(); e != nil {
			entries = append(entries, e)
		} else {
			sum = msg.GetSummary()
		}
	}
}

func jailKVMInspectReason(err error) nodev1.InspectReason {
	for _, d := range status.Convert(err).Details() {
		if e, ok := d.(*nodev1.InspectError); ok {
			return e.GetReason()
		}
	}
	return nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED
}

// --- reading -------------------------------------------------------------------

func jailKVMInspectRead(t *testing.T, client nodev1.NodeClient, req *nodev1.InspectReadRequest) (*nodev1.InspectReadHeader, []byte, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Minute)
	defer cancel()
	return nodetest.InspectRead(ctx, client, req)
}

// jailKVMInspectRange reads /etc/lsb-release, which the plant changed with its
// size and modification time put back, whole and in part. want is what the
// sandbox read.
func jailKVMInspectRange(t *testing.T, client nodev1.NodeClient, id, want string) {
	size := uint64(len(want))
	for _, r := range [][2]uint64{{0, 0}, {0, 1}, {3, 5}, {size - 2, 100}, {size, 0}} {
		part := want[r[0]:]
		if r[1] != 0 {
			part = part[:min(r[1], uint64(len(part)))]
		}
		h, data, err := jailKVMInspectRead(t, client, &nodev1.InspectReadRequest{InspectorId: id, Path: "/etc/lsb-release", Offset: r[0], Length: r[1]})
		if err != nil || string(data) != part || h.GetTotalBytes() != size {
			t.Errorf("offset %d, length %d: %q of %d bytes, %v; want %q of %d", r[0], r[1], data, h.GetTotalBytes(), err, part, size)
		}
	}
}

// jailKVMInspectTar reads the whole disk: the archive holds the files and
// symlinks of the tree, in its order and with its sizes, and nothing else.
func jailKVMInspectTar(t *testing.T, client nodev1.NodeClient, id string, tree []*nodev1.InspectEntry) {
	h, data, err := jailKVMInspectRead(t, client, &nodev1.InspectReadRequest{InspectorId: id, Path: "/"})
	if err != nil {
		t.Fatalf("InspectRead: %v", err)
	}
	if h.GetFileCount() != uint64(len(tree)) || h.GetSkippedBase() < 10_000 {
		t.Errorf("header %v, want the %d files of the tree and at least 10000 skipped_base", h, len(tree))
	}
	entry := func(p, target string, size uint64) string { return fmt.Sprintf("%q -> %q, %d bytes", p, target, size) }
	var got, want []string
	for _, e := range tree {
		size := e.GetSize()
		if e.GetKind() == nodev1.EntryKind_ENTRY_KIND_SYMLINK {
			size = 0
		}
		want = append(want, entry(e.GetPath(), e.GetLinkTarget(), size))
	}
	for r := tar.NewReader(bytes.NewReader(data)); ; {
		e, err := r.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("archive: %v", err)
		}
		if e.Typeflag == tar.TypeDir {
			continue
		}
		got = append(got, entry("/"+e.Name, e.Linkname, uint64(e.Size)))
		if e.Name == "home/user/insp/sub/new2.txt" {
			if b, err := io.ReadAll(r); err != nil || string(b) != "new two" {
				t.Errorf("%s holds %q, %v", e.Name, b, err)
			}
		}
	}
	for i := range max(len(got), len(want)) {
		if i >= len(got) || i >= len(want) || got[i] != want[i] {
			t.Fatalf("the archive has %d files, the tree %d; they differ from file %d on: %q, want %q", len(got), len(want), i, got[min(i, len(got)):min(i+1, len(got))], want[min(i, len(want)):min(i+1, len(want))])
		}
	}
}

func jailKVMInspectRefusals(t *testing.T, client nodev1.NodeClient, id string) {
	for _, tc := range []struct {
		path   string
		code   codes.Code
		reason nodev1.InspectReason
	}{
		{nodetest.BaseImageFile, codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_BASE_IMAGE_FILE},
		{"/bin/bash", codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK}, // /bin is a symlink
		{"/home/user/insp/link", codes.FailedPrecondition, nodev1.InspectReason_INSPECT_REASON_IS_SYMLINK},
		{"/etc/issue.net", codes.NotFound, nodev1.InspectReason_INSPECT_REASON_NO_SUCH_PATH}, // the plant removed it
		{"/home/user/insp/fifo", codes.InvalidArgument, nodev1.InspectReason_INSPECT_REASON_UNSPECIFIED},
	} {
		_, data, err := jailKVMInspectRead(t, client, &nodev1.InspectReadRequest{InspectorId: id, Path: tc.path})
		if status.Code(err) != tc.code || jailKVMInspectReason(err) != tc.reason || len(data) != 0 {
			t.Errorf("InspectRead of %s = %d bytes, %v; want %s with %s", tc.path, len(data), err, tc.code, tc.reason)
		}
	}
}

// --- the tree ------------------------------------------------------------------

// jailKVMInspectorStat reads, in the sandbox, what the walk must say about
// paths: the guest's own stat of each, before the snapshot.
func jailKVMInspectorStat(t *testing.T, client nodev1.NodeClient, sandbox string, paths []string) map[string]*nodev1.InspectEntry {
	t.Helper()
	want := map[string]*nodev1.InspectEntry{}
	for _, p := range paths {
		out := jailKVMExec(t, client, sandbox, "stat -c '%s %.9Y %.9Z %a' "+p+"; readlink "+p+" || true")
		facts, target, _ := strings.Cut(out, "\n")
		f := strings.Fields(facts)
		if len(f) != 4 {
			t.Fatalf("stat of %s: %q", p, out)
		}
		size, err1 := strconv.ParseUint(f[0], 10, 64)
		mtime, err2 := strconv.ParseInt(strings.Replace(f[1], ".", "", 1), 10, 64)
		ctime, err3 := strconv.ParseInt(strings.Replace(f[2], ".", "", 1), 10, 64)
		mode, err4 := strconv.ParseUint(f[3], 8, 32)
		if err := errors.Join(err1, err2, err3, err4); err != nil {
			t.Fatalf("stat of %s: %q: %v", p, out, err)
		}
		e := &nodev1.InspectEntry{Path: p, Kind: nodev1.EntryKind_ENTRY_KIND_FILE, Size: size, MtimeUnixNs: mtime, CtimeUnixNs: ctime, Mode: uint32(mode)}
		if target = strings.TrimSpace(target); target != "" {
			e.Kind, e.LinkTarget = nodev1.EntryKind_ENTRY_KIND_SYMLINK, target
		}
		want[p] = e
	}
	return want
}

// jailKVMCheckPlantedTree checks a tree against the plant: each planted path
// as the sandbox saw it, nothing else in the plant's own directory, and no
// other path than what a first boot writes.
func jailKVMCheckPlantedTree(t *testing.T, entries []*nodev1.InspectEntry, planted map[string]*nodev1.InspectEntry) {
	t.Helper()
	missing := len(planted)
	system := 0
	for _, e := range entries {
		p := e.GetPath()
		if e.GetSystem() != inspectSystemFile(p) {
			t.Errorf("%s has system %v", p, e.GetSystem())
		}
		if want, ok := planted[p]; ok {
			missing--
			if !proto.Equal(e, want) {
				t.Errorf("entry %v, the sandbox saw %v", e, want)
			}
			continue
		}
		switch {
		case e.GetSystem():
			system++
		case strings.HasPrefix(p, "/home/user/insp/"):
			t.Errorf("unexpected entry %q in the plant's directory", p)
		case !jailKVMFirstBootPath(p):
			t.Errorf("entry %q was not planted and no first boot writes it", p)
		}
	}
	if missing != 0 || system == 0 {
		var got []string
		for _, e := range entries {
			got = append(got, e.GetPath())
		}
		t.Errorf("%d of the %d planted paths are missing, %d system files; the tree is %q", missing, len(planted), system, got)
	}
}

// --- the jail ------------------------------------------------------------------

// inspectorRecords are the durable jail records of running inspectors.
func (a *jailKVMAttempt) inspectorRecords(t *testing.T) []jailer.Record {
	t.Helper()
	dir := filepath.Join(a.rendered.DataDir, "jailer", "records")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var records []jailer.Record
	for _, e := range entries {
		id, ok := strings.CutSuffix(e.Name(), ".json")
		if !ok || !strings.HasPrefix(id, jailer.InspectorIDPrefix) {
			continue
		}
		raw, err := jailKVMReadSmall(filepath.Join(dir, e.Name()))
		if errors.Is(err, os.ErrNotExist) {
			continue // released since the listing
		}
		var p jailKVMPersistedRecord
		if err == nil {
			err = json.Unmarshal(raw, &p, json.RejectUnknownMembers(true))
		}
		if err != nil {
			t.Fatalf("jail record %s: %v", id, err)
		}
		if p.Record.Kind != jailer.KindInspector || p.Record.SandboxID != id || p.Record.SandboxID != jailer.InspectorID(p.Record.Attempt) {
			t.Fatalf("jail record %s is %+v", id, p.Record)
		}
		records = append(records, p.Record)
	}
	return records
}

// inspectorRecord waits for the one inspector's process.
func (a *jailKVMAttempt) inspectorRecord(t *testing.T) jailer.Record {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	for {
		records := a.inspectorRecords(t)
		if len(records) == 1 && records[0].PID > 0 {
			return records[0]
		}
		if len(records) > 1 || time.Now().After(deadline) {
			t.Fatalf("inspector jail records %+v, want one that runs", records)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (a *jailKVMAttempt) inspectorScratch(rec jailer.Record, suffix string) string {
	return filepath.Join(a.rendered.DataDir, InspectorDirName, rec.Attempt+suffix)
}

func (a *jailKVMAttempt) inspectorSerial(rec jailer.Record) string {
	return a.inspectorScratch(rec, probeSerialSuffix)
}

func (a *jailKVMAttempt) inspectorCgroup(rec jailer.Record) string {
	return filepath.Join(a.cgroupDir(), "vms", "qemu-"+rec.SandboxID)
}

// assertInspectorGone: no process, record, chroot, cgroup or scratch of rec.
func (a *jailKVMAttempt) assertInspectorGone(t *testing.T, rec jailer.Record) {
	t.Helper()
	if raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", rec.PID)); err == nil && jailKVMPidAlive(rec.PID) {
		if start, err := jailKVMStatStartTime(string(raw)); err != nil || start == strconv.FormatUint(rec.StartTicks, 10) {
			t.Errorf("the inspector's process %d still runs (%v)", rec.PID, err)
		}
	}
	state := filepath.Join(a.rendered.DataDir, "jailer")
	for _, p := range []string{
		filepath.Join(state, "records", rec.SandboxID+".json"), filepath.Join(state, "jails", rec.SandboxID),
		a.inspectorCgroup(rec), a.inspectorScratch(rec, probeControlSuffix), a.inspectorSerial(rec),
	} {
		if _, err := os.Lstat(p); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s is still there (%v)", p, err)
		}
	}
}

func jailKVMProcArgs(t *testing.T, pid int) []string {
	t.Helper()
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		t.Fatal(err)
	}
	return strings.Split(strings.TrimSuffix(string(raw), "\x00"), "\x00")
}

// jailKVMInspectorCID is the CID in an inspector's own argv.
func jailKVMInspectorCID(args []string) (uint32, error) {
	m := regexp.MustCompile(`guest-cid=([0-9]+),`).FindStringSubmatch(strings.Join(args, " "))
	if m == nil {
		return 0, fmt.Errorf("no guest-cid in %q", args)
	}
	n, err := strconv.ParseUint(m[1], 10, 32)
	return uint32(n), err
}

// assertInspectorJailed proves the confinement of a running inspector: the
// fixed argv with two disks and no network, a VM's credentials, namespaces,
// chroot and cgroup, no TAP, network socket or writable file, its log
// included, and the bound on any file it could write. sandbox is a running VM
// of the same node: an inspector has its CPU option and never its CID.
func (a *jailKVMAttempt) assertInspectorJailed(t *testing.T, rec jailer.Record, sandbox string) {
	t.Helper()
	vm := a.qemu(t, sandbox)
	vmArgs := jailKVMProcArgs(t, vm.PID)
	cpu := slices.Index(vmArgs, "-cpu")
	if cpu < 0 || cpu+1 >= len(vmArgs) {
		t.Fatalf("no -cpu in the VM's argv %q", vmArgs)
	}
	args := jailKVMProcArgs(t, rec.PID)
	cid, err := jailKVMInspectorCID(args)
	if err != nil {
		t.Fatal(err)
	}
	if vmCID, err := a.vmCID(sandbox); err != nil || cid == vmCID {
		t.Errorf("the inspector's CID %d, the VM's %d (%v)", cid, vmCID, err)
	}
	reconnect, err := strconv.ParseUint(jailKVMExecFlags(a.unit.ExecStart)["-node.lazy-reconnect-seconds"], 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	want, err := qemu.InspectorArgs(qemu.InspectorConfig{ID: rec.SandboxID, CPU: vmArgs[cpu+1], CID: cid, ReconnectSeconds: uint32(reconnect)})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(args[1:], want) {
		t.Errorf("inspector argv\n got %q\nwant %q", args[1:], want)
	}
	joined := strings.Join(args, " ")
	if n := strings.Count(joined, "virtio-blk-pci,"); n != 2 {
		t.Errorf("%d disks in the argv, want 2: %q", n, args)
	}
	for _, word := range []string{"-netdev", "-nic", "virtio-net", "-incoming"} {
		if strings.Contains(joined, word) {
			t.Errorf("the argv has %s: %q", word, args)
		}
	}

	proc := "/proc/" + strconv.Itoa(rec.PID)
	read := func(name string) string {
		raw, err := os.ReadFile(proc + "/" + name)
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	lo, hi := a.uidRange(t)
	if err := jailKVMCheckQEMUStatus(read("status"), rec.UID, lo, hi); err != nil {
		t.Error(err)
	}
	if rec.UID == vm.UID {
		t.Errorf("the inspector shares uid %d with a VM", rec.UID)
	}
	mainPID, err := strconv.Atoi(jailKVMShow(t, a.rendered.Service, "MainPID")["MainPID"])
	if err != nil || mainPID <= 0 {
		t.Fatalf("node main pid: %v", err)
	}
	if err := jailKVMCheckNamespaces(jailKVMNamespaces(rec.PID), jailKVMNamespaces(mainPID)); err != nil {
		t.Error(err)
	}
	var root unix.Stat_t
	if err := unix.Stat(proc+"/root", &root); err != nil {
		t.Fatal(err)
	}
	jailRoot := filepath.Join(a.rendered.DataDir, "jailer", "jails", rec.SandboxID, "root")
	if got, want := (jailKVMIdentity{Dev: root.Dev, Ino: root.Ino}), jailKVMLstatID(t, jailRoot); got != want {
		t.Errorf("its root is %v, want the jail's %v", got, want)
	}
	if err := jailKVMRootMountReadOnly(read("mountinfo")); err != nil {
		t.Error(err)
	}
	if got, want := strings.TrimSpace(read("cgroup")), "0::"+strings.TrimPrefix(a.inspectorCgroup(rec), "/sys/fs/cgroup"); got != want {
		t.Errorf("cgroup %q, want %q", got, want)
	}
	limits, err := jailLimits(storage.Resources{VCPUs: qemu.InspectorVCPUs, MemoryMiB: qemu.InspectorMemoryMiB}, a.jailIO(t))
	if err != nil {
		t.Fatal(err)
	}
	files := map[string]string{}
	for _, name := range []string{"cpu.max", "memory.max", "pids.max", "io.max"} {
		if raw, err := jailKVMReadSmall(filepath.Join(a.inspectorCgroup(rec), name)); err == nil {
			files[name] = string(raw)
		}
	}
	if err := jailKVMCheckLimits(files, limits); err != nil {
		t.Error(err)
	}
	for _, line := range []struct{ name, value string }{
		{"Max file size", strconv.Itoa(jailer.InspectorLogBytes)}, {"Max core file size", "0"},
	} {
		if !regexp.MustCompile(`(?m)^` + line.name + ` +` + line.value + ` +` + line.value + ` `).MatchString(read("limits")) {
			t.Errorf("%s is not %s:\n%s", line.name, line.value, read("limits"))
		}
	}
	a.assertInspectorFDs(t, rec, read("net/unix"))
}

func (a *jailKVMAttempt) assertInspectorFDs(t *testing.T, rec jailer.Record, unixSockets string) {
	t.Helper()
	rdev := func(p string) uint64 {
		var st unix.Stat_t
		if err := unix.Stat(p, &st); err != nil {
			t.Fatal(err)
		}
		return st.Rdev
	}
	var cgroupfs unix.Stat_t
	if err := unix.Stat("/sys/fs/cgroup", &cgroupfs); err != nil {
		t.Fatal(err)
	}
	image, data := filepath.Join(a.rendered.ImageDir, a.env.imageID), a.rendered.DataDir
	forbidden := map[jailKVMIdentity]string{}
	for p, what := range map[string]string{
		data: "data root", filepath.Join(data, "jailer"): "jailer state dir", filepath.Join(data, "jailer", "records"): "jail records dir",
		filepath.Join(data, "jailer", "jails"): "jails dir", filepath.Join(data, InspectorDirName): "inspector scratch dir",
		a.rendered.ConfigDir: "config dir", filepath.Join(a.rendered.ConfigDir, "node.token"): "node token",
	} {
		forbidden[jailKVMLstatID(t, p)] = what
	}
	fds, err := jailKVMProcFDs(rec.PID, 1024)
	if err != nil {
		t.Fatal(err)
	}
	if err := jailKVMCheckFDs(fds, jailKVMFDPolicy{
		Rdev: map[int]uint64{qemu.InspectorVsockFD: rdev("/dev/vhost-vsock")},
		ID: map[int]jailKVMIdentity{
			qemu.InspectorKernelFD:    jailKVMLstatID(t, filepath.Join(image, "kernel")),
			qemu.InspectorInitramfsFD: jailKVMLstatID(t, filepath.Join(image, storage.InspectorArtifact)),
			qemu.InspectorBaseDiskFD:  jailKVMLstatID(t, filepath.Join(image, "root.qcow2")),
		},
		ForbiddenIDs: forbidden, ForbiddenDev: cgroupfs.Dev, NullRdev: rdev("/dev/null"), MaxFDs: 1024,
	}); err != nil {
		t.Error(err)
	}
	if err := jailKVMCheckMaintenanceFDs(fds, map[string]uint64{
		"/dev/net/tun (a TAP)": rdev("/dev/net/tun"), "/dev/vhost-net": rdev("/dev/vhost-net"),
	}, jailKVMUnixInodes(unixSockets)); err != nil {
		t.Errorf("the inspector holds a network endpoint:\n%v", err)
	}
	log := jailKVMIdentity{Dev: rec.LogDev, Ino: rec.LogIno}
	for _, fd := range fds {
		if fd.ID == log {
			t.Errorf("fd %d (%s) is the serial log, which only the node opens", fd.Num, fd.Link)
		}
		if fd.Mode&unix.S_IFMT != unix.S_IFREG || strings.HasPrefix(fd.Link, "/memfd:") {
			continue
		}
		raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/fdinfo/%d", rec.PID, fd.Num))
		if err != nil {
			t.Fatal(err)
		}
		m := regexp.MustCompile(`(?m)^flags:\s*([0-7]+)$`).FindSubmatch(raw)
		if m == nil {
			t.Fatalf("fdinfo of fd %d: %q", fd.Num, raw)
		}
		flags, err := strconv.ParseUint(string(m[1]), 8, 64)
		if err != nil || flags&unix.O_ACCMODE != unix.O_RDONLY {
			t.Errorf("fd %d (%s) is open for writing (flags %s, %v)", fd.Num, fd.Link, m[1], err)
		}
	}
}

// --- the hostile guest -----------------------------------------------------------

// jailKVMProbeInitramfs appends an archive that replaces /init to an
// initramfs. The kernel unpacks one after the other, and wants an archive that
// is not compressed to start at a multiple of four.
func jailKVMProbeInitramfs(initramfs, init []byte) []byte {
	out := slices.Clone(initramfs)
	pad := func() {
		for len(out)%4 != 0 {
			out = append(out, 0)
		}
	}
	member := func(name string, mode int, data []byte) {
		out = append(out, "070701"...)
		// ino, mode, uid, gid, nlink, mtime, size, dev and rdev (major and
		// minor each), length of the name, checksum (newc has none).
		for _, field := range []int{1, mode, 0, 0, 1, 0, len(data), 0, 0, 0, 0, len(name) + 1, 0} {
			out = fmt.Appendf(out, "%08x", field)
		}
		out = append(out, name...)
		out = append(out, 0)
		pad()
		out = append(out, data...)
		pad()
	}
	pad()
	member("init", unix.S_IFREG|0o755, init)
	member("TRAILER!!!", 0, nil)
	return out
}

// jailKVMProbeDisks is the report of testdata/inspectorprobe.
type jailKVMProbeDisks struct {
	Error string `json:"error"`
	Disks []struct {
		Serial   string `json:"serial"`
		ReadOnly bool   `json:"readOnly"`
		Write    string `json:"write"`
		Forced   string `json:"forced"`
		MountRW  string `json:"mountRW"`
		MountRO  string `json:"mountRO"`
		Remount  string `json:"remount"`
		Create   string `json:"create"`
	} `json:"disks"`
	Interfaces []string `json:"interfaces"`
	NICs       int      `json:"nics"`
}

// jailKVMProbeReport waits for the probe's line on the serial log.
func jailKVMProbeReport(t *testing.T, serial string) jailKVMProbeDisks {
	t.Helper()
	const marker = "INSPECTORPROBE "
	last := ""
	for deadline := time.Now().Add(90 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		raw, err := os.ReadFile(serial)
		if err != nil {
			t.Fatalf("serial log: %v; it held %q", err, last)
		}
		last = string(raw)
		_, rest, ok := strings.Cut(last, marker)
		if !ok {
			continue
		}
		line, _, ok := strings.Cut(rest, "\n")
		if !ok {
			continue
		}
		var r jailKVMProbeDisks
		if err := json.Unmarshal([]byte(strings.TrimSpace(line)), &r, json.RejectUnknownMembers(true)); err != nil {
			t.Fatalf("probe report %q: %v", line, err)
		}
		t.Logf("probe report: %s", strings.TrimSpace(line))
		return r
	}
	t.Fatalf("no probe report on the serial log: %q", last)
	return jailKVMProbeDisks{}
}

func jailKVMCheckProbeReport(t *testing.T, r jailKVMProbeDisks) {
	t.Helper()
	if r.Error != "" || len(r.Disks) != 2 {
		t.Fatalf("the probe could not look: %q, %d disks", r.Error, len(r.Disks))
	}
	for i, serial := range []string{qemu.InspectorBaseSerial, qemu.InspectorSnapshotSerial} {
		d := r.Disks[i]
		if d.Serial != serial || !d.ReadOnly {
			t.Errorf("disk %d is %q, read-only %v; want %q, read-only", i, d.Serial, d.ReadOnly, serial)
		}
		for what, got := range map[string]string{"a write": d.Write, "a write after BLKROSET 0": d.Forced, "a read-write mount": d.MountRW, "a read-write remount": d.Remount, "a new file": d.Create} {
			if got == "" {
				t.Errorf("%s of disk %s worked", what, serial)
			}
		}
		if d.MountRO != "" {
			t.Errorf("the production mount of disk %s failed: %s", serial, d.MountRO)
		}
	}
	if !slices.Equal(r.Interfaces, []string{"lo"}) || r.NICs != 0 {
		t.Errorf("the guest has interfaces %q and %d network cards, want lo alone", r.Interfaces, r.NICs)
	}
}

// --- images and objects -----------------------------------------------------------

// jailKVMImageEdit says how an image differs from the staged one.
type jailKVMImageEdit struct {
	drop    string            // an artifact it does not have
	files   map[string]string // artifacts it has from elsewhere (moved, same file system)
	diskGiB uint64            // its virtual disk size, 0 for the same
}

// addImage installs a variant of the staged image under another id. What it
// shares is hard-linked. The node finds it at its next start.
func (a *jailKVMAttempt) addImage(t *testing.T, id string, edit jailKVMImageEdit) {
	t.Helper()
	from, dir := filepath.Join(a.rendered.ImageDir, a.env.imageID), filepath.Join(a.rendered.ImageDir, id)
	raw, err := os.ReadFile(filepath.Join(from, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]jsontext.Value
	var artifacts map[string]jailKVMArtifact
	var root map[string]jsontext.Value
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(json.Unmarshal(m["artifacts"], &artifacts), json.Unmarshal(m["root"], &root)); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	delete(artifacts, edit.drop)
	for name := range artifacts {
		dst := filepath.Join(dir, name)
		src, ok := edit.files[name]
		if !ok {
			if err := os.Link(filepath.Join(from, name), dst); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := errors.Join(os.Rename(src, dst), os.Chmod(dst, 0o444)); err != nil {
			t.Fatal(err)
		}
		sum, size := jailKVMHashFile(t, dst)
		artifacts[name] = jailKVMArtifact{SHA256: sum, Size: size}
	}
	set := func(m map[string]jsontext.Value, key string, v any) {
		if m[key], err = json.Marshal(v); err != nil {
			t.Fatal(err)
		}
	}
	if edit.diskGiB > 0 {
		set(root, "diskGiB", edit.diskGiB)
		set(root, "virtualSizeBytes", edit.diskGiB<<30)
	}
	set(m, "id", id)
	set(m, "artifacts", artifacts)
	set(m, "root", root)
	if raw, err = json.Marshal(m); err != nil {
		t.Fatal(err)
	}
	jailKVMWriteExcl(t, filepath.Join(dir, "manifest.json"), raw, 0o444)
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
}

// jailKVMArtifact is one artifact of an image manifest.
type jailKVMArtifact struct {
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}

func jailKVMHashFile(t *testing.T, path string) (sum string, size int64) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	h := sha256.New()
	if size, err = io.Copy(h, f); err != nil {
		t.Fatal(err)
	}
	return hex.EncodeToString(h.Sum(nil)), size
}

// jailKVMImageState is the hash, size, owner and mode of an image's files.
func jailKVMImageState(t *testing.T, dir string) map[string]string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	state := map[string]string{}
	for _, e := range entries {
		p := filepath.Join(dir, e.Name())
		var st unix.Stat_t
		if err := unix.Lstat(p, &st); err != nil {
			t.Fatal(err)
		}
		sum, size := jailKVMHashFile(t, p)
		state[e.Name()] = fmt.Sprintf("%s (%d bytes, mode %o, owner %d:%d)", sum, size, st.Mode, st.Uid, st.Gid)
	}
	return state
}

// flatten writes a stopped VM's disk, base included, as one standalone qcow2.
func (a *jailKVMAttempt) flatten(t *testing.T, sandbox, out string) {
	t.Helper()
	disk := filepath.Join(a.rendered.DataDir, "vms", sandbox, "disk.qcow2")
	base := filepath.Join(a.rendered.ImageDir, a.env.imageID, "root.qcow2")
	jailKVMRun(t, 10*time.Minute, jailKVMExecFlags(a.unit.ExecStart)["-node.jail-tool-binary"],
		"convert", "-O", "qcow2", "--image-opts",
		"driver=qcow2,file.driver=file,file.filename="+disk+",backing.driver=qcow2,backing.file.driver=file,backing.file.filename="+base, out)
}

// setDefaultImage changes the Direct helper's default image for its next start.
func (a *jailKVMAttempt) setDefaultImage(t *testing.T, id string) {
	t.Helper()
	path := filepath.Join(a.rendered.ConfigDir, "direct.json")
	cfg, err := jailKVMReadDirectConfig(path, 0)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Flags["-node.default-image"] = id
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	jailKVMRewrite(t, path, string(raw))
}

// jailKVMManifestOn stores a copy of a manifest that names another image, with
// the same base build, and returns its key.
func jailKVMManifestOn(t *testing.T, store objstore.Store, key, image string) string {
	t.Helper()
	encoded, err := readManifestObject(t.Context(), store, key)
	if err != nil {
		t.Fatal(err)
	}
	m, err := snapformat.DecodeManifest(encoded)
	if err != nil {
		t.Fatal(err)
	}
	m.Image, m.ChainID = image, uuid.NewV7().String()
	if encoded, err = snapformat.EncodeManifest(m); err != nil {
		t.Fatal(err)
	}
	copied := snapformat.ManifestKey(m.ChainID, m.Generation)
	if err := store.PutIfAbsent(t.Context(), copied, bytes.NewReader(encoded), int64(len(encoded))); err != nil {
		t.Fatal(err)
	}
	return copied
}

// jailKVMObjectState is the hash of each manifest object.
func jailKVMObjectState(t *testing.T, store objstore.Store, keys ...string) map[string]string {
	t.Helper()
	state := map[string]string{}
	for _, key := range keys {
		raw, err := readManifestObject(t.Context(), store, key)
		if err != nil {
			t.Fatal(err)
		}
		state[key] = fmt.Sprintf("%x (%d bytes)", sha256.Sum256(raw), len(raw))
	}
	return state
}

// --- without a VM -------------------------------------------------------------------

// TestInspectorProbeInitramfs reads the appended archive back as the kernel
// does: zeros up to it, an aligned newc header, the name, the aligned data.
func TestInspectorProbeInitramfs(t *testing.T) {
	for _, first := range []int{4, 5, 6, 7} {
		init := []byte("binary")
		got := jailKVMProbeInitramfs(bytes.Repeat([]byte{0xfd}, first), init)
		at := first
		for got[at] == 0 {
			at++
		}
		if at%4 != 0 || at-first > 3 {
			t.Fatalf("after %d bytes the archive starts at %d", first, at)
		}
		archive := got[at:]
		field := func(i int) uint64 {
			n, err := strconv.ParseUint(string(archive[6+8*i:14+8*i]), 16, 32)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}
		if string(archive[:6]) != "070701" || field(1) != unix.S_IFREG|0o755 || field(4) != 1 || field(6) != uint64(len(init)) || field(11) != 5 {
			t.Fatalf("header %q", archive[:110])
		}
		// 110 bytes of header, "init" and its NUL: 115, so the data is at 116
		// and the next header at 124.
		if string(archive[110:116]) != "init\x00\x00" || string(archive[116:124]) != "binary\x00\x00" || string(archive[124:130]) != "070701" {
			t.Fatalf("member %q", archive[110:130])
		}
		if !bytes.Contains(archive[130:], []byte("TRAILER!!!\x00")) || len(archive)%4 != 0 {
			t.Fatalf("no padded trailer in %q", archive[130:])
		}
	}
}

// TestInspectorProbeBuilds keeps the probe compiling: it lives in testdata,
// which ./... does not visit.
func TestInspectorProbeBuilds(t *testing.T) {
	if _, err := exec.LookPath("go"); err != nil {
		t.Skip("no go toolchain on PATH")
	}
	cmd := exec.CommandContext(t.Context(), "go", "build", "-o", filepath.Join(t.TempDir(), "inspectorprobe"),
		"github.com/nathabonfim59/bamboo-raft/internal/node/testdata/inspectorprobe")
	cmd.Env = append(os.Environ(), "CGO_ENABLED=0")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("the probe: %v\n%s", err, out)
	}
}
