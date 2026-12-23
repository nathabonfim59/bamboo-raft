package storage

import (
	"context"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// storageLogRecorder keeps every record logged through it.
type storageLogRecorder struct {
	mu      sync.Mutex
	records []slog.Record
}

func (r *storageLogRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (r *storageLogRecorder) Handle(_ context.Context, rec slog.Record) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.records = append(r.records, rec.Clone())
	return nil
}

func (r *storageLogRecorder) WithAttrs([]slog.Attr) slog.Handler { return r }
func (r *storageLogRecorder) WithGroup(string) slog.Handler      { return r }

// with returns the records of message msg, each as its attributes by key.
func (r *storageLogRecorder) with(msg string) []map[string]slog.Value {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []map[string]slog.Value
	for _, rec := range r.records {
		if rec.Message != msg {
			continue
		}
		attrs := map[string]slog.Value{}
		rec.Attrs(func(a slog.Attr) bool {
			attrs[a.Key] = a.Value.Resolve()
			return true
		})
		out = append(out, attrs)
	}
	return out
}

// storageSlowImager is a testImager whose Info and Check each take delay.
type storageSlowImager struct {
	testImager
	delay time.Duration
}

func (i storageSlowImager) Info(ctx context.Context, ref ImageRef) (QemuInfo, error) {
	time.Sleep(i.delay)
	return i.testImager.Info(ctx, ref)
}

func (i storageSlowImager) Check(ctx context.Context, ref ImageRef) error {
	time.Sleep(i.delay)
	return i.testImager.Check(ctx, ref)
}

// TestVerifyImagesLogsCost: every image that passes logs one Info line with
// its id, the bytes hashed (the artifact sizes), the time hashing, the time in
// the imager's Info and Check, and the total, and nothing else (no paths). A
// broken image logs its Warn and no such line.
func TestVerifyImagesLogsCost(t *testing.T) {
	const delay = 20 * time.Millisecond
	logs := &storageLogRecorder{}
	s, err := Open(Config{
		DataDir: t.TempDir(), ImageDir: t.TempDir(), Log: slog.New(logs),
		Imager: storageSlowImager{testImager: testImager{virtualSize: testGiB << 30, format: "qcow2"}, delay: delay},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	writeImage(t, s.ImageDir(), "img-good", nil)
	writeImage(t, s.ImageDir(), "img-bad", func(_ string, m map[string]any) {
		m["artifacts"].(map[string]any)["kernel"].(map[string]any)["sha256"] = strings.Repeat("0", 64)
	})
	images, err := s.VerifyImages(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if len(images) != 1 || images[0].ID != "img-good" {
		t.Fatalf("images = %v, want only img-good", images)
	}

	var size int64
	for _, f := range testImageArtifacts() {
		size += int64(len(f.data))
	}
	verified := logs.with("image verified")
	if len(verified) != 1 {
		t.Fatalf("%d \"image verified\" lines, want 1 (img-good only): %v", len(verified), verified)
	}
	got := verified[0]
	if keys := slices.Sorted(maps.Keys(got)); !slices.Equal(keys, []string{"bytes", "duration", "hash_duration", "image", "qemu_img_duration"}) {
		t.Fatalf("keys %v", keys)
	}
	if v := got["image"]; v.Kind() != slog.KindString || v.String() != "img-good" {
		t.Errorf("image = %v", v)
	}
	if v := got["bytes"]; v.Kind() != slog.KindInt64 || v.Int64() != size {
		t.Errorf("bytes = %v, want the artifact sizes %d", v, size)
	}
	for _, k := range []string{"hash_duration", "qemu_img_duration", "duration"} {
		if got[k].Kind() != slog.KindDuration {
			t.Fatalf("%s = %v is not a duration", k, got[k])
		}
	}
	hash, qemuImg, total := got["hash_duration"].Duration(), got["qemu_img_duration"].Duration(), got["duration"].Duration()
	if qemuImg < 2*delay {
		t.Errorf("qemu_img_duration %v, want at least Info and Check (2 x %v)", qemuImg, delay)
	}
	if hash < 0 || total < hash+qemuImg {
		t.Errorf("hash_duration %v, qemu_img_duration %v, duration %v: the total is below its parts", hash, qemuImg, total)
	}

	warned := logs.with("image failed verification; skipping")
	if len(warned) != 1 || warned[0]["image"].String() != "img-bad" {
		t.Fatalf("warnings %v, want one for img-bad", warned)
	}
}
