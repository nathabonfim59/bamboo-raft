package reader_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log/slog"
	"math/rand/v2"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/reader"
	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog/readertest"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

const (
	out = db.StreamStdout
	er  = db.StreamStderr
)

// body returns n pseudo-random bytes in which every byte value occurs.
func body(n int, seed uint64) []byte {
	b := make([]byte, n)
	rng := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
	for i := range b {
		b[i] = byte(rng.UintN(256))
	}
	for i := 0; i < 256 && i < n; i++ {
		b[i*(n/min(n, 256))%n] = byte(i) // spread 0..255 over the body
	}
	return b
}

func newReader(t *testing.T, w *readertest.World, logs io.Writer) *reader.Reader {
	t.Helper()
	if logs == nil {
		logs = io.Discard
	}
	rd, err := reader.New(reader.Config{
		Store: w, Objects: w.Objects, Nodes: w,
		Logger:      slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug})),
		NodeTimeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	return rd
}

func read(t *testing.T, rd *reader.Reader, w *readertest.World, s db.OutputStream, offset int64, limit int) reader.Result {
	t.Helper()
	res, err := rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, s, offset, limit)
	if err != nil {
		t.Fatalf("Read(%d, %d): %v", offset, limit, err)
	}
	return res
}

// readAll follows Next until Done and returns every kept byte with the
// position it was read at. It fails when a read neither returns data nor
// moves the offset for longer than patience (a concurrent mover may need a
// moment).
func readAll(t *testing.T, rd *reader.Reader, w *readertest.World, s db.OutputStream, limit int, patience time.Duration) (got []byte, size int64) {
	t.Helper()
	var (
		offset int64
		stall  time.Time
	)
	for {
		res := read(t, rd, w, s, offset, limit)
		if res.Offset < offset || res.Size < res.Next() || len(res.Data) > limit {
			t.Fatalf("read at %d limit %d: offset %d size %d len %d", offset, limit, res.Offset, res.Size, len(res.Data))
		}
		if res.Offset > offset {
			t.Fatalf("read at %d skipped to %d without a gap in the test", offset, res.Offset)
		}
		got = append(got, res.Data...)
		if res.Done {
			if res.Size != res.Next() {
				t.Fatalf("done at %d but size %d", res.Next(), res.Size)
			}
			return got, res.Size
		}
		if res.Next() == offset {
			if stall.IsZero() {
				stall = time.Now()
			}
			if time.Since(stall) > patience {
				t.Fatalf("stuck at offset %d, not done (size %d)", offset, res.Size)
			}
			runtime.Gosched()
			continue
		}
		stall = time.Time{}
		offset = res.Next()
	}
}

func sum(b []byte) [32]byte { return sha256.Sum256(b) }

// pieces cuts b into parts of at most n bytes.
func pieces(b []byte, n int) [][]byte {
	var out [][]byte
	for len(b) > 0 {
		k := min(n, len(b))
		out = append(out, b[:k])
		b = b[k:]
	}
	return out
}

// TestHistoryPagesHash reads a binary output in pages of 1, 4095 and 1 MiB
// bytes and compares its SHA-256 with the source, for output that is only in
// the node's journal, only in the index (inline and object segments), half and
// half, and while a goroutine moves journal bytes into the index (the node
// then answers NOT_FOUND for what it released).
func TestHistoryPagesHash(t *testing.T) {
	for _, tc := range []struct {
		page, size int
	}{{1, 3000}, {4095, 5 << 20}, {1 << 20, 5 << 20}} {
		size := tc.size
		if testing.Short() && size > 1<<20 {
			size = 1 << 20
		}
		src, srcErr := body(size, 7), body(size/8, 11)
		seg := 256 << 10
		if size < 1<<20 {
			seg = 700
		}
		for _, scenario := range []string{"journal", "segments", "half", "moving"} {
			t.Run(scenario+"/page"+itoa(tc.page), func(t *testing.T) {
				w := readertest.NewWorld(t)
				var mover func()
				switch scenario {
				case "journal":
					w.JournalData(out, src)
					w.JournalData(er, srcErr)
					w.End()
				case "segments":
					for _, p := range pieces(src[:size/16], 700) { // small: inline
						w.IndexData(out, p)
					}
					for _, p := range pieces(src[size/16:], seg) { // large: objects
						w.IndexData(out, p)
					}
					for _, p := range pieces(srcErr, 700) {
						w.IndexData(er, p)
					}
					w.End()
					if err := w.Complete(); err != nil {
						t.Fatal(err)
					}
				case "half":
					for _, p := range pieces(src[:size/2], seg) {
						w.IndexData(out, p)
					}
					w.JournalData(out, src[size/2:])
					for _, p := range pieces(srcErr[:len(srcErr)/2], 700) {
						w.IndexData(er, p)
					}
					w.JournalData(er, srcErr[len(srcErr)/2:])
					w.End()
				case "moving":
					w.JournalData(out, src)
					w.JournalData(er, srcErr)
					w.End()
					mover = func() {
						for {
							a, b := w.Move(out, seg), w.Move(er, 700)
							if !a && !b {
								break
							}
							runtime.Gosched()
						}
						if err := w.Complete(); err != nil {
							t.Error(err)
						}
					}
				}
				rd := newReader(t, w, nil)
				var wg sync.WaitGroup
				if mover != nil {
					wg.Go(mover)
				}
				gotOut, sizeOut := readAll(t, rd, w, out, tc.page, 30*time.Second)
				gotErr, sizeErr := readAll(t, rd, w, er, tc.page, 30*time.Second)
				wg.Wait()
				if sum(gotOut) != sum(src) || sizeOut != int64(len(src)) {
					t.Errorf("stdout: %d bytes, size %d; hash differs from the source's %d bytes", len(gotOut), sizeOut, len(src))
				}
				if sum(gotErr) != sum(srcErr) || sizeErr != int64(len(srcErr)) {
					t.Errorf("stderr: %d bytes, size %d; hash differs from the source's %d bytes", len(gotErr), sizeErr, len(srcErr))
				}
			})
		}
	}
}

func itoa(n int) string {
	if n >= 1<<20 {
		return "1MiB"
	}
	return strconv.Itoa(n)
}

// TestReadEmptyOutput: a command that wrote nothing.
func TestReadEmptyOutput(t *testing.T) {
	t.Run("running", func(t *testing.T) {
		w := readertest.NewWorld(t)
		res := read(t, newReader(t, w, nil), w, out, 0, 100)
		if len(res.Data) != 0 || res.Offset != 0 || res.Size != 0 || res.Done {
			t.Fatalf("running, no output: %+v", res)
		}
	})
	t.Run("ended, in the journal", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.End()
		res := read(t, newReader(t, w, nil), w, out, 0, 100)
		if len(res.Data) != 0 || res.Offset != 0 || res.Size != 0 || !res.Done {
			t.Fatalf("ended, no output: %+v", res)
		}
	})
	t.Run("complete", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.End()
		if err := w.Complete(); err != nil {
			t.Fatal(err)
		}
		w.SetNode(readertest.NodeDown)
		for _, s := range []db.OutputStream{out, er} {
			res := read(t, newReader(t, w, nil), w, s, 0, 1)
			if len(res.Data) != 0 || res.Offset != 0 || res.Size != 0 || !res.Done {
				t.Fatalf("complete, no output: %+v", res)
			}
		}
		if _, _, nodeReads := w.Stats(); nodeReads != 0 {
			t.Fatalf("a complete index asked the node %d times", nodeReads)
		}
	})
}

// TestReadGaps: gaps at the start, in the middle and at the end, in the index
// and in the journal. A read never spans a gap, a read inside one continues at
// its end and never goes backwards.
func TestReadGaps(t *testing.T) {
	a, b, c := body(300, 1), body(500, 2), body(200, 3)
	type layout struct {
		name string
		// build adds the output; kept lists what a reader must see, in order,
		// as (offset, bytes).
		build func(w *readertest.World)
		kept  []struct {
			at int64
			b  []byte
		}
		size int64
	}
	cases := []layout{
		{"start in index", func(w *readertest.World) {
			w.IndexGap(out, 100)
			w.IndexData(out, a)
		}, []struct {
			at int64
			b  []byte
		}{{100, a}}, 400},
		{"middle in index", func(w *readertest.World) {
			w.IndexData(out, a)
			w.IndexGap(out, 50)
			w.IndexData(out, b)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}, {350, b}}, 850},
		{"end in index", func(w *readertest.World) {
			w.IndexData(out, a)
			w.IndexGap(out, 64)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}}, 364},
		{"start in journal", func(w *readertest.World) {
			w.JournalGap(out, 100)
			w.JournalData(out, a)
		}, []struct {
			at int64
			b  []byte
		}{{100, a}}, 400},
		{"middle in journal", func(w *readertest.World) {
			w.JournalData(out, a)
			w.JournalGap(out, 50)
			w.JournalData(out, b)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}, {350, b}}, 850},
		{"end in journal", func(w *readertest.World) {
			w.JournalData(out, a)
			w.JournalGap(out, 64)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}}, 364},
		{"index then journal gap then data", func(w *readertest.World) {
			w.IndexData(out, a)
			w.JournalGap(out, 10)
			w.JournalData(out, b)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}, {310, b}}, 810},
		{"index gap at the seam, journal data", func(w *readertest.World) {
			w.IndexData(out, a)
			w.IndexGap(out, 10)
			w.JournalData(out, c)
		}, []struct {
			at int64
			b  []byte
		}{{0, a}, {310, c}}, 510},
	}
	for _, tc := range cases {
		for _, limit := range []int{1, 7, 100, 1 << 20} {
			t.Run(tc.name+"/limit"+itoa(limit), func(t *testing.T) {
				w := readertest.NewWorld(t)
				tc.build(w)
				w.End()
				rd := newReader(t, w, nil)
				var offset int64
				var got [][2]any
				var all []byte
				var firstAt int64 = -1
				for steps := 0; ; steps++ {
					if steps > 5000 {
						t.Fatal("no end")
					}
					res := read(t, rd, w, out, offset, limit)
					if res.Offset < offset {
						t.Fatalf("offset went back: %d after asking %d", res.Offset, offset)
					}
					if len(res.Data) > 0 {
						if len(all) > 0 && res.Offset != offset {
							// a new run after a gap
							got = append(got, [2]any{firstAt, all})
							all, firstAt = nil, -1
						}
						if firstAt < 0 {
							firstAt = res.Offset
						}
						all = append(all, res.Data...)
					}
					if res.Size < res.Next() {
						t.Fatalf("size %d below the end of the data %d", res.Size, res.Next())
					}
					if res.Done {
						if res.Next() != tc.size || res.Size != tc.size {
							t.Fatalf("done at %d, size %d; want %d", res.Next(), res.Size, tc.size)
						}
						break
					}
					if res.Next() == offset {
						t.Fatalf("stuck at %d", offset)
					}
					offset = res.Next()
				}
				if len(all) > 0 {
					got = append(got, [2]any{firstAt, all})
				}
				if len(got) != len(tc.kept) {
					t.Fatalf("%d runs, want %d: %v", len(got), len(tc.kept), got)
				}
				for i, k := range tc.kept {
					if got[i][0].(int64) != k.at || !bytes.Equal(got[i][1].([]byte), k.b) {
						t.Fatalf("run %d at %v (%d bytes), want at %d (%d bytes)", i, got[i][0], len(got[i][1].([]byte)), k.at, len(k.b))
					}
				}
			})
		}
	}
}

// TestReadOffsetPastEnd: an offset past the end returns no data at the end,
// from the index, from the journal, and while the output grows.
func TestReadOffsetPastEnd(t *testing.T) {
	data := body(100, 4)
	t.Run("complete index", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.IndexData(out, data)
		w.End()
		if err := w.Complete(); err != nil {
			t.Fatal(err)
		}
		res := read(t, newReader(t, w, nil), w, out, 1<<40, 10)
		if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || !res.Done {
			t.Fatalf("%+v", res)
		}
	})
	t.Run("journal of an ended command", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.JournalData(out, data)
		w.End()
		res := read(t, newReader(t, w, nil), w, out, 5000, 10)
		if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || !res.Done {
			t.Fatalf("%+v", res)
		}
	})
	t.Run("journal of a running command", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.JournalData(out, data)
		res := read(t, newReader(t, w, nil), w, out, 5000, 10)
		if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || res.Done {
			t.Fatalf("%+v", res)
		}
	})
	t.Run("index holds more than the node", func(t *testing.T) {
		// The offset is past the node's end but below what the index holds
		// (the node released it): never answer below the index.
		w := readertest.NewWorld(t)
		w.IndexData(out, data)
		w.End()
		res := read(t, newReader(t, w, nil), w, out, 5000, 10)
		if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || !res.Done {
			t.Fatalf("%+v", res)
		}
	})
}

// TestReadNodeUnavailable: a node that is gone, old or absent means "nothing
// newer than the index": what is stored, not done.
func TestReadNodeUnavailable(t *testing.T) {
	stored := body(50, 5)
	for _, node := range []struct {
		name string
		n    readertest.Node
	}{{"down", readertest.NodeDown}, {"old", readertest.NodeOld}, {"none", readertest.NodeNone}} {
		t.Run(node.name, func(t *testing.T) {
			w := readertest.NewWorld(t)
			w.IndexData(out, stored)
			w.JournalData(out, body(30, 6)) // not collected yet
			w.End()
			w.SetNode(node.n)
			rd := newReader(t, w, nil)
			res := read(t, rd, w, out, 0, 1000)
			if !bytes.Equal(res.Data, stored) || res.Done || res.Offset != 0 {
				t.Fatalf("stored part: %+v", res)
			}
			res = read(t, rd, w, out, 50, 1000)
			if len(res.Data) != 0 || res.Done || res.Offset != 50 || res.Size < 50 {
				t.Fatalf("beyond the index: %+v", res)
			}
			// An offset the client already passed is not moved backwards.
			res = read(t, rd, w, out, 70, 1000)
			if len(res.Data) != 0 || res.Done || res.Offset != 70 || res.Size < 70 {
				t.Fatalf("past the index: %+v", res)
			}
		})
	}
	t.Run("a complete index needs no node", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.IndexData(out, stored)
		w.End()
		if err := w.Complete(); err != nil {
			t.Fatal(err)
		}
		w.SetNode(readertest.NodeDown)
		res := read(t, newReader(t, w, nil), w, out, 0, 1000)
		if !bytes.Equal(res.Data, stored) || !res.Done {
			t.Fatalf("%+v", res)
		}
	})
}

// TestReadNotFoundReadsIndexAgain: the node says NOT_FOUND because the bytes
// were stored in between; the reader looks at the index again, at most 3
// rounds, and never turns a persistent NOT_FOUND into an error.
func TestReadNotFoundReadsIndexAgain(t *testing.T) {
	src := body(200, 8)
	t.Run("the index has it the second time", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.JournalData(out, src)
		w.End()
		w.NodeNotFound(1)
		w.OnNodeNotFound(func() { w.MoveAll(1 << 20) })
		res := read(t, newReader(t, w, nil), w, out, 0, 1000)
		if !bytes.Equal(res.Data, src) {
			t.Fatalf("%d bytes, want %d", len(res.Data), len(src))
		}
		if _, _, nodeReads := w.Stats(); nodeReads != 1 {
			t.Fatalf("node reads = %d, want 1", nodeReads)
		}
	})
	t.Run("complete the second time", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.End()
		w.NodeNotFound(1)
		w.OnNodeNotFound(func() {
			if err := w.Complete(); err != nil {
				t.Error(err)
			}
		})
		res := read(t, newReader(t, w, nil), w, out, 0, 10)
		if !res.Done || len(res.Data) != 0 {
			t.Fatalf("%+v", res)
		}
	})
	t.Run("three rounds at most", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.JournalData(out, src)
		w.NodeNotFound(100)
		var logs bytes.Buffer
		res := read(t, newReader(t, w, &logs), w, out, 0, 10)
		if len(res.Data) != 0 || res.Done {
			t.Fatalf("%+v", res)
		}
		if _, _, nodeReads := w.Stats(); nodeReads != 3 {
			t.Fatalf("node reads = %d, want 3", nodeReads)
		}
		if !strings.Contains(logs.String(), "disagree") {
			t.Fatalf("no warning logged:\n%s", logs.String())
		}
	})
}

// TestReadStoredOutputIsNeverEmptyOnError: a missing object, an object that
// does not decode, one of the wrong size and an index that does not fit are
// errors, never empty data.
func TestReadStoredOutputIsNeverEmptyOnError(t *testing.T) {
	big := body(40<<10, 9) // encodes above the inline limit: an object
	put := func(w *readertest.World, key string, b []byte) {
		t.Helper()
		_ = w.Objects.Delete(t.Context(), key)
		if err := w.Objects.PutIfAbsent(t.Context(), key, bytes.NewReader(b), int64(len(b))); err != nil {
			t.Fatal(err)
		}
	}
	objectOf := func(w *readertest.World) (db.OutputSegment, []byte) {
		seg := w.IndexData(out, big)
		if seg.ObjectKey == "" {
			t.Fatal("expected an object segment")
		}
		rc, err := w.Objects.Get(t.Context(), seg.ObjectKey, 0, -1)
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close()
		raw, _ := io.ReadAll(rc)
		return seg, raw
	}
	cases := map[string]func(w *readertest.World){
		"missing object": func(w *readertest.World) {
			seg, _ := objectOf(w)
			_ = w.Objects.Delete(t.Context(), seg.ObjectKey)
		},
		"flipped byte": func(w *readertest.World) {
			seg, enc := objectOf(w)
			enc[len(enc)/2] ^= 0xff
			put(w, seg.ObjectKey, enc)
		},
		"truncated": func(w *readertest.World) {
			seg, enc := objectOf(w)
			put(w, seg.ObjectKey, enc[:len(enc)/2])
		},
		"empty object": func(w *readertest.World) {
			seg, _ := objectOf(w)
			put(w, seg.ObjectKey, []byte{})
		},
		"not a segment": func(w *readertest.World) {
			seg, _ := objectOf(w)
			put(w, seg.ObjectKey, bytes.Repeat([]byte("x"), 100))
		},
		"larger than any segment": func(w *readertest.World) {
			seg, _ := objectOf(w)
			put(w, seg.ObjectKey, make([]byte, 5<<20))
		},
		"another segment's bytes": func(w *readertest.World) {
			// A valid segment, but not the size the index says.
			seg, _ := objectOf(w)
			other := readertest.NewWorld(t)
			s2 := other.IndexData(out, body(50<<10, 10))
			rc, _ := other.Objects.Get(t.Context(), s2.ObjectKey, 0, -1)
			enc, _ := io.ReadAll(rc)
			rc.Close()
			put(w, seg.ObjectKey, enc)
		},
		"inline garbage": func(w *readertest.World) {
			seg := w.IndexData(out, body(100, 12))
			if seg.Inline == nil {
				t.Fatal("expected inline")
			}
			seg.Inline[0] ^= 0xff // the world's copy is the one the store serves
		},
	}
	for name, corrupt := range cases {
		t.Run(name, func(t *testing.T) {
			w := readertest.NewWorld(t)
			corrupt(w)
			w.End()
			var logs bytes.Buffer
			res, err := newReader(t, w, &logs).Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, 0, 100)
			if !errors.Is(err, reader.ErrUnreadable) || len(res.Data) != 0 {
				t.Fatalf("got %+v, %v; want ErrUnreadable", res, err)
			}
		})
	}
	t.Run("no object store", func(t *testing.T) {
		w := readertest.NewWorld(t)
		w.IndexData(out, big)
		rd, err := reader.New(reader.Config{Store: w})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, 0, 10); !errors.Is(err, reader.ErrUnreadable) {
			t.Fatalf("err = %v", err)
		}
	})
	t.Run("a hole in the index", func(t *testing.T) {
		rd, err := reader.New(reader.Config{Store: holeStore{}})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := rd.Read(t.Context(), uuid.New(), "bx_x", "cmd_x", out, 0, 10); !errors.Is(err, reader.ErrUnreadable) {
			t.Fatalf("err = %v", err)
		}
	})
}

// holeStore serves an index that starts at 10 although the read starts at 0.
type holeStore struct{}

func (holeStore) CommandByID(_ context.Context, owner uuid.UUID, sandbox, command string) (db.CommandRecord, error) {
	return db.CommandRecord{CommandID: command, SandboxID: sandbox, OwnerID: owner, Captured: true, Status: db.CommandRunning, StoredStdout: 20}, nil
}

func (holeStore) SegmentsFrom(context.Context, uuid.UUID, string, string, db.OutputStream, int64, int64, int) ([]db.OutputSegment, error) {
	return []db.OutputSegment{{Start: 10, End: 20, Kind: db.SegmentData, Inline: []byte("x")}}, nil
}

// TestReadUncaptured: a command whose output was never kept is one gap up to
// the bytes it is known to have written.
func TestReadUncaptured(t *testing.T) {
	w := readertest.NewWorld(t)
	w.Uncaptured(100, 0)
	rd := newReader(t, w, nil)
	res := read(t, rd, w, out, 0, 10)
	if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || res.Done {
		t.Fatalf("running: %+v", res)
	}
	// An offset past the end is answered at the known total, never at the
	// offset asked: the size is not invented.
	res = read(t, rd, w, out, 5000, 10)
	if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || res.Done {
		t.Fatalf("running, offset above the total: %+v", res)
	}
	w.End()
	res = read(t, rd, w, out, 5000, 10)
	if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || !res.Done {
		t.Fatalf("ended, offset above the total: %+v", res)
	}
	res = read(t, rd, w, out, 0, 10)
	if len(res.Data) != 0 || res.Offset != 100 || res.Size != 100 || !res.Done {
		t.Fatalf("ended: %+v", res)
	}
	res = read(t, rd, w, er, 0, 10)
	if len(res.Data) != 0 || res.Offset != 0 || res.Size != 0 || !res.Done {
		t.Fatalf("ended, no stderr: %+v", res)
	}
	if _, _, nodeReads := w.Stats(); nodeReads != 0 {
		t.Fatalf("an uncaptured command asked the node %d times", nodeReads)
	}
}

// TestReadFallbackSizeCoversOffset: when the node cannot be asked or does not
// answer, the result's size is never below its offset, so the API gives the
// same size for both encodings. The index ends below the asked offset and
// nothing else is known beyond it.
func TestReadFallbackSizeCoversOffset(t *testing.T) {
	for _, node := range []struct {
		name string
		n    readertest.Node
	}{{"down", readertest.NodeDown}, {"old", readertest.NodeOld}, {"none", readertest.NodeNone}} {
		t.Run(node.name, func(t *testing.T) {
			w := readertest.NewWorld(t)
			w.IndexData(out, body(10, 1))
			w.SetNode(node.n)
			res := read(t, newReader(t, w, nil), w, out, 50, 10)
			if len(res.Data) != 0 || res.Done || res.Offset != 50 || res.Size != 50 {
				t.Fatalf("%+v, want no data, offset 50, size 50", res)
			}
		})
	}
}

// TestReadInvalidAndForeign: arguments out of range are ErrInvalid, and an
// owner, sandbox or command that does not match is ErrNotFound.
func TestReadInvalidAndForeign(t *testing.T) {
	w := readertest.NewWorld(t)
	w.IndexData(out, []byte("x"))
	rd := newReader(t, w, nil)
	for name, args := range map[string]struct {
		owner        uuid.UUID
		sandbox, cmd string
		stream       db.OutputStream
		offset       int64
		limit        int
		wantInvalid  bool
		wantNotFound bool
	}{
		"negative offset": {w.Owner, w.Sandbox, w.Command, out, -1, 1, true, false},
		"zero limit":      {w.Owner, w.Sandbox, w.Command, out, 0, 0, true, false},
		"limit too large": {w.Owner, w.Sandbox, w.Command, out, 0, reader.MaxRead + 1, true, false},
		"bad stream":      {w.Owner, w.Sandbox, w.Command, 3, 0, 1, true, false},
		"no owner":        {uuid.UUID{}, w.Sandbox, w.Command, out, 0, 1, true, false},
		"foreign owner":   {uuid.New(), w.Sandbox, w.Command, out, 0, 1, false, true},
		"other sandbox":   {w.Owner, "bx_other", w.Command, out, 0, 1, false, true},
		"other command":   {w.Owner, w.Sandbox, "cmd_other", out, 0, 1, false, true},
	} {
		_, err := rd.Read(t.Context(), args.owner, args.sandbox, args.cmd, args.stream, args.offset, args.limit)
		switch {
		case args.wantInvalid && !errors.Is(err, reader.ErrInvalid), args.wantNotFound && !errors.Is(err, reader.ErrNotFound):
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

// stubNodes serves a canned node answer.
type stubNodes struct {
	resp *nodev1.ReadCommandOutputResponse
	err  error
}

func (s stubNodes) Client(context.Context, string) (nodev1.NodeClient, func(), error) {
	return stubClient{s: s}, nil, nil
}

type stubClient struct {
	nodev1.NodeClient
	s stubNodes
}

func (c stubClient) ReadCommandOutput(context.Context, *nodev1.ReadCommandOutputRequest, ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error) {
	return c.s.resp, c.s.err
}

// TestReadNodeAnswers: what the reader makes of node answers, including the
// ones that break the contract (logged, never "done").
func TestReadNodeAnswers(t *testing.T) {
	data := []byte("0123456789")
	for _, tc := range []struct {
		name     string
		resp     *nodev1.ReadCommandOutputResponse
		err      error
		stored   int64 // what the index holds
		offset   int64
		limit    int
		want     reader.Result
		wantWarn bool
	}{
		{"data", &nodev1.ReadCommandOutputResponse{Data: data, Offset: 20, Size: 30, Done: true}, nil, 20, 20, 100,
			reader.Result{Data: data, Offset: 20, Size: 30, Done: true}, false},
		{"past the end, running", &nodev1.ReadCommandOutputResponse{Offset: 30, Size: 30}, nil, 20, 99, 100,
			reader.Result{Offset: 30, Size: 30}, false},
		{"past the end, done", &nodev1.ReadCommandOutputResponse{Offset: 30, Size: 30, Done: true}, nil, 20, 99, 100,
			reader.Result{Offset: 30, Size: 30, Done: true}, false},
		{"the index holds more than the node", &nodev1.ReadCommandOutputResponse{Offset: 10, Size: 10, Done: true}, nil, 50, 99, 100,
			reader.Result{Offset: 50, Size: 50, Done: true}, false},
		{"a gap to the end", &nodev1.ReadCommandOutputResponse{Offset: 40, Size: 40, Done: true}, nil, 20, 20, 100,
			reader.Result{Offset: 40, Size: 40, Done: true}, false},
		{"data below the offset", &nodev1.ReadCommandOutputResponse{Data: data, Offset: 5, Size: 30}, nil, 20, 20, 100,
			reader.Result{Offset: 20, Size: 20}, true},
		{"empty below the offset, not at the end", &nodev1.ReadCommandOutputResponse{Offset: 5, Size: 30}, nil, 20, 20, 100,
			reader.Result{Offset: 20, Size: 20}, true},
		{"size below the data", &nodev1.ReadCommandOutputResponse{Data: data, Offset: 20, Size: 25}, nil, 20, 20, 100,
			reader.Result{Offset: 20, Size: 20}, true},
		{"done short of the size", &nodev1.ReadCommandOutputResponse{Data: data, Offset: 20, Size: 40, Done: true}, nil, 20, 20, 100,
			reader.Result{Offset: 20, Size: 20}, true},
		{"more than asked", &nodev1.ReadCommandOutputResponse{Data: data, Offset: 20, Size: 30}, nil, 20, 20, 5,
			reader.Result{Offset: 20, Size: 20}, true},
		{"unavailable", nil, status.Error(codes.Unavailable, "x"), 20, 20, 100,
			reader.Result{Offset: 20, Size: 20}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			rd, err := reader.New(reader.Config{
				Store:  fixedStore{stored: tc.stored},
				Nodes:  stubNodes{tc.resp, tc.err},
				Logger: slog.New(slog.NewTextHandler(&logs, nil)),
			})
			if err != nil {
				t.Fatal(err)
			}
			got, err := rd.Read(t.Context(), uuid.New(), "bx_x", "cmd_x", out, tc.offset, tc.limit)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Data, tc.want.Data) || got.Offset != tc.want.Offset || got.Size != tc.want.Size || got.Done != tc.want.Done {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
			if got.Done && got.Offset+int64(len(got.Data)) != got.Size {
				t.Fatalf("done, but %d+%d != size %d", got.Offset, len(got.Data), got.Size)
			}
			if warned := strings.Contains(logs.String(), "level=WARN"); warned != tc.wantWarn {
				t.Fatalf("warning logged = %v, want %v:\n%s", warned, tc.wantWarn, logs.String())
			}
		})
	}
}

// fixedStore is a running command whose index holds stored bytes of stdout and
// has no segments to list (the bytes under test come from the node).
type fixedStore struct{ stored int64 }

func (s fixedStore) CommandByID(_ context.Context, owner uuid.UUID, sandbox, command string) (db.CommandRecord, error) {
	return db.CommandRecord{
		CommandID: command, SandboxID: sandbox, OwnerID: owner, Captured: true, NodeID: "node-x",
		Status: db.CommandRunning, StoredStdout: s.stored, StdoutBytes: s.stored,
	}, nil
}

func (fixedStore) SegmentsFrom(context.Context, uuid.UUID, string, string, db.OutputStream, int64, int64, int) ([]db.OutputSegment, error) {
	return nil, nil
}

// staleStore serves a command record read before the segments: the record is a
// snapshot from before the collector added output.
type staleStore struct {
	*readertest.World
	rec db.CommandRecord
}

func (s staleStore) CommandByID(context.Context, uuid.UUID, string, string) (db.CommandRecord, error) {
	return s.rec, nil
}

// TestReadSizeNeverBelowTheData: the record is read before the segments, so
// the index can be ahead of it. Size is never below the end of the returned
// data or of a gap the read skipped.
func TestReadSizeNeverBelowTheData(t *testing.T) {
	w := readertest.NewWorld(t)
	w.IndexData(out, body(10, 1))
	stale, err := w.CommandByID(t.Context(), w.Owner, w.Sandbox, w.Command) // stored = 10
	if err != nil {
		t.Fatal(err)
	}
	w.IndexData(out, body(90, 2)) // the collector adds, after the record was read
	w.IndexGap(out, 50)
	w.IndexData(out, body(5, 3))
	rd, err := reader.New(reader.Config{Store: staleStore{w, stale}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, 0, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Data) != 100 || res.Size < res.Next() || res.Done {
		t.Fatalf("data: %d bytes, size %d, done %v", len(res.Data), res.Size, res.Done)
	}
	// A read that starts in the gap skips it: the size covers the data after it.
	res, err = rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, 120, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if res.Offset != 150 || len(res.Data) != 5 || res.Size < 155 {
		t.Fatalf("after the gap: offset %d, %d bytes, size %d", res.Offset, len(res.Data), res.Size)
	}
	// A gap at the very end, with the stale record: the size covers it.
	w2 := readertest.NewWorld(t)
	w2.IndexData(out, body(10, 1))
	stale2, _ := w2.CommandByID(t.Context(), w2.Owner, w2.Sandbox, w2.Command)
	w2.IndexGap(out, 40)
	rd2, _ := reader.New(reader.Config{Store: staleStore{w2, stale2}})
	res, err = rd2.Read(t.Context(), w2.Owner, w2.Sandbox, w2.Command, out, 10, 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Data) != 0 || res.Offset != 50 || res.Size < 50 {
		t.Fatalf("gap at the end: %+v", res)
	}
}

// TestReadAsksTheRecordsNode (condition d): what is not stored yet comes from the
// node in the command's record. A record without one has no journal to read, so no
// node is asked and the read answers with what is stored.
func TestReadAsksTheRecordsNode(t *testing.T) {
	for _, tc := range []struct {
		name, node string
		want       []string
		data       string
	}{
		{"with a node", "node-old", []string{"node-old"}, "journal"},
		{"without one", "", nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := readertest.NewWorld(t)
			w.NodeID = tc.node
			w.IndexData(out, []byte("index"))
			w.JournalData(out, []byte("journal"))
			nodes := &askedNodes{World: w}
			rd, err := reader.New(reader.Config{Store: w, Objects: w.Objects, Nodes: nodes})
			if err != nil {
				t.Fatal(err)
			}
			res := read(t, rd, w, out, 5, 100)
			if string(res.Data) != tc.data || res.Done || !slices.Equal(nodes.asked, tc.want) {
				t.Errorf("data %q done %t, asked %q, want %q from %q", res.Data, res.Done, nodes.asked, tc.data, tc.want)
			}
		})
	}
}

// askedNodes notes which nodes a read asks for.
type askedNodes struct {
	*readertest.World
	asked []string
}

func (n *askedNodes) Client(ctx context.Context, nodeID string) (nodev1.NodeClient, func(), error) {
	n.asked = append(n.asked, nodeID)
	return n.World.Client(ctx, nodeID)
}

// TestReadLoadsFewSegments: a read asks the index only for the segments it
// needs, so a 1-byte read gets one segment and never a batch of large ones.
func TestReadLoadsFewSegments(t *testing.T) {
	w := readertest.NewWorld(t)
	for range 40 {
		w.IndexData(out, body(2000, 5))
	}
	rd := newReader(t, w, nil)
	res := read(t, rd, w, out, 5000, 1)
	if len(res.Data) != 1 {
		t.Fatalf("%d bytes", len(res.Data))
	}
	if queries, rows, _ := w.Stats(); queries != 1 || rows != 1 {
		t.Fatalf("a 1-byte read made %d queries and loaded %d segments, want 1 and 1", queries, rows)
	}
	// A read of 3 segments' worth loads them and no more.
	before, rowsBefore, _ := w.Stats()
	res = read(t, rd, w, out, 1000, 4500)
	queries, rows, _ := w.Stats()
	if len(res.Data) != 4500 || rows-rowsBefore != 3 || queries-before != 1 {
		t.Fatalf("%d bytes from %d segments in %d queries, want 4500 from 3 in 1", len(res.Data), rows-rowsBefore, queries-before)
	}
	// After a gap the reader asks again with the bound moved.
	w2 := readertest.NewWorld(t)
	w2.IndexGap(out, 1000)
	w2.IndexData(out, body(2000, 6))
	w2.IndexData(out, body(2000, 7))
	rd2 := newReader(t, w2, nil)
	res = read(t, rd2, w2, out, 0, 1)
	if len(res.Data) != 1 || res.Offset != 1000 {
		t.Fatalf("%+v", res)
	}
	if queries, rows, _ := w2.Stats(); queries != 2 || rows != 2 {
		t.Fatalf("a read across a gap made %d queries and loaded %d segments, want 2 and 2", queries, rows)
	}
}

// TestReadLogsNoOutput: neither logs nor errors carry output bytes.
func TestReadLogsNoOutput(t *testing.T) {
	marker := "OUTPUT-MARKER-3f9c1e"
	w := readertest.NewWorld(t)
	w.IndexData(out, []byte(marker))
	w.JournalData(out, []byte(marker))
	w.End()
	w.SetNode(readertest.NodeDown)
	var logs bytes.Buffer
	rd := newReader(t, w, &logs)
	for _, off := range []int64{0, int64(len(marker)), 5000} {
		_, _ = rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, off, 100)
	}
	w.SetNode(readertest.NodeUp)
	w.NodeNotFound(10)
	_, _ = rd.Read(t.Context(), w.Owner, w.Sandbox, w.Command, out, int64(len(marker)), 100)
	// A corrupt segment's error.
	w2 := readertest.NewWorld(t)
	seg := w2.IndexData(out, []byte(marker))
	seg.Inline[len(seg.Inline)-1] ^= 1
	_, err := newReader(t, w2, &logs).Read(t.Context(), w2.Owner, w2.Sandbox, w2.Command, out, 0, 100)
	if err == nil || strings.Contains(err.Error(), marker) {
		t.Fatalf("err = %v", err)
	}
	if strings.Contains(logs.String(), marker) {
		t.Fatalf("output bytes in the logs:\n%s", logs.String())
	}
}
