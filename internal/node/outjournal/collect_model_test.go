package outjournal

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// collWrote is what a command wrote, with the bytes the journal could not keep
// marked as gaps.
type collWrote struct {
	data [2][]byte
	kept [2][]bool
}

func (w *collWrote) append(stream Stream, b []byte) {
	w.data[stream] = append(w.data[stream], b...)
	for range b {
		w.kept[stream] = append(w.kept[stream], true)
	}
}

// cut forgets what lies above n: an open gap at the end is not recorded, so a
// restart does not remember it.
func (w *collWrote) cut(t testing.TB, stream Stream, n int64) {
	t.Helper()
	if n > int64(len(w.data[stream])) || slicesAnyKept(w.kept[stream][n:]) {
		t.Fatalf("the journal ends at %d, below kept bytes of %d", n, len(w.data[stream]))
	}
	w.data[stream], w.kept[stream] = w.data[stream][:n], w.kept[stream][:n]
}

func slicesAnyKept(kept []bool) bool {
	for _, k := range kept {
		if k {
			return true
		}
	}
	return false
}

func (w *collWrote) gap(stream Stream, to int64) {
	for int64(len(w.data[stream])) < to {
		w.data[stream] = append(w.data[stream], 0)
		w.kept[stream] = append(w.kept[stream], false)
	}
}

// TestCollectModel: random appends, gaps, ends, acks (mostly late, so the
// window is full most of the time), cut connections and store reopens. A model
// server that stores by offset always ends with the bytes written, and no
// journal is left. Seeds are fixed and printed.
func TestCollectModel(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Logf("seed %d", seed)
			synctest.Test(t, func(t *testing.T) { collModelRun(t, seed) })
		})
	}
}

func collModelRun(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 99))
	opts := testOptions(t.TempDir())
	opts.MaxBytes = 1 << 30
	s := mustOpen(t, opts)
	env := newCollEnv(t, s)
	client := env.open(true)
	m := newCollModel(t)
	m.newStream()
	t.Cleanup(func() {
		mustClose(t, s)
	})
	const ncmd = 6
	wrote := map[string]*collWrote{}
	ended := map[string]bool{}
	names := make([]string, ncmd)
	for i := range names {
		names[i] = fmt.Sprintf("m%d", i)
		wrote[names[i]] = &collWrote{}
		j := mustCreate(t, s, Spec{Command: names[i]})
		j.Start(time.Now())
	}

	// pump takes the events, checks them, and acknowledges as much as the
	// model chooses to: frac of what it holds, in percent.
	pump := func(frac int) {
		for _, ev := range client.take() {
			m.apply(ev)
		}
		for _, name := range names {
			h1, h2 := m.held[key(name, 1)], m.held[key(name, 2)]
			a1, a2 := h1*int64(frac)/100, h2*int64(frac)/100
			fin := frac == 100 && m.finished[name] != nil
			if frac == 100 || a1 > 0 || a2 > 0 {
				m.acked(name, a1, a2)
				_ = client.st.Send(&nodev1.OutputAck{SandboxId: sbA, CommandId: name, StdoutOffset: a1, StderrOffset: a2, Finished: fin})
			}
		}
	}
	// pumpEach acknowledges chunk by chunk, as a server that stores each
	// event as it comes does.
	pumpEach := func() {
		for _, ev := range client.take() {
			m.apply(ev)
			name := ev.GetCommandId()
			h1, h2 := m.held[key(name, 1)], m.held[key(name, 2)]
			m.acked(name, h1, h2)
			fin := m.finished[name] != nil
			_ = client.st.Send(&nodev1.OutputAck{SandboxId: sbA, CommandId: name, StdoutOffset: h1, StderrOffset: h2, Finished: fin})
		}
	}
	reconnect := func() {
		client.cancel()
		synctest.Wait()
		client = env.open(true)
		m.newStream()
	}
	for step := range 250 {
		name := names[rng.IntN(ncmd)]
		j, ok := s.Get(sbA, name)
		if !ok {
			continue
		}
		w := wrote[name]
		switch op := rng.IntN(20); {
		case op < 9 && !ended[name]:
			st := Stream(rng.IntN(2))
			b := pattern(rng.Uint64(), 1+rng.IntN(600<<10))
			j.Append(st, b)
			w.append(st, b)
		case op < 11 && !ended[name]:
			st := Stream(rng.IntN(2))
			to := j.End(st) + 1 + rng.Int64N(5000)
			j.Gap(st, to)
			w.gap(st, to)
		case op == 11 && !ended[name] && rng.IntN(2) == 0:
			j.Finish(exited)
			ended[name] = true
		case op < 15:
			collWait(t, time.Duration(rng.IntN(40))*time.Second)
		case op < 16:
			pump(rng.IntN(30)) // mostly late and small: the window stays full
		case op == 16 && rng.IntN(2) == 0:
			pumpEach()
		case op == 16:
			pump(100)
		case op == 17:
			reconnect()
		case op == 18 && rng.IntN(3) == 0:
			client.cancel()
			synctest.Wait()
			if err := s.Close(); err != nil {
				t.Fatalf("step %d: Close: %v", step, err)
			}
			s = mustOpen(t, opts)
			env = newCollEnv(t, s)
			client = env.open(true)
			m.newStream()
			for _, name := range names {
				if j, ok := s.Get(sbA, name); ok {
					wrote[name].cut(t, Stdout, j.End(Stdout))
					wrote[name].cut(t, Stderr, j.End(Stderr))
				}
			}
		}
		settle()
	}
	for _, name := range names {
		if j, ok := s.Get(sbA, name); ok {
			for i := range 2 {
				if got, want := j.End(Stream(i)), int64(len(wrote[name].data[i])); got != want {
					t.Errorf("seed %d: journal %s/%d ends at %d, the test wrote %d", seed, name, i, got, want)
				}
			}
		}
		if j, ok := s.Get(sbA, name); ok && !ended[name] {
			j.Finish(exited)
			ended[name] = true
		}
	}
	// Everything is acknowledged in the end; nothing may be left.
	for round := 0; round < 400; round++ {
		settle()
		collWait(t, 31*time.Second)
		pump(100)
		if len(s.all("")) == 0 {
			break
		}
	}
	settle()
	if left := s.all(""); len(left) != 0 {
		t.Fatalf("seed %d: %d journals left", seed, len(left))
	}
	if n := s.Bytes(); n != 0 {
		t.Fatalf("seed %d: %d bytes left", seed, n)
	}
	for _, e := range m.errs {
		t.Errorf("seed %d: %s", seed, e)
	}
	for _, name := range names {
		w := wrote[name]
		for i := range 2 {
			k := key(name, nodev1.OutputStream(i+1))
			if got, want := m.held[k], int64(len(w.data[i])); got != want {
				t.Fatalf("seed %d: %s ends at %d, wrote %d", seed, k, got, want)
			}
			for off, kept := range w.kept[i] {
				if m.kept[k][off] != kept || kept && m.data[k][off] != w.data[i][off] {
					t.Fatalf("seed %d: %s differs at %d", seed, k, off)
				}
			}
		}
	}
	_ = bytes.Equal
}

// TestCollectFairness checks a property of the turns: from the start until
// a command's next chunk, every other command sends at most two chunks, with
// backlogs on one and on both streams, odd sizes, and acks per chunk or in
// bulk. The data is all there and ended before the stream opens, so every
// command wants to send all the time until its last chunk.
func TestCollectFairness(t *testing.T) {
	for seed := uint64(1); seed <= 6; seed++ {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			t.Logf("seed %d", seed)
			synctest.Test(t, func(t *testing.T) { collFairnessRun(t, seed) })
		})
	}
}

func collFairnessRun(t *testing.T, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 5))
	opts := testOptions(t.TempDir())
	opts.MaxBytes = 1 << 30
	s := mustOpen(t, opts)
	t.Cleanup(func() { mustClose(t, s) })
	env := newCollEnv(t, s)
	n := 3 + rng.IntN(4)
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("f%d", i)
		j := mustCreate(t, s, Spec{Command: names[i]})
		j.Start(time.Now())
		sizes := [2]int{}
		switch rng.IntN(4) {
		case 0: // short
			sizes = [2]int{1 + rng.IntN(3000), 0}
		case 1: // backlog on one stream
			sizes[rng.IntN(2)] = 2<<20 + rng.IntN(3<<20)
		case 2: // backlog on both
			sizes = [2]int{1<<20 + rng.IntN(3<<20), 1<<20 + rng.IntN(3<<20)}
		default:
			sizes = [2]int{rng.IntN(700 << 10), rng.IntN(700 << 10)}
		}
		for st, size := range sizes {
			if size > 0 {
				j.Append(Stream(st), pattern(rng.Uint64(), size))
			}
		}
		j.Finish(exited)
	}
	settle()
	c := env.open(true)
	type chunk struct {
		cmd    string
		stream nodev1.OutputStream
		end    int64
	}
	var seq []string // commands of the chunks, in order
	var unacked []chunk
	finished := map[string]bool{}
	take := func() {
		for _, ev := range c.take() {
			if ch := ev.GetChunk(); ch != nil {
				seq = append(seq, ev.GetCommandId())
				unacked = append(unacked, chunk{ev.GetCommandId(), ch.GetStream(), ch.GetOffset() + int64(len(ch.GetData()))})
			}
			if ev.GetFinished() != nil {
				finished[ev.GetCommandId()] = true
			}
		}
	}
	take()
	var acked = map[string][2]int64{}
	for round := 0; len(finished) < n && round < 20000; round++ {
		k := 1 // per chunk
		if rng.IntN(3) == 0 {
			k = 1 + rng.IntN(len(unacked)+1) // larger acks
		}
		k = min(k, len(unacked))
		for _, u := range unacked[:k] {
			a := acked[u.cmd]
			a[u.stream-1] = max(a[u.stream-1], u.end)
			acked[u.cmd] = a
			if k == 1 {
				c.ack(sbA, u.cmd, a[0], a[1])
			}
		}
		if k > 1 {
			sent := map[string]bool{}
			for _, u := range unacked[:k] {
				if !sent[u.cmd] {
					sent[u.cmd] = true
					a := acked[u.cmd]
					c.send(&nodev1.OutputAck{SandboxId: sbA, CommandId: u.cmd, StdoutOffset: a[0], StderrOffset: a[1], Finished: true})
				}
			}
		}
		unacked = unacked[k:]
		take()
	}
	if len(finished) != n {
		t.Fatalf("seed %d: %d of %d commands finished", seed, len(finished), n)
	}
	// Between two chunks of one command (or the start and its first), no
	// other command sends more than two. After its last chunk it waits for
	// nothing.
	for _, x := range names {
		last := slices.Index(seq, x)
		for i, who := range seq {
			if who == x {
				last = i
			}
		}
		count := map[string]int{}
		for _, who := range seq[:last+1] {
			if who == x {
				clear(count)
				continue
			}
			if count[who]++; count[who] > 2 {
				t.Fatalf("seed %d: %s sent %d chunks while %s waited for its next", seed, who, count[who], x)
			}
		}
	}
}
