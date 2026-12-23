package cmdlog_test

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/cmdlog"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

var giveUpStart = time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)

// giveUpFake is a store with due rows and the nodes they are on. The rules of
// the real store are tested in internal/db and internal/cmdlog/collector; here
// the rounds are.
type giveUpFake struct {
	nodes   []db.UndeliveredNode
	rows    map[string][]string // node -> due command ids, in order
	pages   []db.UndeliveredParams
	given   []db.GiveUpParams
	nodeErr error
	giveErr map[string]error // by command id
	refuse  bool

	dialed []string
	asked  []string // command ids
	dial   func(node string) error
	answer func(ctx context.Context, command string) error // nil: NOT_FOUND
	open   int
}

func (f *giveUpFake) UndeliveredNodes(context.Context) ([]db.UndeliveredNode, error) {
	var out []db.UndeliveredNode
	for _, n := range f.nodes {
		if len(f.rows[n.NodeID]) > 0 {
			out = append(out, n)
		}
	}
	return out, f.nodeErr
}

func (f *giveUpFake) UndeliveredCommands(_ context.Context, p db.UndeliveredParams) ([]db.UndeliveredCommand, error) {
	f.pages = append(f.pages, p)
	var out []db.UndeliveredCommand
	for _, id := range f.rows[p.NodeID] {
		if id > p.After && len(out) < p.Limit {
			out = append(out, db.UndeliveredCommand{CommandID: id, SandboxID: "bx_" + id, Status: db.CommandExited, StoredStdout: 7})
		}
	}
	return out, nil
}

func (f *giveUpFake) GiveUpOutput(_ context.Context, p db.GiveUpParams) (bool, error) {
	if err := f.giveErr[p.Command.CommandID]; err != nil {
		return false, err
	}
	f.given = append(f.given, p)
	if f.refuse {
		return false, nil
	}
	for node, ids := range f.rows {
		f.rows[node] = slices.DeleteFunc(ids, func(id string) bool { return id == p.Command.CommandID })
	}
	return true, nil
}

// giveUpNode is one connection of the fake.
type giveUpNode struct {
	f    *giveUpFake
	node string
}

func (n giveUpNode) Close() error { n.f.open--; return nil }

func (n giveUpNode) ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest, _ ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error) {
	n.f.asked = append(n.f.asked, req.GetCommandId())
	if req.GetOffset() != 1<<62 || req.GetLimit() != 1 || req.GetSandboxId() != "bx_"+req.GetCommandId() ||
		req.GetStream() != nodev1.OutputStream_OUTPUT_STREAM_STDOUT {
		return nil, fmt.Errorf("question %v", req)
	}
	if n.f.answer == nil {
		return nil, status.Error(codes.NotFound, "no journal")
	}
	if err := n.f.answer(ctx, req.GetCommandId()); err != nil {
		return nil, err
	}
	return &nodev1.ReadCommandOutputResponse{Offset: 9, Size: 9, Done: true}, nil
}

func (f *giveUpFake) sweep(t *testing.T, mod func(*cmdlog.GiveUpOptions)) *cmdlog.GiveUp {
	t.Helper()
	opts := cmdlog.GiveUpOptions{Store: f, FreshWithin: 90 * time.Second, Dial: func(node string) (cmdlog.GiveUpNode, error) {
		f.dialed = append(f.dialed, node)
		if f.dial != nil {
			if err := f.dial(node); err != nil {
				return nil, err
			}
		}
		f.open++
		return giveUpNode{f, node}, nil
	}}
	if mod != nil {
		mod(&opts)
	}
	g, err := cmdlog.NewGiveUp(opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if f.open != 0 {
			t.Errorf("%d connections were not closed", f.open)
		}
	})
	return g
}

// round runs one round at a time after giveUpStart.
func round(t *testing.T, g *cmdlog.GiveUp, at time.Duration) cmdlog.GiveUpResult {
	t.Helper()
	res, err := g.Round(t.Context(), cmdlog.SweepParams{Now: giveUpStart.Add(at), MaxTimeout: time.Hour})
	if err != nil {
		t.Fatalf("round at %s: %v", at, err)
	}
	return res
}

// upNode is a node that is connected at giveUpStart.
func upNode(id string) db.UndeliveredNode {
	return db.UndeliveredNode{NodeID: id, Registered: true, CommandOutput: true, LastSeenAt: giveUpStart, LastDelivery: giveUpStart}
}

// awayNode is a node that is not connected and was last up before giveUpStart.
func awayNode(id string, ago time.Duration) db.UndeliveredNode {
	return db.UndeliveredNode{NodeID: id, Registered: true, CommandOutput: true, LastSeenAt: time.Unix(0, 0), LastDelivery: giveUpStart.Add(-ago)}
}

// TestGiveUpNodeLimits: which nodes are asked, given up after confirmation, or
// left alone, on both sides of every limit.
func TestGiveUpNodeLimits(t *testing.T) {
	const day = 24 * time.Hour
	without := func(n db.UndeliveredNode, until time.Duration) db.UndeliveredNode {
		n.CommandOutput, n.LastDelivery = false, giveUpStart.Add(-until)
		return n
	}
	seen := func(ago time.Duration) db.UndeliveredNode {
		n := upNode("n")
		n.LastSeenAt = giveUpStart.Add(-ago)
		return n
	}
	for _, tc := range []struct {
		name string
		node db.UndeliveredNode
		want db.GiveUpReason // 0: nothing
	}{
		{"connected", upNode("n"), db.GiveUpNoJournal},
		{"seen 90 s ago", seen(90 * time.Second), db.GiveUpNoJournal},
		{"seen a little longer ago", seen(90*time.Second + time.Millisecond), 0},
		{"the disconnect of a moment ago", awayNode("n", 0), 0},
		{"away almost 24 h", awayNode("n", day-cmdlog.DefaultConfirmAway-time.Millisecond), 0},
		{"away 24 h", awayNode("n", day), db.GiveUpNodeAway},
		{"connected, without the feature for a moment", without(upNode("n"), time.Minute), 0},
		{"connected, without the feature for 24 h", without(upNode("n"), day), db.GiveUpNodeAway},
		{"deleted", db.UndeliveredNode{NodeID: "n"}, db.GiveUpNodeGone},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &giveUpFake{nodes: []db.UndeliveredNode{tc.node}, rows: map[string][]string{"n": {"cmd_a"}}}
			g := f.sweep(t, nil)
			round(t, g, 0)
			confirm := tc.want == db.GiveUpNodeAway || tc.want == db.GiveUpNodeGone
			if confirm && len(f.given)+len(f.pages) != 0 {
				t.Errorf("given up in the first round: %+v", f.given)
			}
			if tc.want != db.GiveUpNoJournal {
				round(t, g, cmdlog.DefaultConfirmAway)
			}
			if tc.want == 0 {
				if len(f.given)+len(f.asked)+len(f.pages) != 0 {
					t.Fatalf("given up %+v, asked %v", f.given, f.asked)
				}
				return
			}
			if len(f.given) != 1 || f.given[0].Reason != tc.want {
				t.Fatalf("given up: %+v, want reason %d", f.given, tc.want)
			}
			if asked := len(f.asked) > 0; asked != (tc.want == db.GiveUpNoJournal) {
				t.Errorf("asked: %v", f.asked)
			}
			c := f.given[0].Command
			if c.CommandID != "cmd_a" || c.SandboxID != "bx_cmd_a" || c.Status != db.CommandExited || c.StoredStdout != 7 {
				t.Errorf("the store did not get the row as it was listed: %+v", c)
			}
			if want := giveUpStart.Add(cmdlog.DefaultConfirmAway - day); tc.want == db.GiveUpNodeAway && !f.given[0].DeliveredBefore.Equal(want) {
				t.Errorf("DeliveredBefore %s, want %s", f.given[0].DeliveredBefore, want)
			}
		})
	}
}

// TestGiveUpAgeLimits: the limits the store gets, and that only a deleted node
// includes open detached commands.
func TestGiveUpAgeLimits(t *testing.T) {
	f := &giveUpFake{
		nodes: []db.UndeliveredNode{upNode("a"), awayNode("b", 30*time.Hour), {NodeID: "c"}},
		rows:  map[string][]string{"a": {"cmd_a"}, "b": {"cmd_b"}, "c": {"cmd_c"}},
	}
	g := f.sweep(t, func(o *cmdlog.GiveUpOptions) { o.ConfirmAway = time.Second })
	round(t, g, 0)
	round(t, g, time.Second)
	if len(f.pages) != 3 {
		t.Fatalf("pages: %+v", f.pages)
	}
	for i, p := range f.pages {
		now := giveUpStart
		if i > 0 {
			now = now.Add(time.Second)
		}
		if !p.EndedBefore.Equal(now.Add(-24*time.Hour)) || !p.CreatedBefore.Equal(now.Add(-25*time.Hour)) {
			t.Errorf("node %s: ended before %s, created before %s", p.NodeID, p.EndedBefore, p.CreatedBefore)
		}
		if p.OpenDetached != (p.NodeID == "c") {
			t.Errorf("node %s: open detached commands %t", p.NodeID, p.OpenDetached)
		}
		if want := map[string]int{"a": cmdlog.DefaultAskBatch}[p.NodeID]; p.Limit != cmp.Or(want, cmdlog.DefaultSweepBatch) {
			t.Errorf("node %s: limit %d", p.NodeID, p.Limit)
		}
	}
}

// TestConditionAConfirmed: a node counts as away or deleted only after it was
// seen so in every round for ConfirmAway. A new process, a round that failed
// and a node that was back in between start that again.
func TestConditionAConfirmed(t *testing.T) {
	const minute = time.Minute
	gone, up := []db.UndeliveredNode{{NodeID: "n"}}, []db.UndeliveredNode{upNode("n")}
	away := []db.UndeliveredNode{awayNode("n", 30*time.Hour)}
	type step struct {
		at    time.Duration
		nodes []db.UndeliveredNode
		fail  bool
		want  int
	}
	holds := func(context.Context, string) error { return nil }
	for name, steps := range map[string][]step{
		"just before and at the limit": {{at: 0, nodes: away}, {at: 15*minute - time.Millisecond, nodes: away}, {at: 15 * minute, nodes: away, want: 1}},
		"deleted":                      {{at: 0, nodes: gone}, {at: 14 * minute, nodes: gone}, {at: 15 * minute, nodes: gone, want: 1}},
		"a failed round":               {{at: 0, nodes: away}, {at: 10 * minute, fail: true}, {at: 15 * minute, nodes: away}, {at: 29 * minute, nodes: away}, {at: 30 * minute, nodes: away, want: 1}},
		"back in between":              {{at: 0, nodes: away}, {at: 10 * minute, nodes: up}, {at: 15 * minute, nodes: away}, {at: 30 * minute, nodes: away, want: 1}},
		"away, then deleted":           {{at: 0, nodes: away}, {at: 10 * minute, nodes: gone}, {at: 15 * minute, nodes: gone}, {at: 25 * minute, nodes: gone, want: 1}},
	} {
		t.Run(name, func(t *testing.T) {
			f := &giveUpFake{rows: map[string][]string{"n": {"cmd_a"}}, answer: holds}
			g := f.sweep(t, nil)
			for _, s := range steps {
				f.nodes, f.nodeErr = s.nodes, nil
				if s.fail {
					f.nodeErr = errors.New("no database")
				}
				res, err := g.Round(t.Context(), cmdlog.SweepParams{Now: giveUpStart.Add(s.at)})
				if (err != nil) != s.fail || res.Ended != s.want {
					t.Fatalf("at %s: %+v, %v, want %d ended", s.at, res, err, s.want)
				}
			}
		})
	}
	t.Run("a new process", func(t *testing.T) {
		f := &giveUpFake{rows: map[string][]string{"n": {"cmd_a"}}, nodes: away}
		round(t, f.sweep(t, nil), 0)
		if res := round(t, f.sweep(t, nil), 15*minute); res.Ended != 0 {
			t.Errorf("the first round of a new process gave up: %+v", res)
		}
	})
}

// TestE2OnlyNotFoundCounts: whatever else a node answers, its output is left
// alone.
func TestE2OnlyNotFoundCounts(t *testing.T) {
	for code := codes.OK; code <= codes.Unauthenticated; code++ {
		t.Run(code.String(), func(t *testing.T) {
			f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: map[string][]string{"n": {"cmd_a"}}}
			f.answer = func(context.Context, string) error { return status.Error(code, "x") }
			res := round(t, f.sweep(t, nil), 0)
			want := cmdlog.GiveUpResult{Unanswered: 1, Nodes: 1}
			switch code {
			case codes.OK:
				want = cmdlog.GiveUpResult{}
			case codes.NotFound:
				want = cmdlog.GiveUpResult{Ended: 1}
			}
			if res != want {
				t.Errorf("result %+v, want %+v", res, want)
			}
		})
	}
	t.Run("not a status", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: map[string][]string{"n": {"cmd_a"}}}
		f.answer = func(context.Context, string) error { return errors.New("not found") }
		if res := round(t, f.sweep(t, nil), 0); res.Ended != 0 {
			t.Errorf("result %+v", res)
		}
	})
	t.Run("no connection", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: map[string][]string{"n": {"cmd_a", "cmd_b"}}}
		f.dial = func(string) error { return status.Error(codes.NotFound, "no link") }
		if res := round(t, f.sweep(t, nil), 0); res != (cmdlog.GiveUpResult{Unanswered: 2, Nodes: 1}) {
			t.Errorf("result %+v", res)
		}
	})
}

// TestConditionCHungNode: a node that hangs costs a round one question, and the
// nodes after it have their turn. Its own rows all get theirs, one per round.
func TestConditionCHungNode(t *testing.T) {
	f := &giveUpFake{
		nodes: []db.UndeliveredNode{upNode("a-hung"), upNode("b-healthy")},
		rows:  map[string][]string{"a-hung": {"cmd_a1", "cmd_a2", "cmd_a3"}, "b-healthy": {"cmd_b1", "cmd_b2"}},
	}
	hung := map[string]bool{"cmd_a1": true, "cmd_a2": true, "cmd_a3": true}
	f.answer = func(ctx context.Context, id string) error {
		if hung[id] {
			<-ctx.Done()
			return status.FromContextError(ctx.Err()).Err()
		}
		return status.Error(codes.NotFound, "no journal")
	}
	g := f.sweep(t, func(o *cmdlog.GiveUpOptions) { o.AskTimeout = 10 * time.Millisecond })
	if res := round(t, g, 0); res != (cmdlog.GiveUpResult{Ended: 2, Unanswered: 3, Nodes: 1}) {
		t.Errorf("first round: %+v", res)
	}
	if want := []string{"cmd_a1", "cmd_b1", "cmd_b2"}; !slices.Equal(f.asked, want) {
		t.Errorf("asked %v, want %v", f.asked, want)
	}
	// One command whose answer always fails does not hide the ones behind it.
	f.asked = nil
	hung = map[string]bool{"cmd_a1": true}
	ended := 0
	for range 2 {
		ended += round(t, g, 0).Ended
	}
	if ended != 2 || !slices.Equal(f.rows["a-hung"], []string{"cmd_a1"}) {
		t.Errorf("%d ended, %v left, asked %v", ended, f.rows["a-hung"], f.asked)
	}
}

// TestConditionCMoreRowsThanAPage: a page per node and round; the next round
// goes on behind it and starts again after the last one. Rows that stay do not
// hide those behind them.
func TestConditionCMoreRowsThanAPage(t *testing.T) {
	ids := func(n int) (out []string) {
		for i := range n {
			out = append(out, fmt.Sprintf("cmd_%03d", i))
		}
		return out
	}
	t.Run("asked", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: map[string][]string{"n": ids(7)}}
		f.answer = func(context.Context, string) error { return nil } // it holds them all
		g := f.sweep(t, func(o *cmdlog.GiveUpOptions) { o.AskBatch = 3 })
		for i, want := range [][]string{ids(7)[:3], ids(7)[3:6], ids(7)[6:], ids(7)[:3]} {
			f.asked = nil
			if round(t, g, 0); !slices.Equal(f.asked, want) {
				t.Errorf("round %d asked %v, want %v", i, f.asked, want)
			}
		}
	})
	t.Run("away", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{awayNode("n", 30*time.Hour), upNode("z")},
			rows: map[string][]string{"n": ids(7), "z": {"cmd_z"}}}
		g := f.sweep(t, nil)
		ended := []int{}
		for i := range 4 {
			res, err := g.Round(t.Context(), cmdlog.SweepParams{Now: giveUpStart.Add(time.Duration(i) * 15 * time.Minute), Batch: 3})
			if err != nil {
				t.Fatal(err)
			}
			ended = append(ended, res.Ended)
			f.nodes[1].LastSeenAt = giveUpStart.Add(time.Hour)
		}
		// Round 0 only has the healthy node's.
		if want := []int{1, 3, 3, 1}; !slices.Equal(ended, want) {
			t.Errorf("ended per round: %v, want %v", ended, want)
		}
	})
}

// TestGiveUpTurnBudget: a slow node's turn ends, and goes on where it was.
func TestGiveUpTurnBudget(t *testing.T) {
	f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("a"), upNode("b")},
		rows: map[string][]string{"a": {"cmd_a1", "cmd_a2", "cmd_a3"}, "b": {"cmd_b"}}}
	f.answer = func(_ context.Context, id string) error {
		if id != "cmd_b" {
			time.Sleep(20 * time.Millisecond)
		}
		return nil
	}
	g := f.sweep(t, func(o *cmdlog.GiveUpOptions) { o.TurnBudget = 10 * time.Millisecond })
	for range 4 {
		if res := round(t, g, 0); res != (cmdlog.GiveUpResult{}) {
			t.Errorf("result %+v", res)
		}
	}
	f.asked = slices.DeleteFunc(f.asked, func(id string) bool { return id == "cmd_b" })
	if want := []string{"cmd_a1", "cmd_a2", "cmd_a3", "cmd_a1"}; !slices.Equal(f.asked, want) {
		t.Errorf("asked %v, want %v", f.asked, want)
	}
}

// TestGiveUpStoreErrors: a locked row is left for later, another store error
// ends the round, and so does a context that is over.
func TestGiveUpStoreErrors(t *testing.T) {
	rows := func() map[string][]string { return map[string][]string{"n": {"cmd_a", "cmd_b"}} }
	t.Run("locked", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: rows(), giveErr: map[string]error{
			"cmd_a": fmt.Errorf("db: lock: %w", &pgconn.PgError{Code: "55P03"}),
		}}
		g := f.sweep(t, nil)
		if res := round(t, g, 0); res != (cmdlog.GiveUpResult{Ended: 1, Locked: 1}) {
			t.Errorf("result %+v", res)
		}
		f.giveErr = nil
		if res := round(t, g, 0); res.Ended != 1 {
			t.Errorf("next round %+v", res)
		}
	})
	t.Run("failed", func(t *testing.T) {
		broken := errors.New("no database")
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: rows(), giveErr: map[string]error{"cmd_b": broken}}
		res, err := f.sweep(t, nil).Round(t.Context(), cmdlog.SweepParams{Now: giveUpStart})
		if !errors.Is(err, broken) || res.Ended != 1 {
			t.Errorf("round = %+v, %v", res, err)
		}
	})
	t.Run("changed meanwhile", func(t *testing.T) {
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: rows(), refuse: true}
		if res := round(t, f.sweep(t, nil), 0); res != (cmdlog.GiveUpResult{}) || len(f.given) != 2 {
			t.Errorf("result %+v, tried %d", res, len(f.given))
		}
	})
	t.Run("stopped", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		f := &giveUpFake{nodes: []db.UndeliveredNode{upNode("n")}, rows: rows()}
		f.answer = func(ctx context.Context, _ string) error { cancel(); return status.FromContextError(ctx.Err()).Err() }
		if res, err := f.sweep(t, nil).Round(ctx, cmdlog.SweepParams{Now: giveUpStart}); !errors.Is(err, context.Canceled) || res != (cmdlog.GiveUpResult{}) {
			t.Errorf("round = %+v, %v", res, err)
		}
	})
}

func TestNewGiveUpRefusesOptions(t *testing.T) {
	ok := cmdlog.GiveUpOptions{Store: &giveUpFake{}, FreshWithin: time.Second, Dial: func(string) (cmdlog.GiveUpNode, error) { return nil, nil }}
	if _, err := cmdlog.NewGiveUp(ok); err != nil {
		t.Errorf("complete options: %v", err)
	}
	for name, drop := range map[string]func(*cmdlog.GiveUpOptions){
		"store": func(o *cmdlog.GiveUpOptions) { o.Store = nil },
		"dial":  func(o *cmdlog.GiveUpOptions) { o.Dial = nil },
		"fresh": func(o *cmdlog.GiveUpOptions) { o.FreshWithin = 0 },
	} {
		opts := ok
		drop(&opts)
		if _, err := cmdlog.NewGiveUp(opts); err == nil {
			t.Errorf("accepted options without %s", name)
		}
	}
}
