package cmdlog

// The output of every captured command ends. The collector ends it when the
// node delivered the last byte. This sweep ends it when nothing will come any
// more. Two mistakes are possible, and the second is the worse one: a command
// whose logs never say "done", and bytes given up that a node still holds.
//
// Nothing will come any more for a captured command when one of these holds:
//
//   - Its node is connected, has command_output, and answers NOT_FOUND to
//     ReadCommandOutput far past the end of any output. The contract has two
//     reasons for NOT_FOUND: the bytes at the offset were released, which can't
//     be at that offset, or there is no journal. A journal goes only after
//     the server acknowledged the end, refused the output or had it erased.
//     This relies on NOT_FOUND meaning "gone for good": a node that can't
//     read a journal right now must answer something else.
//   - Its node could not deliver for CapturedGrace: it was not up, or it came
//     up without command_output.
//   - Its node's row was deleted.
//
// The last two only count once this process has seen them so in every round for
// ConfirmAway. After the server or the database was down for a day, every node
// looks as if it had been away that long until it is connected again.
//
// Any other answer, any error and any timeout means that output may still
// come, and the command is left alone. So is a command whose node has no
// collector: that is the server's fault, not the node's.
//
// Besides that, the command must be old enough: CapturedGrace past its end
// when its status is final, MaxTimeout and CapturedGrace past its start when it
// is open. An open detached command has no timeout and its record is the only
// way to stop it, so neither age nor a journal that is missing nor a node that
// is away makes it lost: only [SweepOnce], when its VM is gone, or the node's
// row being deleted.
//
// The node is asked before the transaction that ends the output, never inside
// it. The store checks under the row's lock that everything is still as it was
// ([db.Store.GiveUpOutput]). What a node delivers after that is acknowledged
// and dropped by the collector.

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// Defaults of [GiveUpOptions].
const (
	// DefaultConfirmAway is how long a node must be seen away or deleted.
	DefaultConfirmAway = 15 * time.Minute
	// DefaultAskTimeout bounds one question to a node.
	DefaultAskTimeout = 5 * time.Second
	// DefaultTurnBudget is how long one node may take of a round.
	DefaultTurnBudget = 30 * time.Second
	// DefaultAskBatch is the page size for a node that has to be asked.
	DefaultAskBatch = 100

	// askOffset is far past the end of any output, so that NOT_FOUND can't mean
	// that the bytes there were released.
	askOffset = 1 << 62
)

// GiveUpStore is the store the sweep reads and writes; *db.Store satisfies it.
type GiveUpStore interface {
	UndeliveredNodes(ctx context.Context) ([]db.UndeliveredNode, error)
	UndeliveredCommands(ctx context.Context, p db.UndeliveredParams) ([]db.UndeliveredCommand, error)
	GiveUpOutput(ctx context.Context, p db.GiveUpParams) (bool, error)
}

var _ GiveUpStore = (*db.Store)(nil)

// GiveUpNode is the part of a node's client the sweep uses.
type GiveUpNode interface {
	ReadCommandOutput(ctx context.Context, req *nodev1.ReadCommandOutputRequest, opts ...grpc.CallOption) (*nodev1.ReadCommandOutputResponse, error)
	Close() error
}

// GiveUpOptions configures a [GiveUp]. A zero time or size takes its default.
type GiveUpOptions struct {
	// Store is required.
	Store GiveUpStore
	// Dial opens a client for a node. Required.
	Dial func(nodeID string) (GiveUpNode, error)
	// FreshWithin is how recent the last sign of a connected node is. It must be
	// the collector's value. Required.
	FreshWithin time.Duration
	// ConfirmAway is how long a node must be seen away or deleted.
	ConfirmAway time.Duration
	// AskTimeout bounds one question to a node.
	AskTimeout time.Duration
	// TurnBudget is how long one node may take of a round. The last question
	// or write may end later.
	TurnBudget time.Duration
	// AskBatch is the page size for a node that has to be asked;
	// SweepParams.Batch is the one for the others.
	AskBatch int
}

// GiveUpResult counts one round.
type GiveUpResult struct {
	// Ended is the number of commands whose output was ended.
	Ended int
	// Unanswered is the number of due commands left because their node did not
	// answer, and Nodes the number of such nodes.
	Unanswered, Nodes int
	// Locked is the number of due commands left because a row stayed locked.
	Locked int
}

// GiveUp ends the output of captured commands whose node will not deliver the
// rest. It keeps its place between rounds, so one goroutine uses it.
type GiveUp struct {
	opts GiveUpOptions
	// absent holds, for each node that was away or deleted in every round
	// since, why and since when.
	absent map[string]absence
	// next is the command id each node's next page starts after.
	next map[string]string
}

type absence struct {
	reason db.GiveUpReason
	since  time.Time
}

// NewGiveUp returns the sweep.
func NewGiveUp(opts GiveUpOptions) (*GiveUp, error) {
	if opts.Store == nil || opts.Dial == nil || opts.FreshWithin <= 0 {
		return nil, errors.New("cmdlog: giving up output needs a store, a dialer and the age of a fresh node")
	}
	opts.ConfirmAway = cmp.Or(max(opts.ConfirmAway, 0), DefaultConfirmAway)
	opts.AskTimeout = cmp.Or(max(opts.AskTimeout, 0), DefaultAskTimeout)
	opts.TurnBudget = cmp.Or(max(opts.TurnBudget, 0), DefaultTurnBudget)
	opts.AskBatch = cmp.Or(max(opts.AskBatch, 0), DefaultAskBatch)
	return &GiveUp{opts: opts, absent: map[string]absence{}, next: map[string]string{}}, nil
}

// Round gives every node with undelivered output one turn of at most a page. A
// turn goes on where the node's last one stopped, behind every command looked
// at, also one that could not be decided, and starts again after the last one:
// so no command hides another, and no node holds up the others for longer than
// its budget. The first question a node does not answer ends its turn.
//
// It is safe to run from several servers at once. It stops at a store error
// other than a lock timeout, returning what it did.
func (g *GiveUp) Round(ctx context.Context, p SweepParams) (GiveUpResult, error) {
	p = p.withDefaults()
	var res GiveUpResult
	err := g.round(ctx, p, &res)
	if err != nil {
		clear(g.absent) // not seen in every round any more
	}
	return res, err
}

func (g *GiveUp) round(ctx context.Context, p SweepParams, res *GiveUpResult) error {
	nodes, err := g.opts.Store.UndeliveredNodes(ctx)
	if err != nil {
		return fmt.Errorf("cmdlog: list nodes with undelivered output: %w", err)
	}
	reasons := g.judge(nodes, p)
	for _, n := range nodes {
		if reason, ok := reasons[n.NodeID]; ok {
			if err := g.turn(ctx, n.NodeID, reason, p, res); err != nil {
				return err
			}
		}
	}
	return nil
}

// judge decides for each node by the rule at the top of this file.
// GiveUpNoJournal means that the node has to be asked. A node without a reason
// may still deliver, or is not confirmed yet.
func (g *GiveUp) judge(nodes []db.UndeliveredNode, p SweepParams) map[string]db.GiveUpReason {
	reasons, absent := map[string]db.GiveUpReason{}, map[string]absence{}
	listed := map[string]bool{}
	for _, n := range nodes {
		listed[n.NodeID] = true
		var reason db.GiveUpReason
		switch {
		case !n.Registered:
			reason = db.GiveUpNodeGone
		case n.CommandOutput && p.Now.Sub(n.LastSeenAt) <= g.opts.FreshWithin:
			reasons[n.NodeID] = db.GiveUpNoJournal
			continue
		case p.Now.Sub(n.LastDelivery) >= p.CapturedGrace:
			reason = db.GiveUpNodeAway
		default:
			continue
		}
		a := g.absent[n.NodeID]
		if a.reason != reason {
			a = absence{reason: reason, since: p.Now}
		}
		absent[n.NodeID] = a
		if p.Now.Sub(a.since) >= g.opts.ConfirmAway {
			reasons[n.NodeID] = reason
		}
	}
	g.absent = absent
	maps.DeleteFunc(g.next, func(node, _ string) bool { return !listed[node] })
	return reasons
}

// turn looks at one page of a node's due commands.
func (g *GiveUp) turn(ctx context.Context, node string, reason db.GiveUpReason, p SweepParams, res *GiveUpResult) error {
	ask := reason == db.GiveUpNoJournal
	limit := p.Batch
	if ask {
		limit = g.opts.AskBatch
	}
	start := time.Now()
	page, err := g.opts.Store.UndeliveredCommands(ctx, db.UndeliveredParams{
		NodeID:        node,
		EndedBefore:   p.Now.Add(-p.CapturedGrace),
		CreatedBefore: p.Now.Add(-p.MaxTimeout - p.CapturedGrace),
		OpenDetached:  reason == db.GiveUpNodeGone,
		After:         g.next[node],
		Limit:         limit,
	})
	if err != nil {
		return fmt.Errorf("cmdlog: list undelivered output: %w", err)
	}
	if len(page) == 0 {
		delete(g.next, node)
		return nil
	}
	var client GiveUpNode
	if ask {
		if client, err = g.opts.Dial(node); err != nil {
			res.Nodes++
			res.Unanswered += len(page)
			return nil
		}
		defer client.Close()
	}
	for i, c := range page {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i > 0 && time.Since(start) >= g.opts.TurnBudget {
			return nil
		}
		g.next[node] = c.CommandID
		if i == len(page)-1 && len(page) < limit {
			delete(g.next, node)
		}
		if ask {
			gone, err := g.journalGone(ctx, client, c)
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if err != nil {
				res.Nodes++
				res.Unanswered += len(page) - i
				return nil
			}
			if !gone {
				continue
			}
		}
		ended, err := g.opts.Store.GiveUpOutput(ctx, db.GiveUpParams{
			Command: c, Reason: reason, DeliveredBefore: p.Now.Add(-p.CapturedGrace),
		})
		switch {
		case db.IsLockTimeout(err):
			res.Locked++
		case err != nil:
			return fmt.Errorf("cmdlog: give up output: %w", err)
		case ended:
			res.Ended++
		}
	}
	return nil
}

// journalGone asks the node whether it has a journal of the command. Only its
// NOT_FOUND says that it has none.
func (g *GiveUp) journalGone(ctx context.Context, client GiveUpNode, c db.UndeliveredCommand) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, g.opts.AskTimeout)
	defer cancel()
	_, err := client.ReadCommandOutput(ctx, &nodev1.ReadCommandOutputRequest{
		SandboxId: c.SandboxID,
		CommandId: c.CommandID,
		Stream:    nodev1.OutputStream_OUTPUT_STREAM_STDOUT, // both go together
		Offset:    askOffset,
		Limit:     1,
	})
	if status.Code(err) == codes.NotFound {
		return true, nil
	}
	return false, err
}
