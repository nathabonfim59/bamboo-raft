package db

// Prefetch: the order in which a lazily restored disk was read. The node
// reports it (Hydration.read_order, final once the disk is hydrated); the
// lifecycle role learns it here, per restore, into three lists, and sends the
// best one as CreateVMRequest.prefetch_chunks on the next restore:
//
//   - snapshots.read_order: restores of that generation;
//   - sandboxes.read_order: the sandbox's own disk lineage (resume elsewhere,
//     node-loss moves and forks of later generations read it through the
//     generation's owner);
//   - saved_snapshots.read_order: the owner's own sandboxes created from that
//     saved snapshot. A share-code deploy uses the list but never teaches it.
//
// A stored list is a bytea of packed little-endian uint32 chunk indexes, at
// most [MaxReadOrder], without repeats.

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// MaxReadOrder is the most chunk indexes a stored read order holds (the
// contract's bound of Hydration.read_order).
const MaxReadOrder = 4096

// ErrBadReadOrder rejects a read order that is not a whole number of uint32s,
// holds more than [MaxReadOrder] entries or repeats an index.
var ErrBadReadOrder = errors.New("db: invalid read order")

// EncodeReadOrder packs order as little-endian uint32s. It refuses what
// [DecodeReadOrder] would: more than [MaxReadOrder] entries or a repeat.
func EncodeReadOrder(order []uint32) ([]byte, error) {
	if err := checkReadOrder(order); err != nil {
		return nil, err
	}
	out := make([]byte, 0, 4*len(order))
	for _, i := range order {
		out = binary.LittleEndian.AppendUint32(out, i)
	}
	return out, nil
}

// DecodeReadOrder unpacks a stored read order. A length that is not a
// multiple of 4, more than [MaxReadOrder] entries or a repeat is
// [ErrBadReadOrder]. An empty input is an empty order.
func DecodeReadOrder(b []byte) ([]uint32, error) {
	if len(b)%4 != 0 {
		return nil, fmt.Errorf("%w: length %d is not a multiple of 4", ErrBadReadOrder, len(b))
	}
	if len(b)/4 > MaxReadOrder {
		return nil, fmt.Errorf("%w: %d entries, at most %d", ErrBadReadOrder, len(b)/4, MaxReadOrder)
	}
	out := make([]uint32, 0, len(b)/4)
	for ; len(b) > 0; b = b[4:] {
		out = append(out, binary.LittleEndian.Uint32(b))
	}
	if err := checkReadOrder(out); err != nil {
		return nil, err
	}
	return out, nil
}

// checkReadOrder refuses an order that is too long or repeats an index.
func checkReadOrder(order []uint32) error {
	if len(order) > MaxReadOrder {
		return fmt.Errorf("%w: %d entries, at most %d", ErrBadReadOrder, len(order), MaxReadOrder)
	}
	seen := make(map[uint32]struct{}, len(order))
	for _, i := range order {
		if _, dup := seen[i]; dup {
			return fmt.Errorf("%w: index %d repeats", ErrBadReadOrder, i)
		}
		seen[i] = struct{}{}
	}
	return nil
}

// MergeReadOrder is the list a restore teaches: newer first, then the entries
// of older that newer does not hold, in older's order, cut at
// [MaxReadOrder]. Each run adds to the list and the newest counts most. A
// repeat inside either input is kept once, at its first position.
func MergeReadOrder(newer, older []uint32) []uint32 {
	out := make([]uint32, 0, min(len(newer)+len(older), MaxReadOrder))
	seen := make(map[uint32]struct{}, cap(out))
	for _, list := range [][]uint32{newer, older} {
		for _, i := range list {
			if len(out) == MaxReadOrder {
				return out
			}
			if _, dup := seen[i]; dup {
				continue
			}
			seen[i] = struct{}{}
			out = append(out, i)
		}
	}
	return out
}

// storedReadOrder decodes a stored list. A NULL, empty or corrupt value is
// nil: a bad stored list only loses the hint, it never fails a restore or a
// merge.
func storedReadOrder(b []byte) []uint32 {
	order, err := DecodeReadOrder(b)
	if err != nil {
		return nil
	}
	return order
}

// LearnReadOrderParams identifies the restore a node reported a final read
// order for: the candidate the hydration watcher matched to the VM.
type LearnReadOrderParams struct {
	Owner               uuid.UUID
	SandboxID           string
	NodeID              string
	LifecycleGeneration int64
	// SourceGenerationID is the restore's generation (the one whose manifest
	// the VM restored from).
	SourceGenerationID uuid.UUID
	// ReadOrder is the VM's final read order: no repeats, at most
	// [MaxReadOrder] entries, not empty.
	ReadOrder []uint32
}

// LearnReadOrder merges a restore's read order into the generation's list and
// the sandbox's own list, and into the saved snapshot's list only when the
// sandbox was created from that saved snapshot (the restore source is its
// generation) by its owner without a share code. One transaction: only while
// the sandbox is not deleted, on NodeID, at LifecycleGeneration, restored from
// SourceGenerationID and not yet learned (read_order_learned_at IS NULL), and
// it sets read_order_learned_at, so each restore teaches once. It does not
// bump version. learned is false, with no error and no write, when the row no
// longer matches or the restore already taught: it is idempotent.
func (s *Store) LearnReadOrder(ctx context.Context, p LearnReadOrderParams) (learned bool, err error) {
	if p.Owner == uuid.Nil() {
		return false, ErrNoOwner
	}
	if p.SandboxID == "" || p.NodeID == "" || p.SourceGenerationID == uuid.Nil() || len(p.ReadOrder) == 0 {
		return false, errors.New("db: learn read order needs a sandbox, node, restore source and a read order")
	}
	if err := checkReadOrder(p.ReadOrder); err != nil {
		return false, err
	}
	err = s.runTx(ctx, "learn read order", func(ctx context.Context, tx pgx.Tx) error {
		var (
			own     []byte
			savedID *uuid.UUID
			shareID *string
		)
		err := tx.QueryRow(ctx, `
			SELECT read_order, from_saved_snapshot_id, from_share_id
			FROM sandboxes
			WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL
			  AND node_id = $3 AND lifecycle_generation = $4
			  AND restore_source_generation_id = $5 AND read_order_learned_at IS NULL
			FOR UPDATE`,
			p.SandboxID, p.Owner, p.NodeID, p.LifecycleGeneration, p.SourceGenerationID,
		).Scan(&own, &savedID, &shareID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return fmtError("learn read order sandbox", err)
		}
		merged := func(stored []byte) ([]byte, error) {
			return EncodeReadOrder(MergeReadOrder(p.ReadOrder, storedReadOrder(stored)))
		}

		// The sandbox's lineage list.
		b, err := merged(own)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE sandboxes SET read_order = $2, read_order_learned_at = now()
			WHERE id = $1`, p.SandboxID, b); err != nil {
			return fmtError("learn read order sandbox update", err)
		}

		// The generation's list.
		var gen []byte
		err = tx.QueryRow(ctx, `SELECT read_order FROM snapshots WHERE id = $1 FOR UPDATE`,
			p.SourceGenerationID).Scan(&gen)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return fmtError("learn read order generation", err)
		}
		if err == nil {
			if b, err = merged(gen); err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, `UPDATE snapshots SET read_order = $2 WHERE id = $1`,
				p.SourceGenerationID, b); err != nil {
				return fmtError("learn read order generation update", err)
			}
		}

		// The saved snapshot's list: only the owner's own restore of that
		// very row's generation teaches it.
		if savedID == nil || shareID != nil {
			learned = true
			return nil
		}
		var saved []byte
		err = tx.QueryRow(ctx, `
			SELECT read_order FROM saved_snapshots
			WHERE id = $1 AND owner_id = $2 AND generation_id = $3
			FOR UPDATE`, *savedID, p.Owner, p.SourceGenerationID).Scan(&saved)
		if errors.Is(err, pgx.ErrNoRows) {
			learned = true
			return nil
		}
		if err != nil {
			return fmtError("learn read order saved snapshot", err)
		}
		if b, err = merged(saved); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE saved_snapshots SET read_order = $2 WHERE id = $1`,
			*savedID, b); err != nil {
			return fmtError("learn read order saved snapshot update", err)
		}
		learned = true
		return nil
	})
	if err != nil {
		return false, err
	}
	return learned, nil
}

// PrefetchFor resolves the read order to send with a restore of
// generationID for sandboxID: the first non-empty of the saved snapshot's list
// (when the sandbox was created from a saved snapshot and this restore is of
// that row's generation, share-code deploys included), the generation's list,
// then the list of the sandbox that owns the generation (its disk lineage).
// The result is unfiltered: the caller keeps only entries of the manifest it
// restores. It is nil when no list is stored, a corrupt stored list counts as
// none, and an unknown sandbox or generation is not an error.
func (s *Store) PrefetchFor(ctx context.Context, owner uuid.UUID, sandboxID string, generationID uuid.UUID) ([]uint32, error) {
	if owner == uuid.Nil() {
		return nil, ErrNoOwner
	}
	var saved, gen, lineage []byte
	err := s.pool.QueryRow(ctx, `
		SELECT sv.read_order, g.read_order, o.read_order
		FROM snapshots g
		LEFT JOIN sandboxes s ON s.id = $2 AND s.owner_id = $1
		LEFT JOIN saved_snapshots sv
		       ON sv.id = s.from_saved_snapshot_id AND sv.generation_id = g.id
		LEFT JOIN sandboxes o ON o.id = g.sandbox_id
		WHERE g.id = $3`,
		owner, sandboxID, generationID).Scan(&saved, &gen, &lineage)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmtError("prefetch list", err)
	}
	for _, stored := range [][]byte{saved, gen, lineage} {
		if order := storedReadOrder(stored); len(order) > 0 {
			return slices.Clone(order), nil
		}
	}
	return nil, nil
}
