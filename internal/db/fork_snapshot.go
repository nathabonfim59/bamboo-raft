package db

// Fork from one named snapshot: the API finds the generation by its id alone,
// whatever its status, so it can tell a purged snapshot (409) from an unknown or
// foreign one (404). Admission then pins it with [lockForkGenerationTx].

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"uuid"
)

// ForkGeneration returns the owner's generation id in any status, purged or
// not. Its sandbox may be deleted: the caller reads the live sandbox itself and
// answers 404 for a deleted one. A foreign or unknown id answers [ErrNotFound].
func (s *Store) ForkGeneration(ctx context.Context, owner, id uuid.UUID) (Generation, error) {
	if owner == uuid.Nil() || id == uuid.Nil() {
		return Generation{}, ErrNotFound
	}
	gen, err := scanGeneration(s.pool.QueryRow(ctx, `
		SELECT `+generationCols+` FROM snapshots
		WHERE id = $1 AND owner_id = $2`, id, owner))
	if errors.Is(err, pgx.ErrNoRows) {
		return Generation{}, ErrNotFound
	}
	if err != nil {
		return Generation{}, fmtError("read fork generation", err)
	}
	return gen, nil
}
