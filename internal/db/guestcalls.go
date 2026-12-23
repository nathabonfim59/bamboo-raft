package db

import (
	"context"

	"uuid"
)

// GuestCallTarget returns the owner and the current node of one live
// sandbox, whoever owns it. It exists for the api role's guest-call pump,
// which learns a sandbox id from the node a call arrived on (never from the
// caller) and must act as that sandbox's owner. Deleted and unknown
// sandboxes answer ErrNotFound; a sandbox placed on no node returns an
// empty nodeID. Every other lookup in this package is owner-scoped: do not
// use this one to answer a tenant's request.
func (s *Store) GuestCallTarget(ctx context.Context, id string) (owner uuid.UUID, nodeID string, err error) {
	var node *string
	err = s.pool.QueryRow(ctx,
		`SELECT owner_id, node_id FROM sandboxes WHERE id = $1 AND deleted_at IS NULL`,
		id).Scan(&owner, &node)
	if err != nil {
		return uuid.Nil(), "", errNoRows("guest call target", err)
	}
	if node != nil {
		nodeID = *node
	}
	return owner, nodeID, nil
}
