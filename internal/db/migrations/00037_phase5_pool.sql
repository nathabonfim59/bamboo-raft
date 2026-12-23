-- +goose Up
-- Phase 5 warm pool: VMs booted in advance from a node's default image, at a
-- standard machine type, with no owner, no hostname and their SSH ingress
-- held, so nobody's code runs in them and they hold no secret. A later create
-- takes one. They are not sandboxes: jobs.owner_id is NOT NULL and a pool VM
-- has none, so they have a table of their own and a row lease.
--
-- id is a bx_ sandbox id: the VM's sandbox_id on the node, which the sandbox
-- keeps when it takes the VM. A pool VM holds a reservation on its node in
-- nodes.reserved_* (taken by the insert and released by the delete, in one
-- transaction each), because the inventory writer computes a node's disk total
-- as free + reserved, and an unreserved VM would shrink it.
--
-- State: creating (row and reservation exist, CreateVM not finished), ready
-- (a READY pool VM, takeable), taken (a create took it; the sandbox row has
-- the id and the reservation), deleting (DeleteVM is being retried). The
-- lease belongs to the worker that is acting on the row.
CREATE TABLE pool_vms (
    id                  text PRIMARY KEY,
    node_id             text NOT NULL REFERENCES nodes (id),
    machine_type        text NOT NULL,
    image               text,
    machine_id          text NOT NULL
                        CHECK (machine_id ~ '^[0-9a-f]{32}$' AND machine_id <> repeat('0', 32)),
    state               text NOT NULL CHECK (state IN ('creating', 'ready', 'taken', 'deleting')),
    reserved_vcpus      integer NOT NULL DEFAULT 0 CHECK (reserved_vcpus >= 0),
    reserved_memory_mib bigint NOT NULL DEFAULT 0 CHECK (reserved_memory_mib >= 0),
    reserved_disk_gib   bigint NOT NULL DEFAULT 0 CHECK (reserved_disk_gib >= 0),
    created_at          timestamptz NOT NULL DEFAULT now(),
    ready_at            timestamptz,
    lease_token         uuid,
    lease_until         timestamptz,
    taken_by_sandbox    text
);

-- The take: the oldest-first ready VM of a type, per node.
CREATE INDEX pool_vms_take_idx ON pool_vms (state, machine_type, node_id);
-- The lease sweep: rows whose lease ran out, by state.
CREATE INDEX pool_vms_lease_idx ON pool_vms (lease_until) WHERE state <> 'taken';
-- A node's rows (loss, forget, disk pressure, counts).
CREATE INDEX pool_vms_node_idx ON pool_vms (node_id);

-- +goose Down
-- Refuse while a row exists: every row holds a reservation on its node and
-- possibly a booted VM, and neither can be rebuilt. Stop the pool (-pool.size
-- all 0) and let it drain first, or delete the VMs.
-- +goose StatementBegin
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pool_vms) THEN
        RAISE EXCEPTION 'cannot roll back the warm pool: pool_vms still has rows that hold reservations and VMs';
    END IF;
END $$;
-- +goose StatementEnd

DROP TABLE pool_vms;
