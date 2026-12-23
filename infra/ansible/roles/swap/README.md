# swap

Swap as an out-of-memory safety net only: equal priority on every swap
partition, and, by default, each partition encrypted with a random key at every
boot (`swap_encrypt`), because guest RAM can reach swap. Variables and their
meanings are in `defaults/main.yml`; the module `library/bbraft_swap.py` checks
everything read-only before it changes anything.

**Phase 5 memory snapshots rely on it.** The node's memory helper locks its
pages so the snapshot key and guest RAM stay out of swap, and encrypted swap is
the second line of defence. The `bbraft_node` role therefore refuses a memory
snapshot budget on plain swap unless `bbraft_node_allow_plain_swap` is true;
its `bbraft_node_swap` follows this role's `swap_encrypt` when the inventory
defines it (see [bbraft_node](../bbraft_node/README.md)).
