package server

import (
	"cmp"
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/machinetype"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
)

// poolStatusStore is what `pool status` needs of the database.
type poolStatusStore interface {
	PoolStatus(ctx context.Context, maxAge time.Duration, agents string) ([]db.PoolStatusRow, error)
}

// PoolStatus runs `bbraft-server pool status`: it reads the pool rows from
// Postgres (nothing is written) and prints, per node and machine type, the
// pool VMs by state, how many ready ones are stale and what they reserve, and
// the configured target per type. A database error is returned without the
// connection string.
func PoolStatus(ctx context.Context, cfg *config.PoolStatus, out io.Writer) error {
	store, err := db.Open(ctx, cfg.DatabaseURL, db.Secrets{})
	if err != nil {
		return err
	}
	defer store.Close()
	return poolStatus(ctx, store, cfg, out)
}

// poolStatusReport is the JSON form of the output.
type poolStatusReport struct {
	// MaxAge is the configured -pool.max-age.
	MaxAge string `json:"maxAge"`
	// Agents is the configured -pool.agents, canonical ("" for none).
	Agents string `json:"agents"`
	// Targets is the configured size per machine type, every type present.
	Targets map[string]int `json:"targets"`
	// Pools has one entry per node and type that has pool rows.
	Pools []poolStatusJSON `json:"pools"`
}

type poolStatusJSON struct {
	Node        string `json:"node"`
	MachineType string `json:"machineType"`
	Creating    int    `json:"creating"`
	Ready       int    `json:"ready"`
	Taken       int    `json:"taken"`
	Deleting    int    `json:"deleting"`
	Stale       int    `json:"stale"`
	OtherSet    int    `json:"otherSet"`
	VCPUs       uint32 `json:"reservedVcpus"`
	MemoryMiB   uint64 `json:"reservedMemoryMib"`
	DiskGiB     uint64 `json:"reservedDiskGib"`
}

func poolStatus(ctx context.Context, store poolStatusStore, cfg *config.PoolStatus, out io.Writer) error {
	rows, err := store.PoolStatus(ctx, cfg.Pool.MaxAge, cfg.Pool.Agents)
	if err != nil {
		return fmt.Errorf("pool status: %w", err)
	}
	if cfg.JSON {
		rep := poolStatusReport{
			MaxAge:  cfg.Pool.MaxAge.String(),
			Agents:  cfg.Pool.Agents,
			Targets: map[string]int{},
			Pools:   make([]poolStatusJSON, 0, len(rows)),
		}
		for _, t := range machinetype.All {
			rep.Targets[t.Name] = cfg.Pool.Target(t.Name)
		}
		for _, r := range rows {
			rep.Pools = append(rep.Pools, poolStatusJSON{
				Node: r.NodeID, MachineType: r.MachineType,
				Creating: r.Creating, Ready: r.Ready, Taken: r.Taken, Deleting: r.Deleting, Stale: r.Stale, OtherSet: r.OtherSet,
				VCPUs: r.Reserved.VCPUs, MemoryMiB: r.Reserved.MemoryMiB, DiskGiB: r.Reserved.DiskGiB,
			})
		}
		b, err := json.Marshal(rep)
		if err != nil {
			return fmt.Errorf("pool status: %w", err)
		}
		_, err = fmt.Fprintf(out, "%s\n", b)
		return err
	}

	w := tabwriter.NewWriter(out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "TYPE\tTARGET")
	for _, t := range machinetype.All {
		fmt.Fprintf(w, "%s\t%d\n", t.Name, cfg.Pool.Target(t.Name))
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(out, "\nmax age %s\nagents %s\n\n", cfg.Pool.MaxAge, cmp.Or(cfg.Pool.Agents, "none"))
	if len(rows) == 0 {
		_, err := fmt.Fprintln(out, "no pool VMs")
		return err
	}
	fmt.Fprintln(w, "NODE\tTYPE\tCREATING\tREADY\tSTALE\tTAKEN\tDELETING\tVCPUS\tMIB\tGIB\tOTHERSET")
	for _, r := range rows {
		fmt.Fprintf(w, "%s\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\t%d\n", r.NodeID, r.MachineType,
			r.Creating, r.Ready, r.Stale, r.Taken, r.Deleting,
			r.Reserved.VCPUs, r.Reserved.MemoryMiB, r.Reserved.DiskGiB, r.OtherSet)
	}
	return w.Flush()
}
