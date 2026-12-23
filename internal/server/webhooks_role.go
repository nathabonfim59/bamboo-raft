package server

import (
	"context"
	"log/slog"
	"sync"

	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/telemetry"
	"github.com/nathabonfim59/bamboo-raft/internal/version"
	"github.com/nathabonfim59/bamboo-raft/internal/webhooks"
)

// runWebhooks starts the role that turns sandbox events into webhook
// deliveries and sends them. It has its own store handle and runs its workers
// until ctx ends. A -webhooks.ca-file it cannot load fails the start.
func runWebhooks(ctx context.Context, cfg config.Webhooks, telemetryCfg config.Telemetry, logger *slog.Logger, openStore StoreOpener) error {
	roots, err := webhooks.LoadRootCAs(cfg.CAFile)
	if err != nil {
		return err
	}
	store, err := openStore(ctx, config.RoleWebhooks)
	if err != nil {
		return err
	}
	// Runs after every worker has returned.
	defer store.Close()

	// The fan-out wakes the dispatcher of this process when it queued
	// deliveries; dispatchers elsewhere find them by polling.
	wake := make(chan struct{}, 1)
	queued := func() {
		select {
		case wake <- struct{}{}:
		default:
		}
	}

	var workers sync.WaitGroup
	defer workers.Wait()
	// The fan-out queues a delivery per subscribed webhook for each new event.
	workers.Go(func() {
		_ = webhooks.Fanout{Store: store, Log: logger, Queued: queued}.Run(ctx) // only returns ctx's error
	})
	// The dispatcher sends them.
	workers.Go(func() {
		_ = webhooks.Dispatcher{
			Store: store,
			Sender: webhooks.NewSender(webhooks.SenderOptions{
				AllowPrivateTargets: cfg.AllowPrivateTargets,
				RootCAs:             roots,
			}),
			Log:  logger,
			Wake: wake,
		}.Run(ctx) // only returns ctx's error
	})
	// Telemetry: the fan-out of lifecycle events into its own queue and the sender
	// of events and gauges, in this role's process (see internal/telemetry).
	telemetryRoots, err := webhooks.LoadRootCAs(telemetryCfg.CAFile)
	if err != nil {
		return err
	}
	telemetryWake := make(chan struct{}, 1)
	workers.Go(func() {
		_ = telemetry.Fanout{Store: store, Log: logger, Queued: func() {
			select {
			case telemetryWake <- struct{}{}:
			default:
			}
		}}.Run(ctx) // only returns ctx's error
	})
	workers.Go(func() {
		_ = telemetry.Sender{
			Store: store,
			Poster: telemetry.NewExporter(telemetry.ExporterOptions{
				AllowPrivate: telemetryCfg.AllowPrivateTargets, RootCAs: telemetryRoots,
			}),
			Log: logger, Version: version.Version, Wake: telemetryWake,
		}.Run(ctx) // only returns ctx's error
	})
	return nil
}
