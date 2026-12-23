// Command bbraft-server runs the bamboo-raft control plane. With -roles it
// can run every role in one process or exactly one role per process; all
// deployments need PostgreSQL and the internal gateway credential.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/server"
	"github.com/nathabonfim59/bamboo-raft/internal/server/config"
	"github.com/nathabonfim59/bamboo-raft/internal/version"
)

// usage is the short help printed for -h/-help. Every flag has a BBRAFT_*
// environment fallback; docs/server.md lists them with defaults.
const usage = `usage: bbraft-server [flags]

Control plane for bamboo-raft. Flags take BBRAFT_* environment fallbacks;
secrets come from files or the environment, never flags.
See docs/server.md for the full list.

  -roles all|api|lifecycle|nodehub   roles to run (default all)
  -server.listen host:port           public API listener
  -server.public-url URL             trusted base URL for signed links
  -node.listen host:port             node link listener
  -node.gateway-listen host:port     internal gateway listener
  -node.gateway-dial addr            internal gateway dial address
  -database.url-file path            PostgreSQL connection URL file
  -auth.keys-file path               API key file
  -node.tokens-file path             node token digest file
  -node.gateway-token-file path      internal gateway credential file
  -secrets.master-key-file path      installation master key
  -pool.size small=0,default=2,...   warm pool VMs per machine type (default off)
  -version                           print the version and exit (alone)

  bbraft-server node forget -node.id ID [-database.url-file path]
                                     declare a destroyed node gone for good
  bbraft-server pool status [-json] [-database.url-file path]
                                     show the warm pool per node and type
`

// poolStatusUsage is the help of `bbraft-server pool status`.
const poolStatusUsage = `usage: bbraft-server pool status [flags]

Prints, per node and machine type, the warm pool's VMs by state (creating,
ready, taken, deleting), how many ready ones are stale, what they reserve, and
the configured target per type. Read-only. See docs/server.md.

  -json                              print one JSON object
  -database.url-file path            PostgreSQL connection URL file
  -pool.size small=0,default=2,...   the configured targets (as the server)
  -pool.max-age duration             age after which a ready VM is stale (24h)
`

// forgetUsage is the help of `bbraft-server node forget`.
const forgetUsage = `usage: bbraft-server node forget -node.id ID [flags]

Declares a node destroyed with its disks: deletions stop waiting for it and
its link is refused from then on. Refused while the node is connected or was
up within the node-loss grace. See docs/server.md.

  -node.id ID                        the node to forget
  -database.url-file path            PostgreSQL connection URL file
  -lifecycle.node-lost-seconds n     the installation's node-loss grace
`

func main() {
	if version.Requested(os.Args[1:]) {
		fmt.Println("bbraft-server", version.Version)
		return
	}
	if args := os.Args[1:]; len(args) >= 2 && args[0] == "node" && args[1] == "forget" {
		if err := forget(args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "bbraft-server: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if args := os.Args[1:]; len(args) >= 2 && args[0] == "pool" && args[1] == "status" {
		if err := poolStatus(args[2:]); err != nil {
			fmt.Fprintf(os.Stderr, "bbraft-server: %v\n", err)
			os.Exit(1)
		}
		return
	}
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "bbraft-server: %v\n", err)
		os.Exit(1)
	}
}

// run loads the configuration and serves until SIGINT/SIGTERM or a role
// failure. Errors never include secrets because config and roles keep them
// out of error text.
func run() error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cfg, err := config.Load(ctx, os.Args[1:], os.LookupEnv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(os.Stdout, usage)
			return nil
		}
		return err
	}

	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	logger.Info("bbraft-server starting", "version", version.Version, "roles", cfg.Roles.String())
	if err := server.Run(ctx, cfg, server.Options{Logger: logger}); err != nil {
		return err
	}
	logger.Info("bbraft-server stopped")
	return nil
}

// forget runs `bbraft-server node forget`.
func forget(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.LoadForget(ctx, args, os.LookupEnv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(os.Stdout, forgetUsage)
			return nil
		}
		return err
	}
	return server.ForgetNode(ctx, cfg, slog.New(slog.NewJSONHandler(os.Stderr, nil)))
}

// poolStatus runs `bbraft-server pool status`.
func poolStatus(args []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	cfg, err := config.LoadPoolStatus(ctx, args, os.LookupEnv)
	if err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(os.Stdout, poolStatusUsage)
			return nil
		}
		return err
	}
	return server.PoolStatus(ctx, cfg, os.Stdout)
}
