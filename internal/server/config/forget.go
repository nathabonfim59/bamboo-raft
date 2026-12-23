package config

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
)

// Forget is the configuration of `bbraft-server node forget`: which node to
// declare destroyed and where the database is. It shares the server's flag
// names and their BBRAFT_* fallbacks.
type Forget struct {
	// DatabaseURL is a secret: keep it out of logs and errors.
	DatabaseURL string
	// NodeID is the node to forget (-node.id).
	NodeID string
	// NodeLostSeconds is the installation's node-loss grace
	// (-lifecycle.node-lost-seconds): a node up within it is not forgotten.
	NodeLostSeconds int
}

// LoadForget parses the arguments after `node forget` with env fallbacks.
// -h/-help returns flag.ErrHelp.
func LoadForget(ctx context.Context, args []string, env func(string) (string, bool)) (*Forget, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if env == nil {
		env = os.LookupEnv
	}
	fs := flag.NewFlagSet("bbraft-server node forget", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	str := func(name, def string) *string {
		if v, ok := env(envName(name)); ok {
			def = v
		}
		return fs.String(name, def, "")
	}
	urlFile := str("database.url-file", "")
	nodeID := str("node.id", "")
	lost := DefaultNodeLostSeconds
	if v, ok := env(envName("lifecycle.node-lost-seconds")); ok {
		n, err := strconv.Atoi(v)
		if err != nil {
			return nil, fmt.Errorf("config: %s: %q is not an integer", envName("lifecycle.node-lost-seconds"), v)
		}
		lost = n
	}
	lostFlag := fs.Int("lifecycle.node-lost-seconds", lost, "")
	if err := fs.Parse(args); err != nil {
		if err == flag.ErrHelp {
			return nil, err
		}
		return nil, fmt.Errorf("config: node forget: %w", err)
	}
	if fs.NArg() != 0 {
		return nil, fmt.Errorf("config: node forget: unexpected argument %q", fs.Arg(0))
	}
	if *nodeID == "" {
		return nil, fmt.Errorf("config: node forget: -node.id (or %s) is required", envName("node.id"))
	}
	if n := *lostFlag; n != 0 && (n < MinNodeLostSeconds || n > maxRetentionSeconds) {
		return nil, fmt.Errorf("config: lifecycle.node-lost-seconds must be 0 or between %d and %d", MinNodeLostSeconds, maxRetentionSeconds)
	}
	url, err := secret("database.url", *urlFile, EnvDatabaseURL, env)
	if err != nil {
		return nil, err
	}
	if url == "" {
		return nil, fmt.Errorf("config: a database URL is required: -database.url-file, BBRAFT_DATABASE_URL_FILE or %s", EnvDatabaseURL)
	}
	return &Forget{DatabaseURL: url, NodeID: *nodeID, NodeLostSeconds: *lostFlag}, nil
}
