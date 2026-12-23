package config

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
)

// PoolStatus is the configuration of `bbraft-server pool status`: where the
// database is and the pool settings the server loads (the targets and the max
// age). It shares the server's flag names and their BBRAFT_* fallbacks.
type PoolStatus struct {
	// DatabaseURL is a secret: keep it out of logs and errors.
	DatabaseURL string
	// Pool holds -pool.size, -pool.max-age and -pool.interval.
	Pool Pool
	// JSON asks for JSON output (-json).
	JSON bool
}

// LoadPoolStatus parses the arguments after `pool status` with env
// fallbacks. -h/-help returns flag.ErrHelp.
func LoadPoolStatus(ctx context.Context, args []string, env func(string) (string, bool)) (*PoolStatus, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if env == nil {
		env = os.LookupEnv
	}
	fs := flag.NewFlagSet("bbraft-server pool status", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	str := func(name, def string) *string {
		if v, ok := env(envName(name)); ok {
			def = v
		}
		return fs.String(name, def, "")
	}
	urlFile := str("database.url-file", "")
	readPool := poolFlags(str, env)
	asJSON := fs.Bool("json", false, "")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil, err
		}
		return nil, fmt.Errorf("config: pool status: %w", err)
	}
	if fs.NArg() != 0 {
		return nil, fmt.Errorf("config: pool status: unexpected argument %q", fs.Arg(0))
	}
	pool, err := readPool(false)
	if err != nil {
		return nil, err
	}
	url, err := secret("database.url", *urlFile, EnvDatabaseURL, env)
	if err != nil {
		return nil, err
	}
	if url == "" {
		return nil, fmt.Errorf("config: a database URL is required: -database.url-file, BBRAFT_DATABASE_URL_FILE or %s", EnvDatabaseURL)
	}
	return &PoolStatus{DatabaseURL: url, Pool: pool, JSON: *asJSON}, nil
}
