// Package version is set at build time (Makefile LDFLAGS).
package version

// Version is the git describe of the build, or "dev".
var Version = "dev"

// Requested reports whether a command line (without the program name) asks
// only for the version: a single -version or --version. Daemons check it
// before reading flags or the environment, so it never starts anything and
// has no BBRAFT_* fallback.
func Requested(args []string) bool {
	return len(args) == 1 && (args[0] == "-version" || args[0] == "--version")
}
