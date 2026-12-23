package lifecycle

// A guest agent from before ApplyEnvironment, on a node that has it. Such a VM
// comes from a snapshot of an old image. Its variables go with each call (see
// Store.SandboxCallEnv), its secret files are reported as not supported, and a
// scrub runs as a command while the ingress is held.

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// errOldGuestScrub means that the command ran and something is still there.
var errOldGuestScrub = errors.New("lifecycle: the scrub command failed")

// resultNotSupported is the result of a secret file an old guest cannot get.
const resultNotSupported = "not_supported"

const (
	// oldGuestScrubEnv carries the paths, each ended by NUL, in base64: they can
	// hold any byte but NUL, and no shell ever reads them as text.
	oldGuestScrubEnv = "BBRAFT_SCRUB"
	// oldGuestScrubBytes bounds the paths of one command. One variable is at most
	// 128 KiB, in base64.
	oldGuestScrubBytes = 64 << 10
)

// oldGuestScrubScript removes what ApplyEnvironment's scrub removes. It runs as
// root, so that nothing is hidden from it, and without the startup files of the
// disk it cleans. Each path gets its parent directory resolved first: one that
// leaves the home directory is left alone, as on the node. `-L` or `-e` is what
// lstat sees: a dangling link is still there.
const oldGuestScrubScript = `
set -u
home=$(cd -P -- "$1" && pwd) || exit 91
scrub() (
	case $1 in
	/*) exit 0 ;;
	*/*) dir=${1%/*} name=${1##*/} ;;
	*) dir=. name=$1 ;;
	esac
	case $name in ""|.|..) exit 0 ;; esac
	cd -P -- "$home" || exit 92
	[ -d "./$dir" ] || exit 0
	cd -P -- "./$dir" || exit 92
	case $PWD/ in "$home"/*) ;; *) exit 0 ;; esac
	[ -L "./$name" ] || [ -e "./$name" ] || exit 0
	[ ! -L "./$name" ] && [ -d "./$name" ] && exit 0
	rm -f -- "$name"
	[ ! -L "./$name" ] && [ ! -e "./$name" ]
)
status=0
scrub .git-credentials || status=93
scrub .config/gh/hosts.yml || status=93
for key in "$home"/.ssh/id_*; do
	scrub ".ssh/${key##*/}" || status=93
done
while IFS= read -r -d "" path; do
	scrub "$path" || status=93
done < <(printf %s "$2" | base64 -d)
[ $status = 0 ] && echo ` + oldGuestScrubbed + `
exit $status
`

// oldGuestScrubbed is what the script prints at its end. The login shell that
// starts it reads the disk's profile first, which can exit with 0 before it.
const oldGuestScrubbed = "bbraft-scrubbed"

// oldGuestScrubCommand hands the script to a root shell. Neither the command nor
// the script holds a path.
const oldGuestScrubCommand = `exec /usr/bin/sudo -n /bin/bash --noprofile --norc -c ` +
	`"$BBRAFT_SCRIPT" scrub /home/user "$` + oldGuestScrubEnv + `"`

// notSupported reports every secret file of the plan.
func notSupported(plan db.EnvironmentPlan) []db.SetupResult {
	var out []db.SetupResult
	for _, f := range plan.Files {
		out = append(out, db.SetupResult{Path: f.Path, Reason: resultNotSupported})
	}
	return out
}

// scrubOldGuest removes credentials and paths from the home directory of a VM and
// checks that they are gone. Its errors name no path.
func scrubOldGuest(ctx context.Context, client NodeClient, sandboxID string, paths []string) error {
	for first := true; first || len(paths) > 0; first = false {
		var list []byte
		n := 0
		for n < len(paths) && (n == 0 || len(list)+len(paths[n]) < oldGuestScrubBytes) {
			list = append(append(list, paths[n]...), 0)
			n++
		}
		paths = paths[n:]
		if err := execOldGuest(ctx, client, sandboxID, map[string]string{
			"BBRAFT_SCRIPT":  oldGuestScrubScript,
			oldGuestScrubEnv: base64.StdEncoding.EncodeToString(list),
		}); err != nil {
			return err
		}
	}
	return nil
}

// execOldGuest runs the scrub command. Its output can name a path and goes
// nowhere; only the script's last line is looked for.
func execOldGuest(ctx context.Context, client NodeClient, sandboxID string, env map[string]string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := client.Exec(ctx, &nodev1.ExecRequest{
		SandboxId:      sandboxID,
		Command:        oldGuestScrubCommand,
		Env:            env,
		TimeoutSeconds: uint32(environmentApplyTimeout.Seconds()),
	})
	if err != nil {
		return err
	}
	var tail []byte
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return fmt.Errorf("%w: no exit status", errOldGuestScrub)
		}
		if err != nil {
			return err
		}
		tail = append(tail, ev.GetStdout()...)
		tail = tail[max(0, len(tail)-len(oldGuestScrubbed)-1):]
		if exit := ev.GetExit(); exit != nil {
			if exit.ExitCode == nil || exit.GetExitCode() != 0 || string(tail) != oldGuestScrubbed+"\n" {
				return errOldGuestScrub
			}
			return nil
		}
	}
}
