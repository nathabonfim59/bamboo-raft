package server

// What a failed server integration test prints, so that its cause can be read
// from the output alone. The helpers are exported for the tests of package
// server_test.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/db/dbtest"
	"github.com/nathabonfim59/bamboo-raft/internal/nodefake"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// serverFlakeSecret matches text that could carry a credential.
var serverFlakeSecret = regexp.MustCompile(`(?i)secret|passw|token|key=`)

// serverFlakeTailLines is how much of the end of a log a failure prints.
const serverFlakeTailLines = 40

// ServerFlakeTail returns the last serverFlakeTailLines lines of log without
// those that could carry a credential, and how many of them it dropped.
func ServerFlakeTail(log string) (tail string, dropped int) {
	lines := strings.Split(strings.TrimSuffix(log, "\n"), "\n")
	lines = lines[max(0, len(lines)-serverFlakeTailLines):]
	all := len(lines)
	lines = slices.DeleteFunc(lines, serverFlakeSecret.MatchString)
	return strings.Join(lines, "\n"), all - len(lines)
}

// ServerFlakeLogJobs logs the kind, state, attempts and last_error of the
// sandbox's jobs, oldest first. An empty sandboxID asks for every job of the
// store's database that is not done or needed more than one attempt. A job
// that failed for good says why only here: the sandbox row keeps a fixed
// reason.
func ServerFlakeLogJobs(t testing.TB, store *db.Store, sandboxID string) {
	t.Helper()
	// A cleanup calls this too, when the test's context has ended.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 5*time.Second)
	defer cancel()
	rows, err := store.Pool().Query(ctx, `
		SELECT kind, state, attempts, last_error FROM jobs
		WHERE CASE WHEN $1::text = '' THEN state <> 'done' OR attempts > 1 ELSE sandbox_id = $1 END
		ORDER BY created_at, id`, sandboxID)
	if err != nil {
		t.Logf("jobs of %q not read: %s", sandboxID, serverFlakeReason(err))
		return
	}
	defer rows.Close()
	count := 0
	for rows.Next() {
		var (
			kind, state, lastError string
			attempts               int
		)
		if err := rows.Scan(&kind, &state, &attempts, &lastError); err != nil {
			t.Logf("jobs of %q not read: %s", sandboxID, serverFlakeReason(err))
			return
		}
		if serverFlakeSecret.MatchString(lastError) {
			lastError = "(withheld)"
		}
		t.Logf("job %s: state %s, attempts %d, last_error %q", kind, state, attempts, lastError)
		count++
	}
	if err := rows.Err(); err != nil {
		t.Logf("jobs of %q not read: %s", sandboxID, serverFlakeReason(err))
		return
	}
	t.Logf("jobs of %q: %d rows", sandboxID, count)
}

// c9NoBootLeft fails the test when the fake node still boots a VM once the test
// is done. Such a boot goes on when the server and the link are gone, and writes
// under the directory that t.TempDir then removes. Call it before the node's
// link starts, so that it looks after the link ended; node is called then.
func c9NoBootLeft(t *testing.T, node func() *nodefake.Node) {
	t.Helper()
	t.Cleanup(func() {
		list, err := node().ListVMs(context.Background(), &nodev1.ListVMsRequest{})
		if err != nil {
			t.Errorf("list the VMs: %v", err)
			return
		}
		booting := 0
		for _, vm := range list.GetVms() {
			if vm.GetState() == nodev1.VMState_VM_STATE_BOOTING {
				booting++
			}
		}
		if booting != 0 {
			t.Errorf("the node still boots %d VMs after the test", booting)
		}
	})
}

// c9StartNode is startNode(0) with the guard of c9NoBootLeft.
func c9StartNode(e *runEnv) {
	e.t.Helper()
	c9NoBootLeft(e.t, func() *nodefake.Node { return e.node })
	e.startNode(0)
}

// c9Settled waits until the sandbox, read with key, is ready, idle or in error,
// and returns which.
func c9Settled(e *runEnv, key, id string) string {
	e.t.Helper()
	var state string
	e.waitFor(p2snapWait, "sandbox "+id+" ready or in error", func() bool {
		response := e.do(http.MethodGet, "/api/v1/sandboxes/"+id, key, "", nil)
		var got struct {
			Sandbox struct {
				State string `json:"state"`
			} `json:"sandbox"`
		}
		if response.status != http.StatusOK || json.Unmarshal(response.body, &got) != nil {
			return false
		}
		state = got.Sandbox.State
		return state == "ready" || state == "idle" || state == "error"
	})
	return state
}

// c9Ready is c9Settled for a sandbox that must come up.
func c9Ready(e *runEnv, key, id string) {
	e.t.Helper()
	if c9Settled(e, key, id) == "error" {
		ServerFlakeLogJobs(e.t, e.store, id)
		e.t.Fatalf("sandbox %s is in error", id)
	}
}

// serverFlakeReason names a query's failure without the driver's text, which
// can echo connection settings.
func serverFlakeReason(err error) string {
	if refused, ok := errors.AsType[*pgconn.PgError](err); ok {
		return "SQLSTATE " + refused.Code
	}
	return "no answer from the database"
}

// TestServerFlakeTail: the tail is the last lines of the log, and a line that
// could carry a credential is dropped and counted.
func TestServerFlakeTail(t *testing.T) {
	var log strings.Builder
	for i := range serverFlakeTailLines {
		fmt.Fprintf(&log, "line %d\n", i)
	}
	log.WriteString("Client_SECRET x\nPassword refused\nbearer Token x\napi_key=x\nserver: api failed\n")
	tail, dropped := ServerFlakeTail(log.String())
	if dropped != 4 {
		t.Fatalf("dropped %d lines, want 4", dropped)
	}
	lines := strings.Split(tail, "\n")
	if len(lines) != serverFlakeTailLines-4 {
		t.Fatalf("kept %d lines, want %d", len(lines), serverFlakeTailLines-4)
	}
	if lines[0] != "line 5" || lines[len(lines)-1] != "server: api failed" {
		t.Fatalf("the tail runs from %q to %q", lines[0], lines[len(lines)-1])
	}
}

// serverFlakeRecorder keeps what is logged through it.
type serverFlakeRecorder struct {
	testing.TB
	lines []string
}

func (r *serverFlakeRecorder) Logf(format string, args ...any) {
	r.lines = append(r.lines, fmt.Sprintf(format, args...))
}

// TestServerFlakeLogJobs: the dump lists the jobs that had trouble and
// withholds a reason that could carry a credential. It needs PostgreSQL: it
// skips unless BBRAFT_TEST_DATABASE_URL is set.
func TestServerFlakeLogJobs(t *testing.T) {
	store := dbtest.Open(t)
	account, err := store.EnsureAccount(t.Context(), "server-flake-owner")
	if err != nil {
		t.Fatalf("owner account: %v", err)
	}
	for _, row := range []struct {
		state     db.JobState
		attempts  int
		lastError string
	}{
		{db.JobDone, 1, ""}, // went through: not listed
		{db.JobFailed, 5, "sandbox guard unavailable"},
		{db.JobDone, 2, "bad token"},
	} {
		job, err := store.EnqueueJob(t.Context(), db.JobInput{Kind: db.JobProvision, OwnerID: account.ID})
		if err != nil {
			t.Fatalf("enqueue: %v", err)
		}
		if _, err := store.Pool().Exec(t.Context(),
			`UPDATE jobs SET state = $2, attempts = $3, last_error = $4 WHERE id = $1`,
			job.ID, string(row.state), row.attempts, row.lastError); err != nil {
			t.Fatalf("set the job: %v", err)
		}
	}
	got := &serverFlakeRecorder{TB: t}
	ServerFlakeLogJobs(got, store, "")
	want := []string{
		`job sandbox.provision: state failed, attempts 5, last_error "sandbox guard unavailable"`,
		`job sandbox.provision: state done, attempts 2, last_error "(withheld)"`,
		`jobs of "": 2 rows`,
	}
	if !slices.Equal(got.lines, want) {
		t.Fatalf("logged %q, want %q", got.lines, want)
	}
}
