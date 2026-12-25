package db

// The account's agent activity (migration 00042's prompt_runs): per harness the
// prompts of the last 30 days and the prompts running now, over the sandboxes
// GET /sandboxes lists for the owner (live, not deleted). Only prompt runs
// count: a steer is a command and an interrupt too, and a continuation the
// agent server runs itself makes no prompt run.

import (
	"context"
	"strconv"
	"strings"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/agentwire"
)

// Bounds of [Store.AgentActivityOf].
const (
	// AgentActivityDays is the window of the counts.
	AgentActivityDays = 30
	// AgentActivityPreviewChars is how many characters of a running prompt
	// the activity shows.
	AgentActivityPreviewChars = 80
	// MaxAgentActivityWorking bounds the running prompts listed.
	MaxAgentActivityWorking = 500
)

// AgentActivityHarness is one harness's row of the activity.
type AgentActivityHarness struct {
	Provider agentwire.Provider
	// Working is its prompts running now.
	Working int
	// Sandboxes is the sandboxes it ran a prompt in since the window start.
	Sandboxes int
	// Prompts is its prompts since the window start.
	Prompts int
	// LastUsedAt is when its newest prompt was sent.
	LastUsedAt time.Time
}

// AgentWorkingPrompt is a prompt running now.
type AgentWorkingPrompt struct {
	SandboxID   string
	SandboxName string
	Provider    agentwire.Provider
	PromptID    string
	// Prompt is the first [AgentActivityPreviewChars] characters (not bytes).
	Prompt string
	// StartedAt is when the prompt was sent.
	StartedAt time.Time
}

// AgentActivity is the answer of [Store.AgentActivityOf].
type AgentActivity struct {
	// Since is the window start: prompts sent at or after it count.
	Since time.Time
	// Harnesses is most recently used first.
	Harnesses []AgentActivityHarness
	// Working is the running prompts, newest first.
	Working []AgentWorkingPrompt
}

// AgentActivityOf reads the owner's agent activity as of now, over the
// sandboxes of scope.
func (s *Store) AgentActivityOf(ctx context.Context, owner uuid.UUID, scope SandboxScope, now time.Time) (AgentActivity, error) {
	out := AgentActivity{
		Since:     now.AddDate(0, 0, -AgentActivityDays).UTC(),
		Harnesses: []AgentActivityHarness{},
		Working:   []AgentWorkingPrompt{},
	}
	// scoped adds the scope's conditions after a query's own arguments.
	scoped := func(args *[]any) string {
		var sql strings.Builder
		for _, condition := range scope.conditions("s.", func(arg any) string {
			*args = append(*args, arg)
			return "$" + strconv.Itoa(len(*args))
		}) {
			sql.WriteString(" AND " + condition)
		}
		return sql.String()
	}
	args := []any{owner, out.Since}
	within := scoped(&args)
	rows, err := s.pool.Query(ctx, `
		SELECT r.provider,
		       count(*) FILTER (WHERE r.status = 'running'),
		       count(DISTINCT r.sandbox_id),
		       count(*),
		       max(r.created_at)
		FROM prompt_runs r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.owner_id = $1 AND s.deleted_at IS NULL AND r.created_at >= $2`+within+`
		GROUP BY r.provider
		ORDER BY max(r.created_at) DESC, r.provider`, args...)
	if err != nil {
		return AgentActivity{}, fmtError("read agent activity", err)
	}
	defer rows.Close()
	for rows.Next() {
		var h AgentActivityHarness
		var provider string
		if err := rows.Scan(&provider, &h.Working, &h.Sandboxes, &h.Prompts, &h.LastUsedAt); err != nil {
			return AgentActivity{}, fmtError("scan agent activity", err)
		}
		h.Provider = agentwire.Provider(provider)
		out.Harnesses = append(out.Harnesses, h)
	}
	if err := rows.Err(); err != nil {
		return AgentActivity{}, fmtError("read agent activity", err)
	}
	rows.Close()

	args = []any{owner, out.Since, AgentActivityPreviewChars, MaxAgentActivityWorking}
	within = scoped(&args)
	work, err := s.pool.Query(ctx, `
		SELECT r.sandbox_id, s.name, r.provider, r.id, left(r.prompt, $3), r.created_at
		FROM prompt_runs r
		JOIN sandboxes s ON s.id = r.sandbox_id AND s.owner_id = r.owner_id
		WHERE r.owner_id = $1 AND s.deleted_at IS NULL AND r.created_at >= $2 AND r.status = 'running'`+within+`
		ORDER BY r.created_at DESC, r.id DESC
		LIMIT $4`, args...)
	if err != nil {
		return AgentActivity{}, fmtError("read working prompts", err)
	}
	defer work.Close()
	for work.Next() {
		var w AgentWorkingPrompt
		var provider string
		if err := work.Scan(&w.SandboxID, &w.SandboxName, &provider, &w.PromptID, &w.Prompt, &w.StartedAt); err != nil {
			return AgentActivity{}, fmtError("scan working prompts", err)
		}
		w.Provider = agentwire.Provider(provider)
		out.Working = append(out.Working, w)
	}
	if err := work.Err(); err != nil {
		return AgentActivity{}, fmtError("read working prompts", err)
	}
	return out, nil
}
