package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// quotaFailure maps a refused admission in err to its API error, or returns nil
// when err holds none. A person who is no member of the org wallet any more is
// 403 not_org_member. Of the quota refusals, a start window answers 429 rate_limited, the active
// sandbox and saved snapshot caps 429 limit_reached, the cap of an org member
// 429 member_limit_reached, a machine type the profile does not allow 403, and
// an auto-stop it does not allow 400. Every 429 carries Retry-After.
func quotaFailure(err error) *apierr.Error {
	if errors.Is(err, db.ErrNotOrgMember) {
		return notOrgMember()
	}
	refusal, ok := errors.AsType[*quota.Refusal](err)
	if !ok {
		return nil
	}
	switch refusal.Kind {
	case quota.KindStarts:
		return quotaTooMany(apierr.CodeRateLimited, refusal).WithDetail("window", refusal.Window)
	case quota.KindActive, quota.KindSnapshots:
		return quotaTooMany(apierr.CodeLimitReached, refusal)
	case quota.KindMember:
		return quotaTooMany(apierr.CodeMemberLimitReached, refusal)
	case quota.KindMachineType:
		return apierr.New(http.StatusForbidden, apierr.CodeMachineClassPlanRequired, refusal.Message)
	case quota.KindTTL:
		return apierr.New(http.StatusBadRequest, apierr.CodeTTLLimitExceeded, refusal.Message).
			WithDetail("maxTtlSeconds", refusal.Limit)
	}
	return coreInternal()
}

// quotaTooMany is the 429 of one refusal.
func quotaTooMany(code string, refusal *quota.Refusal) *apierr.Error {
	retry := quota.Seconds(refusal.RetryAfter)
	out := apierr.New(http.StatusTooManyRequests, code, refusal.Message).
		WithDetail("limit", refusal.Limit).
		RetryAfterSeconds(retry)
	out.RetryAfter = retry
	return out
}

// QuotaReader reads what an account uses of its quota profile.
type QuotaReader interface {
	QuotaUsage(ctx context.Context, owner uuid.UUID) (quota.Usage, error)
}

// StartLimitHeaders wraps the routes of h that start a sandbox (create, resume
// and fork) so their successful and 429 answers carry the account's
// RateLimit-Policy and RateLimit headers, as they stand after the request. An
// account without start limits gets neither.
func (l *Limits) StartLimitHeaders(h Handlers) Handlers {
	h.CreateSandbox = l.withStartHeaders(h.CreateSandbox)
	h.ResumeSandbox = l.withStartHeaders(h.ResumeSandbox)
	h.ForkSandbox = l.withStartHeaders(h.ForkSandbox)
	return h
}

// withStartHeaders wraps one handler; a nil one stays nil, so its route stays
// unregistered.
func (l *Limits) withStartHeaders(next http.HandlerFunc) http.HandlerFunc {
	if next == nil {
		return nil
	}
	return func(w http.ResponseWriter, r *http.Request) {
		owner, apiErr := coreOwner(r)
		if apiErr != nil {
			next(w, r)
			return
		}
		next(&startHeaderWriter{ResponseWriter: w, ctx: r.Context(), limits: l, owner: owner}, r)
	}
}

// startHeaderWriter adds the start limit headers just before the status line,
// when the work the handler did is already committed.
type startHeaderWriter struct {
	http.ResponseWriter
	ctx    context.Context
	limits *Limits
	owner  uuid.UUID
	wrote  bool
}

// WriteHeader implements [http.ResponseWriter].
func (w *startHeaderWriter) WriteHeader(status int) {
	if !w.wrote {
		w.wrote = true
		if status/100 == 2 || status == http.StatusTooManyRequests {
			usage, err := w.limits.store.QuotaUsage(w.ctx, w.owner)
			if err != nil {
				// The headers are advice: the answer goes out without them.
				w.limits.logger.LogAttrs(w.ctx, slog.LevelWarn, "api: start limit headers failed",
					slog.String("error", coreErrorName(err)))
			} else {
				usage.SetHeaders(w.Header())
			}
		}
	}
	w.ResponseWriter.WriteHeader(status)
}

// Write implements [http.ResponseWriter].
func (w *startHeaderWriter) Write(b []byte) (int, error) {
	if !w.wrote {
		w.WriteHeader(http.StatusOK)
	}
	return w.ResponseWriter.Write(b)
}

// Unwrap lets [http.ResponseController] reach the underlying writer.
func (w *startHeaderWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }
