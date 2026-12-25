package api_test

// Quota compat tests: GET /limits and every quota refusal validate against
// api/bbraft-v1.yaml, and the routes that start sandboxes carry the rate limit
// headers.

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"

	"uuid"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/db"
	"github.com/nathabonfim59/bamboo-raft/internal/quota"
)

// quotaCompatReader answers one fixed usage.
type quotaCompatReader struct {
	usage quota.Usage
	err   error
}

func (r quotaCompatReader) QuotaUsage(context.Context, uuid.UUID) (quota.Usage, error) {
	return r.usage, r.err
}

// quotaCompatFork refuses every fork with err, or accepts it.
type quotaCompatFork struct{ err error }

func (f quotaCompatFork) Fork(ctx context.Context, request api.ForkRequest) (api.ForkResult, error) {
	if f.err != nil {
		return api.ForkResult{}, f.err
	}
	return forkCompatAdmission{}.Fork(ctx, request)
}

// quotaCompatLimited is an account with 2 of 3 starts a minute used.
func quotaCompatLimited() quota.Usage {
	return quota.Usage{
		Profile: quota.Profile{
			Name: "team", ActiveSandboxes: 5, StartsPerMinute: 3, StartsPerDay: new(40),
			MachineTypes: []string{"small", "default"}, MaxTTLSeconds: new(7200), MaxSnapshots: new(9),
		},
		Active:    2,
		StartAges: []time.Duration{time.Second, 2 * time.Second},
	}
}

// quotaCompatUnlimited is an account without limits.
func quotaCompatUnlimited() quota.Usage {
	return quota.Usage{Profile: quota.Profile{Name: quota.UnlimitedName, Unlimited: true}, Active: 4}
}

func quotaCompatLimits(t *testing.T, reader api.QuotaReader) *api.Limits {
	t.Helper()
	// Every request here is personal: no org, header or active wallet.
	people := orgsFakeNew()
	people.personWithID(uuid.MustParse(coreCompatOwner), "limits-owner")
	wallets, err := api.NewWalletResolver(api.WalletOptions{Store: people})
	if err != nil {
		t.Fatal(err)
	}
	limits, err := api.NewLimits(api.LimitsOptions{Store: reader, Wallets: wallets})
	if err != nil {
		t.Fatal(err)
	}
	return limits
}

// quotaCompatGetLimits serves GET /limits through its registered route.
func quotaCompatGetLimits(t *testing.T, reader api.QuotaReader, owner string) *httptest.ResponseRecorder {
	t.Helper()
	mux := http.NewServeMux()
	api.RegisterLimits(mux, quotaCompatLimits(t, reader))
	recorder := httptest.NewRecorder()
	mux.ServeHTTP(recorder, coreCompatRequest(http.MethodGet, api.PathLimits, "", owner))
	return recorder
}

// quotaCompatDecode reads a recorded /limits body.
func quotaCompatDecode(t *testing.T, recorder *httptest.ResponseRecorder) (api.LimitsResponse, map[string]any) {
	t.Helper()
	var typed api.LimitsResponse
	var raw map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &typed); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &raw); err != nil {
		t.Fatal(err)
	}
	return typed, raw
}

func TestLimitsCompat(t *testing.T) {
	validators := coreCompatValidators(t)
	if !validators[0].HasOperation(http.MethodGet, api.PathLimits) {
		t.Fatalf("api/bbraft-v1.yaml missing GET %s", api.PathLimits)
	}

	t.Run("limited", func(t *testing.T) {
		recorder := quotaCompatGetLimits(t, quotaCompatReader{usage: quotaCompatLimited()}, coreCompatOwner)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		got, raw := quotaCompatDecode(t, recorder)
		if got.Unlimited || !got.CanStart || got.StartBlockedReason != nil || got.BillingStatus != "active" ||
			got.ActiveSandboxes != 2 || got.MaxActiveSandboxes != 5 || got.MaxCreationRequestsPerMinute != 3 {
			t.Errorf("limits = %+v", got)
		}
		if m := got.Starts.Minute; m == nil || *m != (api.StartWindow{Limit: 3, Used: 2, Remaining: 1}) {
			t.Errorf("minute = %+v", m)
		}
		if d := got.Starts.Day; d == nil || *d != (api.StartWindow{Limit: 40, Used: 2, Remaining: 38}) {
			t.Errorf("day = %+v", d)
		}
		if got.Starts.Hour != nil || got.CurrentLimits.CreationRequestsPerHour != nil {
			t.Errorf("an unlimited hour reports %+v", got.Starts.Hour)
		}
		var available []string
		for _, m := range got.MachineTypes {
			if m.Available {
				available = append(available, m.Type)
			} else if m.Reason == nil {
				t.Errorf("%s is blocked without a reason", m.Type)
			}
		}
		if !slices.Equal(available, []string{"small", "default"}) || len(got.MachineTypes) != 4 {
			t.Errorf("available types = %v of %d", available, len(got.MachineTypes))
		}
		if got.MaxTTLSeconds == nil || *got.MaxTTLSeconds != 7200 {
			t.Errorf("maxTtlSeconds = %v, want 7200", got.MaxTTLSeconds)
		}
		if got.MaxSnapshots == nil || *got.MaxSnapshots != 9 {
			t.Errorf("maxSnapshots = %v, want 9", got.MaxSnapshots)
		}
		if wallet, ok := raw["wallet"]; !ok || wallet != nil {
			t.Errorf("wallet = %v (present %v), want null", wallet, ok)
		}
	})

	for _, tc := range []struct {
		name   string
		active int
		ages   []time.Duration
	}{
		{name: "at the active cap", active: 5},
		{name: "out of starts", ages: []time.Duration{time.Second, time.Second, time.Second}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usage := quotaCompatLimited()
			usage.Active, usage.StartAges = tc.active, tc.ages
			recorder := quotaCompatGetLimits(t, quotaCompatReader{usage: usage}, coreCompatOwner)
			coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
			if got, _ := quotaCompatDecode(t, recorder); got.CanStart || got.StartBlockedReason == nil {
				t.Errorf("canStart = %v, reason %v", got.CanStart, got.StartBlockedReason)
			}
		})
	}

	t.Run("unlimited", func(t *testing.T) {
		recorder := quotaCompatGetLimits(t, quotaCompatReader{usage: quotaCompatUnlimited()}, coreCompatOwner)
		coreCompatAssert(t, validators, "limits", http.StatusOK, recorder)
		got, raw := quotaCompatDecode(t, recorder)
		if !got.Unlimited || !got.CanStart || got.ActiveSandboxes != 4 || got.MaxActiveSandboxes != api.NoLimit ||
			!got.Starts.Unlimited || got.Starts.Minute != nil || got.Starts.Hour != nil || got.Starts.Day != nil ||
			got.StartLimits != nil {
			t.Errorf("limits = %+v", got)
		}
		for _, m := range got.MachineTypes {
			if !m.Available {
				t.Errorf("%s is blocked on an unlimited account", m.Type)
			}
		}
		if got.MaxTTLSeconds != nil || got.MaxSnapshots != nil {
			t.Errorf("unlimited caps = %v, %v, want null", got.MaxTTLSeconds, got.MaxSnapshots)
		}
		if wallet, ok := raw["wallet"]; !ok || wallet != nil {
			t.Errorf("wallet = %v (present %v), want null", wallet, ok)
		}
		for _, member := range []string{"maxTtlSeconds", "maxSnapshots"} {
			if value, ok := raw[member]; !ok || value != nil {
				t.Errorf("%s = %v (present %v), want null", member, value, ok)
			}
		}
	})

	t.Run("401", func(t *testing.T) {
		recorder := quotaCompatGetLimits(t, quotaCompatReader{}, "")
		coreCompatAssert(t, validators, "limits", http.StatusUnauthorized, recorder)
	})
	t.Run("500", func(t *testing.T) {
		recorder := quotaCompatGetLimits(t, quotaCompatReader{err: errors.New("storage fault")}, coreCompatOwner)
		coreCompatAssert(t, validators, "limits", http.StatusInternalServerError, recorder)
	})
}

// quotaCompatStartRoute is one route that starts a sandbox, with its
// admission answering err.
type quotaCompatStartRoute struct {
	operation string
	serve     func(t *testing.T, reader api.QuotaReader, err error) *httptest.ResponseRecorder
}

func quotaCompatStartRoutes() []quotaCompatStartRoute {
	sandbox := coreCompatSandbox()
	archived := lifecycleCompatSandbox()
	return []quotaCompatStartRoute{
		{"create", func(t *testing.T, reader api.QuotaReader, err error) *httptest.ResponseRecorder {
			handlers := coreCompatHandlers(t, &coreCompatStore{},
				coreCompatAdmission{result: api.AdmissionResult{Sandbox: sandbox}, err: err})
			handlers = quotaCompatLimits(t, reader).StartLimitHeaders(handlers)
			return coreCompatServe(handlers.CreateSandbox,
				coreCompatRequest(http.MethodPost, api.PathSandboxes, `{}`, coreCompatOwner))
		}},
		{"resume", func(t *testing.T, reader api.QuotaReader, err error) *httptest.ResponseRecorder {
			store := &lifecycleCompatStore{
				sandbox: func(context.Context, uuid.UUID, string) (db.Sandbox, error) {
					return archived, nil
				},
				stopOp: func(context.Context, uuid.UUID, string, string) (db.StopOperation, error) {
					return lifecycleCompatStop(), nil
				},
			}
			resumed := archived
			resumed.State = db.StateProvisioning
			handlers := lifecycleCompatHandlers(t, store,
				lifecycleCompatResume{result: api.ResumeResult{Sandbox: resumed}, err: err})
			handlers = quotaCompatLimits(t, reader).StartLimitHeaders(handlers)
			request := lifecycleCompatPath(coreCompatRequest(http.MethodPost, api.PathSandboxResume, "", coreCompatOwner), archived.ID, "")
			return coreCompatServe(handlers.ResumeSandbox, request)
		}},
		{"fork", func(t *testing.T, reader api.QuotaReader, err error) *httptest.ResponseRecorder {
			fork, newErr := api.NewForkHandler(api.ForkOptions{
				Store: forkCompatStore{}, Admission: quotaCompatFork{err: err}, ObjectStore: true,
			})
			if newErr != nil {
				t.Fatal(newErr)
			}
			handlers := quotaCompatLimits(t, reader).StartLimitHeaders(api.Handlers{ForkSandbox: fork})
			return coreCompatServe(handlers.ForkSandbox, forkCompatRequest(forkTestOwner))
		}},
	}
}

// TestStartRoutesQuotaCompat drives create, resume and fork through every
// quota outcome.
func TestStartRoutesQuotaCompat(t *testing.T) {
	validators := coreCompatValidators(t)
	const policy = `"starts-minute";q=3;w=60, "starts-day";q=40;w=86400`
	const limit = `"starts-minute";r=1;t=60`
	for _, route := range quotaCompatStartRoutes() {
		for _, tc := range []struct {
			name       string
			err        error
			status     int
			code       string
			retryAfter string
			headers    bool
		}{
			{name: "accepted", status: http.StatusAccepted, headers: true},
			{
				name: "start window", err: &quota.Refusal{Kind: quota.KindStarts, Window: "minute", Limit: 3, RetryAfter: 14500 * time.Millisecond, Message: "slow down"},
				status: http.StatusTooManyRequests, code: apierr.CodeRateLimited, retryAfter: "15", headers: true,
			},
			{
				name: "active cap", err: &quota.Refusal{Kind: quota.KindActive, Limit: 5, RetryAfter: quota.ActiveRetryAfter, Message: "full"},
				status: http.StatusTooManyRequests, code: apierr.CodeLimitReached, retryAfter: "30", headers: true,
			},
			{
				name: "wrapped refusal", err: fmt.Errorf("admit: %w", &quota.Refusal{Kind: quota.KindActive, RetryAfter: quota.ActiveRetryAfter, Message: "full"}),
				status: http.StatusTooManyRequests, code: apierr.CodeLimitReached, retryAfter: "30", headers: true,
			},
			{
				name: "member cap", err: &quota.Refusal{Kind: quota.KindMember, Limit: 2, RetryAfter: quota.ActiveRetryAfter, Message: "your share is used"},
				status: http.StatusTooManyRequests, code: apierr.CodeMemberLimitReached, retryAfter: "30", headers: true,
			},
			{
				name: "machine type", err: &quota.Refusal{Kind: quota.KindMachineType, Message: "not that size"},
				status: http.StatusForbidden, code: apierr.CodeMachineClassPlanRequired,
			},
			{
				name: "TTL", err: &quota.Refusal{Kind: quota.KindTTL, Limit: 60, Message: "too long"},
				status: http.StatusBadRequest, code: apierr.CodeTTLLimitExceeded,
			},
		} {
			t.Run(route.operation+"/"+tc.name, func(t *testing.T) {
				recorder := route.serve(t, quotaCompatReader{usage: quotaCompatLimited()}, tc.err)
				coreCompatAssert(t, validators, route.operation, tc.status, recorder)
				quotaCompatCode(t, recorder, tc.code)
				if got := recorder.Header().Get("Retry-After"); got != tc.retryAfter {
					t.Errorf("Retry-After = %q, want %q", got, tc.retryAfter)
				}
				wantPolicy, wantLimit := "", ""
				if tc.headers {
					wantPolicy, wantLimit = policy, limit
				}
				if got := recorder.Header().Get(quota.HeaderPolicy); got != wantPolicy {
					t.Errorf("%s = %q, want %q", quota.HeaderPolicy, got, wantPolicy)
				}
				if got := recorder.Header().Get(quota.HeaderLimit); got != wantLimit {
					t.Errorf("%s = %q, want %q", quota.HeaderLimit, got, wantLimit)
				}
			})
		}
		for name, reader := range map[string]api.QuotaReader{
			"unlimited account sends no headers": quotaCompatReader{usage: quotaCompatUnlimited()},
			"a failed usage read keeps the 202":  quotaCompatReader{err: errors.New("storage fault")},
		} {
			t.Run(route.operation+"/"+name, func(t *testing.T) {
				recorder := route.serve(t, reader, nil)
				coreCompatAssert(t, validators, route.operation, http.StatusAccepted, recorder)
				if recorder.Header().Get(quota.HeaderPolicy) != "" || recorder.Header().Get(quota.HeaderLimit) != "" {
					t.Errorf("headers = %v", recorder.Header())
				}
			})
		}
	}
}

// quotaCompatCode checks the error code of a recorded body; an empty code
// expects no check.
func quotaCompatCode(t *testing.T, recorder *httptest.ResponseRecorder, code string) {
	t.Helper()
	if code == "" {
		return
	}
	var body struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.Code != code {
		t.Errorf("code = %q, want %q", body.Code, code)
	}
}

func TestSavedSnapshotQuotaCompat(t *testing.T) {
	store := &snapshotCompatStore{accept: func(context.Context, db.AcceptSnapshotSaveParams) (db.SavedSnapshot, error) {
		return db.SavedSnapshot{}, &quota.Refusal{Kind: quota.KindSnapshots, Limit: 1, RetryAfter: quota.ActiveRetryAfter, Message: "full"}
	}}
	recorder := snapshotCompatServe(snapshotCompatMux(t, store), coreCompatRequest(http.MethodPost,
		"/api/v1/saved-snapshots", `{"sandboxId":"bx_23456789","name":"web"}`, coreCompatOwner))
	coreCompatAssert(t, coreCompatValidators(t), "saveSavedSnapshot", http.StatusTooManyRequests, recorder)
	quotaCompatCode(t, recorder, apierr.CodeLimitReached)
	if got := recorder.Header().Get("Retry-After"); got != "30" {
		t.Errorf("Retry-After = %q, want 30", got)
	}
}

func TestUpdateTTLQuotaCompat(t *testing.T) {
	store := &lifecycleCompatStore{patch: func(context.Context, db.PatchSandboxParams) (db.Sandbox, error) {
		return db.Sandbox{}, &quota.Refusal{Kind: quota.KindTTL, Limit: 600, Message: "too long"}
	}}
	handlers := lifecycleCompatHandlers(t, store, lifecycleCompatResume{})
	request := lifecycleCompatPath(coreCompatRequest(http.MethodPatch, api.PathSandbox, `{"ttlSeconds":900}`, coreCompatOwner), "bx_23456789", "")
	request.Header.Set("Content-Type", "application/json")
	recorder := coreCompatServe(handlers.UpdateSandbox, request)
	coreCompatAssert(t, coreCompatValidators(t), "update", http.StatusBadRequest, recorder)
	quotaCompatCode(t, recorder, apierr.CodeTTLLimitExceeded)
}
