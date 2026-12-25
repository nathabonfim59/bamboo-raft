// Package apierr holds the v1 response envelopes, the error
// code table and the request id middleware.
//
// Every /api/v1 answer is one JSON envelope. Success is
// {"ok":true,"type":<discriminator>,...}. An error is
//
//	{"ok":false,"type":"sandbox.error","status":<n>,"code":<code>,
//	 "message":<text>,"error":{"code","message","status","details"?},
//	 "requestId":"req_..."}
//
// exactly as the pinned spec's ErrorEnvelope requires.
package apierr

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"net/http"
	"strconv"
)

// The API error codes. Codes are
// strings on the wire; the constants keep the table in one place.
const (
	CodeInvalidJSON             = "invalid_json"
	CodeInvalidTimeout          = "invalid_timeout"
	CodeInvalidPath             = "invalid_path"
	CodeInvalidEnv              = "invalid_env"
	CodeInvalidQuery            = "invalid_query"
	CodeInvalidName             = "invalid_name"
	CodeUnknownEnvironment      = "unknown_environment"
	CodeMachineNotRunning       = "machine_not_running"
	CodeUnauthorized            = "unauthorized"
	CodeForbidden               = "forbidden"
	CodeOrgSuspended            = "org_suspended"
	CodeNotFound                = "not_found"
	CodeSnapshotNotFound        = "snapshot_not_found"
	CodeSandboxStarting         = "sandbox_starting"
	CodeSandboxNotReady         = "sandbox_not_ready"
	CodeSandboxResuming         = "sandbox_resuming"
	CodeSandboxStopping         = "sandbox_stopping"
	CodeSandboxRunningStopFirst = "sandbox_running_stop_first"
	CodeSnapshotsDisabled       = "snapshots_disabled"
	// CodeMemorySnapshotsDisabled and CodeMemoryNotAllowed are the 409 of a
	// suspend the server will never do (extension POST .../suspend).
	CodeMemorySnapshotsDisabled = "memory_snapshots_disabled"
	CodeMemoryNotAllowed        = "memory_not_allowed"
	CodeSnapshotDataExpired     = "snapshot_data_expired"
	CodeResumeFailed            = "resume_failed"
	CodeSnapshotCompacted       = "snapshot_compacted"
	CodeIdempotencyInProgress   = "idempotency_in_progress"
	CodeIdempotencyKeyReused    = "idempotency_key_reused"
	CodeFileTooLarge            = "file_too_large"
	CodeRateLimited             = "rate_limited"
	CodeLimitReached            = "limit_reached"
	CodeMemberLimitReached      = "member_limit_reached"
	CodeIPRateLimitExceeded     = "IP_RATE_LIMIT_EXCEEDED"
	CodeSandboxDirectFailed     = "sandbox_direct_failed"
	CodeNoReadyMachine          = "no_ready_machine"
	CodeOutOfCapacity           = "out_of_capacity"
	CodeSSHHostKeyUnavailable   = "ssh_host_key_unavailable"
	CodeInternal                = "http_500"
	// CodeConflict is the generic 409 fallback for ALREADY_EXISTS and
	// defensive conflicts.
	CodeConflict = "conflict"
	// CodeSaveInProgress reports a concurrent save of the same snapshot
	// name; the snapshot worker uses it.
	CodeSaveInProgress = "save_in_progress"
	// CodeCountRequiresFrom reports a create `count` above one without
	// `from`. The pinned spec answers 400.
	CodeCountRequiresFrom = "count_requires_from"
	// CodeCountWithFailFast reports `count` together with `failFast`. The
	// pinned spec answers 400.
	CodeCountWithFailFast = "count_with_fail_fast"
	// CodeHostingDisabled reports a request to host a port on a server with
	// no edge domain. It answers 409.
	CodeHostingDisabled = "hosting_disabled"
	// CodeInvalidHostedPorts reports a bad or duplicate hostedPorts entry, or
	// more hosted ports than a sandbox can hold. It answers 400.
	CodeInvalidHostedPorts = "invalid_hosted_ports"
	// CodeCountWithHostedPorts reports `count` together with `hostedPorts`.
	CodeCountWithHostedPorts = "count_with_hosted_ports"
	// CodeFailFastWithHostedPorts reports `failFast` together with
	// `hostedPorts`.
	CodeFailFastWithHostedPorts = "fail_fast_with_hosted_ports"
	// CodeInvalidPort reports a port path segment outside 1..65535.
	CodeInvalidPort = "invalid_port"
	// CodeHostedPortNotFound reports a port that was never hosted on the
	// sandbox. It answers 404.
	CodeHostedPortNotFound = "hosted_port_not_found"
	// CodePortNotHosted reports a port that is not hosted on the sandbox, on
	// the v1 DELETE /sandboxes/{sandboxId}/ports/{port}. It answers 404; the
	// extension route keeps [CodeHostedPortNotFound].
	CodePortNotHosted = "port_not_hosted"
	// CodeDesktopUnavailable reports a sandbox whose node or image has no
	// desktop. It answers 409.
	CodeDesktopUnavailable = "desktop_unavailable"
	// CodeBrowserViewUnsupported reports a node that cannot run the
	// browser-only view (it would show the full desktop). It answers 409.
	CodeBrowserViewUnsupported = "browser_view_unsupported"
	// CodeInvalidChromeProfileDir reports a chromeProfileDir the browser-only
	// view refuses. It answers 400.
	CodeInvalidChromeProfileDir = "invalid_chrome_profile_dir"
	// CodeInvalidProtocol reports a raw port protocol other than tcp or udp.
	// It answers 400.
	CodeInvalidProtocol = "invalid_protocol"
	// CodeTooManyPorts reports one more raw port than a sandbox can hold. It
	// answers 400.
	CodeTooManyPorts = "too_many_ports"
	// CodeRawPortsUnavailable reports a sandbox on a node that cannot publish
	// raw ports. It answers 409.
	CodeRawPortsUnavailable = "raw_ports_unavailable"
	// CodeInvalidURL reports a webhook URL that may not be registered. It
	// answers 400.
	CodeInvalidURL = "invalid_url"
	// CodeInvalidEvents reports a webhook event list that is empty, repeats a
	// type or names an unknown one. It answers 400.
	CodeInvalidEvents = "invalid_events"
	// CodeMachineClassPlanRequired reports a machine type the account's quota
	// profile does not allow. It answers 403.
	CodeMachineClassPlanRequired = "machine_class_plan_required"
	// CodeTTLLimitExceeded reports an auto-stop longer than the account's
	// quota profile allows, or none where it requires one. It answers 400.
	CodeTTLLimitExceeded = "ttl_limit_exceeded"
	// CodeBaseImageFile reports a read of a snapshot's file that is unchanged
	// from the base image, which a snapshot does not hold. It answers 409.
	CodeBaseImageFile = "base_image_file"
	// CodeIsSymlink reports a read of a snapshot path that is a symlink or goes
	// through one: symlinks are never followed. It answers 409.
	CodeIsSymlink = "is_symlink"
	// CodeSnapshotUnreadable reports a snapshot whose files no node of this
	// server can read; error.details.reason says why. It answers 409.
	CodeSnapshotUnreadable = "snapshot_unreadable"
	// CodeDownloadUnavailable reports a server that hands out no signed URLs of a
	// snapshot's data: no object store, one that cannot sign, or the operator's
	// switch is off (-api.snapshot-download). It answers 409.
	CodeDownloadUnavailable = "download_unavailable"
	// CodeRangeNotSatisfiable reports a Range that starts past the end of the
	// file. It answers 416 with Content-Range.
	CodeRangeNotSatisfiable = "range_not_satisfiable"
	// CodeSandboxBusy reports a stop, resume or delete that waited too long
	// for other work on the sandbox. Nothing was changed. It answers 503 with
	// Retry-After.
	CodeSandboxBusy = "sandbox_busy"
	// CodeMonitoringOff reports a read of command history, output or
	// processes of a sandbox whose monitoring is off. It answers 409.
	CodeMonitoringOff = "monitoring_off"
	// CodeMonitoringOffForAccount reports a create or fork that passes
	// monitoring true while the account's monitoring-off setting is on. It
	// answers 409.
	CodeMonitoringOffForAccount = "monitoring_off_for_account"
	// CodeSnapshotsOffForAccount reports a create or fork that passes snapshots
	// true while the account's snapshots-off setting is on. It answers 409.
	CodeSnapshotsOffForAccount = "snapshots_off_for_account"
	// CodeZeroDataRetention reports a save of a snapshot while the account has
	// zero data retention on: nothing is kept. It answers 409.
	CodeZeroDataRetention = "zero_data_retention"
	// CodeInvalidEnvironment reports an environment configuration or change
	// that is refused: the message names the field and the rule, never a
	// value. It answers 400.
	CodeInvalidEnvironment = "invalid_environment"
	// CodeInvalidAccess reports an access member of an environment that cannot
	// be applied: on a personal environment, without restricted, with members
	// while opening it, or a list with a repeated id or one that is no member of
	// the org. It answers 400.
	CodeInvalidAccess = "invalid_access"
	// CodeAIProxyOff reports proxyAiCredentials set to true, which needs the
	// AI credentials proxy that this server does not have. It answers 400.
	CodeAIProxyOff = "ai_proxy_off"
	// CodeCredentialProfileNotFound reports a credentialProfileId, or a copyFrom
	// of a new profile, that names no credential profile of the account. It
	// answers 404.
	CodeCredentialProfileNotFound = "credential_profile_not_found"
	// CodeNotAnAPIKey reports a key set or added for a credential id that is
	// not an API key (a sign-in or Bedrock id): the server never holds those.
	// It answers 400.
	CodeNotAnAPIKey = "not_an_api_key"
	// CodeInUse reports a delete of a credential profile that an environment
	// names. It answers 409.
	CodeInUse = "in_use"
	// CodeNotOrgMember reports an organization that does not exist or that the
	// caller does not belong to, the two being one answer. It answers 403.
	CodeNotOrgMember = "not_org_member"
	// CodeAmbiguousOrg reports an organization named by a name that two or more
	// of the caller's organizations share (in any case); the id picks one. It
	// answers 409.
	CodeAmbiguousOrg = "ambiguous_org"
	// CodeIsDefault reports a delete of the default or the last environment.
	// It answers 409.
	CodeIsDefault = "is_default"
	// CodeInvalidFiles reports a create's files with a bad or repeated path, a
	// malformed entry, or more than the limits. It answers 400.
	CodeInvalidFiles = "invalid_files"
	// CodeInvalidSetupScript reports a create's setupScript that is not a string
	// or is too large. It answers 400.
	CodeInvalidSetupScript = "invalid_setup_script"
	// CodeAPIKeyActionForbidden reports a request whose API key does not
	// hold the action its route needs (internal/authz). It answers 403.
	CodeAPIKeyActionForbidden = "api_key_action_forbidden"
	// CodeAPIKeyExpired reports a request whose API key has expired. It
	// answers 403, and ends an open stream as its error frame.
	CodeAPIKeyExpired = "api_key_expired"
	// CodeAPIKeyRevoked ends an open stream whose API key was revoked, as
	// its error frame. A new request with a revoked key is 401
	// unauthorized, the same answer as an unknown key.
	CodeAPIKeyRevoked = "api_key_revoked"
	// CodeAPIKeySandboxForbidden reports a key that asks for a sandbox or an
	// environment the key it is made by does not reach. It answers 403.
	CodeAPIKeySandboxForbidden = "api_key_sandbox_forbidden"
	// CodeAPIKeyOrgForbidden reports an org key on a route of the account
	// itself (webhooks, keys, telemetry, data retention and the other account
	// settings). It answers 403.
	CodeAPIKeyOrgForbidden = "api_key_org_forbidden"
	// CodeAPIKeyOrgMismatch reports an org key on a request that names another
	// wallet than its org. It answers 403.
	CodeAPIKeyOrgMismatch = "api_key_org_mismatch"

	// CodeOwnerOnly reports an action only the sandbox's creator may take, asked
	// by another member of its org. It answers 403.
	CodeOwnerOnly = "owner_only"
	// CodeSandboxPrivate reports the use of an org sandbox that is private to
	// its creator. It answers 403.
	CodeSandboxPrivate = "sandbox_private"
	// CodeNotOrgSandbox reports shared visibility in a personal wallet. It
	// answers 400.
	CodeNotOrgSandbox = "not_org_sandbox"
	// CodeNameTaken reports a save under a name another member of the org
	// holds. It answers 409.
	CodeNameTaken = "name_taken"
	// CodeEnvironmentRequired reports a create that names no environment with
	// a key limited to several, none of them the default;
	// error.details.environments lists their names. It answers 400.
	CodeEnvironmentRequired = "environment_required"
	// CodeEnvironmentForbidden reports a create, resume, fork or recovery with an
	// org environment whose access list leaves the caller out. It answers 403.
	CodeEnvironmentForbidden = "environment_forbidden"

	// CodeOrgNotEmpty reports the delete of an org that still has a sandbox or
	// a saved snapshot. It answers 409.
	CodeOrgNotEmpty = "org_not_empty"
	// CodeOwnerCannotLeave reports an org owner who asks to leave or to stop
	// being the owner; a transfer comes first. It answers 409.
	CodeOwnerCannotLeave = "owner_cannot_leave"
	// CodeInvalidRole reports a member or invite role other than admin and
	// member. It answers 400.
	CodeInvalidRole = "invalid_role"
	// CodeInviteInvalid reports an invite code that is unknown, expired, used
	// or revoked, the four being one answer. It answers 404.
	CodeInviteInvalid = "invite_invalid"
	// CodeAlreadyMember reports an invite accepted by a member of its org. It
	// answers 409 and leaves the code unused.
	CodeAlreadyMember = "already_member"
	// CodeCreatorIsMember reports the reassignment of a sandbox whose creator
	// is still a member of the org. It answers 409.
	CodeCreatorIsMember = "creator_is_member"
	// CodeSandboxHoldsLogins reports the reassignment of a sandbox that holds
	// its creator's logins. It answers 409.
	CodeSandboxHoldsLogins = "sandbox_holds_logins"
	// CodeSandboxHoldsMemory reports the reassignment of a sandbox with a
	// memory snapshot, which holds what its creator had in RAM. It answers 409.
	CodeSandboxHoldsMemory = "sandbox_holds_memory"

	// CodeInvalidRequest: a request that breaks a rule the schema cannot
	// express, such as a prompt naming both a new and an existing
	// conversation, or an agent server's call that breaks the protocol.
	CodeInvalidRequest = "invalid_request"
	// CodeNoRunningTurn: a steer found no running turn to take it;
	// error.details.reason says why.
	CodeNoRunningTurn = "no_running_turn"
	// CodeProviderNotConfigured: a prompt for a harness that has no
	// credential in the sandbox. The v1 API allows it as 409 on a prompt;
	// this server never answers it (the agent server decides when the run
	// starts and fails the run with credprofiles.NotConfiguredMessage), and
	// the code names that failure in the documentation.
	CodeProviderNotConfigured = "provider_not_configured"
	// CodeInvalidSpeed: a prompt whose fast and speed disagree. It answers 400.
	CodeInvalidSpeed = "invalid_speed"
	// CodeFastModeNotSupported: fast on a model whose catalog entry has no
	// fast mode, or on a model the catalog does not list. It answers 400.
	CodeFastModeNotSupported = "fast_mode_not_supported"
	// CodeUltrafastNotSupported: ultrafast on a model whose catalog entry has
	// no ultrafast mode, or on a model the catalog does not list. It answers 400.
	CodeUltrafastNotSupported = "ultrafast_not_supported"
)

// Error is a v1 API error. The wire form repeats Code, Message and Status
// inside the nested error object; Details lands only in error.details.
type Error struct {
	Status  int
	Code    string
	Message string
	Details map[string]any
	// RetryAfter, when positive, is sent as the Retry-After header, in
	// seconds.
	RetryAfter int
}

// New returns an Error without details.
func New(status int, code, message string) *Error {
	return &Error{Status: status, Code: code, Message: message}
}

// Error returns "status code: message"; it never carries secret material.
func (e *Error) Error() string {
	return fmt.Sprintf("%d %s: %s", e.Status, e.Code, e.Message)
}

// WithDetail sets one error.details entry and returns e for chaining.
func (e *Error) WithDetail(key string, v any) *Error {
	if e.Details == nil {
		e.Details = map[string]any{}
	}
	e.Details[key] = v
	return e
}

// Retryable sets details.retryable, the flag clients read on 409/502
// machine errors (docs error model).
func (e *Error) Retryable(ok bool) *Error { return e.WithDetail("retryable", ok) }

// RetryAfterSeconds sets details.retryAfterSeconds, the hint the API sends on
// some 503 answers such as ssh_host_key_unavailable.
func (e *Error) RetryAfterSeconds(n int) *Error {
	return e.WithDetail("retryAfterSeconds", n)
}

// errorEnvelope mirrors the pinned spec's ErrorEnvelope field order.
type errorEnvelope struct {
	OK        bool      `json:"ok"`
	Type      string    `json:"type"`
	Status    int       `json:"status"`
	Code      string    `json:"code"`
	Message   string    `json:"message"`
	Error     errorBody `json:"error"`
	RequestID string    `json:"requestId"`
}

// errorBody is the nested error object; details is optional per the spec.
type errorBody struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Status  int            `json:"status"`
	Details map[string]any `json:"details,omitempty"`
}

// Write sends a success envelope: {"ok":true,"type":typ} merged with the
// JSON object v marshals to. Members keep their raw encoding, so integers
// past 2^53 stay exact. v may be nil. A marshal failure is a programmer
// error; it answers 500 http_500 instead, keeping the request id the
// RequestID middleware already sent in the X-Request-Id header.
func Write(w http.ResponseWriter, status int, typ string, v any) {
	reqID := w.Header().Get("X-Request-Id")
	body := map[string]jsontext.Value{}
	if v != nil {
		raw, err := json.Marshal(v)
		if err != nil {
			writeError(w, reqID, fmt.Errorf("apierr: marshal %s response: %w", typ, err))
			return
		}
		if err := json.Unmarshal(raw, &body); err != nil {
			writeError(w, reqID, fmt.Errorf("apierr: %s response is not a JSON object", typ))
			return
		}
		if body == nil { // a null payload
			body = map[string]jsontext.Value{}
		}
	}
	// The envelope wins over any payload member named ok or type.
	body["ok"], _ = json.Marshal(true)
	body["type"], _ = json.Marshal(typ)
	raw, err := json.Marshal(body)
	if err != nil {
		writeFallback(w, reqID)
		return
	}
	writeRaw(w, status, raw)
}

// WriteError sends the error envelope for err. An *Error keeps its status,
// code, message and details; any other error becomes 500 http_500 with a
// safe message — the original error is the caller's to log, it never
// reaches the wire. The request id comes from r's context (RequestID
// middleware), or from the X-Request-Id header the middleware already set;
// a fresh one is generated when neither exists.
func WriteError(w http.ResponseWriter, r *http.Request, err error) {
	var reqID string
	if r != nil {
		reqID = RequestIDFrom(r.Context())
	}
	if reqID == "" {
		reqID = w.Header().Get("X-Request-Id")
	}
	writeError(w, reqID, err)
}

// writeError sends the envelope for err under request id reqID, generating
// one when empty and mirroring it to the X-Request-Id header.
func writeError(w http.ResponseWriter, reqID string, err error) {
	e, ok := errors.AsType[*Error](err)
	if !ok {
		e = New(http.StatusInternalServerError, CodeInternal, "internal server error")
	}
	if reqID == "" {
		reqID = NewRequestID()
	}
	w.Header().Set("X-Request-Id", reqID)
	if e.RetryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(e.RetryAfter))
	}
	env := errorEnvelope{
		OK:      false,
		Type:    "sandbox.error",
		Status:  e.Status,
		Code:    e.Code,
		Message: e.Message,
		Error: errorBody{
			Code:    e.Code,
			Message: e.Message,
			Status:  e.Status,
			Details: e.Details,
		},
		RequestID: reqID,
	}
	raw, err := json.Marshal(env)
	if err != nil {
		writeFallback(w, reqID)
		return
	}
	writeRaw(w, e.Status, raw)
}

// writeFallback is the last-resort answer when even the error envelope
// cannot marshal (for example unmarshalable Details). It still produces
// the full required shape with a request id.
func writeFallback(w http.ResponseWriter, reqID string) {
	if reqID == "" {
		reqID = NewRequestID()
	}
	writeRaw(w, http.StatusInternalServerError,
		fmt.Appendf(nil, `{"ok":false,"type":"sandbox.error","status":500,"code":"http_500","message":"internal server error","error":{"code":"http_500","message":"internal server error","status":500},"requestId":%q}`, reqID))
}

func writeRaw(w http.ResponseWriter, status int, raw []byte) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(raw)
}
