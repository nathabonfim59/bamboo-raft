// Package compat is the test support that validates bamboo-raft's actual
// /api/v1 responses and NDJSON frames against the committed OpenAPI document
// in api/bbraft-v1.yaml (and the extension document in api/bbraft-ext.yaml).
// It is imported only by tests.
package compat

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/getkin/kin-openapi/openapi3filter"
	"github.com/getkin/kin-openapi/routers"
)

// SpecPath is the repository path of the /api/v1 OpenAPI document.
const SpecPath = "api/bbraft-v1.yaml"

// NDJSONMediaType is the media type of streamed command frames. kin-openapi
// has no decoder for it, so we register one that decodes a single JSON value.
// NDJSON validates one line at a time through Response.
const NDJSONMediaType = "application/x-ndjson"

// TarMediaType is the media type of a folder archive: opaque bytes to the
// document.
const TarMediaType = "application/x-tar"

func init() {
	openapi3filter.RegisterBodyDecoder(NDJSONMediaType, decodeNDJSONFrame)
	// kin-openapi knows application/octet-stream and not this one.
	openapi3filter.RegisterBodyDecoder(TarMediaType, openapi3filter.FileBodyDecoder)
}

func decodeNDJSONFrame(r io.Reader, _ http.Header, _ *openapi3.SchemaRef, _ openapi3filter.EncodingFn) (any, error) {
	data, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("read NDJSON frame: %w", err)
	}
	var value any
	if err := json.Unmarshal(data, &value); err != nil {
		return nil, fmt.Errorf("decode NDJSON frame: %w", err)
	}
	return value, nil
}

// Operation identifies one operation of a loaded document.
type Operation struct {
	ID     string
	Method string
	Path   string
}

type indexedOperation struct {
	Operation
	item *openapi3.PathItem
	op   *openapi3.Operation
}

// Validator validates recorded HTTP responses against one OpenAPI document. It
// is safe for concurrent use: nothing changes it after loading.
type Validator struct {
	ctx  context.Context
	doc  *openapi3.T
	ops  map[string]indexedOperation
	path string
}

// Root returns the repository root that contains go.mod and
// api/bbraft-v1.yaml.
func Root(t testing.TB) string {
	t.Helper()
	root, err := repoRoot()
	if err != nil {
		t.Fatalf("compat: %v", err)
	}
	return root
}

// Load opens the /api/v1 document (api/bbraft-v1.yaml) and returns a
// validator.
func Load(t testing.TB) *Validator {
	t.Helper()
	return LoadFile(t, filepath.Join(Root(t), SpecPath))
}

// validators holds one func() (*Validator, error) per path. Parsing a document
// takes longer than most tests and a Validator never changes, so a test
// process does it once.
var validators sync.Map

// LoadFile opens an OpenAPI document, such as api/bbraft-ext.yaml. The file is
// read once per process: a later change to it is not seen.
func LoadFile(t testing.TB, path string) *Validator {
	t.Helper()
	once, _ := validators.LoadOrStore(path, sync.OnceValues(func() (*Validator, error) {
		// The validator outlives the test that happens to come first, so it
		// must not keep that test's context.
		return load(context.Background(), path)
	}))
	validator, err := once.(func() (*Validator, error))()
	if err != nil {
		t.Fatalf("compat: %v", err)
	}
	return validator
}

func load(ctx context.Context, path string) (*Validator, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", path, err)
	}
	loader := openapi3.NewLoader()
	loader.IsExternalRefsAllowed = false
	doc, err := loader.LoadFromData(data)
	if err != nil {
		return nil, fmt.Errorf("load %s: %w", path, err)
	}
	if err := doc.Validate(ctx); err != nil {
		return nil, fmt.Errorf("validate %s: %w", path, err)
	}
	validator := &Validator{ctx: ctx, doc: doc, ops: make(map[string]indexedOperation), path: path}
	for pathTemplate, item := range doc.Paths.Map() {
		for method, op := range item.Operations() {
			if op.OperationID == "" {
				continue
			}
			if _, exists := validator.ops[op.OperationID]; exists {
				return nil, fmt.Errorf("duplicate operationId %q in %s", op.OperationID, path)
			}
			validator.ops[op.OperationID] = indexedOperation{
				Operation: Operation{ID: op.OperationID, Method: strings.ToUpper(method), Path: pathTemplate},
				item:      item,
				op:        op,
			}
		}
	}
	return validator, nil
}

// OpenAPIVersion returns the document's openapi field.
func (v *Validator) OpenAPIVersion() string { return v.doc.OpenAPI }

// Operations lists the document's operations sorted by path and method.
func (v *Validator) Operations() []Operation {
	operations := make([]Operation, 0, len(v.ops))
	for _, op := range v.ops {
		operations = append(operations, op.Operation)
	}
	slices.SortFunc(operations, func(a, b Operation) int {
		return cmp.Or(cmp.Compare(a.Path, b.Path), cmp.Compare(a.Method, b.Method))
	})
	return operations
}

// Operation returns the method and path of operationID.
func (v *Validator) Operation(operationID string) (Operation, bool) {
	op, ok := v.ops[operationID]
	return op.Operation, ok
}

// HasOperation reports whether the document contains method and path. path may
// include the server base path (/api/v1), so route constants compare directly
// with OpenAPI path keys.
func (v *Validator) HasOperation(method, path string) bool {
	method = strings.ToUpper(method)
	path = v.relativePath(path)
	for _, op := range v.ops {
		if op.Method == method && op.Path == path {
			return true
		}
	}
	return false
}

// relativePath strips the document's server base path, if present.
func (v *Validator) relativePath(path string) string {
	for _, server := range v.doc.Servers {
		parsed, err := url.Parse(server.URL)
		if err != nil || parsed.Path == "" || parsed.Path == "/" {
			continue
		}
		if stripped, ok := strings.CutPrefix(path, parsed.Path); ok {
			return stripped
		}
	}
	return path
}

// undocumentedError is one approved exception: the exact wire codes accepted
// for a status the pinned operation response table omits, plus any extra
// envelope rule.
type undocumentedError struct {
	Codes []string
	// RequireRetryAfterSeconds requires error.details.retryAfterSeconds
	// to be a positive integer, the API shape for a retryable 503.
	RequireRetryAfterSeconds bool
}

// forkErrorResponses is the fork's approved error table. The fork from a named
// snapshot (api/bbraft-ext.yaml, bbraftForkSnapshot) is the same fork behind
// another path, so both operations name it.
var forkErrorResponses = map[int]undocumentedError{
	// The pinned fork table declares 400/401/404/409/503. A fork body
	// can be malformed or name an unsupported environment (same codes as
	// create) and the operation takes no query parameters.
	http.StatusBadRequest: {Codes: []string{
		"invalid_json",
		"invalid_env",
		"invalid_query",
		"unknown_environment",
		"ttl_limit_exceeded",
	}},
	http.StatusForbidden:       {Codes: []string{"machine_class_plan_required", "api_key_expired", "environment_forbidden"}},
	http.StatusTooManyRequests: {Codes: []string{"rate_limited", "limit_reached", "member_limit_reached"}},
	// A source whose pinned generation vanished between the read and the
	// admission transaction is a missing snapshot, not a missing
	// sandbox.
	http.StatusNotFound: {Codes: []string{
		"not_found",
		"snapshot_not_found",
	}},
	// Every fork conflict: the source's state and flags, a too-small
	// type, a vanished snapshot and the two idempotency refusals.
	http.StatusConflict: {Codes: []string{
		"conflict",
		"fork_failed",
		"idempotency_in_progress",
		"idempotency_key_reused",
		"monitoring_off_for_account",
		"sandbox_resuming",
		"sandbox_stopping",
		"snapshot_data_expired",
		"snapshots_disabled",
		"snapshots_off_for_account",
		"type_too_small",
	}},
	http.StatusInternalServerError: {Codes: []string{"http_500"}},
	// A queued fork that finds no room is out of capacity; failFast
	// answers no_ready_machine. Both carry the retry hint.
	http.StatusServiceUnavailable: {
		Codes:                    []string{"no_ready_machine", "out_of_capacity"},
		RequireRetryAfterSeconds: true,
	},
}

// shareErrors is the error-code matrix of share and unshare.
var shareErrors = map[int]undocumentedError{
	http.StatusBadRequest:          {Codes: []string{"not_org_sandbox"}},
	http.StatusInternalServerError: {Codes: []string{"http_500"}},
	http.StatusServiceUnavailable: {
		Codes:                    []string{"sandbox_busy"},
		RequireRetryAfterSeconds: true,
	},
}

// undocumentedErrorResponses is the narrow, explicit error-code matrix for
// error statuses whose codes the document's generic ErrorEnvelope does not
// pin down. It is keyed by operationId and HTTP status. When an entry exists
// it is enforced on top of the document's schema; a status the document omits
// is accepted only through an entry. There is no default fallback: a status
// or code outside this matrix fails, and so does every undocumented success.
//
// The standing internal-fault pair 500/http_500 is approved for every
// implemented operation but must be listed on each operation explicitly;
// there is no broad default. The command 502 wire code is
// sandbox_direct_failed; any other spelling is rejected.
var undocumentedErrorResponses = map[string]map[int]undocumentedError{
	"me": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// GET /limits reads the wallet a request names: a malformed query is 400,
	// an organization the caller does not belong to, a suspended one and an
	// organization key that names another wallet are 403, a name that two of the
	// caller's organizations share is 409.
	"limits": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusForbidden:           {Codes: []string{"not_org_member", "org_suspended", "api_key_org_mismatch"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The organization operations. 403 not_org_member is also an organization
	// key whose organization its person left; "forbidden" is a role that may
	// not make the change; api_key_sandbox_forbidden a key limited to some
	// sandboxes or environments, which may not change an organization.
	"listOrganizations": {
		http.StatusForbidden:           {Codes: []string{"not_org_member"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateOrganization": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name"}},
		http.StatusForbidden:           {Codes: []string{"forbidden", "not_org_member", "org_suspended", "api_key_sandbox_forbidden"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setActiveOrganization": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json"}},
		http.StatusForbidden:           {Codes: []string{"not_org_member", "org_suspended", "api_key_sandbox_forbidden"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"sandboxes": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"create": {
		http.StatusBadRequest: {Codes: []string{
			"invalid_json",
			"invalid_env",
			"invalid_name",
			"invalid_query",
			"unknown_environment",
			// A key limited to several environments, none of them the
			// default, and a create that names none.
			"environment_required",
			// Shared visibility in a personal wallet.
			"not_org_sandbox",
			"invalid_files",
			"invalid_setup_script",
			"count_requires_from",
			"count_with_fail_fast",
			"invalid_hosted_ports",
			"count_with_hosted_ports",
			"fail_fast_with_hosted_ports",
			"ttl_limit_exceeded",
		}},
		http.StatusForbidden:       {Codes: []string{"machine_class_plan_required", "api_key_expired", "environment_forbidden"}},
		http.StatusTooManyRequests: {Codes: []string{"rate_limited", "limit_reached", "member_limit_reached"}},
		// Approved by the orchestrator: a create-from whose saved snapshot
		// is missing, foreign, not ready or has an unknown legacy disk.
		http.StatusNotFound:            {Codes: []string{"snapshot_not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"get": {
		// An include= name the route does not define.
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"update": {
		// The pinned update table has 400/401/404 only; the approved
		// internal fault is 500/http_500.
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"stop": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		// Other work held the sandbox's lock for too long; nothing changed.
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"getStop": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"resume": {
		// The pinned resume table omits 400 although the pin's shared
		// error model defines 400 invalid_json, invalid_env and
		// unknown_environment (api_v1.md). The orchestrator approved
		// exactly these three codes; every other 400 code stays
		// rejected.
		http.StatusBadRequest: {Codes: []string{
			"invalid_json",
			"invalid_env",
			"unknown_environment",
			"ttl_limit_exceeded",
		}},
		http.StatusForbidden:       {Codes: []string{"machine_class_plan_required", "api_key_expired", "environment_forbidden"}},
		http.StatusTooManyRequests: {Codes: []string{"rate_limited", "limit_reached", "member_limit_reached"}},
		// Every resume conflict, snapshots_disabled included (a stopped
		// sandbox created with snapshots off has no disk).
		http.StatusConflict: {Codes: []string{
			"conflict",
			"sandbox_not_ready",
			"sandbox_resuming",
			"sandbox_running_stop_first",
			"sandbox_stopping",
			"snapshots_disabled",
			"type_too_small",
			// Resume on another node: expired stored data, and
			// neither a local disk nor a completed generation.
			"snapshot_data_expired",
			"resume_failed",
		}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		// No room right now, or other work held the sandbox's lock for too
		// long; nothing changed either way.
		http.StatusServiceUnavailable: {
			Codes:                    []string{"no_ready_machine", "sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"fork":               forkErrorResponses,
	"bbraftForkSnapshot": forkErrorResponses,
	"deleteSandbox": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		// Other work held the sandbox's lock for too long; nothing changed.
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"getDeletionOperation": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// Snapshot deletions (P18): the header refusal is 409 conflict, as for
	// deleteSandbox; other work holding the sandbox's lock is the busy 503.
	"deleteSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"deleteSandboxSnapshots": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"command": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"out_of_capacity"},
			RequireRetryAfterSeconds: true,
		},
	},
	"commandStatus": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		// RESOURCE_EXHAUSTED is a transport or window-size failure, so
		// this operation answers the same approved 502 and never a 503.
		http.StatusBadGateway: {Codes: []string{"sandbox_direct_failed"}},
	},
	"attachCommand": {
		// The pinned attach table lists only 200/400/401/404/409. A
		// dial, transport or malformed-frame failure before the headers
		// is the approved direct-failure 502; after the headers it is an
		// error frame, never a second HTTP status. RESOURCE_EXHAUSTED is
		// not VM capacity here, so it never becomes a 503.
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
	},
	"stopCommand": {
		// The pinned stop table lists only 200/400/401/404/409. Record
		// reads and the post-kill observation can fault without a node
		// status, and a node transport failure is the direct-failure 502.
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
	},
	// The three command-history operations (Phase 4): a sandbox with
	// monitoring off answers 409 monitoring_off before anything is read, a
	// query outside the pin's limits is 400 invalid_query, and a read of the
	// store that fails is the standing 500.
	"commandHistory": historyErrorResponses,
	"getCommand":     historyErrorResponses,
	"commandLogs":    historyLogsErrorResponses,
	// The process list: the pin lists 200/401/404; a sandbox with monitoring
	// off answers 409 monitoring_off before anything is read, and a read of
	// the store that fails is the standing 500.
	"processes": processesErrorResponses,
	// The eight core file operations share one approved response table. The
	// pinned tables list only 200/400 (plus 413 for reads and writes); the
	// shared Unauthorized/NotFound/Conflict responses and the standing
	// internal-fault and direct-failure policies supply the rest.
	"readFile":           fileErrorResponses,
	"writeFile":          fileErrorResponses,
	"deleteFile":         fileErrorResponses,
	"listFiles":          fileErrorResponses,
	"getFileInfo":        fileErrorResponses,
	"createFolder":       fileErrorResponses,
	"moveFile":           fileErrorResponses,
	"setFilePermissions": fileErrorResponses,
	// Search, find and replace (Phase 7) take the same table. Their 400
	// codes are invalid_path (a path that is not a directory, or a symlink
	// at it or on the way), invalid_query (a missing, empty, over-long or
	// malformed pattern, glob or regex) and, for replace, invalid_json; the
	// spec declares the 400 itself.
	"searchFiles":    fileErrorResponses,
	"findInFiles":    fileErrorResponses,
	"replaceInFiles": fileErrorResponses,
	"createDownloadUrl": {
		// The pinned table declares 400/401/404/409. Issuance never contacts
		// a node, so it has no approved 502 and never emits 503; only the
		// standing internal-fault answer is added.
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"sshKey": {
		// The orchestrator approved exactly these three statuses for the
		// pinned sshKey operation. A control-plane fault is the standing
		// 500; any node or factory failure is the direct-failure 502; a
		// guest that has not generated its host key yet is the retryable
		// 503 with a positive retry hint. A stopped sandbox or a stale boot
		// stays the declared 400 machine_not_running, never a 409.
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"ssh_host_key_unavailable"},
			RequireRetryAfterSeconds: true,
		},
	},
	"createUploadUrl": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"listSavedSnapshots": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"saveSavedSnapshot": {
		// name_taken: another member of the organization holds the name.
		http.StatusConflict: {Codes: saveSnapshotConflicts},
		// The saved snapshot cap of the account's quota profile.
		http.StatusTooManyRequests:     {Codes: []string{"limit_reached"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getSavedSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteSavedSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The named-snapshot operations are the saved-snapshot ones under another
	// path and type, so each has its twin's table.
	"listNamedSnapshots": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"saveNamedSnapshot": {
		http.StatusConflict:            {Codes: saveSnapshotConflicts},
		http.StatusTooManyRequests:     {Codes: []string{"limit_reached"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getNamedSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteNamedSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getCallerAddress": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The v1 list and removal of hosted ports. A port outside 1 to 65535 is
	// 400 invalid_port; a sandbox that is not the caller's is 404 not_found
	// and a port not hosted is 404 port_not_hosted.
	"listHostedPorts": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"unhostPort": {
		http.StatusBadRequest:          {Codes: []string{"invalid_port"}},
		http.StatusNotFound:            {Codes: []string{"not_found", "port_not_hosted"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// Only an organization's sandbox can be shared or made private.
	"share":   shareErrors,
	"unshare": shareErrors,
	// The same share with a body.
	"bbraftShareSandbox": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "not_org_sandbox"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"recover": {
		http.StatusUnauthorized: {Codes: []string{"unauthorized"}},
		// The sandbox's pinned org environment leaves the caller out.
		http.StatusForbidden: {Codes: []string{"environment_forbidden"}},
		http.StatusNotFound:  {Codes: []string{"not_found"}},
		http.StatusConflict: {Codes: []string{
			"no_machine",
			"too_soon",
			"recover_unsupported",
			"sandbox_is_reachable",
			"reset_failed",
		}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"hostPort": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_hosted_ports"}},
		// A server without an edge domain cannot host.
		http.StatusConflict:            {Codes: []string{"hosting_disabled"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"desktop": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_query"}},
		// The state gate is sandbox_not_ready; a server without an edge
		// domain answers hosting_disabled; a node or image without a
		// desktop answers desktop_unavailable.
		http.StatusConflict: {Codes: []string{
			"sandbox_not_ready",
			"hosting_disabled",
			"desktop_unavailable",
		}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		// Info, EnsureDesktop and the client factory are idempotent calls;
		// their failures are the retryable direct-failure 502.
		http.StatusBadGateway: {Codes: []string{"sandbox_direct_failed"}},
	},
	// The browser-only view extension: the desktop's gates, plus a node
	// without the view and a profile directory it refuses.
	"bbraftBrowser": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_query", "invalid_chrome_profile_dir"}},
		http.StatusConflict: {Codes: []string{
			"sandbox_not_ready",
			"hosting_disabled",
			"desktop_unavailable",
			"browser_view_unsupported",
		}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
	},
	// Starting a view without hosting it: the same gates without the edge.
	"bbraftDesktopStart": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_query", "invalid_chrome_profile_dir"}},
		http.StatusConflict: {Codes: []string{
			"sandbox_not_ready",
			"desktop_unavailable",
			"browser_view_unsupported",
		}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
	},
	"listSnapshots": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"listSandboxSnapshots": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// Reading a snapshot: its tree, its files and the signed URLs of its data.
	"getSnapshotTree": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusUnauthorized:        {Codes: []string{"unauthorized"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusTooManyRequests:     {Codes: []string{"rate_limited"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
		http.StatusServiceUnavailable:  {Codes: []string{"out_of_capacity"}, RequireRetryAfterSeconds: true},
	},
	"getSnapshotFile": {
		http.StatusBadRequest:                   {Codes: []string{"invalid_query", "invalid_path"}},
		http.StatusUnauthorized:                 {Codes: []string{"unauthorized"}},
		http.StatusNotFound:                     {Codes: []string{"not_found"}},
		http.StatusConflict:                     {Codes: []string{"base_image_file", "is_symlink", "snapshot_unreadable"}},
		http.StatusRequestEntityTooLarge:        {Codes: []string{"file_too_large"}},
		http.StatusRequestedRangeNotSatisfiable: {Codes: []string{"range_not_satisfiable"}},
		http.StatusTooManyRequests:              {Codes: []string{"rate_limited"}},
		http.StatusInternalServerError:          {Codes: []string{"http_500"}},
		http.StatusBadGateway:                   {Codes: []string{"sandbox_direct_failed"}},
		http.StatusServiceUnavailable:           {Codes: []string{"out_of_capacity"}, RequireRetryAfterSeconds: true},
	},
	"artifact": {
		http.StatusBadRequest:            {Codes: []string{"invalid_query", "invalid_path"}},
		http.StatusUnauthorized:          {Codes: []string{"unauthorized"}},
		http.StatusNotFound:              {Codes: []string{"not_found"}},
		http.StatusConflict:              {Codes: []string{"machine_not_running", "sandbox_not_ready", "sandbox_starting"}},
		http.StatusRequestEntityTooLarge: {Codes: []string{"file_too_large"}},
		http.StatusInternalServerError:   {Codes: []string{"http_500"}},
		http.StatusBadGateway:            {Codes: []string{"sandbox_direct_failed"}},
	},
	"getSnapshotDownload": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusUnauthorized:        {Codes: []string{"unauthorized"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"download_unavailable"}},
		http.StatusTooManyRequests:     {Codes: []string{"rate_limited"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getLatestSandboxSnapshot": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"listWebhooks": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"createWebhook": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_name", "invalid_url", "invalid_events"}},
		// A URL already registered, or one webhook more than an account
		// can have.
		http.StatusConflict:            {Codes: []string{"conflict", "limit_reached"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getWebhook": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateWebhook": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name", "invalid_url", "invalid_events"}},
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteWebhook": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"rotateWebhookSigningSecret": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The API keys. 403 is the key's own refusals (an action it lacks, an
	// expiry or a sandbox or environment past the key making it, an org key);
	// 409 is a rotate of an expired key.
	"apiKeys": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusForbidden:           {Codes: []string{"api_key_org_forbidden"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"createScopedApiKey": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_name"}},
		http.StatusForbidden: {Codes: []string{
			"api_key_action_forbidden", "api_key_sandbox_forbidden", "api_key_org_forbidden",
		}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"revokeApiKey": {
		http.StatusForbidden: {Codes: []string{
			"api_key_action_forbidden", "api_key_sandbox_forbidden", "api_key_org_forbidden",
		}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"rotateApiKey": {
		http.StatusForbidden: {Codes: []string{
			"api_key_action_forbidden", "api_key_sandbox_forbidden", "api_key_org_forbidden",
		}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"api_key_expired", "conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"apiKeyUsage": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusForbidden:           {Codes: []string{"api_key_org_forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"events": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The event stream: a query as GET /events reads it. A stream over the
	// per-account or per-instance limit is 429 rate_limited; the document
	// lists the status, and the matrix approves its code.
	"eventsStream": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusTooManyRequests:     {Codes: []string{"rate_limited"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The agents (Phase 6). A prompt on a stopping sandbox is 409
	// sandbox_stopping, on a stopped one 400 machine_not_running; new with
	// conversationId, an unknown provider or a broken limit is 400
	// invalid_request.
	"prompt": {
		http.StatusBadRequest: {Codes: []string{
			"invalid_json", "invalid_request", "machine_not_running",
			"invalid_speed", "fast_mode_not_supported", "ultrafast_not_supported",
		}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"sandbox_stopping", "provider_not_configured"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The model catalog, the agents' activity and the account's agent
	// defaults (Phase 6). A tier the model's catalog entry lacks is 400
	// fast_mode_not_supported on a saved fast choice too.
	"providerModels": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"agentActivity": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"bbraftGetAgentSettings": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"bbraftPutAgentSettings": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request", "fast_mode_not_supported"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"promptRunStatus": {
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"conversations": {
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// Every steer refusal is 409 no_running_turn with details.reason.
	"steer": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request", "invalid_query"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"no_running_turn"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"interrupt": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_query"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The account's OpenTelemetry export. 403 is a call from inside a sandbox.
	"getTelemetry": {
		http.StatusForbidden:           {Codes: []string{"forbidden", "api_key_expired"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setTelemetry": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_url"}},
		http.StatusForbidden:           {Codes: []string{"forbidden", "api_key_expired"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"deleteTelemetry": {
		http.StatusForbidden:           {Codes: []string{"forbidden", "api_key_expired"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	// The account's data retention. 403 is a call from inside a sandbox; 409
	// conflict is a missing or wrong confirmation phrase; 400 a body that is
	// not exactly one setting.
	"getDataRetention": {
		http.StatusForbidden:           {Codes: []string{"forbidden", "api_key_expired"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateDataRetention": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json"}},
		http.StatusForbidden:           {Codes: []string{"forbidden", "api_key_expired"}},
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	// Environments, secrets and repository selection (api/bbraft-v1.yaml).
	// A request that names a foreign or unknown environment, repository,
	// variable or file is not_found, and so is an org environment whose access
	// list leaves the caller out. 403 forbidden is a member's write to an org's
	// environment; 409 ambiguous_org an org name two of the caller's share.
	"environments": {
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"createEnvironment": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name", "invalid_access"}},
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusConflict:            {Codes: []string{"conflict", "ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateEnvironment": {
		http.StatusBadRequest: {Codes: []string{
			"invalid_json", "invalid_name", "invalid_environment", "invalid_access", "ai_proxy_off",
		}},
		// credential_profile_not_found: a credentialProfileId that names no
		// credential profile of the account.
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found", "credential_profile_not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// AI credential profiles (api/bbraft-v1.yaml). A profile, an account or a
	// custom API that is unknown or another account's is not_found; a copyFrom
	// that is unknown is credential_profile_not_found; invalid_request is a
	// value that breaks the rules (never quoted) or a credential id that is not
	// in the enum; not_an_api_key is a sign-in or Bedrock id.
	"listCredentialProfiles": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"createCredentialProfile": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name", "invalid_request"}},
		http.StatusForbidden:           {Codes: []string{"not_org_member"}},
		http.StatusNotFound:            {Codes: []string{"credential_profile_not_found"}},
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateCredentialProfile": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name", "invalid_access"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteCredentialProfile": {
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"is_default", "in_use"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setCredentialProfileKey": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request", "not_an_api_key"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteCredentialProfileKey": {
		http.StatusBadRequest:          {Codes: []string{"invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"listCredentialAccounts": {
		http.StatusBadRequest:          {Codes: []string{"invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"addCredentialAccount": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request", "not_an_api_key"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"switchCredentialAccount": {
		http.StatusBadRequest:          {Codes: []string{"invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteCredentialAccount": {
		http.StatusBadRequest:          {Codes: []string{"invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setCredentialProfileCustomApi": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_name", "invalid_request", "invalid_url"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteCredentialProfileCustomApi": {
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The AI credentials proxy (api/bbraft-v1.yaml). invalid_query is a days
	// outside 1 to 365, a repeated or an unknown parameter; a profile the
	// account does not have is credential_profile_not_found; a sandbox that is
	// unknown or another account's is not_found.
	"getAiProxy": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateAiProxy": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getAiUsage": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusNotFound:            {Codes: []string{"credential_profile_not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// Machine time of one sandbox. invalid_query is a since or until that is not
	// a time, given twice or in the wrong order, and an unknown parameter.
	"usage": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"getSandboxAiUsage": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setSandboxAiAccess": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"upgradeEnvironment": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"sandbox_busy"},
			RequireRetryAfterSeconds: true,
		},
	},
	"deleteEnvironment": {
		http.StatusForbidden: {Codes: []string{"forbidden"}},
		http.StatusNotFound:  {Codes: []string{"not_found"}},
		// The default environment and the last one.
		http.StatusConflict:            {Codes: []string{"is_default", "ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setEnvironmentVar": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_environment"}},
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteEnvironmentVar": {
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"setEnvironmentSecretFile": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_environment"}},
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteEnvironmentSecretFile": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"addEnvironmentRepo": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_environment"}},
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"deleteEnvironmentRepo": {
		http.StatusForbidden:           {Codes: []string{"forbidden"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"ambiguous_org"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"secrets": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"updateSecrets": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_environment"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"selectRepo": {
		http.StatusBadRequest: {Codes: []string{"invalid_json", "invalid_environment"}},
		http.StatusNotFound:   {Codes: []string{"not_found"}},
		// No git credential is registered.
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The credential route of a sandbox's git (Phase 4, P10): the per-sandbox
	// limit answers 429 rate_limited with Retry-After.
	"bbraftGitCredential": {
		http.StatusTooManyRequests: {Codes: []string{"rate_limited"}},
	},
	// The agent server's guest calls (Phase 6): a refusal of any caller that
	// is not the sandbox's own guest call is 404 not_found; a batch of another
	// boot is 409 conflict.
	"bbraftAgentHello": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	"bbraftAgentEvents": {
		http.StatusBadRequest:          {Codes: []string{"invalid_json", "invalid_request"}},
		http.StatusNotFound:            {Codes: []string{"not_found"}},
		http.StatusConflict:            {Codes: []string{"conflict"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// GET /repos (Phase 4, P10). The pin lists 401 and 409 only. Our 409 codes
	// are `conflict` (no git credential) and `git_credential_rejected` (GitHub
	// refused the stored token); a query outside the limits is 400
	// invalid_query; GitHub's rate limit is a retryable 503 with a retry hint and
	// GitHub being unreachable the retryable 502 (its own code: this operation
	// never contacts a node).
	"repos": {
		http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
		http.StatusConflict:            {Codes: []string{"conflict", "git_credential_rejected"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
		http.StatusBadGateway:          {Codes: []string{"github_unavailable"}},
		http.StatusServiceUnavailable: {
			Codes:                    []string{"github_rate_limited"},
			RequireRetryAfterSeconds: true,
		},
	},
	// A deletion with its steps (Phase 4, P17): a storage fault is 500.
	"bbraftGetDeletionSteps": {
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	},
	// The members extension and the admin account routes (Phase 7). An
	// organization or role refusal every operation shares is in
	// everyOperationForbiddenCodes.
	"bbraftCreateOrg":                  membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json", "invalid_name"}}),
	"bbraftDeleteOrg":                  membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusConflict: {"org_not_empty", "ambiguous_org"}}),
	"bbraftTransferOrg":                membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json", "invalid_request"}, http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftListOrgMembers":             membersErrorResponses(map[int][]string{http.StatusConflict: {"ambiguous_org"}}),
	"bbraftUpdateOrgMember":            membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json", "invalid_role"}, http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"owner_cannot_leave", "ambiguous_org"}}),
	"bbraftRemoveOrgMember":            membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"owner_cannot_leave", "ambiguous_org"}}),
	"bbraftCreateOrgInvite":            membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json", "invalid_role"}, http.StatusForbidden: {"forbidden"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftListOrgInvites":             membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftRevokeOrgInvite":            membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftAcceptOrgInvite":            membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json"}, http.StatusNotFound: {"invite_invalid"}, http.StatusConflict: {"already_member"}}),
	"bbraftReassignSandbox":            membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json"}, http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"creator_is_member", "sandbox_holds_logins", "sandbox_holds_memory", "ambiguous_org"}, http.StatusTooManyRequests: {"member_limit_reached"}}),
	"bbraftListFormerMemberSnapshots":  membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftGetOrgUsage":                membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_query"}, http.StatusConflict: {"ambiguous_org"}}),
	"bbraftDeleteFormerMemberSnapshot": membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"save_in_progress", "ambiguous_org"}}),
	"bbraftCreateAccount":              membersErrorResponses(map[int][]string{http.StatusBadRequest: {"invalid_json", "invalid_name"}, http.StatusForbidden: {"forbidden"}, http.StatusConflict: {"name_taken"}}),
	"bbraftListAccounts":               membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}}),
	"bbraftSuspendAccount":             membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}, http.StatusConflict: {"conflict"}}),
	"bbraftUnsuspendAccount":           membersErrorResponses(map[int][]string{http.StatusForbidden: {"forbidden"}, http.StatusNotFound: {"not_found"}}),
}

// membersErrorResponses is the approved table of a members or admin operation:
// 401 unauthorized and 500 http_500 beside codes. A 429 of its own carries the
// retry hint.
func membersErrorResponses(codes map[int][]string) map[int]undocumentedError {
	out := map[int]undocumentedError{
		http.StatusUnauthorized:        {Codes: []string{"unauthorized"}},
		http.StatusInternalServerError: {Codes: []string{"http_500"}},
	}
	for status, list := range codes {
		out[status] = undocumentedError{Codes: list, RequireRetryAfterSeconds: status == http.StatusTooManyRequests}
	}
	return out
}

// everyOperationErrorResponses approves responses the middleware stack can
// emit on any /api/v1 or /api/bbraft operation regardless of what the
// operation's response table documents: the per-IP request limiter answers
// 429 IP_RATE_LIMIT_EXCEEDED before the operation ever runs.
var everyOperationErrorResponses = map[int]undocumentedError{
	http.StatusTooManyRequests: {Codes: []string{"IP_RATE_LIMIT_EXCEEDED"}},
}

// everyOperationForbiddenCodes are the 403 codes the stack in front of the
// handlers can answer on any authenticated operation, before the handler runs:
// the route table's refusal of a key that lacks the route's action
// (api_key_action_forbidden), its refusal of an organization key on an
// account.admin operation (api_key_org_forbidden), the key middleware's
// refusal of an expired key (api_key_expired), and the access step's refusals:
// a sandbox or environment outside the key's limits
// (api_key_sandbox_forbidden), a member's use of another member's sandbox
// (owner_only, sandbox_private) and a wallet the caller may not use
// (not_org_member, org_suspended, api_key_org_mismatch). Each is approved on
// every operation as a 403 with exactly that code, the body still checked as
// the error envelope; no other 403 code is widened.
var everyOperationForbiddenCodes = []string{
	"api_key_action_forbidden",
	"api_key_org_forbidden",
	"api_key_expired",
	"api_key_sandbox_forbidden",
	"owner_only",
	"sandbox_private",
	"not_org_member",
	"org_suspended",
	"api_key_org_mismatch",
}

// saveSnapshotConflicts are the 409 codes of a save of a saved snapshot, under
// either of its two paths.
var saveSnapshotConflicts = []string{
	"name_taken",
	"sandbox_not_ready",
	"save_in_progress",
	"snapshot_data_expired",
	"snapshots_disabled",
	"zero_data_retention",
}

// responseCode is the top-level code of an error body, or "".
func responseCode(body []byte) string {
	var envelope struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return ""
	}
	return envelope.Code
}

// fileErrorResponses is the approved exception table shared by the eight core
// file operations. A file call can miss the bearer credential, miss the
// owner-scoped sandbox, see a settled sandbox with no usable machine, fault in
// the control plane or fail at the node. The pinned file tables declare only
// 200/400 (and 413 for reads and writes), so each of those statuses is listed
// here explicitly; there is no cross-operation fallback. RESOURCE_EXHAUSTED is
// a transport failure for file RPCs, never VM capacity, so 503 is rejected.
var fileErrorResponses = map[int]undocumentedError{
	http.StatusUnauthorized: {Codes: []string{"unauthorized"}},
	http.StatusNotFound:     {Codes: []string{"not_found"}},
	http.StatusConflict: {
		Codes: []string{"machine_not_running", "sandbox_not_ready", "sandbox_starting"},
	},
	http.StatusInternalServerError: {Codes: []string{"http_500"}},
	http.StatusBadGateway:          {Codes: []string{"sandbox_direct_failed"}},
}

// historyErrorResponses is the approved table of the command-history reads.
// The pinned tables list only 200/400/401/404; the 409 of a sandbox with
// monitoring off is ours.
var historyErrorResponses = map[int]undocumentedError{
	http.StatusBadRequest:          {Codes: []string{"invalid_query"}},
	http.StatusUnauthorized:        {Codes: []string{"unauthorized"}},
	http.StatusNotFound:            {Codes: []string{"not_found"}},
	http.StatusConflict:            {Codes: []string{"monitoring_off"}},
	http.StatusInternalServerError: {Codes: []string{"http_500"}},
}

// processesErrorResponses is the approved table of the process list: the
// history's without invalid_query (the operation has no query).
var processesErrorResponses = map[int]undocumentedError{
	http.StatusUnauthorized:        {Codes: []string{"unauthorized"}},
	http.StatusNotFound:            {Codes: []string{"not_found"}},
	http.StatusConflict:            {Codes: []string{"monitoring_off"}},
	http.StatusInternalServerError: {Codes: []string{"http_500"}},
}

// historyLogsErrorResponses is historyErrorResponses plus the cap on logs reads
// at once: a read that finds no place within 5 seconds answers 429 rate_limited
// with Retry-After.
var historyLogsErrorResponses = func() map[int]undocumentedError {
	out := map[int]undocumentedError{http.StatusTooManyRequests: {Codes: []string{"rate_limited"}}}
	for status, e := range historyErrorResponses {
		out[status] = e
	}
	return out
}()

// Response validates one complete response body against operationID. header
// must carry the actual Content-Type. Statuses not documented for the
// operation, wrong media types, missing required members, invalid const, enum
// or null values all fail. The only exceptions are the exact status/code pairs
// in undocumentedErrorResponses, validated against the pinned ErrorEnvelope.
func (v *Validator) Response(operationID string, status int, header http.Header, body []byte) error {
	indexed, ok := v.ops[operationID]
	if !ok {
		return fmt.Errorf("compat: operation %q is not in %s", operationID, v.path)
	}
	if header == nil {
		header = http.Header{}
	}
	if code := responseCode(body); status == http.StatusForbidden && slices.Contains(everyOperationForbiddenCodes, code) {
		// Approved for every operation; the body is still checked as an error
		// envelope with this exact code.
		if err := v.validateUndocumentedError(status, undocumentedError{Codes: []string{code}}, header, body); err != nil {
			return fmt.Errorf("compat: %s response %d: %w", operationID, status, err)
		}
		return nil
	}
	exception, hasException := undocumentedErrorResponses[operationID][status]
	if global, ok := everyOperationErrorResponses[status]; ok {
		exception.Codes = slices.Concat(exception.Codes, global.Codes)
		exception.RequireRetryAfterSeconds = exception.RequireRetryAfterSeconds || global.RequireRetryAfterSeconds
		hasException = true
	}
	if hasException {
		if err := v.validateUndocumentedError(status, exception, header, body); err != nil {
			return fmt.Errorf("compat: %s response %d: %w", operationID, status, err)
		}
	}
	if !responsesDocumentStatus(indexed.op.Responses, status) {
		if !hasException {
			return fmt.Errorf("compat: %s response %d is not documented and has no approved exception", operationID, status)
		}
		return nil
	}
	request := &http.Request{
		Method: indexed.Method,
		URL:    &url.URL{Path: indexed.Path},
		Header: http.Header{},
	}
	route := &routers.Route{
		Spec:      v.doc,
		Path:      indexed.Path,
		PathItem:  indexed.item,
		Method:    indexed.Method,
		Operation: indexed.op,
	}
	input := &openapi3filter.ResponseValidationInput{
		RequestValidationInput: &openapi3filter.RequestValidationInput{
			Request: request,
			Route:   route,
		},
		Options: &openapi3filter.Options{
			MultiError:            true,
			IncludeResponseStatus: true,
		},
		Status: status,
		Header: header,
		Body:   io.NopCloser(bytes.NewReader(body)),
	}
	if err := openapi3filter.ValidateResponse(v.ctx, input); err != nil {
		return fmt.Errorf("compat: %s response %d: %w", operationID, status, err)
	}
	return nil
}

func responsesDocumentStatus(responses *openapi3.Responses, status int) bool {
	if responses == nil {
		return false
	}
	return responses.Status(status) != nil || responses.Default() != nil
}

// validateUndocumentedError checks an approved exception shape: an exact
// ErrorEnvelope with ok=false, type sandbox.error, matching top-level and
// nested status/code, one of the listed codes, and any extra rule the entry
// carries.
func (v *Validator) validateUndocumentedError(status int, exception undocumentedError, header http.Header, body []byte) error {
	contentType, _, err := mime.ParseMediaType(header.Get("Content-Type"))
	if err != nil || !strings.EqualFold(contentType, "application/json") {
		return fmt.Errorf("Content-Type %q is not application/json", header.Get("Content-Type"))
	}
	var value any
	if err := json.Unmarshal(body, &value); err != nil {
		return errors.New("body is not valid JSON")
	}
	schemaRef := v.doc.Components.Schemas["ErrorEnvelope"]
	if schemaRef == nil || schemaRef.Value == nil {
		return errors.New("pinned ErrorEnvelope schema is missing")
	}
	var schemaOptions []openapi3.SchemaValidationOption
	if v.doc.IsOpenAPI31OrLater() {
		schemaOptions = append(schemaOptions, openapi3.EnableJSONSchema2020())
	}
	if err := schemaRef.Value.VisitJSON(value, schemaOptions...); err != nil {
		return fmt.Errorf("body does not match the pinned ErrorEnvelope: %w", err)
	}
	var envelope struct {
		OK     bool   `json:"ok"`
		Type   string `json:"type"`
		Status int    `json:"status"`
		Code   string `json:"code"`
		Error  struct {
			Code    string         `json:"code"`
			Status  int            `json:"status"`
			Details map[string]any `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		return errors.New("body is not a valid error envelope")
	}
	if envelope.OK {
		return errors.New("ok must be false on an error response")
	}
	if envelope.Type != "sandbox.error" {
		return fmt.Errorf("type %q is not sandbox.error", envelope.Type)
	}
	if envelope.Status != status {
		return fmt.Errorf("top-level status %d does not match HTTP status %d", envelope.Status, status)
	}
	if envelope.Error.Status != status {
		return fmt.Errorf("nested error status %d does not match HTTP status %d", envelope.Error.Status, status)
	}
	if !slices.Contains(exception.Codes, envelope.Code) {
		return fmt.Errorf("code %q is not approved for HTTP status %d", envelope.Code, status)
	}
	if envelope.Error.Code != envelope.Code {
		return fmt.Errorf("nested error code %q does not match top-level code %q", envelope.Error.Code, envelope.Code)
	}
	if exception.RequireRetryAfterSeconds {
		raw, ok := envelope.Error.Details["retryAfterSeconds"]
		seconds, isNumber := raw.(float64)
		if !ok || !isNumber || seconds <= 0 || math.Trunc(seconds) != seconds {
			return errors.New("error.details.retryAfterSeconds must be a positive integer")
		}
	}
	return nil
}

// NDJSON validates every non-empty line of body as one response frame of
// operationID. header must use the application/x-ndjson media type.
func (v *Validator) NDJSON(operationID string, status int, header http.Header, body []byte) error {
	frames := 0
	for i, line := range bytes.Split(body, []byte{'\n'}) {
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		frames++
		if err := v.Response(operationID, status, header, line); err != nil {
			return fmt.Errorf("frame %d: %w", i+1, err)
		}
	}
	if frames == 0 {
		return fmt.Errorf("compat: %s stream has no frames", operationID)
	}
	return nil
}

func repoRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("get working directory: %w", err)
	}
	for {
		if isFile(filepath.Join(dir, "go.mod")) && isFile(filepath.Join(dir, SpecPath)) {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", errors.New("repository root not found")
		}
		dir = parent
	}
}

func isFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}
