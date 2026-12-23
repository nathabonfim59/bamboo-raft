package api

import (
	"encoding/json/jsontext"
	"encoding/json/v2"
	"net/http"
	"path"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/nathabonfim59/bamboo-raft/internal/apierr"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// fileSearchQuery is the parsed query of searchFiles and findInFiles.
type fileSearchQuery struct {
	path    string
	pathSet bool
	pattern string
	regex   bool
}

// fileParseSearchQuery parses the query of searchFiles (path, pattern) or,
// with find, of findInFiles (also regex). Every refusal is 400 invalid_query:
// an unknown or repeated parameter, a missing, empty or over-long pattern, a
// glob that does not parse and a regular expression that does not compile
// (Go's RE2 syntax).
func fileParseSearchQuery(r *http.Request, find bool) (fileSearchQuery, *apierr.Error) {
	values, apiErr := coreParseQuery(r)
	if apiErr != nil {
		return fileSearchQuery{}, apiErr
	}
	for name := range values {
		if name == "path" || name == "pattern" || (find && name == "regex") {
			continue
		}
		return fileSearchQuery{}, fileInvalidQuery(name, "unsupported query parameter")
	}
	var q fileSearchQuery
	raw, ok, err := singleValue(values, "path")
	if err != nil {
		return q, fileInvalidQuery("path", "must be given at most once")
	}
	q.path, q.pathSet = raw, ok
	raw, ok, err = singleValue(values, "pattern")
	switch {
	case err != nil:
		return q, fileInvalidQuery("pattern", "must be given at most once")
	case !ok || raw == "":
		return q, fileInvalidQuery("pattern", "pattern is required")
	case len(raw) > FileSearchPatternBytes:
		return q, fileInvalidQuery("pattern", "must be at most "+strconv.Itoa(FileSearchPatternBytes)+" bytes")
	case !utf8.ValidString(raw):
		return q, fileInvalidQuery("pattern", "must be valid UTF-8")
	}
	q.pattern = raw
	if find {
		raw, ok, err := singleValue(values, "regex")
		if err != nil {
			return q, fileInvalidQuery("regex", "must be given at most once")
		}
		if ok {
			if q.regex, err = strconv.ParseBool(raw); err != nil {
				return q, fileInvalidQuery("regex", "must be a boolean")
			}
		}
	}
	switch {
	case find && q.regex:
		if _, err := regexp.Compile(q.pattern); err != nil {
			return q, fileInvalidQuery("pattern", "is not a valid regular expression (RE2 syntax)")
		}
	case !find:
		if _, err := path.Match(q.pattern, ""); err != nil {
			return q, fileInvalidQuery("pattern", "is not a valid glob")
		}
	}
	return q, nil
}

// fileReplaceSyntax is the strict first pass of the replaceInFiles body.
type fileReplaceSyntax struct {
	Paths    jsontext.Value `json:"paths,omitzero"`
	Pattern  jsontext.Value `json:"pattern,omitzero"`
	NewValue jsontext.Value `json:"newValue,omitzero"`
}

// fileDecodeReplace parses and validates the replaceInFiles body. Every
// refusal is 400 invalid_json: a missing or mistyped member, no path or more
// than FileReplaceMaxPaths, an empty pattern, a pattern or newValue over
// FileReplaceMaxBytes. A path that does not resolve is not refused here: the
// node reports it in the results.
func fileDecodeReplace(r *http.Request) (FileReplaceRequest, *apierr.Error) {
	var request FileReplaceRequest
	if apiErr := fileRequireJSONMedia(r); apiErr != nil {
		return request, apiErr
	}
	raw, err := fileReadJSONBody(r, maxFileReplaceBodyBytes)
	if err != nil {
		return request, fileJSONBodyError(err)
	}
	var syntax fileReplaceSyntax
	if err := fileDecodeJSON(raw, &syntax); err != nil {
		return request, fileInvalidJSON("request body is not valid JSON")
	}
	for _, m := range []struct {
		value jsontext.Value
		name  string
	}{{syntax.Paths, "paths"}, {syntax.Pattern, "pattern"}, {syntax.NewValue, "newValue"}} {
		if v := trimJSON(m.value); len(v) == 0 || equalJSON(v, "null") {
			return request, fileInvalidJSON(m.name + " is required")
		}
	}
	if _, apiErr := fileRequiredString(syntax.Pattern, "pattern"); apiErr != nil {
		return request, apiErr
	}
	if _, apiErr := fileRequiredString(syntax.NewValue, "newValue"); apiErr != nil {
		return request, apiErr
	}
	if err := json.Unmarshal(raw, &request); err != nil {
		return request, fileInvalidJSON("paths must be an array of strings")
	}
	switch {
	case len(request.Paths) == 0 || len(request.Paths) > FileReplaceMaxPaths:
		return request, fileInvalidJSON("paths must hold 1 to " + strconv.Itoa(FileReplaceMaxPaths) + " paths")
	case request.Pattern == "" || len(request.Pattern) > FileReplaceMaxBytes:
		return request, fileInvalidJSON("pattern must be 1 to " + strconv.Itoa(FileReplaceMaxBytes) + " bytes")
	case len(request.NewValue) > FileReplaceMaxBytes:
		return request, fileInvalidJSON("newValue must be at most " + strconv.Itoa(FileReplaceMaxBytes) + " bytes")
	}
	return request, nil
}

// fileCall is a resolved call: the target's node client and the function
// that releases it.
type fileCall struct {
	request fileRequest
	client  nodev1.NodeClient
	release func() error
}

// openCall resolves the sandbox of the request and dials its node. ok is
// false when a response was written or the caller left.
func (s *filesService) openCall(w http.ResponseWriter, r *http.Request, request fileRequest) (fileCall, bool) {
	target, apiErr, proceed := s.resolveTarget(r.Context(), request.owner, request.sandboxID)
	if !fileRespondTarget(w, r, apiErr, proceed) {
		return fileCall{}, false
	}
	client, closeClient, ok := s.dialForRequest(w, r, target.NodeID)
	if !ok {
		return fileCall{}, false
	}
	return fileCall{request: request, client: client, release: closeClient}, true
}

// searchFiles serves GET FilesSearchPath.
func (s *filesService) searchFiles(w http.ResponseWriter, r *http.Request) {
	request, ok := s.openRequest(w, r)
	if !ok {
		return
	}
	query, apiErr := fileParseSearchQuery(r, false)
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	canonical, apiErr := fileOptionalQueryPath(fileQuery{path: query.path, pathSet: query.pathSet}, "/home/user")
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	call, ok := s.openCall(w, r, request)
	if !ok {
		return
	}
	defer s.closeClient(call.release)

	response, err := call.client.SearchFiles(r.Context(), &nodev1.SearchFilesRequest{
		SandboxId: request.sandboxID,
		Path:      canonical,
		Pattern:   query.pattern,
	})
	if err != nil {
		fileWriteError(w, r, s.mapNodeError(r.Context(), fileOpSearch, request.sandboxID, err))
		return
	}
	if response == nil || len(response.GetPaths()) > FileSearchMaxPaths || len(response.GetErrors()) > FileSearchMaxErrors {
		fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpSearch, request.sandboxID, "search_bounds"))
		return
	}
	for _, p := range response.GetPaths() {
		if !fileBelow(p, canonical) {
			fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpSearch, request.sandboxID, "search_path"))
			return
		}
	}
	fileWriteSuccess(w, r, http.StatusOK, TypeFileSearch,
		NewFileSearchResponse(response.GetPaths(), response.GetTruncated(), response.GetErrors()))
}

// findInFiles serves GET FilesFindPath.
func (s *filesService) findInFiles(w http.ResponseWriter, r *http.Request) {
	request, ok := s.openRequest(w, r)
	if !ok {
		return
	}
	query, apiErr := fileParseSearchQuery(r, true)
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	canonical, apiErr := fileOptionalQueryPath(fileQuery{path: query.path, pathSet: query.pathSet}, "/home/user")
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	call, ok := s.openCall(w, r, request)
	if !ok {
		return
	}
	defer s.closeClient(call.release)

	response, err := call.client.FindInFiles(r.Context(), &nodev1.FindInFilesRequest{
		SandboxId: request.sandboxID,
		Path:      canonical,
		Pattern:   query.pattern,
		Regex:     query.regex,
	})
	if err != nil {
		fileWriteError(w, r, s.mapNodeError(r.Context(), fileOpFind, request.sandboxID, err))
		return
	}
	if response == nil || len(response.GetMatches()) > FileFindMaxMatches || len(response.GetErrors()) > FileSearchMaxErrors {
		fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpFind, request.sandboxID, "find_bounds"))
		return
	}
	matches := make([]FileFindMatch, 0, len(response.GetMatches()))
	for _, m := range response.GetMatches() {
		if m == nil || m.GetLine() == 0 || utf8.RuneCountInString(m.GetContent()) > FileFindMaxChars ||
			!(fileBelow(m.GetPath(), canonical) || m.GetPath() == canonical) {
			fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpFind, request.sandboxID, "find_match"))
			return
		}
		matches = append(matches, FileFindMatch{File: m.GetPath(), Line: m.GetLine(), Content: m.GetContent()})
	}
	fileWriteSuccess(w, r, http.StatusOK, TypeFileFind,
		NewFileFindResponse(matches, response.GetTruncated(), response.GetErrors()))
}

// replaceInFiles serves POST FilesReplacePath.
func (s *filesService) replaceInFiles(w http.ResponseWriter, r *http.Request) {
	request, ok := s.openRequest(w, r)
	if !ok {
		return
	}
	if _, apiErr := fileParseQuery(r, false, false, false); apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	body, apiErr := fileDecodeReplace(r)
	if apiErr != nil {
		fileWriteError(w, r, apiErr)
		return
	}
	call, ok := s.openCall(w, r, request)
	if !ok {
		return
	}
	defer s.closeClient(call.release)

	response, err := call.client.ReplaceInFiles(r.Context(), &nodev1.ReplaceInFilesRequest{
		SandboxId: request.sandboxID,
		Paths:     body.Paths,
		Pattern:   body.Pattern,
		NewValue:  body.NewValue,
	})
	if err != nil {
		fileWriteError(w, r, s.mapNodeError(r.Context(), fileOpReplace, request.sandboxID, err))
		return
	}
	if response == nil || len(response.GetResults()) != len(body.Paths) {
		fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpReplace, request.sandboxID, "replace_results"))
		return
	}
	results := make([]FileReplaceResult, 0, len(body.Paths))
	for i, res := range response.GetResults() {
		if res == nil || res.GetPath() != body.Paths[i] || res.GetOk() != (res.GetError() == "") ||
			!fileReplaceErrorKnown(res.GetError()) || (!res.GetOk() && res.GetReplacements() != 0) {
			fileWriteError(w, r, s.unaryContractViolation(r.Context(), fileOpReplace, request.sandboxID, "replace_result"))
			return
		}
		results = append(results, FileReplaceResult{
			File: res.GetPath(), Success: res.GetOk(), Replacements: res.GetReplacements(), Error: res.GetError(),
		})
	}
	fileWriteSuccess(w, r, http.StatusOK, TypeFileReplaced, NewFileReplaceResponse(results))
}

// fileReplaceErrorKnown reports whether e is "" or one of the node's per-path
// outcomes.
func fileReplaceErrorKnown(e string) bool {
	switch e {
	case "", FileReplaceInvalidPath, FileReplaceNotFound, FileReplaceIsSymlink,
		FileReplaceNotAFile, FileReplaceTooLarge, FileReplaceFailed:
		return true
	}
	return false
}

// fileBelow reports whether p is a canonical path strictly below dir.
func fileBelow(p, dir string) bool {
	canonical, err := fileCanonicalPath(p)
	return err == nil && canonical == p && strings.HasPrefix(p, strings.TrimSuffix(dir, "/")+"/")
}
