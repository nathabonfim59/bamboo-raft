package guest

import (
	"bufio"
	"context"
	"encoding/json/v2"
	"errors"
	"path"
	"slices"
	"strings"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
	"github.com/nathabonfim59/bamboo-raft/internal/proto/nodev1"
)

// SearchFiles lists the entries under a directory whose name matches a glob,
// as the sandbox user and without following a symlink.
func (s *Service) SearchFiles(ctx context.Context, req *guestv1.SearchFilesRequest) (*nodev1.SearchFilesResponse, error) {
	return s.files.searchFiles(ctx, req.GetPath(), req.GetPattern())
}

// FindInFiles lists the lines under a path that hold a text or match a
// regular expression, as the sandbox user and without following a symlink.
func (s *Service) FindInFiles(ctx context.Context, req *guestv1.FindInFilesRequest) (*nodev1.FindInFilesResponse, error) {
	return s.files.findInFiles(ctx, req.GetPath(), req.GetPattern(), req.GetRegex())
}

// ReplaceInFiles replaces a text in each listed file, as the sandbox user.
func (s *Service) ReplaceInFiles(ctx context.Context, req *guestv1.ReplaceInFilesRequest) (*nodev1.ReplaceInFilesResponse, error) {
	return s.files.replaceInFiles(ctx, req.GetPaths(), req.GetPattern(), req.GetNewValue())
}

// --- Helper protocol --------------------------------------------------------
//
// A search or find streams its result as walk batch frames of paths or
// matches (a result can be larger than one frame), then one result frame that
// counts them and carries the truncation and the errors lines. A replace
// answers with one result frame.

// walkBatchBytes is the size at which the child ends a batch. It is far
// under maxHelperFrame even when JSON escapes every byte of the last item.
const walkBatchBytes = 128 << 10

// walkBatchDTO is one walk batch frame: paths of a search or matches of a
// find, never both.
type walkBatchDTO struct {
	Paths   []string       `json:"paths,omitempty"`
	Matches []findMatchDTO `json:"matches,omitempty"`
}

// findMatchDTO mirrors nodev1.FindMatch over JSON.
type findMatchDTO struct {
	Path    string `json:"path"`
	Line    uint32 `json:"line"`
	Content string `json:"content"`
}

// walkEndDTO ends a walk: how many items the batches held, and the rest of
// the response.
type walkEndDTO struct {
	Count     uint32   `json:"count"`
	Truncated bool     `json:"truncated,omitempty"`
	Errors    []string `json:"errors,omitempty"`
}

// replaceItemDTO is the outcome for one path of a replace. The path is not
// repeated: the parent has it.
type replaceItemDTO struct {
	OK           bool   `json:"ok,omitempty"`
	Replacements uint32 `json:"replacements,omitempty"`
	Error        string `json:"error,omitempty"`
}

// replaceResultDTO is the result frame of a replace, one item per path.
type replaceResultDTO struct {
	Results []replaceItemDTO `json:"results"`
}

// serveHelperSearch is the child's side of search, find and replace.
func serveHelperSearch(ctx context.Context, fs *fileServer, req helperRequest, out *bufio.Writer) error {
	switch req.Op {
	case helperOpSearch:
		res, err := fs.searchFiles(ctx, req.Path, req.Pattern)
		if err != nil {
			return sendHelperError(out, err)
		}
		return writeWalkResult(out, res.GetPaths(), nil, res.GetTruncated(), res.GetErrors())
	case helperOpFind:
		res, err := fs.findInFiles(ctx, req.Path, req.Pattern, req.Regex)
		if err != nil {
			return sendHelperError(out, err)
		}
		matches := make([]findMatchDTO, len(res.GetMatches()))
		for i, m := range res.GetMatches() {
			matches[i] = findMatchDTO{Path: m.GetPath(), Line: m.GetLine(), Content: m.GetContent()}
		}
		return writeWalkResult(out, nil, matches, res.GetTruncated(), res.GetErrors())
	default: // helperOpReplace
		res, err := fs.replaceInFiles(ctx, req.Paths, req.Pattern, req.NewValue)
		if err != nil {
			return sendHelperError(out, err)
		}
		items := make([]replaceItemDTO, len(res.GetResults()))
		for i, r := range res.GetResults() {
			items[i] = replaceItemDTO{OK: r.GetOk(), Replacements: r.GetReplacements(), Error: r.GetError()}
		}
		return writeHelperJSON(out, frameResult, replaceResultDTO{Results: items})
	}
}

// writeWalkResult sends paths or matches in batches of about walkBatchBytes,
// then the end frame.
func writeWalkResult(out *bufio.Writer, paths []string, matches []findMatchDTO, truncated bool, errs []string) error {
	var batch walkBatchDTO
	size := 0
	flush := func() error {
		if len(batch.Paths) == 0 && len(batch.Matches) == 0 {
			return nil
		}
		err := writeHelperJSON(out, frameWalkBatch, batch)
		batch, size = walkBatchDTO{}, 0
		return err
	}
	for _, p := range paths {
		batch.Paths = append(batch.Paths, p)
		if size += len(p) + 4; size >= walkBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	for _, m := range matches {
		batch.Matches = append(batch.Matches, m)
		if size += len(m.Path) + len(m.Content) + 32; size >= walkBatchBytes {
			if err := flush(); err != nil {
				return err
			}
		}
	}
	if err := flush(); err != nil {
		return err
	}
	return writeHelperJSON(out, frameResult, walkEndDTO{
		Count: uint32(len(paths) + len(matches)), Truncated: truncated, Errors: errs,
	})
}

// --- Parent side -----------------------------------------------------------

// validWalkPath reports whether p is a clean absolute path under /home/user
// or /tmp, the shape of every path a walk reports.
func validWalkPath(p string) bool {
	if p == "" || len(p) > maxPathLen || !path.IsAbs(p) || path.Clean(p) != p || !utf8.ValidString(p) {
		return false
	}
	return strings.HasPrefix(p, homeSpec+"/") || strings.HasPrefix(p, tmpSpec+"/")
}

// walk runs a search or find in a helper and passes each batch to onBatch,
// which checks it and returns an error for a malformed one. At most limit
// items may arrive. It returns the end frame once the child reported
// everything and exited.
func (h *helperFiles) walk(ctx context.Context, req helperRequest, limit int, onBatch func(walkBatchDTO) error) (walkEndDTO, error) {
	conn, err := h.start(ctx, false)
	if err != nil {
		return walkEndDTO{}, err
	}
	if err := conn.writeRequest(req); err != nil {
		return walkEndDTO{}, conn.fail(ctx, err)
	}
	total := 0
	for {
		kind, payload, err := conn.read()
		if err != nil {
			return walkEndDTO{}, conn.fail(ctx, err)
		}
		switch kind {
		case frameWalkBatch:
			var batch walkBatchDTO
			if err := json.Unmarshal(payload, &batch, json.RejectUnknownMembers(true)); err != nil {
				return walkEndDTO{}, conn.protocolf("walk batch: %v", err)
			}
			total += len(batch.Paths) + len(batch.Matches)
			if len(batch.Paths)+len(batch.Matches) == 0 || total > limit {
				return walkEndDTO{}, conn.protocolf("walk batch of %d items, %d in all, limit %d", len(batch.Paths)+len(batch.Matches), total, limit)
			}
			if err := onBatch(batch); err != nil {
				return walkEndDTO{}, conn.protocolf("%v", err)
			}
		case frameResult:
			var end walkEndDTO
			if err := json.Unmarshal(payload, &end, json.RejectUnknownMembers(true)); err != nil {
				return walkEndDTO{}, conn.protocolf("walk end: %v", err)
			}
			if int(end.Count) != total {
				return walkEndDTO{}, conn.protocolf("walk count mismatch: end %d, batches %d", end.Count, total)
			}
			if len(end.Errors) > maxWalkErrors || slices.ContainsFunc(end.Errors, func(e string) bool {
				return len(e) > 2*maxPathLen || !utf8.ValidString(e)
			}) {
				return walkEndDTO{}, conn.protocolf("walk end: malformed errors")
			}
			if err := conn.finishOK(); err != nil {
				return walkEndDTO{}, err
			}
			return end, nil
		case frameError:
			return walkEndDTO{}, conn.finishOpError(payload)
		default:
			return walkEndDTO{}, conn.protocolf("unexpected frame %d in a walk result", kind)
		}
	}
}

func (h *helperFiles) searchFiles(ctx context.Context, p, pattern string) (*nodev1.SearchFilesResponse, error) {
	out := &nodev1.SearchFilesResponse{}
	end, err := h.walk(ctx, helperRequest{Op: helperOpSearch, Path: p, Pattern: pattern}, maxSearchPaths, func(b walkBatchDTO) error {
		if len(b.Matches) > 0 {
			return errors.New("matches in a search result")
		}
		for _, q := range b.Paths {
			if !validWalkPath(q) {
				return errors.New("invalid path in a search result")
			}
		}
		out.Paths = append(out.Paths, b.Paths...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	out.Truncated, out.Errors = end.Truncated, end.Errors
	return out, nil
}

func (h *helperFiles) findInFiles(ctx context.Context, p, pattern string, regex bool) (*nodev1.FindInFilesResponse, error) {
	out := &nodev1.FindInFilesResponse{}
	end, err := h.walk(ctx, helperRequest{Op: helperOpFind, Path: p, Pattern: pattern, Regex: regex}, maxFindMatches, func(b walkBatchDTO) error {
		if len(b.Paths) > 0 {
			return errors.New("paths in a find result")
		}
		for _, m := range b.Matches {
			if !validWalkPath(m.Path) || m.Line == 0 || !utf8.ValidString(m.Content) || utf8.RuneCountInString(m.Content) > maxMatchChars {
				return errors.New("invalid match in a find result")
			}
			out.Matches = append(out.Matches, &nodev1.FindMatch{Path: m.Path, Line: m.Line, Content: m.Content})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	out.Truncated, out.Errors = end.Truncated, end.Errors
	return out, nil
}

// replaceInFiles runs a replace in a helper. A path over maxPathLen is sent
// as "" (the child reports it invalid_path) so that no request outgrows a
// frame; the results carry the paths as the caller gave them.
func (h *helperFiles) replaceInFiles(ctx context.Context, paths []string, pattern, value string) (*nodev1.ReplaceInFilesResponse, error) {
	sent := make([]string, len(paths))
	for i, p := range paths {
		if len(p) <= maxPathLen {
			sent[i] = p
		}
	}
	var res replaceResultDTO
	if err := h.simple(ctx, helperRequest{Op: helperOpReplace, Paths: sent, Pattern: pattern, NewValue: value}, &res); err != nil {
		return nil, err
	}
	if len(res.Results) != len(paths) {
		return nil, status.Errorf(codes.Internal, "%s: %d replace results for %d paths", errHelperProtocol, len(res.Results), len(paths))
	}
	out := &nodev1.ReplaceInFilesResponse{}
	for i, r := range res.Results {
		switch r.Error {
		case "", replaceInvalidPath, replaceNotFound, replaceIsSymlink, replaceNotAFile, replaceTooLarge, replaceFailed:
		default:
			return nil, status.Errorf(codes.Internal, "%s: unknown replace error %q", errHelperProtocol, r.Error)
		}
		if r.OK != (r.Error == "") || (!r.OK && r.Replacements != 0) {
			return nil, status.Errorf(codes.Internal, "%s: inconsistent replace result", errHelperProtocol)
		}
		out.Results = append(out.Results, &nodev1.ReplaceResult{Path: paths[i], Ok: r.OK, Replacements: r.Replacements, Error: r.Error})
	}
	return out, nil
}
