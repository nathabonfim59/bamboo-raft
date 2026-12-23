package guest_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nathabonfim59/bamboo-raft/internal/proto/guestv1"
)

// These tests send search, find and replace through the whole service, once
// in-process and once through the credential-dropped file helper and its
// framed protocol, over real directories. Walk limits, symlink rules and the
// replace internals are in search_internal_test.go.

// srchSvcModes are the two ways the service runs its file operations.
func srchSvcModes() []struct {
	name string
	new  func(*testing.T) *harness
} {
	return []struct {
		name string
		new  func(*testing.T) *harness
	}{
		{"InProcess", func(t *testing.T) *harness { return newHarness(t, nil) }},
		{"Helper", newHelperHarness},
	}
}

// srchSvcCtx is a call context that ends with the test.
func srchSvcCtx(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestSearchFindReplaceService: the three operations end to end, with the
// symlink rules and the per-path replace errors, in both modes.
func TestSearchFindReplaceService(t *testing.T) {
	for _, mode := range srchSvcModes() {
		t.Run(mode.name, func(t *testing.T) {
			h := mode.new(t)
			ctx := srchSvcCtx(t)
			outside := t.TempDir()
			fileWrite(t, outside, "secret.py", "beta secret\n", 0o644)
			fileWrite(t, h.home, "proj/a.py", "alpha\n", 0o644)
			fileWrite(t, h.home, "proj/sub/b.py", "x = 1\n", 0o644)
			fileWrite(t, h.home, "proj/sub/c.txt", "beta line\nother\nbeta again\n", 0o644)
			if err := os.Symlink("sub", filepath.Join(h.home, "proj/link.py")); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, filepath.Join(h.home, "proj/out")); err != nil {
				t.Fatal(err)
			}

			search, err := h.c.SearchFiles(ctx, &guestv1.SearchFilesRequest{Path: "proj", Pattern: "*.py"})
			if err != nil {
				t.Fatalf("SearchFiles: %v", err)
			}
			want := []string{"/home/user/proj/a.py", "/home/user/proj/link.py", "/home/user/proj/sub/b.py"}
			if !slices.Equal(search.Paths, want) || search.Truncated || len(search.Errors) > 0 {
				t.Errorf("SearchFiles = %v truncated=%v errors=%v, want %v", search.Paths, search.Truncated, search.Errors, want)
			}

			for _, tc := range []struct {
				name, path, pattern string
				code                codes.Code
				searchOnly          bool // find takes a file, and its pattern is not a glob
			}{
				{"LinkAtPath", "proj/link.py", "*", codes.InvalidArgument, false},
				{"LinkOnTheWay", "proj/link.py/b.py", "*", codes.InvalidArgument, false},
				{"LinkOutside", "proj/out", "*", codes.InvalidArgument, false},
				{"File", "proj/a.py", "*", codes.InvalidArgument, true},
				{"Missing", "proj/nope", "*", codes.NotFound, false},
				{"OutsideRoots", "/etc", "*", codes.InvalidArgument, false},
				{"BadGlob", "proj", "[", codes.InvalidArgument, true},
				{"EmptyPattern", "proj", "", codes.InvalidArgument, false},
			} {
				_, err := h.c.SearchFiles(ctx, &guestv1.SearchFilesRequest{Path: tc.path, Pattern: tc.pattern})
				if got := status.Code(err); got != tc.code {
					t.Errorf("SearchFiles %s: code %v (%v), want %v", tc.name, got, err, tc.code)
				}
				if tc.searchOnly {
					continue
				}
				_, err = h.c.FindInFiles(ctx, &guestv1.FindInFilesRequest{Path: tc.path, Pattern: tc.pattern})
				if got := status.Code(err); got != tc.code {
					t.Errorf("FindInFiles %s: code %v (%v), want %v", tc.name, got, err, tc.code)
				}
			}

			find, err := h.c.FindInFiles(ctx, &guestv1.FindInFilesRequest{Path: "proj", Pattern: "beta"})
			if err != nil {
				t.Fatalf("FindInFiles: %v", err)
			}
			var got []string
			for _, m := range find.Matches {
				got = append(got, fmt.Sprintf("%s:%d:%s", m.Path, m.Line, m.Content))
			}
			wantMatches := []string{"/home/user/proj/sub/c.txt:1:beta line", "/home/user/proj/sub/c.txt:3:beta again"}
			if !slices.Equal(got, wantMatches) || find.Truncated {
				t.Errorf("FindInFiles = %v truncated=%v, want %v (the link to outside is not followed)", got, find.Truncated, wantMatches)
			}
			re, err := h.c.FindInFiles(ctx, &guestv1.FindInFilesRequest{Path: "proj/sub/c.txt", Pattern: "^b.t+a ag", Regex: true})
			if err != nil || len(re.Matches) != 1 || re.Matches[0].Line != 3 {
				t.Errorf("FindInFiles regex on one file = %v, %v", re, err)
			}
			if _, err := h.c.FindInFiles(ctx, &guestv1.FindInFilesRequest{Path: "proj", Pattern: "(", Regex: true}); status.Code(err) != codes.InvalidArgument {
				t.Errorf("FindInFiles with a bad regex: %v", err)
			}

			rep, err := h.c.ReplaceInFiles(ctx, &guestv1.ReplaceInFilesRequest{
				Paths:   []string{"proj/sub/c.txt", "proj/link.py", "proj/nope", "proj/sub"},
				Pattern: "beta", NewValue: "gamma",
			})
			if err != nil {
				t.Fatalf("ReplaceInFiles: %v", err)
			}
			var summary []string
			for _, r := range rep.Results {
				summary = append(summary, fmt.Sprintf("%s %v %d %s", r.Path, r.Ok, r.Replacements, r.Error))
			}
			wantSummary := []string{
				"proj/sub/c.txt true 2 ", "proj/link.py false 0 is_symlink", "proj/nope false 0 not_found", "proj/sub false 0 not_a_file",
			}
			if !slices.Equal(summary, wantSummary) {
				t.Errorf("ReplaceInFiles = %q, want %q", summary, wantSummary)
			}
			if b, err := os.ReadFile(filepath.Join(h.home, "proj/sub/c.txt")); err != nil || string(b) != "gamma line\nother\ngamma again\n" {
				t.Errorf("c.txt holds %q (%v)", b, err)
			}
			if b, err := os.ReadFile(filepath.Join(outside, "secret.py")); err != nil || string(b) != "beta secret\n" {
				t.Errorf("a file behind a link changed: %q (%v)", b, err)
			}
			for _, bad := range []*guestv1.ReplaceInFilesRequest{
				{Pattern: "a", NewValue: "b"},
				{Paths: []string{"proj/a.py"}, NewValue: "b"},
			} {
				if _, err := h.c.ReplaceInFiles(ctx, bad); status.Code(err) != codes.InvalidArgument {
					t.Errorf("ReplaceInFiles(%v): %v, want InvalidArgument", bad, err)
				}
			}
			// A path over the Linux limit is one path's invalid_path, not a
			// failed call, in the helper too.
			long, err := h.c.ReplaceInFiles(ctx, &guestv1.ReplaceInFilesRequest{
				Paths: []string{strings.Repeat("a", 5000), "proj/a.py"}, Pattern: "alpha", NewValue: "omega",
			})
			if err != nil || len(long.Results) != 2 || long.Results[0].Error != "invalid_path" || long.Results[0].Path != strings.Repeat("a", 5000) || !long.Results[1].Ok {
				t.Errorf("ReplaceInFiles with a 5000-byte path = %v, %v", long, err)
			}
		})
	}
}

// TestSearchFindLimitsService: the caps arrive whole through the helper's
// batched frames (10,000 paths and 1,000 long matches are several frames).
func TestSearchFindLimitsService(t *testing.T) {
	for _, mode := range srchSvcModes() {
		t.Run(mode.name, func(t *testing.T) {
			h := mode.new(t)
			ctx := srchSvcCtx(t)
			if err := os.MkdirAll(filepath.Join(h.home, "many"), 0o755); err != nil {
				t.Fatal(err)
			}
			for i := range 10_001 {
				if err := os.WriteFile(filepath.Join(h.home, "many", fmt.Sprintf("file-with-a-longer-name-%05d.log", i)), nil, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			search, err := h.c.SearchFiles(ctx, &guestv1.SearchFilesRequest{Path: "many", Pattern: "*.log"})
			if err != nil {
				t.Fatal(err)
			}
			if len(search.Paths) != 10_000 || !search.Truncated || !slices.IsSorted(search.Paths) {
				t.Errorf("SearchFiles of 10,001 files: %d paths, truncated=%v, sorted=%v; want 10,000 sorted and truncated",
					len(search.Paths), search.Truncated, slices.IsSorted(search.Paths))
			}

			line := strings.Repeat("beta ", 80) + "\n" // 400 characters and the newline
			fileWrite(t, h.home, "lines/a.txt", strings.Repeat(line, 1001), 0o644)
			find, err := h.c.FindInFiles(ctx, &guestv1.FindInFilesRequest{Path: "lines", Pattern: "beta"})
			if err != nil {
				t.Fatal(err)
			}
			if len(find.Matches) != 1000 || !find.Truncated {
				t.Fatalf("FindInFiles of 1,001 lines: %d matches, truncated=%v; want 1,000 and truncated", len(find.Matches), find.Truncated)
			}
			for i, m := range find.Matches {
				if m.Line != uint32(i+1) || len(m.Content) != 400 { // the newline is not content
					t.Fatalf("match %d is line %d with %d bytes", i, m.Line, len(m.Content))
				}
			}
		})
	}
}
