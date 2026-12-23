package api

// Search, find and replace in a sandbox's files: the v1 API's
// GET /files/search, GET /files/find and POST /files/replace. The node does
// the work (nodev1.Node.SearchFiles, FindInFiles, ReplaceInFiles); the
// limits below are the ones its contract fixes and the handlers check the
// node's answers against them.

const (
	// FilesSearchPath is searchFiles (GET).
	FilesSearchPath = "/api/v1/sandboxes/{sandboxId}/files/search"
	// FilesFindPath is findInFiles (GET).
	FilesFindPath = "/api/v1/sandboxes/{sandboxId}/files/find"
	// FilesReplacePath is replaceInFiles (POST).
	FilesReplacePath = "/api/v1/sandboxes/{sandboxId}/files/replace"
)

// Success envelope discriminators of the search operations.
const (
	TypeFileSearch   = "file.search"
	TypeFileFind     = "file.find"
	TypeFileReplaced = "file.replaced"
)

// Limits of the search operations, from nodev1.Node.
const (
	// FileSearchMaxPaths is the most paths one search answers with.
	FileSearchMaxPaths = 10_000
	// FileFindMaxMatches is the most matches one find answers with.
	FileFindMaxMatches = 1_000
	// FileFindMaxChars is the most characters (code points) of a match's line.
	FileFindMaxChars = 500
	// FileSearchMaxErrors is the most errors lines of a search or find.
	FileSearchMaxErrors = 100
	// FileSearchPatternBytes is the longest glob or find pattern, in bytes.
	FileSearchPatternBytes = 1024
	// FileReplaceMaxPaths is the most paths of one replace.
	FileReplaceMaxPaths = 100
	// FileReplaceMaxBytes is the longest pattern and the longest newValue of
	// a replace, in bytes.
	FileReplaceMaxBytes = 64 << 10
)

// maxFileReplaceBodyBytes bounds the body of a replace: a pattern and a
// newValue of FileReplaceMaxBytes each with every byte escaped as \u00XX,
// and FileReplaceMaxPaths paths of room for the same.
const maxFileReplaceBodyBytes = 2 << 20

// Values of FileReplaceResult.Error, the node's per-path outcomes.
const (
	FileReplaceInvalidPath = "invalid_path"
	FileReplaceNotFound    = "not_found"
	FileReplaceIsSymlink   = "is_symlink"
	FileReplaceNotAFile    = "not_a_file"
	FileReplaceTooLarge    = "too_large"
	FileReplaceFailed      = "failed"
)

// FileSearchResponse is the searchFiles success body. The envelope adds ok
// and file.search. Errors is left out when empty.
type FileSearchResponse struct {
	SuccessBase
	Success   bool     `json:"success"`
	Files     []string `json:"files"`
	Truncated bool     `json:"truncated"`
	Errors    []string `json:"errors,omitempty"`
}

// NewFileSearchResponse builds a searchFiles success body. A nil files
// becomes an empty array.
func NewFileSearchResponse(files []string, truncated bool, errs []string) FileSearchResponse {
	if files == nil {
		files = []string{}
	}
	return FileSearchResponse{
		SuccessBase: success(TypeFileSearch),
		Success:     true,
		Files:       files,
		Truncated:   truncated,
		Errors:      errs,
	}
}

// FileFindMatch is one line that matched.
type FileFindMatch struct {
	File    string `json:"file"`
	Line    uint32 `json:"line"`
	Content string `json:"content"`
}

// FileFindResponse is the findInFiles success body. The envelope adds ok and
// file.find. Errors is left out when empty.
type FileFindResponse struct {
	SuccessBase
	Success   bool            `json:"success"`
	Matches   []FileFindMatch `json:"matches"`
	Truncated bool            `json:"truncated"`
	Errors    []string        `json:"errors,omitempty"`
}

// NewFileFindResponse builds a findInFiles success body. A nil matches
// becomes an empty array.
func NewFileFindResponse(matches []FileFindMatch, truncated bool, errs []string) FileFindResponse {
	if matches == nil {
		matches = []FileFindMatch{}
	}
	return FileFindResponse{
		SuccessBase: success(TypeFileFind),
		Success:     true,
		Matches:     matches,
		Truncated:   truncated,
		Errors:      errs,
	}
}

// FileReplaceRequest is the replaceInFiles request body.
type FileReplaceRequest struct {
	Paths    []string `json:"paths"`
	Pattern  string   `json:"pattern"`
	NewValue string   `json:"newValue"`
}

// FileReplaceResult is the outcome for one path of a replace. File is the
// path as the request gave it.
type FileReplaceResult struct {
	File         string `json:"file"`
	Success      bool   `json:"success"`
	Replacements uint32 `json:"replacements"`
	Error        string `json:"error,omitempty"`
}

// FileReplaceResponse is the replaceInFiles success body. The envelope adds
// ok and file.replaced.
type FileReplaceResponse struct {
	SuccessBase
	Success bool                `json:"success"`
	Results []FileReplaceResult `json:"results"`
}

// NewFileReplaceResponse builds a replaceInFiles success body.
func NewFileReplaceResponse(results []FileReplaceResult) FileReplaceResponse {
	return FileReplaceResponse{
		SuccessBase: success(TypeFileReplaced),
		Success:     true,
		Results:     results,
	}
}
