package environments

import (
	"errors"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Errors of the host, URL and credential checks. They are fixed texts: none
// quotes what was given.
var (
	// ErrInvalidHost means a host that is not host[:port].
	ErrInvalidHost = errors.New("environments: invalid git host")
	// ErrInvalidRepositoryURL means a repository URL that is not an https URL
	// of the form https://host/owner/name, without user info, query or fragment.
	ErrInvalidRepositoryURL = errors.New("environments: invalid repository URL")
	// ErrInvalidGitUsername means an empty or too long user name, or one with
	// control characters.
	ErrInvalidGitUsername = errors.New("environments: invalid git username")
	// ErrInvalidGitToken means an empty or too long token, or one with a
	// character other than printable ASCII (git's credential protocol is
	// line-based).
	ErrInvalidGitToken = errors.New("environments: invalid git token")
)

// Limits of git credentials and repository URLs.
const (
	MaxGitHostBytes     = 255
	MaxGitUsernameBytes = 255
	MaxGitTokenBytes    = 4096
	MaxRepositoryURL    = 2048
)

// CanonicalHost returns the form of a git host that credentials and repositories
// are matched by: host[:port], lower case, with the port 443 dropped (https'
// default; git sends the port in its host field when it is not the default). An
// IPv6 address is in brackets. User info, a path, a query, a fragment, blanks
// and a zone are refused with [ErrInvalidHost].
func CanonicalHost(host string) (string, error) {
	if host == "" || len(host) > MaxGitHostBytes {
		return "", ErrInvalidHost
	}
	// Every byte >= 0x80 is refused before anything is lower-cased: Unicode case
	// mapping turns U+212A and U+0130 into the ASCII letters k and i, so a host
	// that is not ASCII would pass as another. An internationalised name is
	// given in its ASCII "xn--" form.
	for i := range len(host) {
		if host[i] >= utf8.RuneSelf {
			return "", ErrInvalidHost
		}
	}
	name, port := host, ""
	if strings.HasPrefix(host, "[") {
		closing := strings.IndexByte(host, ']')
		if closing < 0 {
			return "", ErrInvalidHost
		}
		addr, err := netip.ParseAddr(host[1:closing])
		if err != nil || !addr.Is6() || addr.Zone() != "" {
			return "", ErrInvalidHost
		}
		name = "[" + addr.String() + "]"
		switch rest := host[closing+1:]; {
		case rest == "":
		case strings.HasPrefix(rest, ":"):
			port = rest[1:]
		default:
			return "", ErrInvalidHost
		}
		if port == "" && strings.HasSuffix(host, ":") {
			return "", ErrInvalidHost
		}
	} else {
		if i := strings.LastIndexByte(host, ':'); i >= 0 {
			name, port = host[:i], host[i+1:]
			if port == "" {
				return "", ErrInvalidHost
			}
		}
		name = strings.ToLower(name)
		if !validHostName(name) {
			return "", ErrInvalidHost
		}
	}
	if port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 || strconv.Itoa(n) != port {
			return "", ErrInvalidHost
		}
		if n == 443 {
			port = ""
		}
	}
	if port == "" {
		return name, nil
	}
	return name + ":" + port, nil
}

// validHostName reports a lower case DNS name or IPv4 address: labels of
// letters, digits, hyphens and underscores, separated by single dots, none
// starting or ending with a hyphen.
func validHostName(name string) bool {
	if name == "" {
		return false
	}
	for label := range strings.SplitSeq(name, ".") {
		if label == "" || label[0] == '-' || label[len(label)-1] == '-' {
			return false
		}
		for i := 0; i < len(label); i++ {
			switch c := label[i]; {
			case c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_':
			default:
				return false
			}
		}
	}
	return true
}

// RepositoryURL is a repository URL read by [ParseRepositoryURL].
type RepositoryURL struct {
	// URL is the URL as it was given; it is what is cloned.
	URL string
	// Key is the canonical form two spellings of one repository share:
	// https://HOST/FULLNAME with the host from [CanonicalHost], no trailing
	// slash and no trailing .git.
	Key string
	// Host is the canonical host.
	Host string
	// FullName is the path without slashes at the ends and without .git, as
	// "owner/name" (more segments for hosts with subgroups).
	FullName string
	// Name is the last segment of FullName.
	Name string
}

// ParseRepositoryURL checks a repository URL: https only, a host
// [CanonicalHost] accepts, a path of at least two segments of letters, digits,
// dots, hyphens and underscores (none of them "." or ".."), and no user info,
// query or fragment. A token in a URL would end up in logs and in `git remote`,
// so none is accepted. The error is [ErrInvalidRepositoryURL].
func ParseRepositoryURL(raw string) (RepositoryURL, error) {
	if raw == "" || len(raw) > MaxRepositoryURL || !utf8.ValidString(raw) {
		return RepositoryURL{}, ErrInvalidRepositoryURL
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] <= ' ' || raw[i] == 0x7f || raw[i] == '\\' || raw[i] == '%' {
			return RepositoryURL{}, ErrInvalidRepositoryURL
		}
	}
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.User != nil || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || u.Opaque != "" || strings.ContainsAny(raw, "?#@") {
		return RepositoryURL{}, ErrInvalidRepositoryURL
	}
	host, err := CanonicalHost(u.Host)
	if err != nil {
		return RepositoryURL{}, ErrInvalidRepositoryURL
	}
	full := strings.TrimRight(u.Path, "/")
	full = strings.TrimSuffix(full, ".git")
	full = strings.TrimPrefix(full, "/")
	// One .git is cut. A name that still ends in .git would make a key the
	// database refuses (url_key must not end in .git, in this letter case).
	if strings.HasSuffix(full, ".git") {
		return RepositoryURL{}, ErrInvalidRepositoryURL
	}
	segments := strings.Split(full, "/")
	if len(segments) < 2 {
		return RepositoryURL{}, ErrInvalidRepositoryURL
	}
	for _, seg := range segments {
		if seg == "" || seg == "." || seg == ".." {
			return RepositoryURL{}, ErrInvalidRepositoryURL
		}
		for i := 0; i < len(seg); i++ {
			switch c := seg[i]; {
			case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c >= '0' && c <= '9', c == '-', c == '_', c == '.':
			default:
				return RepositoryURL{}, ErrInvalidRepositoryURL
			}
		}
	}
	return RepositoryURL{
		URL:      raw,
		Key:      "https://" + host + "/" + full,
		Host:     host,
		FullName: full,
		Name:     segments[len(segments)-1],
	}, nil
}

// ValidRepositoryDirectory reports whether a repository's name can be the
// directory its clone gets in the home directory: one path element of at most
// 255 bytes that does not begin with a hyphen or a dot. A name with a dot would
// take a place programs read, such as .ssh, .config or .git; only .github is
// allowed, a common repository that nothing in a home directory reads.
func ValidRepositoryDirectory(name string) bool {
	if name == ".github" {
		return true
	}
	return name != "" && len(name) <= 255 && name[0] != '-' && name[0] != '.' &&
		!strings.ContainsAny(name, "/\x00")
}

// ValidateGitUsername checks the user name of a git credential.
func ValidateGitUsername(username string) error {
	if username == "" || len(username) > MaxGitUsernameBytes || !utf8.ValidString(username) {
		return ErrInvalidGitUsername
	}
	for i := 0; i < len(username); i++ {
		if username[i] < ' ' || username[i] == 0x7f {
			return ErrInvalidGitUsername
		}
	}
	return nil
}

// ValidateGitToken checks the secret of a git credential.
func ValidateGitToken(token string) error {
	if token == "" || len(token) > MaxGitTokenBytes {
		return ErrInvalidGitToken
	}
	for i := 0; i < len(token); i++ {
		if token[i] <= ' ' || token[i] >= 0x7f {
			return ErrInvalidGitToken
		}
	}
	return nil
}
