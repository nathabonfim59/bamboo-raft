package environments

import (
	"errors"
	"fmt"
	"log/slog"
	"slices"

	"uuid"
)

// DefaultBaseBranch is the base branch of a repository that names none.
const DefaultBaseBranch = "main"

// ErrNotMarshalable is what MarshalJSON of [Config], [SecretFile] and
// [Repository] returns. Their contents are secrets, and a marshaled copy of
// them that is not the contents (a summary, say) would be stored or answered as
// if it were. Whoever has to write them copies the fields into a type of its
// own.
var ErrNotMarshalable = errors.New("environments: contents are secret and have no JSON form; copy the fields into a wire type")

// Config is the configuration of one environment version: what a sandbox that
// is pinned to it gets. The contents (EnvContents, the SecretFile contents and
// the setup scripts) are secrets; see the package comment.
type Config struct {
	// SafeForThirdParties, when true, withholds everything below from a
	// sandbox, whatever the other flags say. See [Config.Effective].
	SafeForThirdParties bool
	// PassGithub attaches the repositories and git access.
	PassGithub bool
	// PassSecrets attaches the variables and the secret files.
	PassSecrets bool
	// PassSandboxCredentials and PassAgentsCredentials attach credentials of
	// later phases; they are stored and returned, nothing uses them yet.
	PassSandboxCredentials bool
	PassAgentsCredentials  bool
	// CredentialProfileID is the AI credential profile the environment names;
	// uuid.Nil means the owner's default profile.
	CredentialProfileID uuid.UUID
	// ProxyAICredentials, with SafeForThirdParties, gives a sandbox the
	// placeholders of the AI credentials proxy instead of nothing. It is not
	// part of [Config.Effective]: the proxy keeps every key out of the
	// sandbox, which is what SafeForThirdParties asks.
	ProxyAICredentials bool

	// EnvContents is the dotenv text, byte for byte as it was given.
	EnvContents string
	// SecretFiles are written into the sandbox's tmpfs, at paths relative to
	// /home/user.
	SecretFiles []SecretFile
	// Repositories are cloned after the sandbox is provisioned, in this order.
	Repositories []Repository
}

// SecretFile is a file of secret contents at a path relative to /home/user.
type SecretFile struct {
	Path     string
	Contents string
}

// Repository selects one repository of the owner for an environment.
type Repository struct {
	// RepositoryID is the id of a row of the owner's repositories.
	RepositoryID uuid.UUID
	// BaseBranch is what is cloned; empty means [DefaultBaseBranch] (see
	// [Config.Normalize]).
	BaseBranch string
	// SetupScript is run after the clone, in the repository's directory. It is
	// a secret like any other contents.
	SetupScript string
	// SetupBlocking is stored and returned; scripts run one after another
	// after the sandbox is ready whatever its value.
	SetupBlocking bool
}

// NewConfig returns the configuration of a new environment: every pass flag
// on, safeForThirdParties off, nothing else.
func NewConfig() Config {
	return Config{PassGithub: true, PassSecrets: true, PassSandboxCredentials: true, PassAgentsCredentials: true}
}

// Normalize fills in what a request may leave out: the base branch of every
// repository. It also turns empty lists into nil, so that two equal
// configurations compare equal.
func (c *Config) Normalize() {
	for i := range c.Repositories {
		if c.Repositories[i].BaseBranch == "" {
			c.Repositories[i].BaseBranch = DefaultBaseBranch
		}
	}
	if len(c.SecretFiles) == 0 {
		c.SecretFiles = nil
	}
	if len(c.Repositories) == 0 {
		c.Repositories = nil
	}
}

// Clone returns a copy that shares no slice with c.
func (c Config) Clone() Config {
	c.SecretFiles = slices.Clone(c.SecretFiles)
	c.Repositories = slices.Clone(c.Repositories)
	return c
}

// Equal reports whether two configurations are the same, contents included.
func (c Config) Equal(o Config) bool {
	return c.SafeForThirdParties == o.SafeForThirdParties &&
		c.PassGithub == o.PassGithub &&
		c.PassSecrets == o.PassSecrets &&
		c.PassSandboxCredentials == o.PassSandboxCredentials &&
		c.PassAgentsCredentials == o.PassAgentsCredentials &&
		c.CredentialProfileID == o.CredentialProfileID &&
		c.ProxyAICredentials == o.ProxyAICredentials &&
		c.EnvContents == o.EnvContents &&
		slices.Equal(c.SecretFiles, o.SecretFiles) &&
		slices.Equal(c.Repositories, o.Repositories)
}

// Effective is what a sandbox gets from a Config.
type Effective struct {
	// Secrets: the variables and the secret files.
	Secrets bool
	// Github: the repositories and the git credential helper's answers.
	Github bool
	// SandboxCredentials and AgentsCredentials: credentials of later phases.
	SandboxCredentials bool
	AgentsCredentials  bool
}

// Effective says what a sandbox gets from c. It is the one place that decides:
// safeForThirdParties withholds all, otherwise each pass flag stands for what it
// names. The start of a sandbox and the git-credential route use it; nothing
// else reads the flags.
func (c Config) Effective() Effective {
	if c.SafeForThirdParties {
		return Effective{}
	}
	return Effective{
		Secrets:            c.PassSecrets,
		Github:             c.PassGithub,
		SandboxCredentials: c.PassSandboxCredentials,
		AgentsCredentials:  c.PassAgentsCredentials,
	}
}

// summary is the redacted text of a Config.
func (c Config) summary() string {
	files := 0
	for _, f := range c.SecretFiles {
		files += len(f.Contents)
	}
	scripts := 0
	for _, r := range c.Repositories {
		scripts += len(r.SetupScript)
	}
	return fmt.Sprintf("environments.Config{safe:%t github:%t secrets:%t sandboxCredentials:%t agentsCredentials:%t"+
		" envContents:%d bytes secretFiles:%d (%d bytes) repositories:%d (scripts %d bytes)}",
		c.SafeForThirdParties, c.PassGithub, c.PassSecrets, c.PassSandboxCredentials, c.PassAgentsCredentials,
		len(c.EnvContents), len(c.SecretFiles), files, len(c.Repositories), scripts)
}

// Format writes the counts and sizes for every verb. It is what makes %v, %+v,
// %#v, %s, %q, %x and %d of a Config, or of a struct that holds one in an
// exported field, safe.
func (c Config) Format(f fmt.State, _ rune) { fmt.Fprint(f, c.summary()) }

// String returns the counts and sizes.
func (c Config) String() string { return c.summary() }

// GoString returns the counts and sizes.
func (c Config) GoString() string { return c.summary() }

// LogValue gives log/slog the counts and sizes.
func (c Config) LogValue() slog.Value {
	files := 0
	for _, f := range c.SecretFiles {
		files += len(f.Contents)
	}
	return slog.GroupValue(
		slog.Bool("safeForThirdParties", c.SafeForThirdParties),
		slog.Int("envContentsBytes", len(c.EnvContents)),
		slog.Int("secretFiles", len(c.SecretFiles)),
		slog.Int("secretFileBytes", files),
		slog.Int("repositories", len(c.Repositories)),
	)
}

// MarshalJSON always fails with [ErrNotMarshalable].
func (Config) MarshalJSON() ([]byte, error) { return nil, ErrNotMarshalable }

func (f SecretFile) summary() string {
	return fmt.Sprintf("environments.SecretFile{path:%d bytes contents:%d bytes}", len(f.Path), len(f.Contents))
}

// Format writes the sizes for every verb.
func (f SecretFile) Format(s fmt.State, _ rune) { fmt.Fprint(s, f.summary()) }

// String returns the sizes.
func (f SecretFile) String() string { return f.summary() }

// GoString returns the sizes.
func (f SecretFile) GoString() string { return f.summary() }

// LogValue gives log/slog the sizes.
func (f SecretFile) LogValue() slog.Value {
	return slog.GroupValue(slog.Int("pathBytes", len(f.Path)), slog.Int("contentsBytes", len(f.Contents)))
}

// MarshalJSON always fails with [ErrNotMarshalable].
func (SecretFile) MarshalJSON() ([]byte, error) { return nil, ErrNotMarshalable }

func (r Repository) summary() string {
	return fmt.Sprintf("environments.Repository{id:%s baseBranch:%d bytes setupScript:%d bytes blocking:%t}",
		r.RepositoryID, len(r.BaseBranch), len(r.SetupScript), r.SetupBlocking)
}

// Format writes the id and the sizes for every verb.
func (r Repository) Format(s fmt.State, _ rune) { fmt.Fprint(s, r.summary()) }

// String returns the id and the sizes.
func (r Repository) String() string { return r.summary() }

// GoString returns the id and the sizes.
func (r Repository) GoString() string { return r.summary() }

// LogValue gives log/slog the id and the sizes.
func (r Repository) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("repositoryId", r.RepositoryID.String()),
		slog.Int("setupScriptBytes", len(r.SetupScript)),
		slog.Bool("setupBlocking", r.SetupBlocking),
	)
}

// MarshalJSON always fails with [ErrNotMarshalable].
func (Repository) MarshalJSON() ([]byte, error) { return nil, ErrNotMarshalable }
