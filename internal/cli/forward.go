package cli

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/nathabonfim59/bamboo-raft/internal/api"
	"github.com/nathabonfim59/bamboo-raft/internal/ids"
)

const (
	// forwardMaxRedials is how many times a lost connection is dialed again
	// before the command gives up. The waits double from one second.
	forwardMaxRedials = 5
	// forwardStableAfter is how long one ssh run must last for the redial
	// budget and its backoff to start over.
	forwardStableAfter = 60 * time.Second
	// forwardStderrTail is how much of ssh's standard error is kept to tell a
	// local bind failure from a lost connection.
	forwardStderrTail = 8 << 10
)

// codeForwardBind is the error code of a local listen address that cannot be
// bound; no redial would change that.
const codeForwardBind = "local_bind_failed"

// codeForwardDenied is the error code of a forward that the policy denies.
const codeForwardDenied = "forwarding_denied"

// forwardDefaultBind is the listen address when --bind is not given.
const forwardDefaultBind = "127.0.0.1"

// forwardLoopback is how a forward names the loopback of the machine it
// connects to.
const forwardLoopback = "localhost"

// forwardPlan is one validated forward. remote is always the sandbox's port and
// local always this machine's, in both directions. bind is the listen address,
// bare (no brackets), on this machine without reverse and in the sandbox with it.
type forwardPlan struct {
	reverse bool
	bind    string
	local   int
	remote  int
}

// sshArgs returns the -L or -R pair of the forward. The connection always goes
// to the loopback of the machine that connects.
func (p forwardPlan) sshArgs() []string {
	bind := sshHostLiteral(p.bind) + ":"
	local, remote := strconv.Itoa(p.local), strconv.Itoa(p.remote)
	if p.reverse {
		return []string{"-R", bind + remote + ":" + forwardLoopback + ":" + local}
	}
	return []string{"-L", bind + local + ":" + forwardLoopback + ":" + remote}
}

// listenPort is the port the listener takes, on whichever side it runs.
func (p forwardPlan) listenPort() int {
	if p.reverse {
		return p.remote
	}
	return p.local
}

// listen is the address that accepts connections, for people and events.
func (p forwardPlan) listen() string {
	return net.JoinHostPort(p.bind, strconv.Itoa(p.listenPort()))
}

// probeAddress is the address a bind check listens on: the one ssh would bind,
// where an empty host stands for every interface.
func (p forwardPlan) probeAddress() string {
	if p.bind == "*" {
		return net.JoinHostPort("", strconv.Itoa(p.listenPort()))
	}
	return p.listen()
}

// describe shows both ends so that the direction cannot be misread.
func (p forwardPlan) describe() string {
	if p.reverse {
		return fmt.Sprintf("sandbox %s -> this machine %s", p.listen(), net.JoinHostPort(forwardLoopback, strconv.Itoa(p.local)))
	}
	return fmt.Sprintf("this machine %s -> sandbox %s", p.listen(), net.JoinHostPort(forwardLoopback, strconv.Itoa(p.remote)))
}

// forwardingEvent announces the forward before the first dial.
type forwardingEvent struct {
	Event      string `json:"event"`
	ID         string `json:"id"`
	Reverse    bool   `json:"reverse"`
	Listen     string `json:"listen"`
	LocalPort  int    `json:"localPort"`
	RemotePort int    `json:"remotePort"`
}

// forwardRedialEvent announces one redial and the wait before it.
type forwardRedialEvent struct {
	Event        string `json:"event"`
	ID           string `json:"id"`
	Attempt      int    `json:"attempt"`
	MaxAttempts  int    `json:"maxAttempts"`
	DelaySeconds int    `json:"delaySeconds"`
	Reason       string `json:"reason"`
}

// forwardTiming is the clock of the redial loop, injected by tests.
type forwardTiming struct {
	sleep func(context.Context, time.Duration) error
	now   func() time.Time
	// probe checks that a local listen address can be bound. Tests replace it so
	// they do not depend on the ports of the machine they run on.
	probe func(address string) error
	// waitListen returns once the listen address accepts connections. Only a
	// forwarded view with --open uses it.
	waitListen func(ctx context.Context, address string) error
}

// realForwardTiming is the clock and the network of the real commands.
func realForwardTiming() forwardTiming {
	return forwardTiming{sleep: sleepCtx, now: time.Now, probe: forwardProbeListen, waitListen: forwardWaitListen}
}

// forwardTimesFlag is a boolean flag that remembers how often it was given, so
// that a repeat can be refused.
type forwardTimesFlag struct{ n int }

func (f *forwardTimesFlag) String() string { return strconv.FormatBool(f.n > 0) }

func (f *forwardTimesFlag) Type() string { return "bool" }

func (f *forwardTimesFlag) Set(value string) error {
	on, err := strconv.ParseBool(value)
	if err != nil {
		return err
	}
	if on {
		f.n++
	}
	return nil
}

// newForwardCommand builds `bbraft forward ID --remote PORT`.
func newForwardCommand(a *App) *cobra.Command {
	return forwardCommand(a, realForwardTiming())
}

// forwardProbeListen reports whether address can be bound on this machine, by
// binding it and letting go at once. Go's own error names the cause (in use,
// permission denied, cannot assign requested address) in the same terms ssh
// would hit a moment later.
func forwardProbeListen(address string) error {
	l, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	return l.Close()
}

// forwardCommand builds the forward command around an explicit clock.
func forwardCommand(a *App, timing forwardTiming) *cobra.Command {
	// String arrays, not strings: a repeat must be seen to be refused.
	var remote, local, bind []string
	var reverse forwardTimesFlag
	cmd := &cobra.Command{
		Use:   "forward ID --remote PORT [--local PORT] [--bind ADDR] [--reverse]",
		Short: "Forward a TCP port to or from a sandbox over SSH",
		Long: "Forward one TCP port to or from a sandbox over SSH.\n\n" +
			"--remote is always the sandbox's port and --local always this machine's;\n" +
			"an omitted one takes the other's number. At least one is required.\n" +
			"Without --reverse the command listens on this machine at BIND:local and\n" +
			"connects to the sandbox's loopback at remote. With --reverse it listens\n" +
			"in the sandbox at BIND:remote and connects to this machine's loopback at\n" +
			"local. --bind is the listen address (default 127.0.0.1): an IPv4 or IPv6\n" +
			"address, localhost or '*' (quoted, so the shell leaves it alone). One forward per command.\n\n" +
			"The command runs the local OpenSSH client with the same key and host-key\n" +
			"pinning as bbraft ssh until interrupted, and needs the sandbox running.\n" +
			"A lost connection is dialed again up to 5 times, waiting 1, 2, 4, 8 and\n" +
			"16 seconds; a connection that lasted over a minute starts the count again.",
		Example: "  bbraft forward bx_23456789 --remote 3000 --local 8080\n" +
			"  bbraft forward bx_23456789 --reverse --remote 5432 --local 5433",
		Args:              cobra.ExactArgs(1),
		ValidArgsFunction: a.completeSandboxIDs,
		RunE: a.runE(func(ctx context.Context, args []string) error {
			if !ids.ValidSandbox(args[0]) {
				return &UsageError{Err: fmt.Errorf("forward: invalid sandbox id %q", args[0])}
			}
			plan, err := parseForwardPlan(remote, local, bind, reverse.n)
			if err != nil {
				return &UsageError{Err: err}
			}
			return a.runForward(ctx, args[0], plan, timing)
		}),
	}
	cmd.Flags().StringArrayVar(&remote, "remote", nil, "the sandbox's `PORT` (default: the --local port)")
	cmd.Flags().StringArrayVar(&local, "local", nil, "this machine's `PORT` (default: the --remote port)")
	cmd.Flags().StringArrayVar(&bind, "bind", nil, "listen `ADDR`: an IP address, localhost or '*' (default "+forwardDefaultBind+")")
	cmd.Flags().Var(&reverse, "reverse", "listen in the sandbox and connect to this machine")
	cmd.Flags().Lookup("reverse").NoOptDefVal = "true"
	return cmd
}

// parseForwardPlan validates the flag values. reverse is how often --reverse
// was given.
func parseForwardPlan(remote, local, bind []string, reverse int) (forwardPlan, error) {
	for _, flag := range []struct {
		name   string
		values int
	}{{"remote", len(remote)}, {"local", len(local)}, {"bind", len(bind)}, {"reverse", reverse}} {
		if flag.values > 1 {
			return forwardPlan{}, fmt.Errorf("forward: --%s given more than once: one forward per command", flag.name)
		}
	}
	if len(remote)+len(local) == 0 {
		return forwardPlan{}, errors.New("forward: at least one of --remote and --local is required")
	}
	plan := forwardPlan{reverse: reverse > 0, bind: forwardDefaultBind}
	var err error
	if len(remote) == 1 {
		if plan.remote, err = parseForwardPort("remote", remote[0]); err != nil {
			return forwardPlan{}, err
		}
	}
	if len(local) == 1 {
		if plan.local, err = parseForwardPort("local", local[0]); err != nil {
			return forwardPlan{}, err
		}
	}
	plan.remote = cmp.Or(plan.remote, plan.local)
	plan.local = cmp.Or(plan.local, plan.remote)
	if len(bind) == 1 {
		if plan.bind, err = parseForwardBind(bind[0]); err != nil {
			return forwardPlan{}, err
		}
	}
	return plan, nil
}

// parseForwardPort parses the value of --remote or --local. A value with a
// colon is the old spec syntax, which is gone.
func parseForwardPort(flag, value string) (int, error) {
	if strings.Contains(value, ":") {
		return 0, forwardOldSpecError(flag, value)
	}
	port, err := parseSSHPort(value)
	if err != nil {
		return 0, fmt.Errorf("forward: --%s %q: want a port number from 1 to 65535", flag, value)
	}
	return port, nil
}

// parseForwardBind accepts an IPv4 address, an IPv6 address with or without
// brackets, localhost or *, and returns it without brackets.
func parseForwardBind(value string) (string, error) {
	bad := fmt.Errorf("forward: --bind %q: want an IP address, localhost or *", value)
	if value == "" {
		return "", errors.New("forward: --bind is empty: want an IP address, localhost or *")
	}
	if value == "*" {
		return value, nil
	}
	if strings.EqualFold(value, forwardLoopback) {
		return forwardLoopback, nil
	}
	inner, bracketed := strings.CutPrefix(value, "[")
	if bracketed {
		var closed bool
		if inner, closed = strings.CutSuffix(inner, "]"); !closed {
			return "", bad
		}
	}
	addr, err := netip.ParseAddr(inner)
	if err != nil || addr.Zone() != "" || (bracketed && !addr.Is6()) {
		return "", bad
	}
	return inner, nil
}

// forwardBindIsLoopback reports whether a bare bind address, as
// parseForwardBind returns it, only accepts connections from this machine. It
// classifies the address, not the text: all of 127.0.0.0/8 and ::1 are loopback,
// 0.0.0.0, :: and * are not.
func forwardBindIsLoopback(bind string) bool {
	if bind == forwardLoopback {
		return true
	}
	addr, err := netip.ParseAddr(bind)
	return err == nil && addr.IsLoopback()
}

// forwardOldSpecError is the usage error for a value of the retired
// [bind:]port:host:hostport syntax. It translates the user's own ports into the
// current flags, in the right direction, when the old target was a loopback.
func forwardOldSpecError(flag, value string) error {
	head := fmt.Sprintf("forward: --%s %q is the old spec syntax, which is gone: give plain port numbers", flag, value)
	fields, ok := forwardFields(value)
	if !ok || len(fields) < 3 || len(fields) > 4 {
		return errors.New(head + " (--remote PORT [--local PORT] [--bind ADDR] [--reverse])")
	}
	var bind string
	if len(fields) == 4 {
		bind, fields = fields[0], fields[1:]
	}
	port, portErr := parseSSHPort(fields[0])
	hostPort, hostPortErr := parseSSHPort(fields[2])
	if portErr != nil || hostPortErr != nil {
		return errors.New(head + " (--remote PORT [--local PORT] [--bind ADDR] [--reverse])")
	}
	host := strings.TrimSuffix(strings.TrimPrefix(fields[1], "["), "]")
	if !forwardBindIsLoopback(strings.ToLower(host)) {
		return fmt.Errorf("forward: --%s %q is the old spec syntax, which is gone, and its target host %s has no new form: a forward now always connects to the loopback of the machine that connects", flag, value, host)
	}
	var suggestion string
	if flag == "local" {
		suggestion = fmt.Sprintf("--remote %d --local %d", hostPort, port)
	} else {
		suggestion = fmt.Sprintf("--reverse --remote %d --local %d", port, hostPort)
	}
	if bind != "" {
		if bind == "*" {
			// The shell would expand an unquoted star.
			bind = "'*'"
		}
		suggestion += " --bind " + bind
	}
	return fmt.Errorf("forward: --%s %q is the old spec syntax, which is gone: write %s", flag, value, suggestion)
}

// forwardFields splits value at the colons outside brackets. A bracketed field
// keeps its brackets. It reports false for unbalanced or misplaced brackets.
func forwardFields(value string) ([]string, bool) {
	var fields []string
	for {
		if strings.HasPrefix(value, "[") {
			end := strings.IndexByte(value, ']')
			if end < 0 {
				return nil, false
			}
			fields = append(fields, value[:end+1])
			if value = value[end+1:]; value == "" {
				return fields, true
			}
			rest, ok := strings.CutPrefix(value, ":")
			if !ok {
				return nil, false
			}
			value = rest
			continue
		}
		field, rest, more := strings.Cut(value, ":")
		fields = append(fields, field)
		if !more {
			return fields, true
		}
		value = rest
	}
}

// forwardWarnBind prints the one warning of a bind address that is not
// loopback, on standard error. It never stops the command.
func (a *App) forwardWarnBind(plan forwardPlan) {
	if forwardBindIsLoopback(plan.bind) {
		return
	}
	if plan.reverse {
		_, _ = fmt.Fprintf(a.opts.Stderr, "bbraft: warning: --bind %s is not a loopback address; the sandbox's SSH server normally refuses it (GatewayPorts no, and PermitListen allows loopback only)\n", plan.bind)
		return
	}
	_, _ = fmt.Fprintf(a.opts.Stderr, "bbraft: warning: --bind %s is not a loopback address: other machines can reach port %d on this machine\n", plan.bind, plan.local)
}

// runForward dials until ssh ends cleanly, the context is cancelled or the
// redial budget is spent. Cancellation is the normal way to stop and succeeds.
func (a *App) runForward(ctx context.Context, sandboxID string, plan forwardPlan, timing forwardTiming) error {
	a.forwardWarnBind(plan)
	if err := forwardCheckLocal(plan, timing.probe); err != nil {
		return err
	}
	client, err := a.apiClient(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	if err := a.forwardAllowed(ctx, client, sandboxID); err != nil {
		return err
	}
	redials := 0
	for first := true; ; first = false {
		lost, lasted, err := a.forwardDial(ctx, client, sandboxID, plan, first, timing.now)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil || lost == "" {
			return err
		}
		if lasted > forwardStableAfter {
			redials = 0
		}
		if redials == forwardMaxRedials {
			return &CLIError{
				Code:    "connection_lost",
				Message: fmt.Sprintf("forward: connection lost after %d retries", forwardMaxRedials),
			}
		}
		delay := time.Second << redials
		redials++
		if err := a.out.Event(
			forwardRedialEvent{
				Event:        "redial",
				ID:           sandboxID,
				Attempt:      redials,
				MaxAttempts:  forwardMaxRedials,
				DelaySeconds: int(delay / time.Second),
				Reason:       lost,
			},
			"connection lost (%s); redial %d/%d in %s", lost, redials, forwardMaxRedials, delay,
		); err != nil {
			return err
		}
		if err := timing.sleep(ctx, delay); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
	}
}

// forwardAllowed refuses a forward that the install's policy denies. The sandbox's
// SSH server refuses it anyway, connection by connection, so this is only here to
// say why at once: without a clear answer, from an older server too, the dial goes
// on.
func (a *App) forwardAllowed(ctx context.Context, client APIClient, sandboxID string) error {
	response, err := client.SandboxPolicies(ctx, sandboxID)
	if err != nil {
		return nil
	}
	for _, p := range response.Policies {
		if p.Feature == api.FeatureSSHForwarding && !p.Allowed {
			return &CLIError{
				Code:    codeForwardDenied,
				Message: "forward: SSH port forwarding is denied by the policy of the " + policySourceText(p.Source) + "; ask an install admin",
			}
		}
	}
	return nil
}

// forwardDial asks the API for the current endpoint and host key, then runs
// ssh until it exits. Every dial asks again because a restarted sandbox can
// answer with new ones, and each dial's pin file is removed when it ends.
//
// A non-empty lost means the dial is worth repeating, and lasted is how long
// ssh ran. An empty lost with a nil error means ssh exited cleanly. On the
// first dial every API failure is final.
func (a *App) forwardDial(ctx context.Context, client APIClient, sandboxID string, plan forwardPlan, first bool, now func() time.Time) (lost string, lasted time.Duration, err error) {
	access, cleanup, err := a.forwardAccess(ctx, client, sandboxID)
	if err != nil {
		if !first && forwardTransient(err) {
			return err.Error(), 0, nil
		}
		return "", 0, err
	}
	defer cleanup()
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}
	if first {
		if err := a.out.Event(
			forwardingEvent{
				Event:      "forwarding",
				ID:         sandboxID,
				Reverse:    plan.reverse,
				Listen:     plan.listen(),
				LocalPort:  plan.local,
				RemotePort: plan.remote,
			},
			"forwarding %s", plan.describe(),
		); err != nil {
			return "", 0, err
		}
	}
	started := now()
	stderr := &forwardStderr{w: a.opts.Stderr}
	code, err := a.opts.RunProcess(ctx, forwardInvocation(access, plan, stderr))
	if err != nil || code == 0 {
		return "", 0, err
	}
	lasted = now().Sub(started)
	if detail, fatal := stderr.localForwardFailure(); fatal && !plan.reverse {
		return "", 0, forwardBindError(plan, "ssh: "+detail)
	}
	return fmt.Sprintf("ssh exited with status %d", code), lasted, nil
}

// forwardCheckLocal binds the listen address once and lets it go, so a port in
// use or a privileged one fails the command before the first dial. Only a
// forward without --reverse listens on this machine. probe is nil when there is
// nothing to check with.
func forwardCheckLocal(plan forwardPlan, probe func(address string) error) error {
	if probe == nil || plan.reverse {
		return nil
	}
	if err := probe(plan.probeAddress()); err != nil {
		reason := err.Error()
		if errno, ok := errors.AsType[syscall.Errno](err); ok {
			reason = errno.Error()
		}
		return forwardBindError(plan, reason)
	}
	return nil
}

// forwardBindError is the fatal error of a local listen address that cannot be
// bound. It names the address and the cause.
func forwardBindError(plan forwardPlan, detail string) error {
	return &CLIError{
		Code:    codeForwardBind,
		Message: fmt.Sprintf("forward: cannot listen on %s (%s)", plan.probeAddress(), detail),
	}
}

// forwardStderr passes ssh's standard error on and keeps its last bytes.
type forwardStderr struct {
	w    io.Writer
	mu   sync.Mutex
	tail []byte
}

// Write implements io.Writer.
func (s *forwardStderr) Write(p []byte) (int, error) {
	s.mu.Lock()
	s.tail = append(s.tail, p...)
	if extra := len(s.tail) - forwardStderrTail; extra > 0 {
		s.tail = append(s.tail[:0], s.tail[extra:]...)
	}
	s.mu.Unlock()
	return s.w.Write(p)
}

// localForwardFailure reports whether ssh gave up because no address of a -L
// forward could be bound, and the line to show for it. OpenSSH prints "cannot
// listen to port" and "Could not request local forwarding" only when every
// address failed, which is what ExitOnForwardFailure exits on. A bind line alone
// ("bind [::1]:8080: Cannot assign requested address") is also printed when
// another address of the same forward was bound and ssh keeps running, so it is
// no reason to stop; when a fatal line is present the first bind line is the
// detail, as the cause. Remote forward refusals never match: that port may be
// freed later.
func (s *forwardStderr) localForwardFailure() (detail string, fatal bool) {
	s.mu.Lock()
	text := string(s.tail)
	s.mu.Unlock()
	var bindLine, fatalLine string
	for line := range strings.Lines(text) {
		line = strings.TrimSpace(line)
		lower := strings.ToLower(line)
		switch {
		case strings.Contains(lower, "cannot listen to port") || strings.Contains(lower, "could not request local forwarding"):
			fatalLine = cmp.Or(fatalLine, line)
		case forwardBindLine(lower):
			bindLine = cmp.Or(bindLine, line)
		}
	}
	if fatalLine == "" {
		return "", false
	}
	detail = cmp.Or(bindLine, fatalLine)
	return detail[:min(len(detail), 200)], true
}

// forwardBindLine matches, in lower case, ssh's report of one -L address it
// could not bind ("bind [127.0.0.1]:8080: Address already in use" and friends).
// "Permission denied" alone is an authentication failure, so the bind prefix is
// required.
func forwardBindLine(line string) bool {
	if !strings.HasPrefix(line, "bind ") {
		return false
	}
	for _, cause := range []string{": address already in use", ": permission denied", ": cannot assign requested address"} {
		if strings.Contains(line, cause) {
			return true
		}
	}
	return false
}

// forwardAccess refuses a sandbox that is not running, which no redial would
// fix, and otherwise prepares the same key and host-key pin as bbraft ssh.
// cleanup is only valid when err is nil.
func (a *App) forwardAccess(ctx context.Context, client APIClient, sandboxID string) (sshAccess, func(), error) {
	info, err := client.GetSandbox(ctx, sandboxID)
	if err != nil {
		return sshAccess{}, nil, err
	}
	switch state := info.Sandbox.State; state {
	case api.StateReady, api.StateIdle, api.StateRunning:
	default:
		return sshAccess{}, nil, &CLIError{
			Code:    codeSandboxNotReady,
			Message: fmt.Sprintf("forward: sandbox %s is not running (state %q)", sandboxID, state),
		}
	}
	return a.prepareSSHAccess(ctx, sandboxID)
}

// forwardTransient reports whether an API failure during a redial may pass by
// itself: the server was not reached, or said it cannot serve right now. The
// network that dropped ssh has often taken the API with it.
func forwardTransient(err error) bool {
	if apiErr, ok := errors.AsType[*APIError](err); ok {
		return apiErr.Status == http.StatusTooManyRequests || apiErr.Status >= http.StatusInternalServerError
	}
	return errors.Is(err, errRequestFailed) || errors.Is(err, context.DeadlineExceeded)
}

// forwardInvocation builds the ssh argv: no remote command and no terminal.
// The child never takes the terminal, so Ctrl-C reaches the CLI and cancels it
// instead of looking like a lost connection. For the same reason it must never
// prompt (BatchMode), and it must own its connection rather than hand the
// forwards to a shared one from the user's ssh configuration (ControlPath).
func forwardInvocation(access sshAccess, plan forwardPlan, output io.Writer) ProcessCommand {
	args := []string{
		"-N", "-T",
		"-o", "ExitOnForwardFailure=yes",
		"-o", "ServerAliveInterval=15",
		"-o", "ServerAliveCountMax=3",
		"-o", "BatchMode=yes",
		"-o", "ControlPath=none",
		"-i", access.privateKeyPath,
	}
	args = append(args, sshPortArgs("-p", access.target.Port)...)
	args = append(args, sshPinArgs(access.knownHostsPath, access.sandboxID)...)
	args = append(args, plan.sshArgs()...)
	args = append(args, sshDestination(access.target))
	// Standard output carries the CLI's own event lines only.
	return ProcessCommand{Path: "ssh", Args: args, Stdout: output, Stderr: output}
}
