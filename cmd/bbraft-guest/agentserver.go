package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"

	"github.com/nathabonfim59/bamboo-raft/internal/agentrunner"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/guestcall"
	"github.com/nathabonfim59/bamboo-raft/internal/guest/session"
	"github.com/nathabonfim59/bamboo-raft/internal/version"
)

// agentServerConfig is the parsed command line of `agent-server`.
type agentServerConfig struct {
	addr     string
	stateDir string
	home     string
	socket   string
	envDir   string
}

// agentServerMain implements the subcommand
//
//	bbraft-guest agent-server [-agent.addr ADDR] [-agent.state-dir DIR] [-agent.env-dir DIR] [-guest.socket PATH]
//
// the in-VM agent server (package agentrunner) that the bbraft-agent-server
// unit runs as the sandbox user. It never starts the guest agent, touches
// its freezer or opens vsock: it reaches the platform through the guest
// agent's socket like any process in the VM.
func agentServerMain(args []string, stderr io.Writer) int {
	cfg, err := parseAgentServerFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest agent-server:", err)
		return 2
	}
	log := slog.New(slog.NewTextHandler(stderr, nil))
	r, err := agentrunner.New(agentrunner.Options{
		Log:       log,
		Version:   version.Version,
		Addr:      cfg.addr,
		StateDir:  cfg.stateDir,
		Home:      cfg.home,
		EnvDir:    cfg.envDir,
		Socket:    cfg.socket,
		Harnesses: agentHarnesses(),
	})
	if err != nil {
		fmt.Fprintln(stderr, "bbraft-guest agent-server:", err)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	log.Info("starting the agent server", "version", version.Version, "addr", cfg.addr, "boot_id", r.BootID())
	if err := r.Run(ctx); err != nil {
		fmt.Fprintln(stderr, "bbraft-guest agent-server:", err)
		return 1
	}
	return 0
}

// agentHarnesses are the harness adapters the agent server runs. Each
// adapter is added here.
func agentHarnesses() []agentrunner.Harness {
	return []agentrunner.Harness{
		agentrunner.NewClaude(agentrunner.ClaudeOptions{}),
		agentrunner.NewOpenCode(agentrunner.OpenCodeOptions{}),
		agentrunner.NewCodex(agentrunner.CodexOptions{}),
		agentrunner.NewPi(agentrunner.PiOptions{}),
		agentrunner.NewPrime(agentrunner.PrimeOptions{}),
		agentrunner.NewVibe(agentrunner.VibeOptions{}),
		agentrunner.NewKimi(agentrunner.KimiOptions{}),
	}
}

// parseAgentServerFlags reads the flags, with the BBRAFT_* fallback for the
// ones the command line did not set. The home directory is the user's.
func parseAgentServerFlags(args []string, out io.Writer) (*agentServerConfig, error) {
	fs := flag.NewFlagSet("bbraft-guest agent-server", flag.ContinueOnError)
	fs.SetOutput(out)
	var c agentServerConfig
	fs.StringVar(&c.addr, "agent.addr", "127.0.0.1:7999",
		"address of the command server, guest loopback only (env BBRAFT_AGENT_ADDR)")
	fs.StringVar(&c.stateDir, "agent.state-dir", "",
		"outbox and conversations; empty is ~/.bbraft/agents (env BBRAFT_AGENT_STATE_DIR)")
	fs.StringVar(&c.envDir, "agent.env-dir", session.DefaultDir,
		"the sandbox environment store (env BBRAFT_AGENT_ENV_DIR)")
	fs.StringVar(&c.socket, "guest.socket", guestcall.DefaultSocket,
		"the guest agent's socket for guest calls (env BBRAFT_GUEST_SOCKET)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}
	if fs.NArg() > 0 {
		return nil, fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}
	explicit := make(map[string]bool)
	fs.Visit(func(fl *flag.Flag) { explicit[fl.Name] = true })
	for name, dst := range map[string]*string{
		"agent.addr":      &c.addr,
		"agent.state-dir": &c.stateDir,
		"agent.env-dir":   &c.envDir,
		"guest.socket":    &c.socket,
	} {
		if !explicit[name] {
			*dst = envString(name, *dst)
		}
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return nil, fmt.Errorf("no home directory: %w", err)
	}
	c.home = home
	if c.stateDir == "" {
		c.stateDir = filepath.Join(home, ".bbraft", "agents")
	}
	return &c, nil
}
