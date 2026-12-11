// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Command ax-uniharness serves ax.v1alpha1.AgentService for a coding agent
// CLI, Claude Code or Codex, that is installed next to it. It hosts one
// session and is meant to be the command of a Task: the task's runner forwards
// AgentService requests that reach the sandbox to it.
//
// It is adapted from https://github.com/rakyll/uniharness.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/google/ax/internal/uniharness"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "ax-uniharness:", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		addr        = flag.String("addr", v1alpha1.AgentServiceAddr, "listen address (keep it on loopback: the API has no authentication)")
		agentName   = flag.String("agent", "", "agent harness: claude or codex (default: first installed)")
		workDir     = flag.String("workdir", "", "directory the agent works in (default: current directory)")
		configDir   = flag.String("config-dir", "", `directory for the session's state (default "$AX_WORKSPACE/.ax/uniharness" in a task and "~/.uniharness" elsewhere; "none" keeps it in memory)`)
		allowBypass = flag.Bool("allow-bypass", false, "allow PERMISSION_MODE_BYPASS")
		claudeBin   = flag.String("claude-bin", "", "path to claude binary (default: PATH lookup)")
		codexBin    = flag.String("codex-bin", "", "path to codex binary (default: PATH lookup)")
		runTimeout  = flag.Duration("run-timeout", 30*time.Minute, "maximum time an agent may spend on one run")
	)
	flag.Parse()

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	slog.SetDefault(log)

	runner, err := selectRunner(*agentName,
		&uniharness.Claude{Path: *claudeBin},
		&uniharness.Codex{Path: *codexBin},
	)
	if err != nil {
		return err
	}

	stateDir := ""
	switch {
	case *configDir == "none":
	case *configDir != "":
		stateDir = filepath.Join(*configDir, "session")
	case os.Getenv("AX_WORKSPACE") != "":
		// A task's workspace survives suspend and resume, so the session is
		// stored there.
		stateDir = filepath.Join(os.Getenv("AX_WORKSPACE"), ".ax", "uniharness", "session")
	default:
		home, err := os.UserHomeDir()
		if err != nil {
			return fmt.Errorf("finding config directory: %w (set -config-dir)", err)
		}
		stateDir = filepath.Join(home, ".uniharness", "session")
	}

	srv, err := uniharness.New(uniharness.Config{
		Runner:      runner,
		WorkDir:     *workDir,
		StateDir:    stateDir,
		AllowBypass: *allowBypass,
		RunTimeout:  *runTimeout,
		Logger:      log,
	})
	if err != nil {
		return err
	}
	defer srv.Shutdown()

	lis, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	errc := make(chan error, 1)
	go func() {
		errc <- srv.GRPCServer().Serve(lis)
	}()
	log.Info("ax-uniharness listening", "addr", *addr, "agent", runner.Name(), "workdir", srv.WorkDir())

	select {
	case err := <-errc:
		return err
	case <-ctx.Done():
		log.Info("shutting down")
		srv.Shutdown()
		done := make(chan struct{})
		go func() {
			defer close(done)
			srv.GRPCServer().GracefulStop()
		}()
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			srv.GRPCServer().Stop()
		}
		return nil
	}
}

func selectRunner(name string, all ...uniharness.Runner) (uniharness.Runner, error) {
	if n := strings.TrimSpace(name); n != "" {
		for _, r := range all {
			if r.Name() == n {
				return r, nil
			}
		}
		return nil, fmt.Errorf("-agent: unknown agent %q (want claude or codex)", n)
	}
	for _, r := range all {
		if _, err := r.Binary(); err == nil {
			return r, nil
		}
	}
	return nil, fmt.Errorf("no agent installed (install claude or codex, or set -agent)")
}
