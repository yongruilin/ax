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

package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"gopkg.in/yaml.v3"
)

const runUsage = `Usage:
  ax run [name] [flags] [-- command...]

Create and resume a Task in one step. When [name] is omitted, an RFC-1123 name
(run-<8hex>) is generated automatically.

Egress is default-deny: omitting --gateway launches the task with zero egress.
Pass --gateway=agent with --agent <name> to resolve and explicitly bind the
Agent's ceiling gateway client-side.

Flags:
  --agent string            Agent envelope governing workspace, gateway ceiling, worker profile, and budget
  --workspace string        Workspace to bind (mounted at /workspace)
  --image string            Digest-pinned container image (e.g. ghcr.io/org/img@sha256:...)
  --gateway string          Gateway to bind, "agent" to bind the Agent's ceiling gateway, or "none"
  --goal string             Natural-language task goal
  --budget duration         Hard wall-clock budget (e.g. 15m, 1h)
  --session string          Correlation session ID (defaults to server-assigned metadata.uid)
  -l, --label k=v[,k2=v2]   Labels to attach to metadata.labels (repeatable)
  --parent string           Parent Task name for lineage tracking and cascade delete
  --debug                   Enable in-sandbox guest services for 'ax ssh'
  --dry-run                 Print the resolved ax.io/v1alpha1 Task YAML without calling CreateTask

Examples:
  # Run a task under an Agent using its ceiling gateway
  ax run --agent code-review --gateway=agent --goal "Fix failing tests" -- python worker.py

  # Preview the exact YAML (with resolved gateway) without mutating the cluster
  ax run review-1 --agent code-review --gateway=agent --budget 20m --dry-run -- pytest

  # Run an offline zero-egress task directly from an image
  ax run --image ghcr.io/google/ax/ax-runner@sha256:... -- sh -c "echo hello"`

const forkUsage = `Usage:
  ax fork task <source> <name> [flags] [-- command...]

Snapshot an existing task and create a child task from that snapshot with
optional narrowed or cleared egress, new goal/command, budget, and labels.

Flags:
  --gateway string          Gateway to bind on the forked task, or "none" for zero egress
  --goal string             Override the forked task's goal
  --budget duration         Wall-clock budget for the forked task (e.g. 5m, 20m)
  --session string          Override spec.sessionId (inherits source task's sessionId when omitted)
  -l, --label k=v[,k2=v2]   Labels to attach to the forked task (repeatable)
  --resume                  Resume the forked task immediately after forking

Examples:
  # Post-setup fan-out without leaking setup credentials (#696)
  ax fork task setup-task worker-1 --gateway worker-gw --resume -- python worker.py

  # Zero-egress clean-room verification of a worker's snapshot
  ax fork task worker-1 worker-1-check --gateway none --budget 5m --resume -- go test ./...`

const verifyUsage = `Usage:
  ax verify task <source> [flags] -- <command...>

Run an independent, zero-egress verification task from a snapshot of <source>.
Composes directly on ForkTask (clearGateway: true) + ResumeTask with label
ax.io/role=verifier.

Flags:
  --name string         Name for the verifier task (auto-generated if omitted)
  --timeout duration    Optional wall-clock budget for the verifier task (e.g. 5m)

Examples:
  ax verify task worker-1 -- go test ./...
  ax verify task worker-1 --name worker-1-verify --timeout 5m -- pytest -q`

type runFlags struct {
	name       string
	agent      string
	workspace  string
	image      string
	gateway    string
	gatewaySet bool
	goal       string
	budget     time.Duration
	session    string
	labels     map[string]string
	parent     string
	debug      bool
	dryRun     bool
	commands   []string
	help       bool
}

func parseRunArgs(args []string) (runFlags, error) {
	before, after, _ := splitDashDash(args)
	fs := flag.NewFlagSet("ax run", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out runFlags
	var budgetStr string
	var labels labelFlag
	fs.StringVar(&out.agent, "agent", "", "Agent name")
	fs.StringVar(&out.workspace, "workspace", "", "Workspace name")
	fs.StringVar(&out.image, "image", "", "Container image")
	fs.StringVar(&out.gateway, "gateway", "", "Gateway name, \"agent\", or \"none\"")
	fs.StringVar(&out.goal, "goal", "", "Task goal")
	fs.StringVar(&budgetStr, "budget", "", "Wall-clock budget duration")
	fs.StringVar(&out.session, "session", "", "Session ID")
	fs.Var(&labels, "l", "Labels (k=v,k2=v2)")
	fs.Var(&labels, "label", "Labels (k=v,k2=v2)")
	fs.StringVar(&out.parent, "parent", "", "Parent task name")
	fs.BoolVar(&out.debug, "debug", false, "Enable guest services for ax ssh")
	fs.BoolVar(&out.dryRun, "dry-run", false, "Print YAML without creating task")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var names []string
	for rest := before; ; {
		if err := fs.Parse(rest); err != nil {
			return runFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		names = append(names, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "gateway" {
			out.gatewaySet = true
		}
	})
	if len(names) > 1 {
		return runFlags{}, fmt.Errorf("unexpected positional arguments %v (put container commands after --)", names[1:])
	}
	if len(names) == 1 {
		out.name = names[0]
	}
	if strings.EqualFold(out.gateway, "agent") && out.agent == "" {
		return runFlags{}, errors.New("--gateway=agent requires --agent <name>")
	}
	if out.agent == "" && out.workspace == "" && out.image == "" {
		return runFlags{}, errors.New("specify at least one of --agent, --workspace, or --image (there is no default image)")
	}
	if budgetStr != "" {
		d, err := time.ParseDuration(budgetStr)
		if err != nil {
			return runFlags{}, fmt.Errorf("invalid --budget %q: %w", budgetStr, err)
		}
		if d <= 0 {
			return runFlags{}, fmt.Errorf("--budget must be positive, got %s", d)
		}
		out.budget = d
	}
	out.labels = labels.values
	out.commands = after
	return out, nil
}

func randomHex(numBytes int) string {
	b := make([]byte, numBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

func generateRunTaskName() string {
	return "run-" + randomHex(4)
}

func generateVerifyTaskName(source string) string {
	suffix := "-verify-" + randomHex(3) // 14 chars
	maxPrefix := 63 - len(suffix)
	prefix := source
	if len(prefix) > maxPrefix {
		prefix = prefix[:maxPrefix]
	}
	prefix = strings.TrimRight(prefix, "-")
	if prefix == "" {
		prefix = "task"
	}
	return prefix + suffix
}

func runTaskRun(serverURL, atespace string, args []string) error {
	flags, err := parseRunArgs(args)
	if err != nil {
		return err
	}
	if flags.help {
		fmt.Println(runUsage)
		return nil
	}

	taskName := flags.name
	if taskName == "" {
		taskName = generateRunTaskName()
	}

	task := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     taskName,
			Atespace: atespace,
			Labels:   flags.labels,
		},
		Spec: &v1alpha1.TaskSpec{
			Agent:      flags.agent,
			ParentTask: flags.parent,
			SessionId:  flags.session,
			Debug:      flags.debug,
			Commands:   flags.commands,
		},
	}
	if flags.image != "" {
		task.Spec.Profile = &v1alpha1.Profile{Image: flags.image}
	}
	if flags.workspace != "" {
		task.Spec.Workspace = &v1alpha1.WorkspaceRef{Name: flags.workspace}
	}
	if flags.goal != "" {
		task.Spec.Goal = &v1alpha1.Goal{Text: flags.goal}
	}
	if flags.budget > 0 {
		task.Spec.Budget = &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(flags.budget)}
	}

	needClient := !flags.dryRun || strings.EqualFold(flags.gateway, "agent")
	var axClient v1alpha1.AXClient
	if needClient {
		var conn io.Closer
		axClient, conn, err = getAXClient(serverURL)
		if err != nil {
			return err
		}
		defer conn.Close()
	}

	var defaultDenyCeiling string
	switch {
	case strings.EqualFold(flags.gateway, "agent"):
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		ag, err := axClient.GetAgent(ctx, &v1alpha1.GetAgentRequest{Atespace: atespace, Name: flags.agent})
		cancel()
		if err != nil {
			return fmt.Errorf("resolving --gateway=agent from agent %q: %w", flags.agent, err)
		}
		ceilingGW := ag.GetSpec().GetGateway().GetName()
		if ceilingGW == "" {
			return fmt.Errorf("agent %q defines no ceiling gateway; omit --gateway for zero egress or specify --gateway <name>", flags.agent)
		}
		task.Spec.Gateway = &v1alpha1.GatewayRef{Name: ceilingGW}

	case flags.gateway != "" && !strings.EqualFold(flags.gateway, "none"):
		task.Spec.Gateway = &v1alpha1.GatewayRef{Name: flags.gateway}

	case !flags.gatewaySet && flags.agent != "" && !flags.dryRun:
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		ag, err := axClient.GetAgent(ctx, &v1alpha1.GetAgentRequest{Atespace: atespace, Name: flags.agent})
		cancel()
		if err == nil {
			defaultDenyCeiling = ag.GetSpec().GetGateway().GetName()
		}
	}

	if flags.dryRun {
		return yaml.NewEncoder(os.Stdout).Encode(task)
	}

	createCtx, cancelCreate := context.WithTimeout(context.Background(), lifecycleRPCTimeout)
	defer cancelCreate()
	created, err := axClient.CreateTask(createCtx, &v1alpha1.CreateTaskRequest{Task: task})
	if err != nil {
		return fmt.Errorf("creating task %q: %w", taskName, err)
	}
	createdName := created.GetMetadata().GetName()
	if createdName == "" {
		createdName = taskName
	}
	fmt.Printf("task.ax.io/%s created\n", createdName)

	resumeCtx, cancelResume := context.WithTimeout(context.Background(), lifecycleRPCTimeout)
	defer cancelResume()
	if _, err := axClient.ResumeTask(resumeCtx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: createdName}); err != nil {
		return fmt.Errorf("resuming task %q: %w", createdName, err)
	}
	fmt.Printf("task.ax.io/%s resumed\n", createdName)

	if defaultDenyCeiling != "" {
		fmt.Fprintf(os.Stderr, "Egress: none (default-deny). Pass --gateway=agent (or --gateway <name>) to grant access under ceiling %q.\n", defaultDenyCeiling)
	}

	treeCmd := "ax get tasks --tree"
	if flags.agent != "" {
		treeCmd = fmt.Sprintf("ax get tasks --agent %s --tree", flags.agent)
	}
	fmt.Fprintln(os.Stderr, "Next:")
	fmt.Fprintf(os.Stderr, "  ax describe task %s\n", createdName)
	fmt.Fprintf(os.Stderr, "  %s\n", treeCmd)
	fmt.Fprintf(os.Stderr, "  ax verify task %s -- <cmd...>\n", createdName)
	fmt.Fprintf(os.Stderr, "  ax fork task %s <new-name> --gateway none --resume -- <cmd...>\n", createdName)
	return nil
}

type forkFlags struct {
	source       string
	name         string
	gateway      string
	clearGateway bool
	goal         string
	budget       time.Duration
	session      string
	labels       map[string]string
	resume       bool
	commands     []string
	help         bool
}

func parseForkArgs(args []string) (forkFlags, error) {
	before, after, _ := splitDashDash(args)
	fs := flag.NewFlagSet("ax fork", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out forkFlags
	var budgetStr string
	var labels labelFlag
	fs.StringVar(&out.gateway, "gateway", "", "Gateway name or \"none\"")
	fs.StringVar(&out.goal, "goal", "", "Override task goal")
	fs.StringVar(&budgetStr, "budget", "", "Wall-clock budget duration")
	fs.StringVar(&out.session, "session", "", "Override session ID")
	fs.Var(&labels, "l", "Labels (k=v,k2=v2)")
	fs.Var(&labels, "label", "Labels (k=v,k2=v2)")
	fs.BoolVar(&out.resume, "resume", false, "Resume forked task immediately")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var pos []string
	for rest := before; ; {
		if err := fs.Parse(rest); err != nil {
			return forkFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	if len(pos) > 0 && (strings.EqualFold(pos[0], "task") || strings.EqualFold(pos[0], "tasks")) {
		pos = pos[1:]
	}
	if len(pos) != 2 {
		return forkFlags{}, errors.New("usage: ax fork task <source> <name> [flags] [-- command...]")
	}
	out.source, out.name = pos[0], pos[1]
	if strings.EqualFold(out.gateway, "none") {
		out.clearGateway = true
		out.gateway = ""
	}
	if budgetStr != "" {
		d, err := time.ParseDuration(budgetStr)
		if err != nil {
			return forkFlags{}, fmt.Errorf("invalid --budget %q: %w", budgetStr, err)
		}
		if d <= 0 {
			return forkFlags{}, fmt.Errorf("--budget must be positive, got %s", d)
		}
		out.budget = d
	}
	out.labels = labels.values
	out.commands = after
	return out, nil
}

func runFork(serverURL, atespace string, args []string) error {
	flags, err := parseForkArgs(args)
	if err != nil {
		return err
	}
	if flags.help {
		fmt.Println(forkUsage)
		return nil
	}

	axClient, conn, err := getAXClient(serverURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	req := &v1alpha1.ForkTaskRequest{
		Atespace:     atespace,
		SourceTask:   flags.source,
		Name:         flags.name,
		ClearGateway: flags.clearGateway,
		Commands:     flags.commands,
		SessionId:    flags.session,
		Labels:       flags.labels,
	}
	if flags.gateway != "" {
		req.Gateway = &v1alpha1.GatewayRef{Name: flags.gateway}
	}
	if flags.goal != "" {
		req.Goal = &v1alpha1.Goal{Text: flags.goal}
	}
	if flags.budget > 0 {
		req.Budget = &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(flags.budget)}
	}

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleRPCTimeout)
	defer cancel()
	forked, err := axClient.ForkTask(ctx, req)
	if err != nil {
		return fmt.Errorf("forking task %q to %q: %w", flags.source, flags.name, err)
	}
	forkedName := forked.GetMetadata().GetName()
	if forkedName == "" {
		forkedName = flags.name
	}
	fmt.Printf("task.ax.io/%s forked from %s\n", forkedName, flags.source)

	if flags.resume {
		if _, err := axClient.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: forkedName}); err != nil {
			return fmt.Errorf("resuming forked task %q: %w", forkedName, err)
		}
		fmt.Printf("task.ax.io/%s resumed\n", forkedName)
	}
	if flags.clearGateway {
		fmt.Fprintln(os.Stderr, "Egress: none (zero-egress clean room)")
	}
	fmt.Fprintln(os.Stderr, "Next:")
	if !flags.resume {
		fmt.Fprintf(os.Stderr, "  ax resume task %s\n", forkedName)
	}
	fmt.Fprintf(os.Stderr, "  ax describe task %s\n", forkedName)
	fmt.Fprintf(os.Stderr, "  ax get tasks --parent %s --tree\n", flags.source)
	return nil
}

type verifyFlags struct {
	source   string
	name     string
	timeout  time.Duration
	commands []string
	help     bool
}

func parseVerifyArgs(args []string) (verifyFlags, error) {
	before, after, _ := splitDashDash(args)
	fs := flag.NewFlagSet("ax verify", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out verifyFlags
	var timeoutStr string
	fs.StringVar(&out.name, "name", "", "Verifier task name")
	fs.StringVar(&timeoutStr, "timeout", "", "Wall-clock timeout budget")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var pos []string
	for rest := before; ; {
		if err := fs.Parse(rest); err != nil {
			return verifyFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	if len(pos) > 0 && (strings.EqualFold(pos[0], "task") || strings.EqualFold(pos[0], "tasks")) {
		pos = pos[1:]
	}
	if len(pos) != 1 {
		return verifyFlags{}, errors.New("usage: ax verify task <name> [--name <verifier-task>] [--timeout <duration>] -- <cmd...>")
	}
	out.source = pos[0]
	if len(after) == 0 {
		return verifyFlags{}, errors.New("missing verification command after -- (example: ax verify task my-task -- go test ./...)")
	}
	if timeoutStr != "" {
		d, err := time.ParseDuration(timeoutStr)
		if err != nil {
			return verifyFlags{}, fmt.Errorf("invalid --timeout %q: %w", timeoutStr, err)
		}
		if d <= 0 {
			return verifyFlags{}, fmt.Errorf("--timeout must be positive, got %s", d)
		}
		out.timeout = d
	}
	out.commands = after
	return out, nil
}

func runVerify(serverURL, atespace string, args []string) error {
	flags, err := parseVerifyArgs(args)
	if err != nil {
		return err
	}
	if flags.help {
		fmt.Println(verifyUsage)
		return nil
	}

	verifierName := flags.name
	if verifierName == "" {
		verifierName = generateVerifyTaskName(flags.source)
	}

	axClient, conn, err := getAXClient(serverURL)
	if err != nil {
		return err
	}
	defer conn.Close()

	req := &v1alpha1.ForkTaskRequest{
		Atespace:     atespace,
		SourceTask:   flags.source,
		Name:         verifierName,
		ClearGateway: true,
		Commands:     flags.commands,
		Labels:       map[string]string{"ax.io/role": "verifier"},
	}
	if flags.timeout > 0 {
		req.Budget = &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(flags.timeout)}
	}

	ctx, cancel := context.WithTimeout(context.Background(), lifecycleRPCTimeout)
	defer cancel()
	forked, err := axClient.ForkTask(ctx, req)
	if err != nil {
		return fmt.Errorf("forking verifier task %q from %q: %w", verifierName, flags.source, err)
	}
	createdName := forked.GetMetadata().GetName()
	if createdName == "" {
		createdName = verifierName
	}
	fmt.Printf("task.ax.io/%s forked from %s (verifier)\n", createdName, flags.source)

	if _, err := axClient.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: atespace, Name: createdName}); err != nil {
		return fmt.Errorf("resuming verifier task %q: %w", createdName, err)
	}
	fmt.Printf("task.ax.io/%s resumed\n", createdName)
	fmt.Fprintln(os.Stderr, "Egress: none (zero-egress clean room)")
	fmt.Fprintln(os.Stderr, "Next:")
	fmt.Fprintf(os.Stderr, "  ax describe task %s\n", createdName)
	fmt.Fprintf(os.Stderr, "  ax get tasks --parent %s --tree\n", flags.source)
	fmt.Fprintf(os.Stderr, "  ax delete task %s\n", createdName)
	return nil
}
