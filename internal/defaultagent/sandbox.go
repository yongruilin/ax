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

package defaultagent

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	// RunInSandboxToolName is the server-side function tool automatically
	// offered to agents whose spec.workspace is set.
	RunInSandboxToolName = "run_in_sandbox"

	defaultSandboxCommandTimeout = 2 * time.Minute
	sandboxSuspendTimeout        = 30 * time.Second
)

// SandboxRequest describes one command to execute in an isolated AX Task
// sandbox.
type SandboxRequest struct {
	Atespace  string
	Agent     string
	SessionID string
	Workspace *v1alpha1.WorkspaceRef
	Gateway   *v1alpha1.GatewayRef
	Command   []string
}

// SandboxResult is the outcome of a RunInSandbox invocation.
type SandboxResult struct {
	Task     string
	ExitCode int
	Output   string
}

// SandboxRunner executes a command in an isolated sandbox for the built-in
// run_in_sandbox tool.
type SandboxRunner interface {
	RunInSandbox(ctx context.Context, req SandboxRequest) (SandboxResult, error)
}

// TaskService is the subset of the AX gRPC server that TaskSandboxRunner uses
// to provision, resume, and suspend sandbox tasks. Satisfied by *server.Server.
type TaskService interface {
	CreateTask(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error)
	ResumeTask(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error)
	SuspendTask(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error)
}

// CommandWaiter waits for a running task's command to complete and returns its
// exit code and output. Satisfied by *controller.TaskManager.
type CommandWaiter interface {
	WaitCommandResult(ctx context.Context, atespace, actor string) (controller.CommandResult, error)
}

// TaskSandboxRunner implements SandboxRunner by creating one isolated AX Task
// per run_in_sandbox call, resuming it, polling its runner output endpoint
// until the command exits, and suspending it so it remains parked at zero CPU
// and auditable via `ax get tasks --session <session_id>`.
type TaskSandboxRunner struct {
	tasks          TaskService
	waiter         CommandWaiter
	commandTimeout time.Duration
}

// NewTaskSandboxRunner returns a TaskSandboxRunner backed by tasks and waiter.
func NewTaskSandboxRunner(tasks TaskService, waiter CommandWaiter) *TaskSandboxRunner {
	return &TaskSandboxRunner{
		tasks:          tasks,
		waiter:         waiter,
		commandTimeout: defaultSandboxCommandTimeout,
	}
}

// RunInSandbox implements SandboxRunner.
func (r *TaskSandboxRunner) RunInSandbox(ctx context.Context, req SandboxRequest) (SandboxResult, error) {
	if r.tasks == nil || r.waiter == nil {
		return SandboxResult{}, errors.New("sandbox runner is not configured")
	}
	if len(req.Command) == 0 {
		return SandboxResult{}, errors.New("sandbox command is required")
	}
	atespace := atespaceOrDefault(req.Atespace)
	taskName := sandboxTaskName(req.Agent)
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{
			Atespace: atespace,
			Name:     taskName,
		},
		Spec: &v1alpha1.TaskSpec{
			// Profile is left nil so the Task inherits the bound Workspace's
			// spec.profile and starts from its pre-warmed snapshot tag.
			Workspace: proto.CloneOf(req.Workspace),
			Gateway:   proto.CloneOf(req.Gateway),
			Commands:  slices.Clone(req.Command),
			SessionId: req.SessionID,
		},
	}

	if _, err := r.tasks.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
		return SandboxResult{Task: taskName}, fmt.Errorf("creating sandbox task %s: %w", taskName, err)
	}
	defer func() {
		suspendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sandboxSuspendTimeout)
		defer cancel()
		if _, err := r.tasks.SuspendTask(suspendCtx, &v1alpha1.SuspendTaskRequest{
			Atespace: atespace,
			Name:     taskName,
		}); err != nil {
			slog.Warn("failed to suspend sandbox task", "atespace", atespace, "task", taskName, "error", err)
		}
	}()

	if _, err := r.tasks.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{
		Atespace: atespace,
		Name:     taskName,
	}); err != nil {
		return SandboxResult{Task: taskName}, fmt.Errorf("resuming sandbox task %s: %w", taskName, err)
	}

	waitCtx := ctx
	var cancel context.CancelFunc
	if r.commandTimeout > 0 {
		waitCtx, cancel = context.WithTimeout(ctx, r.commandTimeout)
		defer cancel()
	}
	res, err := r.waiter.WaitCommandResult(waitCtx, atespace, taskName)
	if err != nil {
		return SandboxResult{Task: taskName}, fmt.Errorf("waiting for sandbox task %s: %w", taskName, err)
	}
	return SandboxResult{
		Task:     taskName,
		ExitCode: res.ExitCode,
		Output:   res.Output,
	}, nil
}

// sandboxTaskName derives a unique, RFC-1123-valid Task name prefixed with the
// sanitized agent name and an 8-hex-character random suffix. It never produces
// a name with apivalidation.SetupActorPrefix.
func sandboxTaskName(agent string) string {
	var b strings.Builder
	for _, r := range strings.ToLower(agent) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		default:
			if b.Len() > 0 && b.String()[b.Len()-1] != '-' {
				b.WriteByte('-')
			}
		}
		if b.Len() >= 40 {
			break
		}
	}
	prefix := strings.Trim(b.String(), "-")
	if prefix == "" || strings.HasPrefix(prefix, strings.TrimSuffix(apivalidation.SetupActorPrefix, "-")) {
		prefix = "ax-sb"
	}
	u := uuid.New()
	return prefix + "-" + hex.EncodeToString(u[:4])
}

func runInSandboxTool() *v1alpha1.Tool {
	params, err := structpb.NewStruct(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"command": map[string]any{
				"type":        "array",
				"items":       map[string]any{"type": "string"},
				"description": "Command argv to execute inside the sandbox, for example [\"python3\", \"-m\", \"unittest\"].",
			},
			"script": map[string]any{
				"type":        "string",
				"description": "Shell script to execute via [\"sh\", \"-c\", script] when command is not set.",
			},
		},
	})
	if err != nil {
		panic(fmt.Sprintf("defaultagent: invalid run_in_sandbox schema: %v", err))
	}
	return &v1alpha1.Tool{
		Type: &v1alpha1.Tool_Function{
			Function: &v1alpha1.FunctionDeclaration{
				Name:        RunInSandboxToolName,
				Description: "Run a command inside an isolated AX Task sandbox mounted with the agent's workspace and gateway. Returns JSON with task, exitCode, and output.",
				Parameters:  params,
			},
		},
	}
}

// parseSandboxCommand extracts the command argv from a run_in_sandbox call's
// arguments. It accepts {"command": ["..."]}, {"command": "..."}, or
// {"script": "..."} (the string forms run via ["sh", "-c", s]).
func parseSandboxCommand(args *structpb.Struct) ([]string, error) {
	if args == nil {
		return nil, errors.New("run_in_sandbox requires a command or script argument")
	}
	if cmdVal, ok := args.GetFields()["command"]; ok && cmdVal != nil {
		switch v := cmdVal.GetKind().(type) {
		case *structpb.Value_ListValue:
			elems := v.ListValue.GetValues()
			if len(elems) == 0 {
				return nil, errors.New("run_in_sandbox: command must not be empty")
			}
			out := make([]string, 0, len(elems))
			for i, elem := range elems {
				sv, ok := elem.GetKind().(*structpb.Value_StringValue)
				if !ok {
					return nil, fmt.Errorf("run_in_sandbox: command[%d] must be a string", i)
				}
				out = append(out, sv.StringValue)
			}
			if out[0] == "" {
				return nil, errors.New("run_in_sandbox: command[0] must not be empty")
			}
			return out, nil
		case *structpb.Value_StringValue:
			if strings.TrimSpace(v.StringValue) == "" {
				return nil, errors.New("run_in_sandbox: command must not be empty")
			}
			return []string{"sh", "-c", v.StringValue}, nil
		}
	}
	if scriptVal, ok := args.GetFields()["script"]; ok && scriptVal != nil {
		if sv, ok := scriptVal.GetKind().(*structpb.Value_StringValue); ok && strings.TrimSpace(sv.StringValue) != "" {
			return []string{"sh", "-c", sv.StringValue}, nil
		}
	}
	return nil, errors.New("run_in_sandbox requires a non-empty command array or script string")
}
