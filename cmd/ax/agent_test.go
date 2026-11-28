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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func TestFormatCLIError(t *testing.T) {
	tests := []struct {
		name         string
		err          error
		wantContains []string
		wantAbsent   []string
	}{
		{
			name:         "plain error unchanged",
			err:          errors.New("boom"),
			wantContains: []string{"boom"},
		},
		{
			name:         "permission denied ceiling",
			err:          fmt.Errorf("creating task: %w", status.Error(codes.PermissionDenied, "gateway wide-gw exceeds ceiling platform-gw")),
			wantContains: []string{"Policy denied:", "gateway wide-gw exceeds ceiling platform-gw", "Next:", "--gateway=agent"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "permission denied workspace mismatch",
			err:          fmt.Errorf("creating task: %w", status.Error(codes.PermissionDenied, `task workspace "other-ws" does not match agent "code-review" workspace "repo-ws"`)),
			wantContains: []string{"Policy denied:", "does not match agent", "omit spec.workspace"},
			wantAbsent:   []string{"rpc error:", "--gateway=agent"},
		},
		{
			name:         "permission denied parent agent mismatch",
			err:          fmt.Errorf("creating task: %w", status.Error(codes.PermissionDenied, `parent task "t1" belongs to agent "a1", not "a2"`)),
			wantContains: []string{"Policy denied:", `belongs to agent "a1"`, "ax describe task <parent>"},
			wantAbsent:   []string{"rpc error:", "--gateway=agent"},
		},
		{
			name:         "permission denied generic",
			err:          status.Error(codes.PermissionDenied, "forbidden operation"),
			wantContains: []string{"Policy denied:", "forbidden operation", "ax describe agent <name>"},
			wantAbsent:   []string{"rpc error:", "--gateway=agent"},
		},
		{
			name:         "resource exhausted concurrency cap",
			err:          fmt.Errorf("resuming task: %w", status.Error(codes.ResourceExhausted, "agent code-review has 2/2 active tasks")),
			wantContains: []string{"Limit reached:", "2/2 active tasks", "Next:", "ax get tasks --agent"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "failed precondition budget exceeded",
			err:          fmt.Errorf("resuming task: %w", status.Error(codes.FailedPrecondition, "task budget exceeded (BudgetExceeded)")),
			wantContains: []string{"Budget exceeded:", "BudgetExceeded", "Next:", "ax describe task"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "failed precondition immutable apply doc",
			err:          fmt.Errorf("applying document 2: %w", status.Error(codes.FailedPrecondition, "agent default/demo already exists and is immutable")),
			wantContains: []string{"Precondition failed (applying document 2):", "already exists and is immutable", "Next:"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "invalid argument",
			err:          status.Error(codes.InvalidArgument, "spec.profile: image is required"),
			wantContains: []string{"Invalid input:", "spec.profile: image is required", "Next:"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "not found",
			err:          status.Error(codes.NotFound, "agent default/missing not found"),
			wantContains: []string{"Not found:", "agent default/missing not found"},
			wantAbsent:   []string{"rpc error:"},
		},
		{
			name:         "unavailable",
			err:          status.Error(codes.Unavailable, "connection refused"),
			wantContains: []string{"Server unavailable:", "connection refused", "ax tunnel list"},
			wantAbsent:   []string{"rpc error:"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := formatCLIError(tc.err)
			for _, want := range tc.wantContains {
				if !strings.Contains(got, want) {
					t.Errorf("formatCLIError() = %q, want substring %q", got, want)
				}
			}
			for _, absent := range tc.wantAbsent {
				if strings.Contains(got, absent) {
					t.Errorf("formatCLIError() = %q, should not contain %q", got, absent)
				}
			}
		})
	}
}

func TestParseRunArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    runFlags
		wantErr string
	}{
		{
			name: "agent with gateway=agent and command after --",
			args: []string{"--agent", "code-review", "--gateway=agent", "--budget", "20m", "-l", "env=dev,role=worker", "--", "python", "-m", "pytest", "--verbose"},
			want: runFlags{
				agent:      "code-review",
				gateway:    "agent",
				gatewaySet: true,
				budget:     20 * time.Minute,
				labels:     map[string]string{"env": "dev", "role": "worker"},
				commands:   []string{"python", "-m", "pytest", "--verbose"},
			},
		},
		{
			name: "explicit name with workspace and dry-run",
			args: []string{"review-1", "--workspace", "repo-ws", "--goal", "fix tests", "--session", "sess-1", "--parent", "setup-1", "--dry-run"},
			want: runFlags{
				name:      "review-1",
				workspace: "repo-ws",
				goal:      "fix tests",
				session:   "sess-1",
				parent:    "setup-1",
				dryRun:    true,
			},
		},
		{
			name: "help",
			args: []string{"--help"},
			want: runFlags{help: true},
		},
		{
			name:    "gateway=agent without --agent",
			args:    []string{"--image", "alpine", "--gateway=agent"},
			wantErr: "--gateway=agent requires --agent",
		},
		{
			name:    "no profile source",
			args:    []string{"my-task"},
			wantErr: "specify at least one of --agent, --workspace, or --image",
		},
		{
			name:    "non-positive budget",
			args:    []string{"--image", "alpine", "--budget", "0s"},
			wantErr: "--budget must be positive",
		},
		{
			name:    "extra positional args without --",
			args:    []string{"my-task", "echo", "hi", "--image", "alpine"},
			wantErr: "put container commands after --",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseRunArgs(tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("parseRunArgs(%q) err = %v, want substring %q", tc.args, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseRunArgs(%q) unexpected error: %v", tc.args, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("parseRunArgs(%q) = %+v, want %+v", tc.args, got, tc.want)
			}
		})
	}
}

func TestParseForkAndVerifyArgs(t *testing.T) {
	gotFork, err := parseForkArgs([]string{"task", "setup-1", "worker-1", "--gateway", "none", "--goal", "verify", "--budget", "5m", "--session", "s1", "-l", "ax.io/role=verifier", "--resume", "--", "go", "test", "./..."})
	if err != nil {
		t.Fatalf("parseForkArgs() error: %v", err)
	}
	wantFork := forkFlags{
		source:       "setup-1",
		name:         "worker-1",
		clearGateway: true,
		goal:         "verify",
		budget:       5 * time.Minute,
		session:      "s1",
		labels:       map[string]string{"ax.io/role": "verifier"},
		resume:       true,
		commands:     []string{"go", "test", "./..."},
	}
	if !reflect.DeepEqual(gotFork, wantFork) {
		t.Errorf("parseForkArgs() = %+v, want %+v", gotFork, wantFork)
	}

	gotVerify, err := parseVerifyArgs([]string{"task", "worker-1", "--name", "worker-1-check", "--timeout", "3m", "--", "pytest", "-q"})
	if err != nil {
		t.Fatalf("parseVerifyArgs() error: %v", err)
	}
	wantVerify := verifyFlags{
		source:   "worker-1",
		name:     "worker-1-check",
		timeout:  3 * time.Minute,
		commands: []string{"pytest", "-q"},
	}
	if !reflect.DeepEqual(gotVerify, wantVerify) {
		t.Errorf("parseVerifyArgs() = %+v, want %+v", gotVerify, wantVerify)
	}

	if _, err := parseVerifyArgs([]string{"task", "worker-1"}); err == nil || !strings.Contains(err.Error(), "missing verification command") {
		t.Errorf("parseVerifyArgs() without command = %v, want missing command error", err)
	}

	// RFC-1123 length guardrail for long source task names.
	longSource := strings.Repeat("a", 63)
	vName := generateVerifyTaskName(longSource)
	if len(vName) > 63 {
		t.Errorf("generateVerifyTaskName(63-char) length = %d (%q), want <= 63", len(vName), vName)
	}
	if err := apivalidation.ValidateName(vName); err != nil {
		t.Errorf("generateVerifyTaskName(%q) = %q failed RFC-1123 validation: %v", longSource, vName, err)
	}
	rName := generateRunTaskName()
	if !strings.HasPrefix(rName, "run-") || len(rName) != 12 {
		t.Errorf("generateRunTaskName() = %q, want run-<8hex>", rName)
	}
	if err := apivalidation.ValidateName(rName); err != nil {
		t.Errorf("generateRunTaskName() = %q failed RFC-1123 validation: %v", rName, err)
	}
}

func TestParseGetTasksAndDeleteArgs(t *testing.T) {
	got, err := parseGetTasksArgs([]string{"--agent", "code-review", "--parent", "setup-1", "--session", "s1", "-l", "a=1,b=2", "-l", "c=3", "--tree"})
	if err != nil {
		t.Fatalf("parseGetTasksArgs() error: %v", err)
	}
	if got.agent != "code-review" || got.parent != "setup-1" || got.session != "s1" || !got.tree ||
		!reflect.DeepEqual(got.labelSelector, map[string]string{"a": "1", "b": "2", "c": "3"}) {
		t.Errorf("unexpected getTasksFlags: %+v", got)
	}

	if _, err := parseGetTasksArgs([]string{"my-task", "--tree"}); err == nil {
		t.Error("expected error combining task name with --tree")
	}

	delSess, err := parseDeleteArgs([]string{"tasks", "--session", "sess-42"})
	if err != nil || delSess.kind != v1alpha1.KindTask || delSess.session != "sess-42" {
		t.Fatalf("parseDeleteArgs(session) = %+v, %v", delSess, err)
	}
	delCascade, err := parseDeleteArgs([]string{"task", "root-1", "--cascade"})
	if err != nil || delCascade.kind != v1alpha1.KindTask || delCascade.name != "root-1" || !delCascade.cascade {
		t.Fatalf("parseDeleteArgs(cascade) = %+v, %v", delCascade, err)
	}
	if _, err := parseDeleteArgs([]string{"agent", "demo", "--cascade"}); err == nil {
		t.Error("expected error using --cascade on agent")
	}
	if _, err := parseDeleteArgs([]string{"agents", "--session", "sess-1"}); err == nil {
		t.Error("expected error using --session on agent")
	}
}

func TestPrintAndDescribeAgent(t *testing.T) {
	now := time.Date(2026, 11, 28, 20, 0, 0, 0, time.UTC)
	extAgent := &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{
			Name:       "code-review",
			Atespace:   "default",
			Uid:        "agent-uid-1",
			CreateTime: timestamppb.New(now.Add(-15 * time.Minute)),
			Labels:     map[string]string{"team": "platform"},
		},
		Spec: &v1alpha1.AgentSpec{
			Workspace:     &v1alpha1.WorkspaceRef{Name: "service-repo"},
			Gateway:       &v1alpha1.GatewayRef{Name: "platform-ai-gw"},
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/google/ax/ax-runner@sha256:abc"},
			Budget: &v1alpha1.BudgetSpec{
				MaxWallClock:       durationpb.New(20 * time.Minute),
				MaxConcurrentTasks: 2,
				MaxTasks:           10,
			},
		},
		Status: &v1alpha1.AgentStatus{
			BudgetDeadline: timestamppb.New(now.Add(16 * time.Minute)),
			ActiveTasks:    1,
			TotalTasks:     3,
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.ConditionReady, Status: "True", Reason: "Ready"},
				{Type: v1alpha1.ConditionBudget, Status: "True", Reason: "WithinBudget"},
			},
		},
	}

	var rowBuf bytes.Buffer
	printAgentRow(&rowBuf, extAgent, now)
	wantRow := "code-review\tservice-repo\tplatform-ai-gw\texternal\t1/3\t4m/20m\t15m\n"
	if rowBuf.String() != wantRow {
		t.Errorf("printAgentRow() =\n%q\nwant:\n%q", rowBuf.String(), wantRow)
	}

	var descBuf bytes.Buffer
	describeAgent(&descBuf, extAgent, now)
	desc := descBuf.String()
	for _, want := range []string{
		"Name:             code-review",
		"UID:              agent-uid-1",
		"Workspace:        service-repo",
		"Gateway Ceiling:  platform-ai-gw",
		"Orchestrator:     external",
		"Max Wall Clock: 20m",
		"Active Tasks:   1/2",
		"Total Tasks:    3/10",
		"Ready",
		"Budget",
	} {
		if !strings.Contains(desc, want) {
			t.Errorf("describeAgent(external) missing %q:\n%s", want, desc)
		}
	}

	siblingAgent := &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{
			Name:       "swarm-agent",
			Atespace:   "default",
			CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
		},
		Spec: &v1alpha1.AgentSpec{
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/google/ax/ax-runner@sha256:def"},
				Commands: []string{"python", "orch.py"},
				Goal:     &v1alpha1.Goal{Text: "Coordinate workers"},
			},
		},
		Status: &v1alpha1.AgentStatus{
			OrchestratorActor:    "ax-agent-0123456789abcdef",
			OrchestratorActorUid: "orch-uid-9",
			OrchestratorState:    v1alpha1.TaskState_TASK_STATE_RUNNING,
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.ConditionBudget, Status: "False", Reason: v1alpha1.ReasonBudgetExceeded, Message: "wall-clock expired"},
			},
		},
	}

	rowBuf.Reset()
	printAgentRow(&rowBuf, siblingAgent, now)
	if !strings.Contains(rowBuf.String(), "actor (Running)\t0/0\tEXCEEDED") {
		t.Errorf("printAgentRow(sibling) = %q", rowBuf.String())
	}

	descBuf.Reset()
	describeAgent(&descBuf, siblingAgent, now)
	sDesc := descBuf.String()
	for _, want := range []string{
		"Gateway Ceiling:  none (default-deny)",
		"Orchestrator:     sibling actor",
		"Actor:          ax-agent-0123456789abcdef",
		"Actor UID:      orch-uid-9",
		"State:          Running",
		"BudgetExceeded",
	} {
		if !strings.Contains(sDesc, want) {
			t.Errorf("describeAgent(sibling) missing %q:\n%s", want, sDesc)
		}
	}
}

func TestPrintTaskTreeAndDescribeTaskExtras(t *testing.T) {
	now := time.Date(2026, 11, 28, 20, 0, 0, 0, time.UTC)
	tasks := []*v1alpha1.Task{
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "setup-worker", Atespace: "default", CreateTime: timestamppb.New(now.Add(-10 * time.Minute))},
			Spec: &v1alpha1.TaskSpec{
				Agent:   "code-review",
				Gateway: &v1alpha1.GatewayRef{Name: "setup-gw"},
				Budget:  &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(20 * time.Minute)},
			},
			Status: &v1alpha1.TaskStatus{
				State:          v1alpha1.TaskState_TASK_STATE_SUSPENDED,
				BudgetDeadline: timestamppb.New(now.Add(16 * time.Minute)),
			},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "worker-a", Atespace: "default", CreateTime: timestamppb.New(now.Add(-5 * time.Minute))},
			Spec: &v1alpha1.TaskSpec{
				Agent:      "code-review",
				ParentTask: "setup-worker",
				Gateway:    &v1alpha1.GatewayRef{Name: "worker-gw"},
			},
			Status: &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RUNNING},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "worker-a-verify", Atespace: "default", CreateTime: timestamppb.New(now.Add(-2 * time.Minute))},
			Spec: &v1alpha1.TaskSpec{
				Agent:      "code-review",
				ParentTask: "worker-a",
				Budget:     &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(5 * time.Minute)},
			},
			Status: &v1alpha1.TaskStatus{
				State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
				Conditions: []*v1alpha1.Condition{
					{Type: v1alpha1.ConditionBudget, Status: "False", Reason: v1alpha1.ReasonBudgetExceeded},
				},
			},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "standalone", Atespace: "default", CreateTime: timestamppb.New(now.Add(-1 * time.Minute))},
			Spec:     &v1alpha1.TaskSpec{},
			Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_RUNNING},
		},
	}

	var buf bytes.Buffer
	if err := printTaskTree(&buf, tasks, now); err != nil {
		t.Fatalf("printTaskTree() error: %v", err)
	}
	got := buf.String()
	for _, want := range []string{
		"NAME", "STATE", "BUDGET", "GATEWAY", "AGE",
		"agent/code-review",
		"└─ setup-worker",
		"4m/20m",
		"setup-gw",
		"└─ worker-a",
		"worker-gw",
		"└─ worker-a-verify",
		"EXCEEDED",
		"none",
		"standalone",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("printTaskTree() missing %q:\n%s", want, got)
		}
	}

	var descBuf bytes.Buffer
	describeTask(&descBuf, tasks[2])
	desc := descBuf.String()
	for _, want := range []string{
		"Agent:        code-review",
		"Parent Task:  worker-a",
		"Gateway:      none (default-deny)",
		"Max Wall Clock: 5m",
		"BudgetExceeded",
	} {
		if !strings.Contains(desc, want) {
			t.Errorf("describeTask() missing %q:\n%s", want, desc)
		}
	}
}

func TestExamplesAgentPlatformYAMLValid(t *testing.T) {
	path := filepath.Join("..", "..", "examples", "agent-platform.yaml")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading %s: %v", path, err)
	}

	dec := yaml.NewDecoder(bytes.NewReader(data))
	kinds := map[string]int{}
	for {
		var doc yaml.Node
		if err := dec.Decode(&doc); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			t.Fatalf("decoding %s: %v", path, err)
		}
		var head struct {
			Kind string `yaml:"kind"`
		}
		if err := doc.Decode(&head); err != nil {
			t.Fatalf("reading kind: %v", err)
		}
		kinds[head.Kind]++
		switch head.Kind {
		case v1alpha1.KindGateway:
			var gw v1alpha1.Gateway
			if err := doc.Decode(&gw); err != nil {
				t.Fatalf("decoding Gateway: %v", err)
			}
			if errs := apivalidation.ValidateCreateGatewayRequest(t.Context(), &v1alpha1.CreateGatewayRequest{Gateway: &gw}); len(errs) > 0 {
				t.Fatalf("Gateway validation failed: %v", errs)
			}
		case v1alpha1.KindWorkspace:
			var ws v1alpha1.Workspace
			if err := doc.Decode(&ws); err != nil {
				t.Fatalf("decoding Workspace: %v", err)
			}
			if errs := apivalidation.ValidateCreateWorkspaceRequest(t.Context(), &v1alpha1.CreateWorkspaceRequest{Workspace: &ws}); len(errs) > 0 {
				t.Fatalf("Workspace validation failed: %v", errs)
			}
		case v1alpha1.KindAgent:
			var ag v1alpha1.Agent
			if err := doc.Decode(&ag); err != nil {
				t.Fatalf("decoding Agent: %v", err)
			}
			if errs := apivalidation.ValidateCreateAgentRequest(t.Context(), &v1alpha1.CreateAgentRequest{Agent: &ag}); len(errs) > 0 {
				t.Fatalf("Agent validation failed: %v", errs)
			}
		default:
			t.Fatalf("unexpected kind %q in %s", head.Kind, path)
		}
	}
	for _, k := range []string{v1alpha1.KindGateway, v1alpha1.KindWorkspace, v1alpha1.KindAgent} {
		if kinds[k] != 1 {
			t.Errorf("expected 1 %s document in %s, got %d", k, path, kinds[k])
		}
	}
}

// stubAXServer records CLI RPC invocations so cmd/ax verbs can be verified
// independently of server storage/controller internals.
type stubAXServer struct {
	v1alpha1.UnimplementedAXServer
	mu               sync.Mutex
	agents           map[string]*v1alpha1.Agent
	tasks            map[string]*v1alpha1.Task
	lastCreateTask   *v1alpha1.CreateTaskRequest
	lastListTasks    *v1alpha1.ListTasksRequest
	lastForkTask     *v1alpha1.ForkTaskRequest
	resumedTasks     []string
	deletedTasks     []*v1alpha1.DeleteTaskRequest
	suspendedAgents  []string
	resumedAgents    []string
	deletedAgents    []string
	createAgentCalls int
}

func newStubAXServer(t *testing.T) (*stubAXServer, string) {
	t.Helper()
	stub := &stubAXServer{
		agents: make(map[string]*v1alpha1.Agent),
		tasks:  make(map[string]*v1alpha1.Task),
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	v1alpha1.RegisterAXServer(srv, stub)
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(lis) }()
	return stub, lis.Addr().String()
}

func (s *stubAXServer) CreateAgent(_ context.Context, req *v1alpha1.CreateAgentRequest) (*v1alpha1.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.createAgentCalls++
	ag := req.GetAgent()
	if _, exists := s.agents[ag.GetMetadata().GetName()]; exists {
		return nil, status.Errorf(codes.FailedPrecondition, "agent %s/%s already exists and is immutable", ag.GetMetadata().GetAtespace(), ag.GetMetadata().GetName())
	}
	s.agents[ag.GetMetadata().GetName()] = ag
	return ag, nil
}

func (s *stubAXServer) GetAgent(_ context.Context, req *v1alpha1.GetAgentRequest) (*v1alpha1.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ag, ok := s.agents[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "agent %s/%s not found", req.GetAtespace(), req.GetName())
	}
	return ag, nil
}

func (s *stubAXServer) ListAgents(_ context.Context, _ *v1alpha1.ListAgentsRequest) (*v1alpha1.ListAgentsResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var list []*v1alpha1.Agent
	for _, a := range s.agents {
		list = append(list, a)
	}
	return &v1alpha1.ListAgentsResponse{Agents: list}, nil
}

func (s *stubAXServer) SuspendAgent(_ context.Context, req *v1alpha1.SuspendAgentRequest) (*v1alpha1.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.suspendedAgents = append(s.suspendedAgents, req.GetName())
	return s.agents[req.GetName()], nil
}

func (s *stubAXServer) ResumeAgent(_ context.Context, req *v1alpha1.ResumeAgentRequest) (*v1alpha1.Agent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resumedAgents = append(s.resumedAgents, req.GetName())
	return s.agents[req.GetName()], nil
}

func (s *stubAXServer) DeleteAgent(_ context.Context, req *v1alpha1.DeleteAgentRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletedAgents = append(s.deletedAgents, req.GetName())
	delete(s.agents, req.GetName())
	return &emptypb.Empty{}, nil
}

func (s *stubAXServer) CreateTask(_ context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastCreateTask = req
	task := req.GetTask()
	s.tasks[task.GetMetadata().GetName()] = task
	return task, nil
}

func (s *stubAXServer) GetTask(_ context.Context, req *v1alpha1.GetTaskRequest) (*v1alpha1.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	task, ok := s.tasks[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %s/%s not found", req.GetAtespace(), req.GetName())
	}
	return task, nil
}

func (s *stubAXServer) ListTasks(_ context.Context, req *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastListTasks = req
	var out []*v1alpha1.Task
	for _, task := range s.tasks {
		if req.GetAgent() != "" && task.GetSpec().GetAgent() != req.GetAgent() {
			continue
		}
		if req.GetParentTask() != "" && task.GetSpec().GetParentTask() != req.GetParentTask() {
			continue
		}
		if req.GetSessionId() != "" && task.GetSpec().GetSessionId() != req.GetSessionId() {
			continue
		}
		out = append(out, task)
	}
	return &v1alpha1.ListTasksResponse{Tasks: out}, nil
}

func (s *stubAXServer) ResumeTask(_ context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.resumedTasks = append(s.resumedTasks, req.GetName())
	return s.tasks[req.GetName()], nil
}

func (s *stubAXServer) ForkTask(_ context.Context, req *v1alpha1.ForkTaskRequest) (*v1alpha1.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lastForkTask = req
	forked := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata:   &v1alpha1.ObjectMeta{Name: req.GetName(), Atespace: req.GetAtespace(), Labels: req.GetLabels()},
		Spec: &v1alpha1.TaskSpec{
			ParentTask: req.GetSourceTask(),
			Gateway:    req.GetGateway(),
			Commands:   req.GetCommands(),
			Goal:       req.GetGoal(),
			Budget:     req.GetBudget(),
		},
	}
	s.tasks[req.GetName()] = forked
	return forked, nil
}

func (s *stubAXServer) DeleteTask(_ context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deletedTasks = append(s.deletedTasks, req)
	delete(s.tasks, req.GetName())
	return &emptypb.Empty{}, nil
}

func captureOutputs(t *testing.T, fn func() error) (stdoutStr, stderrStr string, err error) {
	t.Helper()
	outFile, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	errFile, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	origOut, origErr := os.Stdout, os.Stderr
	os.Stdout, os.Stderr = outFile, errFile
	runErr := fn()
	os.Stdout, os.Stderr = origOut, origErr
	_ = outFile.Close()
	_ = errFile.Close()
	outData, err := os.ReadFile(outFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	errData, err := os.ReadFile(errFile.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(outData), string(errData), runErr
}

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	out, _, err := captureOutputs(t, fn)
	return out, err
}

func TestCLIVerbsAgainstStubServer(t *testing.T) {
	stub, addr := newStubAXServer(t)
	stub.agents["code-review"] = &v1alpha1.Agent{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindAgent,
		Metadata:   &v1alpha1.ObjectMeta{Name: "code-review", Atespace: "default"},
		Spec: &v1alpha1.AgentSpec{
			Workspace:     &v1alpha1.WorkspaceRef{Name: "service-repo"},
			Gateway:       &v1alpha1.GatewayRef{Name: "platform-ai-gw"},
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/google/ax/ax-runner@sha256:abc"},
		},
	}

	// 1. ax run --dry-run with --gateway=agent resolves ceiling gateway into valid YAML without CreateTask.
	dryYAML, err := captureStdout(t, func() error {
		return runTaskRun(addr, "default", []string{"dry-1", "--agent", "code-review", "--gateway=agent", "--budget", "15m", "--dry-run", "--", "pytest"})
	})
	if err != nil {
		t.Fatalf("runTaskRun(--dry-run) error: %v", err)
	}
	if stub.lastCreateTask != nil {
		t.Fatalf("--dry-run must not call CreateTask, got %+v", stub.lastCreateTask)
	}
	var roundTrip v1alpha1.Task
	if err := yaml.Unmarshal([]byte(dryYAML), &roundTrip); err != nil {
		t.Fatalf("--dry-run YAML failed round-trip unmarshal: %v\n%s", err, dryYAML)
	}
	if roundTrip.GetSpec().GetGateway().GetName() != "platform-ai-gw" || roundTrip.GetSpec().GetAgent() != "code-review" {
		t.Errorf("--dry-run task = %+v, want resolved gateway=platform-ai-gw and agent=code-review", &roundTrip)
	}

	// 2. ax run with --agent and omitted --gateway launches zero-egress AND prints default-deny heads-up on stderr (stdout stays terse).
	out, stderrOut, err := captureOutputs(t, func() error {
		return runTaskRun(addr, "default", []string{"--agent", "code-review", "--session", "sess-9", "--", "sh", "-c", "echo hi"})
	})
	if err != nil {
		t.Fatalf("runTaskRun(default-deny) error: %v", err)
	}
	if stub.lastCreateTask == nil || stub.lastCreateTask.GetTask().GetSpec().GetGateway() != nil {
		t.Fatalf("expected zero-egress CreateTask, got %+v", stub.lastCreateTask)
	}
	autoName := stub.lastCreateTask.GetTask().GetMetadata().GetName()
	if !strings.HasPrefix(autoName, "run-") {
		t.Errorf("expected auto-generated run-<8hex> name, got %q", autoName)
	}
	wantStdout := fmt.Sprintf("task.ax.io/%s created\ntask.ax.io/%s resumed\n", autoName, autoName)
	if out != wantStdout {
		t.Errorf("runTaskRun stdout = %q, want terse %q", out, wantStdout)
	}
	wantHeadsUp := `Egress: none (default-deny). Pass --gateway=agent (or --gateway <name>) to grant access under ceiling "platform-ai-gw".`
	if !strings.Contains(stderrOut, wantHeadsUp) {
		t.Errorf("expected default-deny heads-up %q on stderr:\n%s", wantHeadsUp, stderrOut)
	}
	if !strings.Contains(stderrOut, "Next:") {
		t.Errorf("expected Next: commands on stderr:\n%s", stderrOut)
	}

	// 3. ax fork task --gateway none --resume -- <cmd>
	out, stderrOut, err = captureOutputs(t, func() error {
		return runFork(addr, "default", []string{"task", autoName, "fork-clean", "--gateway", "none", "--budget", "5m", "--resume", "--", "go", "test", "./..."})
	})
	if err != nil {
		t.Fatalf("runFork() error: %v", err)
	}
	if stub.lastForkTask == nil || !stub.lastForkTask.GetClearGateway() || stub.lastForkTask.GetGateway() != nil {
		t.Fatalf("expected ForkTaskRequest with ClearGateway=true, got %+v", stub.lastForkTask)
	}
	wantForkStdout := fmt.Sprintf("task.ax.io/fork-clean forked from %s\ntask.ax.io/fork-clean resumed\n", autoName)
	if out != wantForkStdout {
		t.Errorf("runFork stdout = %q, want terse %q", out, wantForkStdout)
	}
	if !strings.Contains(stderrOut, "zero-egress clean room") {
		t.Errorf("expected zero-egress notice on fork stderr:\n%s", stderrOut)
	}

	// 4. ax verify task --timeout 5m -- <cmd>
	out, stderrOut, err = captureOutputs(t, func() error {
		return runVerify(addr, "default", []string{"task", autoName, "--name", "verify-1", "--timeout", "5m", "--", "go", "test", "./..."})
	})
	if err != nil {
		t.Fatalf("runVerify() error: %v", err)
	}
	if !stub.lastForkTask.GetClearGateway() || stub.lastForkTask.GetLabels()["ax.io/role"] != "verifier" ||
		stub.lastForkTask.GetBudget().GetMaxWallClock().AsDuration() != 5*time.Minute {
		t.Fatalf("unexpected verify ForkTaskRequest: %+v", stub.lastForkTask)
	}
	wantVerifyStdout := fmt.Sprintf("task.ax.io/verify-1 forked from %s (verifier)\ntask.ax.io/verify-1 resumed\n", autoName)
	if out != wantVerifyStdout {
		t.Errorf("runVerify stdout = %q, want terse %q", out, wantVerifyStdout)
	}
	if !strings.Contains(stderrOut, "zero-egress clean room") || !strings.Contains(stderrOut, "Next:") {
		t.Errorf("expected zero-egress notice and Next: on verify stderr:\n%s", stderrOut)
	}

	// 5. ax get tasks --agent --session -l --tree
	out, err = captureStdout(t, func() error {
		return runGet(addr, "default", []string{"tasks", "--agent", "code-review", "--session", "sess-9", "-l", "ax.io/role=verifier", "--tree"})
	})
	if err != nil {
		t.Fatalf("runGet(tasks --tree) error: %v", err)
	}
	if stub.lastListTasks.GetAgent() != "code-review" || stub.lastListTasks.GetSessionId() != "sess-9" ||
		stub.lastListTasks.GetLabelSelector()["ax.io/role"] != "verifier" {
		t.Fatalf("ListTasksRequest filters mismatch: %+v", stub.lastListTasks)
	}
	if !strings.Contains(out, "agent/code-review") {
		t.Errorf("expected agent/code-review in tree output:\n%s", out)
	}

	// 6. ax get agents, ax get agent, ax describe agent, ax suspend/resume/delete agent
	out, err = captureStdout(t, func() error {
		return runGet(addr, "default", []string{"agents"})
	})
	if err != nil || !strings.Contains(out, "code-review") || !strings.Contains(out, "platform-ai-gw") {
		t.Fatalf("runGet(agents) = %q, %v", out, err)
	}
	out, err = captureStdout(t, func() error {
		return runDescribe(addr, "default", []string{"agent", "code-review"})
	})
	if err != nil || !strings.Contains(out, "Gateway Ceiling:  platform-ai-gw") {
		t.Fatalf("runDescribe(agent) = %q, %v", out, err)
	}
	if _, err := captureStdout(t, func() error { return runSuspend(addr, "default", []string{"agent", "code-review"}) }); err != nil {
		t.Fatalf("runSuspend(agent) error: %v", err)
	}
	if _, err := captureStdout(t, func() error { return runResume(addr, "default", []string{"agent", "code-review"}) }); err != nil {
		t.Fatalf("runResume(agent) error: %v", err)
	}
	if !reflect.DeepEqual(stub.suspendedAgents, []string{"code-review"}) || !reflect.DeepEqual(stub.resumedAgents, []string{"code-review"}) {
		t.Errorf("suspended=%v resumed=%v", stub.suspendedAgents, stub.resumedAgents)
	}

	// 7. ax delete tasks --session and ax delete task --cascade and ax delete agent
	out, err = captureStdout(t, func() error {
		return runDelete(addr, "default", []string{"tasks", "--session", "sess-9"})
	})
	if err != nil || !strings.Contains(out, `Deleted 1 task(s) in session "sess-9".`) {
		t.Fatalf("runDelete(tasks --session) = %q, %v", out, err)
	}
	if _, err := captureStdout(t, func() error { return runDelete(addr, "default", []string{"task", "fork-clean", "--cascade"}) }); err != nil {
		t.Fatalf("runDelete(task --cascade) error: %v", err)
	}
	lastDel := stub.deletedTasks[len(stub.deletedTasks)-1]
	if lastDel.GetName() != "fork-clean" || !lastDel.GetCascade() {
		t.Errorf("expected cascade delete for fork-clean, got %+v", lastDel)
	}
	if _, err := captureStdout(t, func() error { return runDelete(addr, "default", []string{"agent", "code-review"}) }); err != nil {
		t.Fatalf("runDelete(agent) error: %v", err)
	}
	if !reflect.DeepEqual(stub.deletedAgents, []string{"code-review"}) {
		t.Errorf("deletedAgents = %v, want [code-review]", stub.deletedAgents)
	}
}

func TestPromotePreflightMissingAgentAndParent(t *testing.T) {
	src, srcAddr := newStubAXServer(t)
	dst, dstAddr := newStubAXServer(t)

	src.tasks["agent-task"] = &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-task", Atespace: "default", Uid: "u1"},
		Spec:     &v1alpha1.TaskSpec{Agent: "platform-agent"},
	}
	err := runPromote(srcAddr, "default", []string{"task", "agent-task", "--to-server", dstAddr})
	wantAgentErr := `task binds agent "platform-agent" not found on target; apply the Agent on target first`
	if err == nil || !strings.Contains(err.Error(), wantAgentErr) {
		t.Fatalf("runPromote(missing agent) err = %v, want substring %q", err, wantAgentErr)
	}
	if dst.lastCreateTask != nil {
		t.Fatal("target must not be mutated when agent preflight fails")
	}

	src.tasks["child-task"] = &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "child-task", Atespace: "default", Uid: "u2"},
		Spec:     &v1alpha1.TaskSpec{ParentTask: "missing-parent"},
	}
	err = runPromote(srcAddr, "default", []string{"task", "child-task", "--to-server", dstAddr})
	wantParentErr := `task references parentTask "missing-parent" not found on target`
	if err == nil || !strings.Contains(err.Error(), wantParentErr) {
		t.Fatalf("runPromote(missing parent) err = %v, want substring %q", err, wantParentErr)
	}
	if dst.lastCreateTask != nil {
		t.Fatal("target must not be mutated when parentTask preflight fails")
	}
}

func startInProcessOrchestrationServer(t *testing.T, nowFn func() time.Time) (string, *memory.MemoryStore, *substratetest.Server) {
	t.Helper()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	locker := lock.NewMemoryLocker()
	tm := newTestTaskManager(sub)
	am := controller.NewAgentManager(sub.Client(), locker)
	srv := server.NewServer(st, tm, server.Options{
		Locker:       locker,
		AgentManager: am,
		Now:          nowFn,
	})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := srv.GRPCServer()
	t.Cleanup(grpcSrv.Stop)
	go func() { _ = grpcSrv.Serve(lis) }()
	return lis.Addr().String(), st, sub
}

func TestEndToEndOrchestrationCLI(t *testing.T) {
	var clockMu sync.Mutex
	now := time.Date(2026, 11, 28, 20, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	addr, st, _ := startInProcessOrchestrationServer(t, nowFn)

	// 1. Apply multi-doc manifest with ceiling Gateway, wide Gateway, Workspace, and Agent.
	manifest := `apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: ceiling-gw
spec:
  egress:
    - https:
        hostnames: ["api.anthropic.com", "github.com"]
---
apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: wide-gw
spec:
  egress:
    - https:
        hostnames: ["evil.example.com"]
---
apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: repo-ws
spec: {}
---
apiVersion: ax.io/v1alpha1
kind: Agent
metadata:
  name: code-review
  labels:
    team: platform
spec:
  workspace:
    name: repo-ws
  gateway:
    name: ceiling-gw
  workerProfile:
    image: "ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947"
  budget:
    maxWallClock: "600s"
    maxConcurrentTasks: 2
    maxTasks: 6
`
	manifestPath := filepath.Join(t.TempDir(), "platform.yaml")
	if err := os.WriteFile(manifestPath, []byte(manifest), 0o600); err != nil {
		t.Fatal(err)
	}
	out, err := captureStdout(t, func() error {
		return runApply(addr, nil, []string{"-f", manifestPath})
	})
	if err != nil {
		t.Fatalf("runApply(platform.yaml) error: %v\n%s", err, out)
	}
	if !strings.Contains(out, "agent.ax.io/code-review created") {
		t.Fatalf("expected agent created in output:\n%s", out)
	}

	// 2. ax get agents & ax describe agent
	out, err = captureStdout(t, func() error { return runGet(addr, "default", []string{"agents"}) })
	if err != nil || !strings.Contains(out, "code-review") || !strings.Contains(out, "ceiling-gw") || !strings.Contains(out, "external") {
		t.Fatalf("ax get agents = %q, %v", out, err)
	}
	out, err = captureStdout(t, func() error { return runDescribe(addr, "default", []string{"agent", "code-review"}) })
	if err != nil || !strings.Contains(out, "Gateway Ceiling:  ceiling-gw") || !strings.Contains(out, "Active Tasks:   0/2") {
		t.Fatalf("ax describe agent = %q, %v", out, err)
	}

	// 3. ax run --dry-run --gateway=agent resolves ceiling-gw into valid YAML without creating task.
	dryOut, err := captureStdout(t, func() error {
		return runTaskRun(addr, "default", []string{"dry-check", "--agent", "code-review", "--gateway=agent", "--dry-run", "--", "echo", "dry"})
	})
	if err != nil {
		t.Fatalf("ax run --dry-run error: %v", err)
	}
	if !strings.Contains(dryOut, "name: ceiling-gw") {
		t.Fatalf("expected resolved gateway ceiling-gw in --dry-run YAML:\n%s", dryOut)
	}
	if _, err := st.GetTask(t.Context(), "default", "dry-check"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected dry-check not stored, got err=%v", err)
	}

	// 4. ax run with omitted --gateway -> zero egress + default-deny heads-up on stderr.
	out, stderrOut, err := captureOutputs(t, func() error {
		return runTaskRun(addr, "default", []string{"worker-1", "--agent", "code-review", "--session", "sess-e2e", "-l", "stage=build", "--", "sh", "-c", "echo w1"})
	})
	if err != nil {
		t.Fatalf("ax run(default-deny) error: %v\n%s\n%s", err, out, stderrOut)
	}
	if out != "task.ax.io/worker-1 created\ntask.ax.io/worker-1 resumed\n" {
		t.Errorf("expected terse stdout, got %q", out)
	}
	wantHeadsUp := `Egress: none (default-deny). Pass --gateway=agent (or --gateway <name>) to grant access under ceiling "ceiling-gw".`
	if !strings.Contains(stderrOut, wantHeadsUp) {
		t.Errorf("expected default-deny heads-up on stderr:\n%s", stderrOut)
	}

	// 5. ax run with --gateway=agent + auto-generated name.
	out, err = captureStdout(t, func() error {
		return runTaskRun(addr, "default", []string{"--agent", "code-review", "--gateway=agent", "--session", "sess-e2e", "--", "sh", "-c", "echo w2"})
	})
	if err != nil {
		t.Fatalf("ax run(--gateway=agent) error: %v\n%s", err, out)
	}
	if !strings.Contains(out, "task.ax.io/run-") {
		t.Errorf("expected auto-generated run-<8hex> task in output:\n%s", out)
	}

	// 6. Gateway monotonicity violation -> PermissionDenied formatted cleanly.
	_, err = captureStdout(t, func() error {
		return runTaskRun(addr, "default", []string{"worker-wide", "--agent", "code-review", "--gateway", "wide-gw"})
	})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("expected PermissionDenied for wide-gw, got %v", err)
	}
	if formatted := formatCLIError(err); !strings.Contains(formatted, "Policy denied:") || !strings.Contains(formatted, "Next:") {
		t.Errorf("unexpected Policy denied formatting: %q", formatted)
	}

	// 7. Concurrency cap (maxConcurrentTasks=2) -> ResourceExhausted formatted cleanly.
	_, err = captureStdout(t, func() error {
		return runTaskRun(addr, "default", []string{"worker-3", "--agent", "code-review", "--session", "sess-other"})
	})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("expected ResourceExhausted for 3rd concurrent task, got %v", err)
	}
	if formatted := formatCLIError(err); !strings.Contains(formatted, "Limit reached:") || !strings.Contains(formatted, "Next:") {
		t.Errorf("unexpected Limit reached formatting: %q", formatted)
	}

	// 8. Suspend worker-1 and run ax verify task (zero-egress ForkTask + ResumeTask).
	if _, err := captureStdout(t, func() error { return runSuspend(addr, "default", []string{"task", "worker-1"}) }); err != nil {
		t.Fatalf("runSuspend(worker-1) error: %v", err)
	}
	out, stderrOut, err = captureOutputs(t, func() error {
		return runVerify(addr, "default", []string{"task", "worker-1", "--name", "worker-1-verify", "--timeout", "5m", "--", "sh", "-c", "echo verified"})
	})
	if err != nil {
		t.Fatalf("runVerify(worker-1) error: %v\n%s\n%s", err, out, stderrOut)
	}
	if !strings.Contains(stderrOut, "zero-egress clean room") {
		t.Errorf("expected zero-egress notice on stderr:\n%s", stderrOut)
	}
	vTask, err := st.GetTask(t.Context(), "default", "worker-1-verify")
	if err != nil || vTask.GetSpec().GetGateway() != nil || vTask.GetSpec().GetParentTask() != "worker-1" || vTask.GetMetadata().GetLabels()["ax.io/role"] != "verifier" {
		t.Fatalf("unexpected verifier task in store: %+v, err=%v", vTask, err)
	}

	// 9. Filtered ax get tasks --agent --tree and -l selector.
	treeOut, err := captureStdout(t, func() error {
		return runGet(addr, "default", []string{"tasks", "--agent", "code-review", "--tree"})
	})
	if err != nil {
		t.Fatalf("ax get tasks --tree error: %v", err)
	}
	for _, want := range []string{"agent/code-review", "worker-1", "worker-1-verify", "ceiling-gw", "none"} {
		if !strings.Contains(treeOut, want) {
			t.Errorf("tree output missing %q:\n%s", want, treeOut)
		}
	}
	selOut, err := captureStdout(t, func() error {
		return runGet(addr, "default", []string{"tasks", "--session", "sess-e2e", "-l", "ax.io/role=verifier"})
	})
	if err != nil || !strings.Contains(selOut, "worker-1-verify") || strings.Contains(selOut, "worker-3") {
		t.Fatalf("filtered get tasks output unexpected: %q, err=%v", selOut, err)
	}

	// 10. ax promote preflight fails cleanly when target cluster lacks the Agent.
	targetAddr, targetStore, _ := startInProcessOrchestrationServer(t, nowFn)
	promoteErr := runPromote(addr, "default", []string{"task", "worker-1", "--to-server", targetAddr})
	if promoteErr == nil || !strings.Contains(promoteErr.Error(), `task binds agent "code-review" not found on target`) {
		t.Fatalf("expected promote missing-agent error, got %v", promoteErr)
	}
	if _, err := targetStore.GetTask(t.Context(), "default", "worker-1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected target untouched after failed preflight, got err=%v", err)
	}

	// 11. Advance clock past wall-clock budget -> ResumeTask fails closed with BudgetExceeded.
	clockMu.Lock()
	now = now.Add(15 * time.Minute)
	clockMu.Unlock()
	_, err = captureStdout(t, func() error { return runResume(addr, "default", []string{"task", "worker-1"}) })
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("expected FailedPrecondition after budget expiry, got %v", err)
	}
	if formatted := formatCLIError(err); !strings.Contains(formatted, "Budget exceeded:") {
		t.Errorf("expected Budget exceeded formatting, got %q", formatted)
	}

	// 12. Bulk session cleanup + Agent cascade delete leaves 0 orphans.
	out, err = captureStdout(t, func() error {
		return runDelete(addr, "default", []string{"tasks", "--session", "sess-e2e"})
	})
	if err != nil || !strings.Contains(out, `Deleted 3 task(s) in session "sess-e2e".`) {
		t.Fatalf("ax delete tasks --session = %q, %v", out, err)
	}
	if _, err := captureStdout(t, func() error { return runDelete(addr, "default", []string{"agent", "code-review"}) }); err != nil {
		t.Fatalf("ax delete agent error: %v", err)
	}
	remaining, err := st.ListTasks(t.Context(), "default", store.TaskFilter{}, 100, 0)
	if err != nil || len(remaining) != 0 {
		t.Fatalf("expected 0 orphan tasks after agent cascade delete, got %d (err=%v)", len(remaining), err)
	}

	// 13. Sibling-actor Agent lifecycle: apply -> resume -> describe -> suspend -> delete.
	siblingManifest := `apiVersion: ax.io/v1alpha1
kind: Agent
metadata:
  name: swarm-orch
spec:
  orchestrator:
    profile:
      image: "ghcr.io/google/ax/ax-runner@sha256:0937ebe5ad2d8db6bb25e88ded44d2d65de1b1bd8f0a9a97c6bb3787407d9947"
    commands: ["sh", "-c", "echo orchestrating"]
`
	siblingPath := filepath.Join(t.TempDir(), "sibling.yaml")
	if err := os.WriteFile(siblingPath, []byte(siblingManifest), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := captureStdout(t, func() error { return runApply(addr, nil, []string{"-f", siblingPath}) }); err != nil {
		t.Fatalf("apply sibling agent error: %v", err)
	}
	if _, err := captureStdout(t, func() error { return runResume(addr, "default", []string{"agent", "swarm-orch"}) }); err != nil {
		t.Fatalf("resume sibling agent error: %v", err)
	}
	descOut, err := captureStdout(t, func() error { return runDescribe(addr, "default", []string{"agent", "swarm-orch"}) })
	if err != nil || !strings.Contains(descOut, "Orchestrator:     sibling actor") || !strings.Contains(descOut, "Actor:          ax-agent-") || !strings.Contains(descOut, "State:          Running") {
		t.Fatalf("describe sibling agent unexpected:\n%s\nerr=%v", descOut, err)
	}
	if _, err := captureStdout(t, func() error { return runSuspend(addr, "default", []string{"agent", "swarm-orch"}) }); err != nil {
		t.Fatalf("suspend sibling agent error: %v", err)
	}
	if _, err := captureStdout(t, func() error { return runDelete(addr, "default", []string{"agent", "swarm-orch"}) }); err != nil {
		t.Fatalf("delete sibling agent error: %v", err)
	}
}

func TestParseLifecycleTarget(t *testing.T) {
	tests := []struct {
		name     string
		args     []string
		wantKind string
		wantName string
		wantErr  string
	}{
		{name: "task explicit", args: []string{"task", "w1"}, wantKind: v1alpha1.KindTask, wantName: "w1"},
		{name: "tasks plural", args: []string{"tasks", "w1"}, wantKind: v1alpha1.KindTask, wantName: "w1"},
		{name: "agent explicit", args: []string{"agent", "code-review"}, wantKind: v1alpha1.KindAgent, wantName: "code-review"},
		{name: "agents plural", args: []string{"agents", "code-review"}, wantKind: v1alpha1.KindAgent, wantName: "code-review"},
		{name: "legacy shorthand task name", args: []string{"my-task"}, wantKind: v1alpha1.KindTask, wantName: "my-task"},
		{name: "no args", args: nil, wantErr: "usage: ax suspend <agent|task> <name>"},
		{name: "missing agent name", args: []string{"agent"}, wantErr: "missing agent name"},
		{name: "missing task name", args: []string{"task"}, wantErr: "missing task name"},
		{name: "unsupported workspace single", args: []string{"workspace"}, wantErr: "unsupported kind"},
		{name: "unsupported workspace with name", args: []string{"workspace", "foo"}, wantErr: "unsupported kind"},
		{name: "unknown flag", args: []string{"--bogus"}, wantErr: "unknown flag"},
		{name: "flag as name", args: []string{"task", "--bogus"}, wantErr: "unknown flag"},
		{name: "too many args", args: []string{"task", "a", "b"}, wantErr: "too many arguments"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			kind, name, err := parseLifecycleTarget("suspend", tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("parseLifecycleTarget(%q) = (%q, %q, %v), want error containing %q", tc.args, kind, name, err, tc.wantErr)
				}
				return
			}
			if err != nil || kind != tc.wantKind || name != tc.wantName {
				t.Fatalf("parseLifecycleTarget(%q) = (%q, %q, %v), want (%q, %q, nil)", tc.args, kind, name, err, tc.wantKind, tc.wantName)
			}
		})
	}
}

func TestCLIHelpAndParseErrorsOffline(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ax")
	if out, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("building ax binary: %v\n%s", err, out)
	}
	emptyHome := t.TempDir()
	baseEnv := []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + emptyHome,
		"AX_HOME=" + emptyHome,
		"KUBECONFIG=" + filepath.Join(emptyHome, "nonexistent-kubeconfig"),
	}

	runCLI := func(args ...string) (stdout, stderr string, exitCode int) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Env = baseEnv
		var outBuf, errBuf bytes.Buffer
		cmd.Stdout = &outBuf
		cmd.Stderr = &errBuf
		err := cmd.Run()
		if err != nil {
			var exitErr *exec.ExitError
			if errors.As(err, &exitErr) {
				exitCode = exitErr.ExitCode()
			} else {
				t.Fatalf("running ax %v: %v", args, err)
			}
		}
		return outBuf.String(), errBuf.String(), exitCode
	}

	helpCases := []struct {
		name         string
		args         []string
		wantStdout   []string
		absentStdout []string
	}{
		{name: "top-level --help", args: []string{"--help"}, wantStdout: []string{"AX CLI", "Available Commands:"}},
		{name: "top-level -h", args: []string{"-h"}, wantStdout: []string{"AX CLI", "Available Commands:"}},
		{name: "get --help", args: []string{"get", "--help"}, wantStdout: []string{"ax get <agent|task|workspace|gateway|model>", "ax get workspaces", "ax get gateways", "ax get models"}, absentStdout: []string{"ax apply -f"}},
		{name: "get tasks --help", args: []string{"get", "tasks", "--help"}, wantStdout: []string{"ax get tasks [flags]", "--tree", "--agent"}},
		{name: "get agents --help", args: []string{"get", "agents", "--help"}, wantStdout: []string{"ax get agents", "ax describe agent"}},
		{name: "describe --help", args: []string{"describe", "--help"}, wantStdout: []string{"ax describe <agent|task|workspace|gateway|model> <name>", "ax describe workspace", "ax describe gateway", "ax describe model"}},
		{name: "describe task --help", args: []string{"describe", "task", "--help"}, wantStdout: []string{"ax describe task <name>"}, absentStdout: []string{"ax get tasks"}},
		{name: "describe agent --help", args: []string{"describe", "agent", "--help"}, wantStdout: []string{"ax describe agent <name>"}},
		{name: "describe workspace --help", args: []string{"describe", "workspace", "--help"}, wantStdout: []string{"ax describe <agent|task|workspace|gateway|model> <name>"}},
		{name: "suspend --help", args: []string{"suspend", "--help"}, wantStdout: []string{"ax suspend <agent|task> <name>", "ax suspend task", "ax suspend agent"}},
		{name: "suspend task --help", args: []string{"suspend", "task", "--help"}, wantStdout: []string{"ax suspend <agent|task> <name>"}},
		{name: "suspend agent --help", args: []string{"suspend", "agent", "--help"}, wantStdout: []string{"ax suspend <agent|task> <name>"}},
		{name: "resume --help", args: []string{"resume", "--help"}, wantStdout: []string{"ax resume <agent|task> <name>", "ax resume task", "ax resume agent"}},
		{name: "resume task --help", args: []string{"resume", "task", "--help"}, wantStdout: []string{"ax resume <agent|task> <name>"}},
		{name: "resume agent --help", args: []string{"resume", "agent", "--help"}, wantStdout: []string{"ax resume <agent|task> <name>"}},
	}

	for _, tc := range helpCases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runCLI(tc.args...)
			if code != 0 {
				t.Fatalf("ax %v exited %d, want 0\nstdout:\n%s\nstderr:\n%s", tc.args, code, stdout, stderr)
			}
			if stderr != "" {
				t.Errorf("ax %v wrote unexpected stderr: %q", tc.args, stderr)
			}
			for _, want := range tc.wantStdout {
				if !strings.Contains(stdout, want) {
					t.Errorf("ax %v stdout missing %q:\n%s", tc.args, want, stdout)
				}
			}
			for _, absent := range tc.absentStdout {
				if strings.Contains(stdout, absent) {
					t.Errorf("ax %v stdout should not contain %q:\n%s", tc.args, absent, stdout)
				}
			}
		})
	}

	errCases := []struct {
		name       string
		args       []string
		wantStderr []string
	}{
		{name: "run bogus flag keeps stdout clean", args: []string{"run", "--bogus-flag"}, wantStderr: []string{"Usage:", "Error:"}},
		{name: "fork missing args keeps stdout clean", args: []string{"fork", "only-one"}, wantStderr: []string{"Usage:", "Error:"}},
		{name: "verify missing command keeps stdout clean", args: []string{"verify", "task", "w1"}, wantStderr: []string{"Usage:", "Error:", "missing verification command"}},
		{name: "suspend missing agent name", args: []string{"suspend", "agent"}, wantStderr: []string{"ax suspend <agent|task> <name>", "missing agent name"}},
		{name: "suspend unsupported workspace", args: []string{"suspend", "workspace", "foo"}, wantStderr: []string{"ax suspend <agent|task> <name>", "unsupported kind"}},
		{name: "resume missing task name", args: []string{"resume", "task"}, wantStderr: []string{"ax resume <agent|task> <name>", "missing task name"}},
	}

	for _, tc := range errCases {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runCLI(tc.args...)
			if code != 1 {
				t.Fatalf("ax %v exited %d, want 1\nstdout:\n%s\nstderr:\n%s", tc.args, code, stdout, stderr)
			}
			if stdout != "" {
				t.Errorf("ax %v must not pollute stdout on parse error, got %q", tc.args, stdout)
			}
			for _, want := range tc.wantStderr {
				if !strings.Contains(stderr, want) {
					t.Errorf("ax %v stderr missing %q:\n%s", tc.args, want, stderr)
				}
			}
		})
	}
}
