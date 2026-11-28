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

package server_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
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
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newOrchestrationHarness(t *testing.T, nowFn func() time.Time) (*server.Server, *memory.MemoryStore, *substratetest.Server) {
	t.Helper()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	locker := lock.NewMemoryLocker()
	tm := newTestTaskManager(sub)
	agents := controller.NewAgentManager(sub.Client(), locker, controller.AgentManagerOptions{
		WorkspaceReadyTimeout: 500 * time.Millisecond,
	})
	srv := server.NewServer(st, tm, server.Options{
		Locker:       locker,
		AgentManager: agents,
		Now:          nowFn,
	})
	return srv, st, sub
}

func TestOrchestration_GatewayMonotonicityDefaultDenyAndCarveOuts(t *testing.T) {
	ctx := t.Context()
	srv, st, sub := newOrchestrationHarness(t, nil)

	// Seed ceiling gateway directly in store (including wildcard + exact no-cred
	// carve-out matching #793/#795).
	authHeader := &ateapipb.CredentialHeader{
		Header:        "Authorization",
		Prefix:        "Bearer ",
		CredentialUri: "ate-secret://k8s.io/default/default/tok/key",
	}
	mustSaveGW := func(name string, rules []*ateapipb.EgressRule) {
		t.Helper()
		if err := st.SaveGateway(ctx, &v1alpha1.Gateway{
			Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
			Spec:     &v1alpha1.GatewaySpec{Egress: rules},
		}); err != nil {
			t.Fatal(err)
		}
	}
	mustSaveGW("ceiling-gw", []*ateapipb.EgressRule{
		{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"*.example.com"},
			Effects:   &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{authHeader}},
		}},
		{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"untrusted.example.com"}, // carve-out: NO credential!
		}},
	})
	mustSaveGW("narrow-gw", []*ateapipb.EgressRule{
		{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"api.example.com"},
			Effects:   &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{authHeader}},
		}},
	})
	mustSaveGW("carveout-strip-gw", []*ateapipb.EgressRule{
		{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"*.example.com"}, // strips untrusted.example.com no-cred carve-out!
			Effects:   &ateapipb.HttpRuleEffects{ReplaceHeaders: []*ateapipb.CredentialHeader{authHeader}},
		}},
	})
	mustSaveGW("wide-gw", []*ateapipb.EgressRule{
		{Https: &ateapipb.HttpsRule{Hostnames: []string{"evil.com"}}},
	})

	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "sre-agent"},
		Spec: &v1alpha1.AgentSpec{
			Gateway:       &v1alpha1.GatewayRef{Name: "ceiling-gw"},
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/worker@sha256:111"},
		},
	}}); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	// 1. Default-deny: omitting spec.gateway under an Agent grants ZERO egress!
	zeroTask, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-default-deny"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent"},
	}})
	if err != nil {
		t.Fatalf("CreateTask(default-deny): %v", err)
	}
	if zeroTask.GetSpec().GetGateway() != nil {
		t.Errorf("expected nil gateway on default-deny task, got %+v", zeroTask.GetSpec().GetGateway())
	}
	if _, hasPol := sub.EgressPolicy("default", "t-default-deny"); hasPol {
		t.Fatal("default-deny task must NOT have an EgressPolicy on Substrate")
	}

	// 2. O(1) fast path: binding exact ceiling gateway succeeds.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-same-gw"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent", Gateway: &v1alpha1.GatewayRef{Name: "ceiling-gw"}},
	}}); err != nil {
		t.Fatalf("CreateTask(same ceiling gw): %v", err)
	}
	if _, hasPol := sub.EgressPolicy("default", "t-same-gw"); !hasPol {
		t.Fatal("expected EgressPolicy on t-same-gw")
	}

	// 3. Narrowed gateway subset succeeds.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-narrow-gw"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent", Gateway: &v1alpha1.GatewayRef{Name: "narrow-gw"}},
	}}); err != nil {
		t.Fatalf("CreateTask(narrow gw): %v", err)
	}

	// 4. Wildcard stripping parent no-cred carve-out MUST be rejected with PermissionDenied.
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-strip-carveout"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent", Gateway: &v1alpha1.GatewayRef{Name: "carveout-strip-gw"}},
	}})
	if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "untrusted.example.com") {
		t.Fatalf("CreateTask(strip carve-out) = %v, want PermissionDenied naming untrusted.example.com", err)
	}

	// 5. Widened host rejected with PermissionDenied naming offending host & ceiling.
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-wide-gw"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent", Gateway: &v1alpha1.GatewayRef{Name: "wide-gw"}},
	}})
	if status.Code(err) != codes.PermissionDenied || !strings.Contains(err.Error(), "evil.com") || !strings.Contains(err.Error(), "ceiling-gw") {
		t.Fatalf("CreateTask(wide gw) = %v, want PermissionDenied naming evil.com and ceiling-gw", err)
	}

	// 6. Agent with NO ceiling gateway rejects ANY child gateway (PermissionDenied).
	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "airgapped-agent"},
		Spec:     &v1alpha1.AgentSpec{WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/worker@sha256:111"}},
	}}); err != nil {
		t.Fatal(err)
	}
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-airgap-escape"},
		Spec:     &v1alpha1.TaskSpec{Agent: "airgapped-agent", Gateway: &v1alpha1.GatewayRef{Name: "narrow-gw"}},
	}})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("CreateTask(escape airgapped agent) = %v, want PermissionDenied", err)
	}

	// 7. Deleted ceiling gateway fails closed (FailedPrecondition).
	if _, err := srv.DeleteGateway(ctx, &v1alpha1.DeleteGatewayRequest{Name: "ceiling-gw"}); err != nil {
		t.Fatal(err)
	}
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-deleted-ceiling"},
		Spec:     &v1alpha1.TaskSpec{Agent: "sre-agent", Gateway: &v1alpha1.GatewayRef{Name: "narrow-gw"}},
	}})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CreateTask(deleted ceiling gw) = %v, want FailedPrecondition", err)
	}
}

func TestOrchestration_WholeProfilePrecedenceAndWorkspaceScoping(t *testing.T) {
	ctx := t.Context()
	srv, _, sub := newOrchestrationHarness(t, nil)

	if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws-a"},
		Spec: &v1alpha1.WorkspaceSpec{
			Profile: &v1alpha1.Profile{
				Image:     "ghcr.io/org/ws@sha256:aaa",
				Resources: &v1alpha1.ResourcesSpec{Limits: &v1alpha1.ResourceList{Cpu: "4", Memory: "8Gi"}},
			},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws-b"},
		Spec:     &v1alpha1.WorkspaceSpec{},
	}}); err != nil {
		t.Fatal(err)
	}

	// Agent sets workspace=ws-a and worker_profile with its own image (NO CPU/mem limits).
	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "scoped-agent"},
		Spec: &v1alpha1.AgentSpec{
			Workspace:     &v1alpha1.WorkspaceRef{Name: "ws-a"},
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/agent-worker@sha256:bbb"},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	// 1. Omitting workspace + profile inherits ws-a and uses worker_profile as a
	// WHOLE unit (does NOT merge ws-a's 4 CPU / 8Gi into worker_profile!).
	t1, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-inherit"},
		Spec:     &v1alpha1.TaskSpec{Agent: "scoped-agent"},
	}})
	if err != nil {
		t.Fatalf("CreateTask(inherit): %v", err)
	}
	if t1.GetSpec().GetWorkspace().GetName() != "ws-a" {
		t.Errorf("workspace = %q, want ws-a", t1.GetSpec().GetWorkspace().GetName())
	}
	tpl, ok := sub.Template("default", t1.GetStatus().GetAteTemplate().GetName())
	if !ok {
		t.Fatal("missing template for t-inherit")
	}
	if tpl.GetContainers()[0].GetImage() != "ghcr.io/org/agent-worker@sha256:bbb" {
		t.Errorf("template image = %q, want agent worker_profile image", tpl.GetContainers()[0].GetImage())
	}
	// Whole-profile check: CPU must be server default (1000m), NOT ws-a's 4000m!
	if gotCPU := tpl.GetResources().GetLimits().GetCpuMillicores(); gotCPU != 1000 {
		t.Errorf("template cpu = %d, want default 1000 (no field merge from Workspace.spec.profile)", gotCPU)
	}

	// 2. Specifying a DIFFERENT workspace under scoped-agent MUST be rejected.
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-wrong-ws"},
		Spec:     &v1alpha1.TaskSpec{Agent: "scoped-agent", Workspace: &v1alpha1.WorkspaceRef{Name: "ws-b"}},
	}})
	if status.Code(err) != codes.PermissionDenied {
		t.Fatalf("CreateTask(wrong workspace) = %v, want PermissionDenied", err)
	}
}

func TestOrchestration_MaxTasksAndMaxConcurrentTasks(t *testing.T) {
	ctx := t.Context()
	srv, _, _ := newOrchestrationHarness(t, nil)

	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "capped-agent"},
		Spec: &v1alpha1.AgentSpec{
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"},
			Budget: &v1alpha1.BudgetSpec{
				MaxConcurrentTasks: 1,
				MaxTasks:           2,
			},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	for _, name := range []string{"w1", "w2"} {
		if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: name},
			Spec:     &v1alpha1.TaskSpec{Agent: "capped-agent"},
		}}); err != nil {
			t.Fatalf("CreateTask(%s): %v", name, err)
		}
	}

	// 3rd task hits max_tasks=2 (ResourceExhausted).
	_, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "w3"},
		Spec:     &v1alpha1.TaskSpec{Agent: "capped-agent"},
	}})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "2/2") {
		t.Fatalf("CreateTask(w3) = %v, want ResourceExhausted 2/2", err)
	}

	// Resume w1 -> active_tasks=1.
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "w1"}); err != nil {
		t.Fatalf("ResumeTask(w1): %v", err)
	}
	ag, err := srv.GetAgent(ctx, &v1alpha1.GetAgentRequest{Name: "capped-agent"})
	if err != nil {
		t.Fatal(err)
	}
	if ag.GetStatus().GetActiveTasks() != 1 || ag.GetStatus().GetTotalTasks() != 2 {
		t.Fatalf("agent status active=%d total=%d, want 1, 2", ag.GetStatus().GetActiveTasks(), ag.GetStatus().GetTotalTasks())
	}

	// Resume w2 while w1 active -> hits max_concurrent_tasks=1 with ResourceExhausted (NOT Queued/Unavailable!).
	_, err = srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "w2"})
	if status.Code(err) != codes.ResourceExhausted || !strings.Contains(err.Error(), "1/1") {
		t.Fatalf("ResumeTask(w2 while full) = %v, want ResourceExhausted 1/1", err)
	}
	// Verify w2 stayed Suspended (not marked Queued as if Substrate returned transient error).
	w2, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: "w2"})
	if err != nil {
		t.Fatal(err)
	}
	if w2.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("w2 state = %v, want SUSPENDED", w2.GetStatus().GetState())
	}

	// Delete w1 -> slot frees so w2 can resume, yet total_tasks stays 2 (monotonic!), so w3 is STILL rejected!
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Name: "w1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "w2"}); err != nil {
		t.Fatalf("ResumeTask(w2 after w1 deleted): %v", err)
	}
	_, err = srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "w3"},
		Spec:     &v1alpha1.TaskSpec{Agent: "capped-agent"},
	}})
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("CreateTask(w3 after w1 delete) = %v, want monotonic max_tasks ResourceExhausted", err)
	}
}

func TestOrchestration_WallClockBudgetFailClosedAndEnforcer(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	cur := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}
	advance := func(d time.Duration) {
		mu.Lock()
		cur = cur.Add(d)
		mu.Unlock()
	}

	srv, st, sub := newOrchestrationHarness(t, nowFn)
	enforcer := controller.NewBudgetEnforcer(st, srv, controller.BudgetEnforcerOptions{Now: nowFn})

	// Agent with 10m wall-clock budget; task requests 30m (must be capped at Agent's 10m!).
	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "timed-agent"},
		Spec: &v1alpha1.AgentSpec{
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"},
			Budget:        &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(10 * time.Minute)},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-timed"},
		Spec: &v1alpha1.TaskSpec{
			Agent:  "timed-agent",
			Budget: &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(30 * time.Minute)},
		},
	}}); err != nil {
		t.Fatal(err)
	}

	// First resume stamps both Agent and Task deadline at cur + 10m.
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "t-timed"})
	if err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	wantDeadline := cur.Add(10 * time.Minute)
	if got := resumed.GetStatus().GetBudgetDeadline().AsTime(); !got.Equal(wantDeadline) {
		t.Fatalf("task budget_deadline = %v, want %v (capped by Agent)", got, wantDeadline)
	}

	// Suspend and resume again after 2m: deadline MUST NOT reset!
	advance(2 * time.Minute)
	if _, err := srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Name: "t-timed"}); err != nil {
		t.Fatal(err)
	}
	resumed2, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "t-timed"})
	if err != nil {
		t.Fatal(err)
	}
	if got := resumed2.GetStatus().GetBudgetDeadline().AsTime(); !got.Equal(wantDeadline) {
		t.Fatalf("task budget_deadline reset on second resume: got %v, want %v", got, wantDeadline)
	}

	// Advance past deadline (total +11m) and run BudgetEnforcer sweep!
	advance(9 * time.Minute)
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}

	// Actor must be suspended and ConditionBudget=False(BudgetExceeded) persisted.
	actor, _ := sub.Actor("default", "t-timed")
	if actor.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state after budget expiry = %v, want SUSPENDED", actor.GetStatus().GetState())
	}
	gotTask, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: "t-timed"})
	if err != nil {
		t.Fatal(err)
	}
	if !controller.IsBudgetExceeded(gotTask.GetStatus().GetConditions()) {
		t.Fatalf("expected ConditionBudget=False(BudgetExceeded) on task, got %+v", gotTask.GetStatus().GetConditions())
	}

	// Fail closed on subsequent ResumeTask, ResumeAgent, and CreateTask!
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "t-timed"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeTask after BudgetExceeded = %v, want FailedPrecondition", err)
	}
	if _, err := srv.ResumeAgent(ctx, &v1alpha1.ResumeAgentRequest{Name: "timed-agent"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeAgent after BudgetExceeded = %v, want FailedPrecondition", err)
	}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-late"},
		Spec:     &v1alpha1.TaskSpec{Agent: "timed-agent"},
	}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CreateTask on expired Agent = %v, want FailedPrecondition", err)
	}
}

func TestOrchestration_ForkTaskAndInternalTagCleanup(t *testing.T) {
	ctx := t.Context()
	srv, st, sub := newOrchestrationHarness(t, nil)

	if err := st.SaveGateway(ctx, &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "ceiling-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{Egress: []*ateapipb.EgressRule{
			{Https: &ateapipb.HttpsRule{Hostnames: []string{"api.github.com", "api.openai.com"}}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGateway(ctx, &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "narrow-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{Egress: []*ateapipb.EgressRule{
			{Https: &ateapipb.HttpsRule{Hostnames: []string{"api.github.com"}}},
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveGateway(ctx, &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "evil-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{Egress: []*ateapipb.EgressRule{
			{Https: &ateapipb.HttpsRule{Hostnames: []string{"evil.example"}}},
		}},
	}); err != nil {
		t.Fatal(err)
	}

	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "fork-agent"},
		Spec: &v1alpha1.AgentSpec{
			Gateway:       &v1alpha1.GatewayRef{Name: "ceiling-gw"},
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/dev@sha256:111"},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	src, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "coder"},
		Spec: &v1alpha1.TaskSpec{
			Agent:     "fork-agent",
			Gateway:   &v1alpha1.GatewayRef{Name: "ceiling-gw"},
			SessionId: "sess-fork-1",
		},
	}})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Zero-egress clean-room verifier fork (clear_gateway: true).
	verifier, err := srv.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		SourceTask:   src.Metadata.Name,
		Name:         "verifier",
		ClearGateway: true,
		Commands:     []string{"go", "test", "./..."},
		Labels:       map[string]string{"role": "verifier"},
	})
	if err != nil {
		t.Fatalf("ForkTask(zero-egress): %v", err)
	}
	if verifier.GetSpec().GetParentTask() != "coder" || verifier.GetSpec().GetAgent() != "fork-agent" || verifier.GetSpec().GetSessionId() != "sess-fork-1" {
		t.Fatalf("unexpected forked metadata/lineage: %+v", verifier.GetSpec())
	}
	if verifier.GetSpec().GetGateway() != nil {
		t.Fatalf("expected nil gateway on clear_gateway fork, got %+v", verifier.GetSpec().GetGateway())
	}
	if _, hasPol := sub.EgressPolicy("default", "verifier"); hasPol {
		t.Fatal("zero-egress fork must NOT have an EgressPolicy")
	}

	// Internal fork tag exists in store & Substrate, never leaked in TaskStatus.
	tagName, err := st.GetTaskForkTag(ctx, "default", "verifier")
	if err != nil || !strings.HasPrefix(tagName, controller.ForkTagPrefix) {
		t.Fatalf("GetTaskForkTag = %q, %v; want prefix %q", tagName, err, controller.ForkTagPrefix)
	}
	if _, exists := sub.Tag("default", tagName); !exists {
		t.Fatalf("expected fork tag %q on Substrate", tagName)
	}

	// 2. Narrowed gateway fork succeeds; widened gateway fork rejected (PermissionDenied).
	if _, err := srv.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		SourceTask: "coder",
		Name:       "narrow-child",
		Gateway:    &v1alpha1.GatewayRef{Name: "narrow-gw"},
	}); err != nil {
		t.Fatalf("ForkTask(narrow): %v", err)
	}
	if _, err := srv.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		SourceTask: "coder",
		Name:       "evil-child",
		Gateway:    &v1alpha1.GatewayRef{Name: "evil-gw"},
	}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("ForkTask(evil-gw) = %v, want PermissionDenied", err)
	}

	// 3. DeleteTask on forked task deletes Actor FIRST, THEN Tag!
	var order []string
	sub.SetOnDeleteActor(func() {
		// At the moment DeleteActor runs, the fork tag MUST still exist!
		if _, ok := sub.Tag("default", tagName); ok {
			order = append(order, "actor-deleted-while-tag-exists")
		}
	})
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Name: "verifier"}); err != nil {
		t.Fatalf("DeleteTask(verifier): %v", err)
	}
	if !slices.Equal(order, []string{"actor-deleted-while-tag-exists"}) {
		t.Fatalf("cleanup order = %v, want actor deleted while tag still exists", order)
	}
	if _, exists := sub.Tag("default", tagName); exists {
		t.Fatalf("fork tag %q was not cleaned up after DeleteTask", tagName)
	}
	if _, err := st.GetTaskForkTag(ctx, "default", "verifier"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("internal fork tag record still exists: %v", err)
	}
}

func TestOrchestration_LineageDepthCapCascadeDeleteAndFilteredListTasks(t *testing.T) {
	ctx := t.Context()
	srv, _, sub := newOrchestrationHarness(t, nil)

	img := &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"}
	// Create root -> d1 -> ... -> d8 (depth 8 allowed); d9 must fail!
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "d0", Labels: map[string]string{"tree": "alpha"}},
		Spec:     &v1alpha1.TaskSpec{Profile: img, SessionId: "sess-tree"},
	}}); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 8; i++ {
		child, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: fmt.Sprintf("d%d", i), Labels: map[string]string{"tree": "alpha", "level": fmt.Sprintf("%d", i)}},
			Spec:     &v1alpha1.TaskSpec{Profile: img, ParentTask: fmt.Sprintf("d%d", i-1)},
		}})
		if err != nil {
			t.Fatalf("CreateTask(d%d): %v", i, err)
		}
		// Session ID inherited automatically from parent chain!
		if child.GetSpec().GetSessionId() != "sess-tree" {
			t.Fatalf("d%d session_id = %q, want sess-tree", i, child.GetSpec().GetSessionId())
		}
	}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "d9"},
		Spec:     &v1alpha1.TaskSpec{Profile: img, ParentTask: "d8"},
	}}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "depth") {
		t.Fatalf("CreateTask(d9) = %v, want FailedPrecondition about max depth", err)
	}

	// Filtered ListTasks (#542, #488, #520): pre-pagination filter + bounded GetActor.
	resp, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{
		Atespace:      "default",
		ParentTask:    "d0",
		SessionId:     "sess-tree",
		LabelSelector: map[string]string{"tree": "alpha"},
		PageSize:      5,
	})
	if err != nil {
		t.Fatalf("ListTasks(filtered): %v", err)
	}
	if len(resp.Tasks) != 1 || resp.Tasks[0].GetMetadata().GetName() != "d1" {
		t.Fatalf("filtered ListTasks = %v, want [d1]", resp.Tasks)
	}

	// Bottom-up cascade delete: leaves deleted before parents!
	var deletedOrder []string
	var mu sync.Mutex
	sub.SetOnDeleteActor(func() {
		mu.Lock()
		defer mu.Unlock()
		// Capture remaining actors snapshot count by checking which actors are present.
		for i := 0; i <= 8; i++ {
			name := fmt.Sprintf("d%d", i)
			if _, ok := sub.Actor("default", name); !ok && !slices.Contains(deletedOrder, name) {
				deletedOrder = append(deletedOrder, name)
			}
		}
	})
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Name: "d0", Cascade: true}); err != nil {
		t.Fatalf("DeleteTask(cascade): %v", err)
	}
	// Every task in d0..d8 must be gone.
	remaining, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default"})
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining.Tasks) != 0 {
		t.Fatalf("expected 0 remaining tasks after cascade delete, got %d", len(remaining.Tasks))
	}
	// Verify deepest leaf d8 was deleted before d7, ..., before d0 (note d0 is recorded after callback).
	for i := 1; i < len(deletedOrder); i++ {
		if deletedOrder[i-1] < deletedOrder[i] {
			t.Errorf("expected bottom-up deletion (d8..d0), got order %v", deletedOrder)
		}
	}
}

func TestOrchestration_SiblingOrchestratorLifecycleDeleteAgentAndZeroWakeReads(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	locker := lock.NewMemoryLocker()

	var routerHits atomic.Int32
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		routerHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer router.Close()

	tm := newTestTaskManager(sub)
	agents := controller.NewAgentManager(sub.Client(), locker, controller.AgentManagerOptions{
		RouterURL:             router.URL,
		WorkspaceReadyTimeout: 500 * time.Millisecond,
		HTTPClient:            router.Client(),
	})
	srv := server.NewServer(st, tm, server.Options{
		Locker:       locker,
		AgentManager: agents,
	})

	ag, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "orch-swarm"},
		Spec: &v1alpha1.AgentSpec{
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"},
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/org/orch@sha256:222"},
				Commands: []string{"/bin/orch"},
			},
		},
	}})
	if err != nil {
		t.Fatalf("CreateAgent(orchestrator): %v", err)
	}
	orchActor := ag.GetStatus().GetOrchestratorActor()
	if !strings.HasPrefix(orchActor, controller.AgentActorPrefix) || ag.GetStatus().GetOrchestratorState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("unexpected orchestrator status after create: %+v", ag.GetStatus())
	}

	// Verify live fields were NOT written into store!
	storedAg, err := st.GetAgent(ctx, "default", "orch-swarm")
	if err != nil {
		t.Fatal(err)
	}
	if storedAg.GetStatus().GetOrchestratorActor() != "" || storedAg.GetStatus().GetOrchestratorActorUid() != "" || storedAg.GetStatus().GetActiveTasks() != 0 {
		t.Fatalf("live agent status leaked into store: %+v", storedAg.GetStatus())
	}

	// Create 2 member tasks (suspended).
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "m-root"},
		Spec:     &v1alpha1.TaskSpec{Agent: "orch-swarm"},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "m-child"},
		Spec:     &v1alpha1.TaskSpec{Agent: "orch-swarm", ParentTask: "m-root"},
	}}); err != nil {
		t.Fatal(err)
	}

	// Zero-wake reads: GetAgent, ListAgents, GetTask, ListTasks MUST NOT hit atenet-router!
	if _, err := srv.GetAgent(ctx, &v1alpha1.GetAgentRequest{Name: "orch-swarm"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ListAgents(ctx, &v1alpha1.ListAgentsRequest{Atespace: "default"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: "m-root"}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: "default", Agent: "orch-swarm"}); err != nil {
		t.Fatal(err)
	}
	if hits := routerHits.Load(); hits != 0 {
		t.Fatalf("passive reads hit atenet-router %d times, want 0 (zero-wake guarantee)", hits)
	}

	// ResumeAgent resumes orchestrator and pushes over router.
	resumedAg, err := srv.ResumeAgent(ctx, &v1alpha1.ResumeAgentRequest{Name: "orch-swarm"})
	if err != nil {
		t.Fatalf("ResumeAgent: %v", err)
	}
	if resumedAg.GetStatus().GetOrchestratorState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("orchestrator_state after ResumeAgent = %v, want RUNNING", resumedAg.GetStatus().GetOrchestratorState())
	}
	if routerHits.Load() == 0 {
		t.Fatal("expected ResumeAgent to push orchestrator spec through atenet-router")
	}

	// DeleteAgent deletes member tasks bottom-up, orchestrator actor, and agent record (0 orphans!).
	if _, err := srv.DeleteAgent(ctx, &v1alpha1.DeleteAgentRequest{Name: "orch-swarm"}); err != nil {
		t.Fatalf("DeleteAgent: %v", err)
	}
	if _, exists := sub.Actor("default", orchActor); exists {
		t.Fatal("orchestrator actor leaked after DeleteAgent")
	}
	if _, exists := sub.Actor("default", "m-root"); exists {
		t.Fatal("member task m-root actor leaked after DeleteAgent")
	}
	if _, exists := sub.Actor("default", "m-child"); exists {
		t.Fatal("member task m-child actor leaked after DeleteAgent")
	}
	if _, err := srv.GetAgent(ctx, &v1alpha1.GetAgentRequest{Name: "orch-swarm"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetAgent after DeleteAgent = %v, want NotFound", err)
	}
}

type hookLocker struct {
	inner      lock.Locker
	mu         sync.Mutex
	beforeLock func(kind, atespace, name string)
}

func (h *hookLocker) Lock(ctx context.Context, kind, atespace, name string) (func(), error) {
	h.mu.Lock()
	fn := h.beforeLock
	h.mu.Unlock()
	if fn != nil {
		fn(kind, atespace, name)
	}
	return h.inner.Lock(ctx, kind, atespace, name)
}

func (h *hookLocker) RLock(ctx context.Context, kind, atespace, name string) (func(), error) {
	return h.inner.RLock(ctx, kind, atespace, name)
}

func TestOrchestration_TOCTOUPeekReturnsAborted(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	locker := &hookLocker{inner: lock.NewMemoryLocker()}
	tm := newTestTaskManager(sub)
	agents := controller.NewAgentManager(sub.Client(), locker, controller.AgentManagerOptions{
		WorkspaceReadyTimeout: 500 * time.Millisecond,
	})
	now := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
	srv := server.NewServer(st, tm, server.Options{
		Locker:       locker,
		AgentManager: agents,
		Now:          func() time.Time { return now },
	})

	img := &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-race"},
		Spec:     &v1alpha1.TaskSpec{Profile: img},
	}}); err != nil {
		t.Fatal(err)
	}

	mutateAgentOnce := func(newAgent string) {
		var fired atomic.Bool
		locker.mu.Lock()
		locker.beforeLock = func(kind, atespace, name string) {
			if kind != "task" || !fired.CompareAndSwap(false, true) {
				return
			}
			tk, err := st.GetTask(ctx, "default", "t-race")
			if err != nil {
				return
			}
			tk.Spec.Agent = newAgent
			_ = st.SaveTask(ctx, tk)
		}
		locker.mu.Unlock()
	}

	// 1. ResumeTask: task's agent binding mutates between unlocked peek and task lock -> Aborted.
	mutateAgentOnce("new-agent")
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "t-race"}); status.Code(err) != codes.Aborted {
		t.Fatalf("ResumeTask with concurrent agent change = %v, want Aborted", err)
	}

	// Reset t-race back to unbound (agent="").
	tk, err := st.GetTask(ctx, "default", "t-race")
	if err != nil {
		t.Fatal(err)
	}
	tk.Spec.Agent = ""
	if err := st.SaveTask(ctx, tk); err != nil {
		t.Fatal(err)
	}

	// 2. ForkTask: source task's agent binding mutates between unlocked peek and task lock -> Aborted.
	mutateAgentOnce("new-agent")
	if _, err := srv.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		SourceTask: "t-race",
		Name:       "t-race-child",
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("ForkTask with concurrent agent change = %v, want Aborted", err)
	}

	// 3. ExpireTask: task's agent binding mutates between unlocked peek and task lock -> Aborted.
	tk, err = st.GetTask(ctx, "default", "t-race")
	if err != nil {
		t.Fatal(err)
	}
	tk.Spec.Agent = ""
	tk.Status = &v1alpha1.TaskStatus{BudgetDeadline: timestamppb.New(now.Add(-time.Minute))}
	if err := st.SaveTask(ctx, tk); err != nil {
		t.Fatal(err)
	}
	mutateAgentOnce("new-agent")
	if err := srv.ExpireTask(ctx, "default", "t-race"); status.Code(err) != codes.Aborted {
		t.Fatalf("ExpireTask with concurrent agent change = %v, want Aborted", err)
	}
}

func TestOrchestration_FailClosedGetActorAndExpireOrdering(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	cur := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}

	srv, st, sub := newOrchestrationHarness(t, nowFn)
	enforcer := controller.NewBudgetEnforcer(st, srv, controller.BudgetEnforcerOptions{Now: nowFn})

	if _, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "fc-agent"},
		Spec: &v1alpha1.AgentSpec{
			WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"},
			Budget: &v1alpha1.BudgetSpec{
				MaxConcurrentTasks: 1,
				MaxWallClock:       durationpb.New(10 * time.Minute),
			},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"fc-1", "fc-2"} {
		if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: name},
			Spec:     &v1alpha1.TaskSpec{Agent: "fc-agent"},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "fc-1"}); err != nil {
		t.Fatal(err)
	}

	// Inject transient GetActor failure on Substrate.
	sub.SetErrors(substratetest.Errors{GetActor: status.Error(codes.Unavailable, "substrate blip")})

	// 1. ResumeTask must fail closed (NEVER treat unreadable actors as 0 active).
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "fc-2"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("ResumeTask during GetActor error = %v, want Unavailable", err)
	}
	if a, _ := sub.Actor("default", "fc-2"); a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("fc-2 actor state = %v, want SUSPENDED", a.GetStatus().GetState())
	}

	// 2. SuspendAgent must fail closed on unreadable member actors.
	if _, err := srv.SuspendAgent(ctx, &v1alpha1.SuspendAgentRequest{Name: "fc-agent"}); status.Code(err) != codes.Unavailable {
		t.Fatalf("SuspendAgent during GetActor error = %v, want Unavailable", err)
	}

	// 3. ExpireAgent must fail closed and MUST NOT persist BudgetExceeded on Agent
	// before member suspension succeeds so the next sweep retries cleanly.
	mu.Lock()
	cur = cur.Add(15 * time.Minute)
	mu.Unlock()
	if err := enforcer.SweepOnce(ctx); err == nil {
		t.Fatal("expected SweepOnce to return error during GetActor outage")
	}
	storedAg, err := st.GetAgent(ctx, "default", "fc-agent")
	if err != nil {
		t.Fatal(err)
	}
	if controller.IsBudgetExceeded(storedAg.GetStatus().GetConditions()) {
		t.Fatal("Agent was marked BudgetExceeded before member tasks were suspended")
	}

	// 4. Once Substrate recovers, the next SweepOnce suspends fc-1 and marks both expired.
	sub.SetErrors(substratetest.Errors{})
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce after recovery: %v", err)
	}
	if a, _ := sub.Actor("default", "fc-1"); a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("fc-1 actor state after recovery sweep = %v, want SUSPENDED", a.GetStatus().GetState())
	}
	storedAg, err = st.GetAgent(ctx, "default", "fc-agent")
	if err != nil {
		t.Fatal(err)
	}
	if !controller.IsBudgetExceeded(storedAg.GetStatus().GetConditions()) {
		t.Fatalf("expected Agent BudgetExceeded after recovery sweep, got %+v", storedAg.GetStatus().GetConditions())
	}
}

func TestOrchestration_ExpireTaskSucceedsAfterWorkspaceDeleted(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	cur := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return cur
	}

	srv, st, sub := newOrchestrationHarness(t, nowFn)
	enforcer := controller.NewBudgetEnforcer(st, srv, controller.BudgetEnforcerOptions{Now: nowFn})

	if _, err := srv.CreateWorkspace(ctx, &v1alpha1.CreateWorkspaceRequest{Workspace: &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws-ephemeral"},
		Spec:     &v1alpha1.WorkspaceSpec{Profile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"}},
	}}); err != nil {
		t.Fatal(err)
	}
	// Task omits spec.profile and inherits it from ws-ephemeral.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-ws-budget"},
		Spec: &v1alpha1.TaskSpec{
			Workspace: &v1alpha1.WorkspaceRef{Name: "ws-ephemeral"},
			Budget:    &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(5 * time.Minute)},
		},
	}}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Name: "t-ws-budget"}); err != nil {
		t.Fatal(err)
	}

	// Delete the Workspace while the Task is running, then expire the budget.
	if _, err := srv.DeleteWorkspace(ctx, &v1alpha1.DeleteWorkspaceRequest{Name: "ws-ephemeral"}); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	cur = cur.Add(6 * time.Minute)
	mu.Unlock()
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce after workspace deletion: %v", err)
	}
	if a, _ := sub.Actor("default", "t-ws-budget"); a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state = %v, want SUSPENDED", a.GetStatus().GetState())
	}
	gotTask, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: "t-ws-budget"})
	if err != nil {
		t.Fatal(err)
	}
	if !controller.IsBudgetExceeded(gotTask.GetStatus().GetConditions()) {
		t.Fatalf("expected ConditionBudget=False(BudgetExceeded), got %+v", gotTask.GetStatus().GetConditions())
	}
}

func TestOrchestration_AgentReadyConditionLiveNotStored(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	locker := lock.NewMemoryLocker()
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer router.Close()

	tm := newTestTaskManager(sub)
	agents := controller.NewAgentManager(sub.Client(), locker, controller.AgentManagerOptions{
		RouterURL:             router.URL,
		WorkspaceReadyTimeout: 500 * time.Millisecond,
		HTTPClient:            router.Client(),
	})
	srv := server.NewServer(st, tm, server.Options{Locker: locker, AgentManager: agents})

	findReady := func(conds []*v1alpha1.Condition) *v1alpha1.Condition {
		for _, c := range conds {
			if c.GetType() == v1alpha1.ConditionReady {
				return c
			}
		}
		return nil
	}

	// 1. External-brain agent: Ready=True on read, never persisted to store.
	ext, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "ext-ready"},
		Spec:     &v1alpha1.AgentSpec{WorkerProfile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if c := findReady(ext.GetStatus().GetConditions()); c == nil || c.GetStatus() != "True" {
		t.Fatalf("external agent Ready condition = %+v, want True", c)
	}
	storedExt, err := st.GetAgent(ctx, "default", "ext-ready")
	if err != nil {
		t.Fatal(err)
	}
	if c := findReady(storedExt.GetStatus().GetConditions()); c != nil {
		t.Fatalf("Ready condition leaked into stored external agent: %+v", c)
	}

	// 2. Sibling orchestrator agent: Ready=False(Suspended) -> Ready=True(TaskRunning), never stored.
	orch, err := srv.CreateAgent(ctx, &v1alpha1.CreateAgentRequest{Agent: &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "orch-ready"},
		Spec: &v1alpha1.AgentSpec{
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/org/orch@sha256:222"},
				Commands: []string{"/bin/orch"},
			},
		},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if c := findReady(orch.GetStatus().GetConditions()); c == nil || c.GetStatus() != "False" || c.GetReason() != v1alpha1.ReasonSuspended {
		t.Fatalf("suspended orchestrator Ready = %+v, want False/Suspended", c)
	}
	resumed, err := srv.ResumeAgent(ctx, &v1alpha1.ResumeAgentRequest{Name: "orch-ready"})
	if err != nil {
		t.Fatal(err)
	}
	if c := findReady(resumed.GetStatus().GetConditions()); c == nil || c.GetStatus() != "True" || c.GetReason() != v1alpha1.ReasonTaskRunning {
		t.Fatalf("running orchestrator Ready = %+v, want True/TaskRunning", c)
	}
	storedOrch, err := st.GetAgent(ctx, "default", "orch-ready")
	if err != nil {
		t.Fatal(err)
	}
	if c := findReady(storedOrch.GetStatus().GetConditions()); c != nil {
		t.Fatalf("Ready condition leaked into stored orchestrator agent: %+v", c)
	}
}

func TestOrchestration_ForkTaskRejectsOversizedPayload(t *testing.T) {
	ctx := t.Context()
	srv, _, _ := newOrchestrationHarness(t, nil)

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "src-size"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "ghcr.io/org/w@sha256:111"}},
	}}); err != nil {
		t.Fatal(err)
	}

	_, err := srv.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		SourceTask: "src-size",
		Name:       "dst-huge",
		Goal:       &v1alpha1.Goal{Text: strings.Repeat("g", apivalidation.MaxTaskYAMLSize)},
	})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("ForkTask(oversized goal) = %v, want InvalidArgument", err)
	}
}
