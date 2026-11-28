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

package controller_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNewAgentManager_RequiresExplicitLocker(t *testing.T) {
	sub := substratetest.NewServer(t)
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected NewAgentManager with nil locker to panic (#715)")
		}
	}()
	_ = controller.NewAgentManager(sub.Client(), nil)
}

func TestAgentActorName_RFC1123Safe(t *testing.T) {
	name := controller.AgentActorName("550e8400-e29b-41d4-a716-446655440000")
	if !strings.HasPrefix(name, controller.AgentActorPrefix) {
		t.Fatalf("AgentActorName = %q, want prefix %q", name, controller.AgentActorPrefix)
	}
	if len(name) != 25 {
		t.Fatalf("len(AgentActorName) = %d (%q), want 25", len(name), name)
	}
	if err := apivalidation.ValidateName(name); err != nil {
		t.Fatalf("AgentActorName %q is not valid RFC 1123: %v", name, err)
	}
}

func TestAgentManager_OrchestratorLifecycleAndRollback(t *testing.T) {
	ctx := t.Context()
	sub := substratetest.NewServer(t)

	var pushedBody atomic.Value
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == v1alpha1.RunnerTaskPath:
			b, _ := io.ReadAll(r.Body)
			pushedBody.Store(string(b))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/readyz":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer router.Close()

	mgr := controller.NewAgentManager(sub.Client(), lock.NewMemoryLocker(), controller.AgentManagerOptions{
		RouterURL:             router.URL,
		WorkspaceReadyTimeout: 2 * time.Second,
		HTTPClient:            router.Client(),
	})

	agent := &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "swarm-agent",
			Atespace: "default",
			Uid:      "agent-uid-1",
		},
		Spec: &v1alpha1.AgentSpec{
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/org/orch@sha256:111"},
				Gateway:  &v1alpha1.GatewayRef{Name: "orch-gw"},
				Commands: []string{"/bin/orch", "--mode=swarm"},
				Env:      []*v1alpha1.EnvVar{{Name: "ROLE", Value: "orchestrator"}},
				Goal:     &v1alpha1.Goal{Text: "Coordinate workers"},
			},
		},
	}
	gw := &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "orch-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{
			Egress: []*ateapipb.EgressRule{{Https: &ateapipb.HttpsRule{Hostnames: []string{"api.example.com"}}}},
		},
	}

	// Failure on gateway binding must roll back the created orchestrator Actor.
	sub.SetErrors(substratetest.Errors{CreateEgressPolicy: status.Error(codes.InvalidArgument, "bad rule")})
	if _, err := mgr.CreateOrchestrator(ctx, agent, gw); err == nil {
		t.Fatal("expected CreateOrchestrator to fail when CreateEgressPolicy fails")
	}
	actorName := controller.AgentActorName(agent.Metadata.Uid)
	if _, exists := sub.Actor("default", actorName); exists {
		t.Fatalf("orchestrator actor %q leaked after CreateOrchestrator failure", actorName)
	}
	sub.SetErrors(substratetest.Errors{})

	// Happy path: Create -> Resume (pushes spec over router) -> Suspend -> Delete.
	gotActor, err := mgr.CreateOrchestrator(ctx, agent, gw)
	if err != nil {
		t.Fatalf("CreateOrchestrator: %v", err)
	}
	if gotActor != actorName {
		t.Fatalf("actor = %q, want %q", gotActor, actorName)
	}
	a, ok := sub.Actor("default", actorName)
	if !ok || a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor after create = %+v, want SUSPENDED", a)
	}
	if _, ok := sub.EgressPolicy("default", actorName); !ok {
		t.Fatal("expected orchestrator EgressPolicy to be bound")
	}

	if err := mgr.ResumeOrchestrator(ctx, agent, gw); err != nil {
		t.Fatalf("ResumeOrchestrator: %v", err)
	}
	a, _ = sub.Actor("default", actorName)
	if a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("actor after resume = %v, want RUNNING", a.GetStatus().GetState())
	}
	body, _ := pushedBody.Load().(string)
	if !strings.Contains(body, "Coordinate workers") || !strings.Contains(body, "/bin/orch") {
		t.Fatalf("pushed orchestrator spec missing expected fields:\n%s", body)
	}

	if err := mgr.SuspendOrchestrator(ctx, agent, gw); err != nil {
		t.Fatalf("SuspendOrchestrator: %v", err)
	}
	a, _ = sub.Actor("default", actorName)
	if a.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor after suspend = %v, want SUSPENDED", a.GetStatus().GetState())
	}

	if err := mgr.DeleteOrchestrator(ctx, "default", agent.Metadata.Uid); err != nil {
		t.Fatalf("DeleteOrchestrator: %v", err)
	}
	if _, exists := sub.Actor("default", actorName); exists {
		t.Fatal("expected orchestrator actor to be deleted")
	}
}

func TestAgentManager_ResumeOrchestratorDoesNotLeakWorkspace(t *testing.T) {
	ctx := t.Context()
	sub := substratetest.NewServer(t)

	var pushedBody atomic.Value
	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == v1alpha1.RunnerTaskPath:
			b, _ := io.ReadAll(r.Body)
			pushedBody.Store(string(b))
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/readyz":
			w.WriteHeader(http.StatusOK)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer router.Close()

	mgr := controller.NewAgentManager(sub.Client(), lock.NewMemoryLocker(), controller.AgentManagerOptions{
		RouterURL:             router.URL,
		WorkspaceReadyTimeout: 2 * time.Second,
		HTTPClient:            router.Client(),
	})

	agent := &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "isolated-orch",
			Atespace: "default",
			Uid:      "agent-uid-iso",
		},
		Spec: &v1alpha1.AgentSpec{
			Workspace: &v1alpha1.WorkspaceRef{Name: "untrusted-ws", Path: "/work"},
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/org/orch@sha256:111"},
				Commands: []string{"/bin/orch"},
				Goal:     &v1alpha1.Goal{Text: "Plan work without untrusted repo"},
			},
		},
	}

	if _, err := mgr.CreateOrchestrator(ctx, agent, nil); err != nil {
		t.Fatalf("CreateOrchestrator: %v", err)
	}
	if err := mgr.ResumeOrchestrator(ctx, agent, nil); err != nil {
		t.Fatalf("ResumeOrchestrator: %v", err)
	}
	body, _ := pushedBody.Load().(string)
	if !strings.Contains(body, "Plan work without untrusted repo") {
		t.Fatalf("pushed orchestrator payload missing goal:\n%s", body)
	}
	for _, forbidden := range []string{"untrusted-ws", "workspace:", "kind: Workspace"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("orchestrator launch payload leaked worker workspace (%q):\n%s", forbidden, body)
		}
	}
}

func TestAgentManager_ResumeOrchestratorSurfacesSetupFailed(t *testing.T) {
	ctx := t.Context()
	sub := substratetest.NewServer(t)

	router := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == v1alpha1.RunnerTaskPath:
			w.WriteHeader(http.StatusOK)
		case r.Method == http.MethodGet && r.URL.Path == "/readyz":
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte("binary not found"))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer router.Close()

	mgr := controller.NewAgentManager(sub.Client(), lock.NewMemoryLocker(), controller.AgentManagerOptions{
		RouterURL:             router.URL,
		WorkspaceReadyTimeout: 5 * time.Second,
		HTTPClient:            router.Client(),
	})

	agent := &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{
			Name:     "failing-orch",
			Atespace: "default",
			Uid:      "agent-uid-fail",
		},
		Spec: &v1alpha1.AgentSpec{
			Orchestrator: &v1alpha1.AgentOrchestratorSpec{
				Profile:  &v1alpha1.Profile{Image: "ghcr.io/org/orch@sha256:111"},
				Commands: []string{"/bin/missing"},
			},
		},
	}

	if _, err := mgr.CreateOrchestrator(ctx, agent, nil); err != nil {
		t.Fatalf("CreateOrchestrator: %v", err)
	}
	err := mgr.ResumeOrchestrator(ctx, agent, nil)
	if err == nil || !strings.Contains(err.Error(), "binary not found") {
		t.Fatalf("ResumeOrchestrator = %v, want error containing %q", err, "binary not found")
	}
}
