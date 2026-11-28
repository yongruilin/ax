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

package apivalidation_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func oversizedOrchestratorEnv() []*v1alpha1.EnvVar {
	count := apivalidation.MaxTaskYAMLSize/apivalidation.MaxEnvValueSize + 2
	env := make([]*v1alpha1.EnvVar, 0, count)
	val := strings.Repeat("v", apivalidation.MaxEnvValueSize)
	for i := range count {
		env = append(env, &v1alpha1.EnvVar{Name: fmt.Sprintf("VAR_%d", i), Value: val})
	}
	return env
}

func TestValidateCreateAgentRequest(t *testing.T) {
	img := &v1alpha1.Profile{Image: "us-docker.pkg.dev/p/img@sha256:abc"}
	tests := []struct {
		name    string
		req     *v1alpha1.CreateAgentRequest
		wantErr string
	}{
		{
			name:    "nil request",
			req:     nil,
			wantErr: "agent",
		},
		{
			name:    "missing agent",
			req:     &v1alpha1.CreateAgentRequest{},
			wantErr: "agent",
		},
		{
			name: "valid external-brain agent",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "my-agent"},
					Spec: &v1alpha1.AgentSpec{
						Workspace:     &v1alpha1.WorkspaceRef{Name: "ws"},
						Gateway:       &v1alpha1.GatewayRef{Name: "gw"},
						WorkerProfile: img,
						Budget: &v1alpha1.BudgetSpec{
							MaxWallClock:       durationpb.New(10 * time.Minute),
							MaxConcurrentTasks: 3,
							MaxTasks:           10,
						},
					},
				},
			},
		},
		{
			name: "valid sibling orchestrator agent",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "orch-agent"},
					Spec: &v1alpha1.AgentSpec{
						Orchestrator: &v1alpha1.AgentOrchestratorSpec{
							Profile:  img,
							Gateway:  &v1alpha1.GatewayRef{Name: "orch-gw"},
							Commands: []string{"/bin/orch"},
							Env:      []*v1alpha1.EnvVar{{Name: "KEY", Value: "val"}},
							Goal:     &v1alpha1.Goal{Text: "Run swarm"},
							Config:   mustStruct(t, map[string]any{"k": "v"}),
						},
					},
				},
			},
		},
		{
			name: "orchestrator missing profile image",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "orch-no-img"},
					Spec: &v1alpha1.AgentSpec{
						Orchestrator: &v1alpha1.AgentOrchestratorSpec{
							Commands: []string{"/bin/orch"},
						},
					},
				},
			},
			wantErr: "spec.orchestrator.profile: image or ateTemplate.name is required",
		},
		{
			name: "orchestrator oversized config",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "orch-big-cfg"},
					Spec: &v1alpha1.AgentSpec{
						Orchestrator: &v1alpha1.AgentOrchestratorSpec{
							Profile: img,
							Config:  mustStruct(t, map[string]any{"blob": strings.Repeat("a", apivalidation.MaxTaskConfigSize)}),
						},
					},
				},
			},
			wantErr: "spec.orchestrator.config:",
		},
		{
			name: "orchestrator oversized env value",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "orch-big-env"},
					Spec: &v1alpha1.AgentSpec{
						Orchestrator: &v1alpha1.AgentOrchestratorSpec{
							Profile: img,
							Env:     []*v1alpha1.EnvVar{{Name: "HUGE", Value: strings.Repeat("x", apivalidation.MaxEnvValueSize+1)}},
						},
					},
				},
			},
			wantErr: "spec.orchestrator.env[0].value:",
		},
		{
			name: "orchestrator oversized launch payload",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "orch-big-yaml"},
					Spec: &v1alpha1.AgentSpec{
						Orchestrator: &v1alpha1.AgentOrchestratorSpec{
							Profile: img,
							Env:     oversizedOrchestratorEnv(),
						},
					},
				},
			},
			wantErr: "spec.orchestrator: encoded launch configuration",
		},
		{
			name: "negative maxConcurrentTasks",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "neg-cap"},
					Spec: &v1alpha1.AgentSpec{
						Budget: &v1alpha1.BudgetSpec{MaxConcurrentTasks: -1},
					},
				},
			},
			wantErr: "must be greater than or equal to 0",
		},
		{
			name: "zero maxWallClock rejected",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "zero-clock"},
					Spec: &v1alpha1.AgentSpec{
						Budget: &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(0)},
					},
				},
			},
			wantErr: "spec.budget.maxWallClock: must be greater than zero",
		},
		{
			name: "relative workspace path rejected",
			req: &v1alpha1.CreateAgentRequest{
				Agent: &v1alpha1.Agent{
					Metadata: &v1alpha1.ObjectMeta{Name: "bad-ws"},
					Spec: &v1alpha1.AgentSpec{
						Workspace: &v1alpha1.WorkspaceRef{Name: "ws", Path: "rel"},
					},
				},
			},
			wantErr: "must be absolute",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := apivalidation.ValidateCreateAgentRequest(context.Background(), tt.req).ToAggregate()
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}

func TestValidateAgentRequests(t *testing.T) {
	ctx := context.Background()
	if errs := apivalidation.ValidateGetAgentRequest(ctx, &v1alpha1.GetAgentRequest{Name: "a"}); len(errs) != 0 {
		t.Fatalf("ValidateGetAgentRequest valid: %v", errs)
	}
	if errs := apivalidation.ValidateGetAgentRequest(ctx, &v1alpha1.GetAgentRequest{}); len(errs) == 0 {
		t.Fatal("ValidateGetAgentRequest missing name: expected error")
	}
	if errs := apivalidation.ValidateListAgentsRequest(ctx, &v1alpha1.ListAgentsRequest{Atespace: "*"}); len(errs) != 0 {
		t.Fatalf("ValidateListAgentsRequest wildcard atespace: %v", errs)
	}
	if errs := apivalidation.ValidateListAgentsRequest(ctx, &v1alpha1.ListAgentsRequest{Atespace: "Bad_Name"}); len(errs) == 0 {
		t.Fatal("ValidateListAgentsRequest invalid atespace: expected error")
	}
	if errs := apivalidation.ValidateSuspendAgentRequest(ctx, &v1alpha1.SuspendAgentRequest{Name: "a"}); len(errs) != 0 {
		t.Fatalf("ValidateSuspendAgentRequest valid: %v", errs)
	}
	if errs := apivalidation.ValidateResumeAgentRequest(ctx, &v1alpha1.ResumeAgentRequest{Name: "a"}); len(errs) != 0 {
		t.Fatalf("ValidateResumeAgentRequest valid: %v", errs)
	}
	if errs := apivalidation.ValidateDeleteAgentRequest(ctx, &v1alpha1.DeleteAgentRequest{Name: "a"}); len(errs) != 0 {
		t.Fatalf("ValidateDeleteAgentRequest valid: %v", errs)
	}
}
