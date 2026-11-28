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

package controller

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// AgentActorPrefix prefixes sibling Agent orchestrator actors. User Task names
// may not use this prefix.
const AgentActorPrefix = apivalidation.AgentActorPrefix

// AgentActorName returns the deterministic RFC 1123 Substrate Actor name
// ("ax-agent-<16hex(agentUID)>", 25 chars) for an Agent's sibling orchestrator.
func AgentActorName(agentUID string) string {
	sum := sha256.Sum256([]byte(agentUID))
	return fmt.Sprintf("%s%x", AgentActorPrefix, sum[:8])
}

// AgentManagerOptions configures an AgentManager.
type AgentManagerOptions struct {
	RouterURL             string
	RunnerVolumeImage     string
	WorkspaceReadyTimeout time.Duration
	HTTPClient            *http.Client
}

// AgentManager imperatively provisions, suspends, resumes, and deletes optional
// sibling orchestrator Substrate Actors for Agents. ax-server calls it inline
// under the Agent lock; it runs no reconcile loop.
type AgentManager struct {
	client                *substrate.Client
	httpClient            *http.Client
	RouterURL             string
	RunnerVolumeImage     string
	WorkspaceReadyTimeout time.Duration
}

// NewAgentManager creates an AgentManager. Both client and locker are required
// (no silent fallback to an in-process locker; see #715).
func NewAgentManager(client *substrate.Client, locker lock.Locker, opts ...AgentManagerOptions) *AgentManager {
	if client == nil {
		panic("controller: NewAgentManager requires a non-nil substrate.Client")
	}
	if locker == nil {
		panic("controller: NewAgentManager requires a non-nil lock.Locker")
	}
	var opt AgentManagerOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	httpClient := opt.HTTPClient
	if httpClient == nil {
		httpClient = newProbeHTTPClient()
	}
	timeout := opt.WorkspaceReadyTimeout
	if timeout <= 0 {
		timeout = defaultWorkspaceReadyTimeout
	}
	return &AgentManager{
		client:                client,
		httpClient:            httpClient,
		RouterURL:             opt.RouterURL,
		RunnerVolumeImage:     opt.RunnerVolumeImage,
		WorkspaceReadyTimeout: timeout,
	}
}

// CreateOrchestrator provisions a suspended sibling orchestrator Actor on
// Substrate for agent (when spec.orchestrator is set) before the Agent record
// is persisted (#761). If any step after Actor creation fails, the Actor is
// deleted via context.WithoutCancel before returning the error.
func (m *AgentManager) CreateOrchestrator(ctx context.Context, agent *v1alpha1.Agent, orchGW *v1alpha1.Gateway) (string, error) {
	orch := agent.GetSpec().GetOrchestrator()
	if orch == nil {
		return "", nil
	}
	atespace := agent.GetMetadata().GetAtespace()
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	uid := agent.GetMetadata().GetUid()
	if uid == "" {
		return "", fmt.Errorf("agent %s/%s is missing metadata.uid", atespace, agent.GetMetadata().GetName())
	}
	actorName := AgentActorName(uid)

	if err := m.ensureOrchestratorActor(ctx, atespace, actorName, orch); err != nil {
		return "", err
	}
	if err := m.client.SuspendActor(ctx, atespace, actorName); err != nil {
		m.rollbackOrchestratorActor(ctx, atespace, actorName)
		return "", fmt.Errorf("suspending orchestrator actor %s/%s: %w", atespace, actorName, err)
	}
	if err := m.bindOrchestratorGateway(ctx, atespace, actorName, orch.GetGateway().GetName(), orchGW); err != nil {
		m.rollbackOrchestratorActor(ctx, atespace, actorName)
		return "", err
	}
	return actorName, nil
}

// SuspendOrchestrator ensures the sibling orchestrator Actor is suspended.
func (m *AgentManager) SuspendOrchestrator(ctx context.Context, agent *v1alpha1.Agent, orchGW *v1alpha1.Gateway) error {
	orch := agent.GetSpec().GetOrchestrator()
	if orch == nil {
		return nil
	}
	atespace := agent.GetMetadata().GetAtespace()
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	actorName := AgentActorName(agent.GetMetadata().GetUid())
	if err := m.ensureOrchestratorActor(ctx, atespace, actorName, orch); err != nil {
		return err
	}
	if err := m.client.SuspendActor(ctx, atespace, actorName); err != nil {
		return fmt.Errorf("suspending orchestrator actor %s/%s: %w", atespace, actorName, err)
	}
	return m.bindOrchestratorGateway(ctx, atespace, actorName, orch.GetGateway().GetName(), orchGW)
}

// ResumeOrchestrator resumes the sibling orchestrator Actor and pushes its
// runtime configuration to the runner through atenet-router. The orchestrator
// never mounts or runs the worker Workspace (strict privilege separation).
func (m *AgentManager) ResumeOrchestrator(ctx context.Context, agent *v1alpha1.Agent, orchGW *v1alpha1.Gateway) error {
	orch := agent.GetSpec().GetOrchestrator()
	if orch == nil {
		return nil
	}
	atespace := agent.GetMetadata().GetAtespace()
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	actorName := AgentActorName(agent.GetMetadata().GetUid())
	if err := m.ensureOrchestratorActor(ctx, atespace, actorName, orch); err != nil {
		return err
	}
	if err := m.bindOrchestratorGateway(ctx, atespace, actorName, orch.GetGateway().GetName(), orchGW); err != nil {
		return err
	}
	_, workerIP, err := m.client.ResumeActor(ctx, atespace, actorName)
	if err != nil {
		return fmt.Errorf("resuming orchestrator actor %s/%s: %w", atespace, actorName, err)
	}

	synthTask := orchestratorPushTask(agent, actorName)
	body, err := taskPushBody(synthTask, nil)
	if err != nil {
		return fmt.Errorf("encoding orchestrator spec: %w", err)
	}
	pollCtx, cancel := context.WithTimeout(ctx, m.WorkspaceReadyTimeout)
	defer cancel()
	err = pushToRunner(pollCtx, m.httpClient, m.RouterURL, atespace, actorName, v1alpha1.RunnerTaskPath, body, workspaceReadyPollInterval)
	switch {
	case errors.Is(err, errNoRouter):
		slog.Warn("cannot push orchestrator spec to runner", "actor", actorName, "error", err)
	case err != nil && pollCtx.Err() == nil:
		return fmt.Errorf("pushing orchestrator spec to runner: %w", err)
	case err != nil:
		return fmt.Errorf("orchestrator runner at %s did not accept spec within %s: %w", workerIP, m.WorkspaceReadyTimeout, err)
	default:
		if waitErr := waitWorkspaceReady(pollCtx, m.httpClient, m.RouterURL, atespace, actorName, workspaceReadyPollInterval); errors.Is(waitErr, errSetupFailed) {
			reason := strings.TrimPrefix(waitErr.Error(), errSetupFailed.Error()+": ")
			return fmt.Errorf("starting orchestrator: %s", reason)
		}
	}
	return nil
}

// DeleteOrchestrator deletes the Agent's sibling orchestrator Actor if present.
func (m *AgentManager) DeleteOrchestrator(ctx context.Context, atespace, agentUID string) error {
	if agentUID == "" {
		return nil
	}
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	actorName := AgentActorName(agentUID)
	return m.client.DeleteActor(ctx, atespace, actorName)
}

func (m *AgentManager) ensureOrchestratorActor(ctx context.Context, atespace, actorName string, orch *v1alpha1.AgentOrchestratorSpec) error {
	prof := orch.GetProfile()
	if prof.GetAteTemplate().GetName() == "" {
		if err := apivalidation.ValidateResources(prof.GetResources()); err != nil {
			return fmt.Errorf("validating orchestrator resources: %w", err)
		}
	}
	if err := m.client.EnsureAtespace(ctx, atespace); err != nil {
		return fmt.Errorf("ensuring atespace: %w", err)
	}
	tplAtespace, tplName, err := ensureProfileTemplate(ctx, m.client, atespace, prof, m.RunnerVolumeImage)
	if err != nil {
		return fmt.Errorf("ensuring orchestrator actor template: %w", err)
	}
	if _, err := m.client.EnsureActor(ctx, atespace, actorName, tplAtespace, tplName); err != nil {
		return fmt.Errorf("ensuring orchestrator actor: %w", err)
	}
	return nil
}

func (m *AgentManager) bindOrchestratorGateway(ctx context.Context, atespace, actorName, gwName string, gw *v1alpha1.Gateway) error {
	if gwName == "" {
		return nil
	}
	_, err := m.client.GetActorEgressPolicy(ctx, atespace, actorName)
	if status.Code(err) == codes.NotFound {
		if gw == nil {
			err = fmt.Errorf("not available in atespace %q", atespace)
		} else {
			err = m.client.EnsureActorEgressPolicy(ctx, atespace, actorName, gw.GetSpec().GetEgress())
		}
	}
	if err != nil {
		return fmt.Errorf("binding orchestrator gateway %q: %w", gwName, err)
	}
	return nil
}

func (m *AgentManager) rollbackOrchestratorActor(ctx context.Context, atespace, actorName string) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := m.client.DeleteActor(cleanCtx, atespace, actorName); err != nil {
		slog.Warn("failed to roll back orchestrator actor", "atespace", atespace, "actor", actorName, "error", err)
	}
}

func orchestratorPushTask(agent *v1alpha1.Agent, actorName string) *v1alpha1.Task {
	orch := agent.GetSpec().GetOrchestrator()
	var goal *v1alpha1.Goal
	if orch.GetGoal() != nil {
		goal = proto.Clone(orch.GetGoal()).(*v1alpha1.Goal)
	}
	env := make([]*v1alpha1.EnvVar, 0, len(orch.GetEnv()))
	for _, e := range orch.GetEnv() {
		env = append(env, proto.Clone(e).(*v1alpha1.EnvVar))
	}
	return &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: &v1alpha1.ObjectMeta{
			Name:     actorName,
			Atespace: agent.GetMetadata().GetAtespace(),
			Uid:      agent.GetMetadata().GetUid(),
		},
		Spec: &v1alpha1.TaskSpec{
			Profile:   proto.Clone(orch.GetProfile()).(*v1alpha1.Profile),
			Commands:  slices.Clone(orch.GetCommands()),
			Env:       env,
			Goal:      goal,
			Config:    orch.GetConfig(),
			Agent:     agent.GetMetadata().GetName(),
			SessionId: agent.GetMetadata().GetUid(),
		},
	}
}
