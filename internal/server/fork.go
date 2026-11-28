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

package server

import (
	"context"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// ForkTask snapshots source_task onto an internal Substrate Tag and creates a
// new suspended child task initialized from that snapshot. The forked task:
//   - sets spec.parent_task = source_task and enforces maxTaskDepth (8),
//   - inherits spec.session_id (unless overridden) and spec.agent (if any),
//   - respects clear_gateway (zero egress) or narrowed gateway (validated
//     against the Agent's ceiling gateway when bound to an Agent),
//   - enforces Agent max_tasks and fail-closed BudgetExceeded,
//   - keeps the temporary Substrate fork tag internal (never exposed on public
//     TaskStatus) and cleans it up after the forked actor is deleted.
func (s *Server) ForkTask(ctx context.Context, req *v1alpha1.ForkTaskRequest) (*v1alpha1.Task, error) {
	if errs := apivalidation.ValidateForkTaskRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	srcName := req.GetSourceTask()
	dstName := req.GetName()

	// Peek source task to know whether an Agent lock must be acquired first
	// (strict global lock order: agent -> task -> workspace -> gateway).
	peekSrc, err := s.getStoredTask(ctx, atespace, srcName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "source task %q not found in atespace %q", srcName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting source task %q: %v", srcName, err)
	}
	agentName := peekSrc.GetSpec().GetAgent()

	if agentName != "" {
		agentUnlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
		}
		defer agentUnlock()
	}

	// Acquire both task locks in lexicographical order to prevent AB-BA deadlocks
	// between concurrent mutual forks.
	firstTask, secondTask := srcName, dstName
	if secondTask < firstTask {
		firstTask, secondTask = secondTask, firstTask
	}
	unlock1, err := s.locker.Lock(ctx, "task", atespace, firstTask)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, firstTask, err)
	}
	defer unlock1()
	unlock2, err := s.locker.Lock(ctx, "task", atespace, secondTask)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, secondTask, err)
	}
	defer unlock2()

	// Re-load source task under lock and verify destination does not exist.
	src, err := s.getStoredTask(ctx, atespace, srcName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "source task %q not found in atespace %q", srcName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting source task %q: %v", srcName, err)
	}
	// Guard against delete+recreate TOCTOU between unlocked peek and task lock.
	if src.GetSpec().GetAgent() != agentName {
		return nil, status.Errorf(codes.Aborted, "source task %q agent binding changed concurrently; retry", srcName)
	}
	if src.GetMetadata().GetDeleteTime() != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "source task %q is being deleted", srcName)
	}
	if _, err := s.getStoredTask(ctx, atespace, dstName); err == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "task %s/%s already exists and is immutable", atespace, dstName)
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "checking existing task %q: %v", dstName, err)
	}

	// Enforce lineage depth cap.
	if _, err := s.checkTaskLineageDepth(ctx, atespace, srcName); err != nil {
		return nil, err
	}

	// Enforce Agent envelope (existence, budget, max_tasks).
	var agent *v1alpha1.Agent
	if agentName != "" {
		agent, err = s.store.GetAgent(ctx, atespace, agentName)
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition, "agent %q not found in atespace %q", agentName, atespace)
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "getting agent %q: %v", agentName, err)
		}
		if agent.GetMetadata().GetDeleteTime() != nil {
			return nil, status.Errorf(codes.FailedPrecondition, "agent %q is being deleted", agentName)
		}
		if err := s.checkAgentBudgetLocked(ctx, agent); err != nil {
			return nil, err
		}
		if maxTasks := agent.GetSpec().GetBudget().GetMaxTasks(); maxTasks > 0 && agent.GetStatus().GetTotalTasks() >= maxTasks {
			return nil, status.Errorf(codes.ResourceExhausted, "agent %q reached maxTasks limit (%d/%d)", agentName, agent.GetStatus().GetTotalTasks(), maxTasks)
		}
	}

	// Build destination Task spec from source + request overrides.
	dstSpec := buildForkTaskSpec(src.GetSpec(), req)
	dstLabels := maps.Clone(req.GetLabels())
	dst := &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata: defaultMetadata(&v1alpha1.ObjectMeta{
			Name:     dstName,
			Atespace: atespace,
			Labels:   dstLabels,
		}, nil),
		Spec:   dstSpec,
		Status: &v1alpha1.TaskStatus{},
	}
	if dst.Spec.SessionId == "" {
		dst.Spec.SessionId = dst.Metadata.Uid
	}
	if err := apivalidation.ValidateTaskSize(dst); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}

	// Validate Gateway (respecting clear_gateway zero-egress and Agent ceiling).
	dstGW, err := s.validateTaskGatewayAgainstAgent(ctx, atespace, agent, dst.Spec.GetGateway().GetName())
	if err != nil {
		return nil, err
	}

	// Provision forked actor from source snapshot tag.
	tagName, err := s.taskManager.Fork(ctx, src, dst, dstGW)
	if err != nil {
		if st, ok := status.FromError(err); ok && st.Code() == codes.FailedPrecondition {
			return nil, err
		}
		return nil, substrateError(err, "forking task on substrate")
	}

	// Persist internal fork tag mapping and Task record; roll back actor then tag
	// on any store error.
	if err := s.saveTaskForkTag(ctx, atespace, dstName, tagName); err != nil {
		s.rollbackFailedFork(ctx, dst, tagName)
		return nil, status.Errorf(codes.Internal, "saving internal fork tag: %v", err)
	}
	if err := s.saveTask(ctx, dst); err != nil {
		s.rollbackFailedFork(ctx, dst, tagName)
		return nil, status.Errorf(codes.Internal, "saving forked task: %v", err)
	}

	if agent != nil {
		if agent.Status == nil {
			agent.Status = &v1alpha1.AgentStatus{}
		}
		agent.Status.TotalTasks++
		if err := s.updateAgent(ctx, atespace, agentName, agent.Status); err != nil {
			s.rollbackFailedFork(ctx, dst, tagName)
			_ = s.deleteStoredTask(context.WithoutCancel(ctx), atespace, dstName)
			return nil, status.Errorf(codes.Internal, "updating agent total_tasks: %v", err)
		}
	}

	s.applyActor(ctx, dst)
	return dst, nil
}

func buildForkTaskSpec(src *v1alpha1.TaskSpec, req *v1alpha1.ForkTaskRequest) *v1alpha1.TaskSpec {
	dst := &v1alpha1.TaskSpec{
		Debug:      src.GetDebug(),
		Agent:      src.GetAgent(),
		ParentTask: req.GetSourceTask(),
		SessionId:  src.GetSessionId(),
	}
	if src.GetProfile() != nil {
		dst.Profile = proto.Clone(src.GetProfile()).(*v1alpha1.Profile)
	}
	if src.GetWorkspace() != nil {
		dst.Workspace = proto.Clone(src.GetWorkspace()).(*v1alpha1.WorkspaceRef)
	}
	if len(src.GetEnv()) > 0 {
		dst.Env = make([]*v1alpha1.EnvVar, 0, len(src.GetEnv()))
		for _, e := range src.GetEnv() {
			dst.Env = append(dst.Env, proto.Clone(e).(*v1alpha1.EnvVar))
		}
	}
	if src.GetConfig() != nil {
		dst.Config = proto.Clone(src.GetConfig()).(*structpb.Struct)
	}
	if req.GetSessionId() != "" {
		dst.SessionId = req.GetSessionId()
	}
	if req.GetGoal() != nil {
		dst.Goal = proto.Clone(req.GetGoal()).(*v1alpha1.Goal)
	} else if src.GetGoal() != nil {
		dst.Goal = proto.Clone(src.GetGoal()).(*v1alpha1.Goal)
	}
	if len(req.GetCommands()) > 0 {
		dst.Commands = slices.Clone(req.GetCommands())
	} else if len(src.GetCommands()) > 0 {
		dst.Commands = slices.Clone(src.GetCommands())
	}
	if req.GetBudget() != nil {
		dst.Budget = proto.Clone(req.GetBudget()).(*v1alpha1.BudgetSpec)
	}
	switch {
	case req.GetClearGateway():
		dst.Gateway = nil
	case req.GetGateway() != nil:
		dst.Gateway = proto.Clone(req.GetGateway()).(*v1alpha1.GatewayRef)
	case src.GetGateway() != nil:
		dst.Gateway = proto.Clone(src.GetGateway()).(*v1alpha1.GatewayRef)
	}
	return dst
}

func (s *Server) rollbackFailedFork(ctx context.Context, dst *v1alpha1.Task, tagName string) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	atespace := dst.GetMetadata().GetAtespace()
	name := dst.GetMetadata().GetName()
	// Delete Actor FIRST, then Tag.
	if err := s.taskManager.DeleteTask(cleanCtx, dst); err != nil {
		slog.Warn("could not roll back forked actor", "atespace", atespace, "task", name, "error", err)
	} else if err := s.taskManager.DeleteForkTag(cleanCtx, atespace, tagName); err != nil {
		slog.Warn("could not roll back fork tag", "atespace", atespace, "tag", tagName, "error", err)
	}
	_ = s.deleteTaskForkTag(cleanCtx, atespace, name)
}
