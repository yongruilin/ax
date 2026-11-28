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
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/gatewaypolicy"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	// maxTaskDepth bounds parent_task lineage chains (root = depth 0; up to 8
	// descendant hops allowed).
	maxTaskDepth = 8
	// maxActorStatusConcurrency caps concurrent per-task GetActor RPCs (#520).
	maxActorStatusConcurrency = 8
	// internalListPageSize is used when scanning all member/descendant tasks.
	internalListPageSize = 500
)

// --- Agents gRPC handlers ---

func (s *Server) GetAgent(ctx context.Context, req *v1alpha1.GetAgentRequest) (*v1alpha1.Agent, error) {
	if errs := apivalidation.ValidateGetAgentRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	agent, err := s.store.GetAgent(ctx, atespace, req.GetName())
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "agent %q not found in atespace %q", req.GetName(), atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting agent: %v", err)
	}
	s.applyAgentStatus(ctx, agent)
	return agent, nil
}

func (s *Server) ListAgents(ctx context.Context, req *v1alpha1.ListAgentsRequest) (*v1alpha1.ListAgentsResponse, error) {
	if errs := apivalidation.ValidateListAgentsRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	agents, err := s.store.ListAgents(ctx, atespace, size+1, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing agents: %v", err)
	}
	agents, next := pageOf(agents, atespace, offset, size)
	for _, ag := range agents {
		s.applyAgentStatus(ctx, ag)
	}
	return &v1alpha1.ListAgentsResponse{Agents: agents, NextPageToken: next}, nil
}

func (s *Server) CreateAgent(ctx context.Context, req *v1alpha1.CreateAgentRequest) (*v1alpha1.Agent, error) {
	if errs := apivalidation.ValidateCreateAgentRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	agent := proto.Clone(req.GetAgent()).(*v1alpha1.Agent)
	agent.Status = nil
	agent.Metadata = defaultMetadata(agent.Metadata, nil)
	atespace := agent.Metadata.Atespace
	agentName := agent.Metadata.Name

	unlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
	}
	defer unlock()

	// Agents are strictly create-only / immutable (#721).
	_, err = s.store.GetAgent(ctx, atespace, agentName)
	if err == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "agent %s/%s already exists and is immutable", atespace, agentName)
	}
	if !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "checking existing agent: %v", err)
	}

	if wsName := agent.GetSpec().GetWorkspace().GetName(); wsName != "" {
		ws, err := s.store.GetWorkspace(ctx, atespace, wsName)
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q not found in atespace %q", wsName, atespace)
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "getting workspace %q: %v", wsName, err)
		}
		switch ws.GetStatus().GetPhase() {
		case v1alpha1.WorkspacePhasePreparing:
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q in atespace %q is still preparing", wsName, atespace)
		case v1alpha1.WorkspacePhaseFailed:
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q in atespace %q failed setup: %s", wsName, atespace, ws.GetStatus().GetLastSetupError())
		}
	}
	if gwName := agent.GetSpec().GetGateway().GetName(); gwName != "" {
		if _, err := s.store.GetGateway(ctx, atespace, gwName); errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition, "gateway %q not found in atespace %q", gwName, atespace)
		} else if err != nil {
			return nil, status.Errorf(codes.Internal, "getting gateway %q: %v", gwName, err)
		}
	}

	var orchGW *v1alpha1.Gateway
	if orch := agent.GetSpec().GetOrchestrator(); orch != nil {
		if gwName := orch.GetGateway().GetName(); gwName != "" {
			orchGW, err = s.store.GetGateway(ctx, atespace, gwName)
			if errors.Is(err, store.ErrNotFound) {
				return nil, status.Errorf(codes.FailedPrecondition, "orchestrator gateway %q not found in atespace %q", gwName, atespace)
			}
			if err != nil {
				return nil, status.Errorf(codes.Internal, "getting orchestrator gateway %q: %v", gwName, err)
			}
		}
	}

	// Provision suspended sibling orchestrator Actor BEFORE storing Agent (#761).
	var orchActorName string
	if agent.GetSpec().GetOrchestrator() != nil {
		orchActorName, err = s.agents.CreateOrchestrator(ctx, agent, orchGW)
		if err != nil {
			return nil, substrateError(err, "provisioning agent orchestrator on substrate")
		}
	}

	agent.Status = &v1alpha1.AgentStatus{}
	if err := s.saveAgent(ctx, agent); err != nil {
		if orchActorName != "" {
			s.rollbackAgentOrchestrator(ctx, atespace, agent.Metadata.Uid)
		}
		return nil, status.Errorf(codes.Internal, "saving agent: %v", err)
	}

	s.applyAgentStatus(ctx, agent)
	return agent, nil
}

func (s *Server) rollbackAgentOrchestrator(ctx context.Context, atespace, agentUID string) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := s.agents.DeleteOrchestrator(cleanCtx, atespace, agentUID); err != nil {
		slog.Warn("failed to roll back agent orchestrator actor", "atespace", atespace, "uid", agentUID, "error", err)
	}
}

func (s *Server) SuspendAgent(ctx context.Context, req *v1alpha1.SuspendAgentRequest) (*v1alpha1.Agent, error) {
	if errs := apivalidation.ValidateSuspendAgentRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	agentName := req.GetName()

	unlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
	}
	defer unlock()

	agent, err := s.store.GetAgent(ctx, atespace, agentName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "agent %q not found in atespace %q", agentName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting agent: %v", err)
	}

	if err := s.suspendAgentOrchestrator(ctx, atespace, agent); err != nil {
		return nil, err
	}
	if err := s.suspendAgentMemberTasks(ctx, atespace, agent, false); err != nil {
		return nil, err
	}

	s.applyAgentStatus(ctx, agent)
	return agent, nil
}

func (s *Server) ResumeAgent(ctx context.Context, req *v1alpha1.ResumeAgentRequest) (*v1alpha1.Agent, error) {
	if errs := apivalidation.ValidateResumeAgentRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	agentName := req.GetName()

	unlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
	}
	defer unlock()

	agent, err := s.store.GetAgent(ctx, atespace, agentName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "agent %q not found in atespace %q", agentName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting agent: %v", err)
	}
	if agent.GetMetadata().GetDeleteTime() != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "agent %q is being deleted", agentName)
	}
	if err := s.checkAgentBudgetLocked(ctx, agent); err != nil {
		return nil, err
	}

	if agent.GetSpec().GetOrchestrator() != nil {
		orchGW, err := s.fetchOrchestratorGateway(ctx, atespace, agent)
		if err != nil {
			return nil, err
		}
		if err := s.agents.ResumeOrchestrator(ctx, agent, orchGW); err != nil {
			return nil, substrateError(err, "resuming agent orchestrator on substrate")
		}
	}

	// Stamp wall-clock budget deadline once on first resume.
	if s.stampAgentBudgetDeadline(agent) {
		if err := s.updateAgent(ctx, atespace, agentName, agent.Status); err != nil {
			return nil, status.Errorf(codes.Internal, "updating agent budget deadline: %v", err)
		}
	}

	s.applyAgentStatus(ctx, agent)
	return agent, nil
}

func (s *Server) DeleteAgent(ctx context.Context, req *v1alpha1.DeleteAgentRequest) (*emptypb.Empty, error) {
	if errs := apivalidation.ValidateDeleteAgentRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	agentName := req.GetName()

	// Strict global lock order: agent -> task.
	unlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
	}
	defer unlock()

	agent, err := s.store.GetAgent(ctx, atespace, agentName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "agent %q not found in atespace %q", agentName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting agent: %v", err)
	}

	// 1. Mark delete_time first so concurrent CreateTask / Resume calls fail
	// closed and interrupted retries finish cleanly with zero orphans.
	if agent.Metadata.DeleteTime == nil {
		agent.Metadata.DeleteTime = timestamppb.New(s.now())
		if err := s.saveAgent(ctx, agent); err != nil {
			return nil, status.Errorf(codes.Internal, "marking agent delete_time: %v", err)
		}
	}

	// 2. Delete all member tasks bottom-up (leaves first) while holding agent
	// lock -> strict agent -> task lock order.
	members, err := s.listAllStoredTasks(ctx, atespace, store.TaskFilter{Agent: agentName})
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing member tasks of agent %q: %v", agentName, err)
	}
	for _, member := range sortTasksBottomUp(members) {
		mName := member.GetMetadata().GetName()
		tUnlock, err := s.locker.Lock(ctx, "task", atespace, mName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking member task %s/%s: %v", atespace, mName, err)
		}
		liveTask, getErr := s.getStoredTask(ctx, atespace, mName)
		if errors.Is(getErr, store.ErrNotFound) {
			tUnlock()
			continue
		}
		if getErr != nil {
			tUnlock()
			return nil, status.Errorf(codes.Internal, "getting member task %q: %v", mName, getErr)
		}
		if liveTask.Metadata.DeleteTime == nil {
			liveTask.Metadata.DeleteTime = timestamppb.New(s.now())
			if err := s.saveTask(ctx, liveTask); err != nil {
				tUnlock()
				return nil, status.Errorf(codes.Internal, "marking member task %q delete_time: %v", mName, err)
			}
		}
		delErr := s.deleteTask(ctx, liveTask)
		tUnlock()
		if delErr != nil {
			return nil, delErr
		}
	}

	// 3. Delete sibling orchestrator Actor (if any).
	if agent.GetSpec().GetOrchestrator() != nil {
		if err := s.agents.DeleteOrchestrator(ctx, atespace, agent.GetMetadata().GetUid()); err != nil {
			return nil, substrateError(err, "deleting agent orchestrator on substrate")
		}
	}

	// 4. Delete Agent record from store.
	if err := s.store.DeleteAgent(ctx, atespace, agentName); err != nil {
		return nil, status.Errorf(codes.Internal, "deleting agent record: %v", err)
	}
	return &emptypb.Empty{}, nil
}

// --- BudgetEnforcer callbacks (controller.BudgetSuspender) ---

// ExpireAgent suspends an Agent whose budget_deadline has passed and persists
// ConditionBudget=False (Reason=BudgetExceeded) on the Agent and its member
// tasks under strict agent -> task lock order.
func (s *Server) ExpireAgent(ctx context.Context, atespace, name string) error {
	atespace = atespaceOrDefault(atespace)
	unlock, err := s.locker.Lock(ctx, "agent", atespace, name)
	if err != nil {
		return err
	}
	defer unlock()

	agent, err := s.store.GetAgent(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	deadline := agent.GetStatus().GetBudgetDeadline()
	if deadline == nil || controller.IsBudgetExceeded(agent.GetStatus().GetConditions()) {
		return nil
	}
	now := s.now()
	if now.Before(deadline.AsTime()) {
		return nil
	}

	if err := s.suspendAgentOrchestrator(ctx, atespace, agent); err != nil {
		return err
	}
	// Suspend member tasks BEFORE persisting BudgetExceeded on the Agent so a
	// partial transient failure retries cleanly on the next BudgetEnforcer sweep.
	if err := s.suspendAgentMemberTasks(ctx, atespace, agent, true); err != nil {
		return err
	}
	if agent.Status == nil {
		agent.Status = &v1alpha1.AgentStatus{}
	}
	msg := fmt.Sprintf("Agent wall-clock budget deadline %s exceeded", deadline.AsTime().UTC().Format(time.RFC3339))
	agent.Status.Conditions = controller.SetCondition(agent.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, msg, now)
	return s.updateAgent(ctx, atespace, name, agent.Status)
}

// ExpireTask suspends a Task whose budget_deadline has passed and persists
// ConditionBudget=False (Reason=BudgetExceeded) under strict agent -> task lock
// order.
func (s *Server) ExpireTask(ctx context.Context, atespace, name string) error {
	atespace = atespaceOrDefault(atespace)
	peek, err := s.getStoredTask(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}

	peekAgent := peek.GetSpec().GetAgent()
	if peekAgent != "" {
		agentUnlock, err := s.locker.Lock(ctx, "agent", atespace, peekAgent)
		if err != nil {
			return err
		}
		defer agentUnlock()
	}

	taskUnlock, err := s.locker.Lock(ctx, "task", atespace, name)
	if err != nil {
		return err
	}
	defer taskUnlock()

	task, err := s.getStoredTask(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	// Guard against delete+recreate TOCTOU between unlocked peek and task lock.
	if task.GetSpec().GetAgent() != peekAgent {
		return status.Errorf(codes.Aborted, "task %q agent binding changed concurrently; retry", name)
	}
	deadline := task.GetStatus().GetBudgetDeadline()
	if deadline == nil || controller.IsBudgetExceeded(task.GetStatus().GetConditions()) {
		return nil
	}
	now := s.now()
	if now.Before(deadline.AsTime()) {
		return nil
	}

	// Suspend the live actor directly without requiring Workspace/template
	// synthesis so budget expiry still succeeds even if the Workspace was
	// deleted after task creation.
	actor, err := s.substrate.GetActor(ctx, atespace, name)
	if err != nil && status.Code(err) != codes.NotFound {
		return fmt.Errorf("checking task actor %s/%s for budget expiry: %w", atespace, name, err)
	}
	if actor != nil && isActiveActorState(actor.GetStatus().GetState()) {
		if err := s.substrate.SuspendActor(ctx, atespace, name); err != nil {
			return fmt.Errorf("suspending expired task actor %s/%s: %w", atespace, name, err)
		}
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	msg := fmt.Sprintf("Task wall-clock budget deadline %s exceeded", deadline.AsTime().UTC().Format(time.RFC3339))
	task.Status.Conditions = controller.SetCondition(task.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, msg, now)
	return s.updateTask(ctx, atespace, name, task.Status)
}

// --- Agent storage & status helpers ---

func (s *Server) saveAgent(ctx context.Context, agent *v1alpha1.Agent) error {
	stored := proto.Clone(agent).(*v1alpha1.Agent)
	stored.Status = storedAgentStatus(agent.Status)
	return s.store.SaveAgent(ctx, stored)
}

func (s *Server) updateAgent(ctx context.Context, atespace, name string, st *v1alpha1.AgentStatus) error {
	return s.store.UpdateAgentStatus(ctx, atespace, name, storedAgentStatus(st))
}

// storedAgentStatus strips all live Substrate-derived fields before writing to
// the store, keeping only AX-owned status (total_tasks, budget_deadline, and
// non-Ready conditions such as Budget).
func storedAgentStatus(st *v1alpha1.AgentStatus) *v1alpha1.AgentStatus {
	out := &v1alpha1.AgentStatus{}
	if st != nil {
		out = proto.Clone(st).(*v1alpha1.AgentStatus)
	}
	out.ActiveTasks = 0
	out.OrchestratorActor = ""
	out.OrchestratorActorUid = ""
	out.OrchestratorState = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
	conds := out.Conditions[:0]
	for _, c := range out.Conditions {
		if c.GetType() != v1alpha1.ConditionReady {
			conds = append(conds, c)
		}
	}
	out.Conditions = conds
	return out
}

// applyAgentStatus overlays live Substrate metadata (orchestrator_actor,
// orchestrator_actor_uid, orchestrator_state, active_tasks, and Ready condition)
// onto agent on read. It uses only Substrate Control API GetActor reads and
// never hits atenet-router (zero spurious actor wakes).
func (s *Server) applyAgentStatus(ctx context.Context, agent *v1alpha1.Agent) {
	if agent.Status == nil {
		agent.Status = &v1alpha1.AgentStatus{}
	}
	atespace := agent.GetMetadata().GetAtespace()
	agentName := agent.GetMetadata().GetName()

	// 1. Live active member task count (best-effort on read path).
	active, err := s.countActiveTasksForAgent(ctx, atespace, agentName, "", false)
	if err != nil {
		slog.Warn("could not count active tasks for agent", "atespace", atespace, "agent", agentName, "error", err)
	} else {
		agent.Status.ActiveTasks = int32(active)
	}

	// 2. Live sibling orchestrator Actor status and symmetric Ready condition.
	agent.Status.OrchestratorActor = ""
	agent.Status.OrchestratorActorUid = ""
	agent.Status.OrchestratorState = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED

	terminating := agent.GetMetadata().GetDeleteTime() != nil
	if agent.GetSpec().GetOrchestrator() == nil || agent.GetMetadata().GetUid() == "" {
		switch {
		case terminating:
			setAgentReady(agent, "False", v1alpha1.ReasonTerminating, "Agent is being deleted")
		case controller.IsBudgetExceeded(agent.Status.Conditions):
			setAgentReady(agent, "False", v1alpha1.ReasonBudgetExceeded, "Agent budget exceeded")
		default:
			setAgentReady(agent, "True", "Ready", "Agent envelope ready (external orchestrator mode)")
		}
		return
	}
	actorName := controller.AgentActorName(agent.GetMetadata().GetUid())
	agent.Status.OrchestratorActor = actorName
	actor, err := s.substrate.GetActor(ctx, atespace, actorName)
	if err != nil {
		if status.Code(err) == codes.NotFound {
			if terminating {
				setAgentReady(agent, "False", v1alpha1.ReasonTerminating, "Agent is being deleted")
			} else {
				setAgentReady(agent, "False", v1alpha1.ReasonActorNotFound, "Orchestrator actor no longer exists on Substrate")
			}
			return
		}
		slog.Warn("could not read agent orchestrator actor", "atespace", atespace, "agent", agentName, "actor", actorName, "error", err)
		if terminating {
			setAgentReady(agent, "False", v1alpha1.ReasonTerminating, "Agent is being deleted")
		}
		return
	}
	agent.Status.OrchestratorActorUid = actor.GetMetadata().GetUid()
	state, readyReason := actorTaskState(actor.GetStatus().GetState())
	agent.Status.OrchestratorState = state
	switch {
	case terminating:
		setAgentReady(agent, "False", v1alpha1.ReasonTerminating, "Agent is being deleted")
	case controller.IsBudgetExceeded(agent.Status.Conditions):
		setAgentReady(agent, "False", v1alpha1.ReasonBudgetExceeded, "Agent budget exceeded")
	case readyReason == v1alpha1.ReasonTaskRunning:
		setAgentReady(agent, "True", v1alpha1.ReasonTaskRunning, "Agent orchestrator actor is running")
	case readyReason == v1alpha1.ReasonUnknown:
		setAgentReady(agent, "Unknown", v1alpha1.ReasonUnknown, "Orchestrator actor is in state "+actor.GetStatus().GetState().String())
	default:
		setAgentReady(agent, "False", readyReason, "Orchestrator actor is "+readyReason)
	}
}

func setAgentReady(agent *v1alpha1.Agent, condStatus, reason, message string) {
	for _, c := range agent.Status.Conditions {
		if c.GetType() != v1alpha1.ConditionReady {
			continue
		}
		if c.Status != condStatus || c.Reason != reason || c.Message != message {
			c.Status, c.Reason, c.Message = condStatus, reason, message
			c.UpdateTime = timestamppb.Now()
		}
		return
	}
	agent.Status.Conditions = append(agent.Status.Conditions, &v1alpha1.Condition{
		Type:       v1alpha1.ConditionReady,
		Status:     condStatus,
		Reason:     reason,
		Message:    message,
		UpdateTime: timestamppb.Now(),
	})
}

func isActiveTaskState(state v1alpha1.TaskState) bool {
	switch state {
	case v1alpha1.TaskState_TASK_STATE_RUNNING,
		v1alpha1.TaskState_TASK_STATE_RESUMING,
		v1alpha1.TaskState_TASK_STATE_SUSPENDING,
		v1alpha1.TaskState_TASK_STATE_REVERTING:
		return true
	default:
		return false
	}
}

func isActiveActorState(state ateapipb.ActorState) bool {
	ts, _ := actorTaskState(state)
	return isActiveTaskState(ts)
}

// countActiveTasksForAgent counts live active member tasks belonging to
// agentName, optionally skipping excludeTaskName (used by ResumeTask so a
// running task does not count against itself). When failClosed is true, any
// non-NotFound Substrate GetActor error is returned instead of silently
// treating the task as inactive.
func (s *Server) countActiveTasksForAgent(ctx context.Context, atespace, agentName, excludeTaskName string, failClosed bool) (int, error) {
	members, err := s.listAllStoredTasks(ctx, atespace, store.TaskFilter{Agent: agentName})
	if err != nil {
		return 0, err
	}
	filtered := make([]*v1alpha1.Task, 0, len(members))
	for _, t := range members {
		if t.GetMetadata().GetName() == excludeTaskName || t.GetMetadata().GetDeleteTime() != nil {
			continue
		}
		filtered = append(filtered, t)
	}
	if len(filtered) == 0 {
		return 0, nil
	}

	actors := s.fetchActorsBounded(ctx, filtered)
	active := 0
	for i := range filtered {
		if actors[i].err != nil {
			if failClosed {
				return 0, fmt.Errorf("reading actor for member task %q: %w", filtered[i].GetMetadata().GetName(), actors[i].err)
			}
			continue
		}
		if actors[i].actor != nil && isActiveActorState(actors[i].actor.GetStatus().GetState()) {
			active++
		}
	}
	return active, nil
}

type actorLookupResult struct {
	actor *ateapipb.Actor
	err   error
}

// fetchActorsBounded resolves Substrate actors for tasks via a bounded worker
// pool of at most min(maxActorStatusConcurrency, len(tasks)) goroutines (#520).
func (s *Server) fetchActorsBounded(ctx context.Context, tasks []*v1alpha1.Task) []actorLookupResult {
	results := make([]actorLookupResult, len(tasks))
	if len(tasks) == 0 {
		return results
	}
	workers := min(maxActorStatusConcurrency, len(tasks))
	jobs := make(chan int, len(tasks))
	for i := range tasks {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for idx := range jobs {
				t := tasks[idx]
				actor, err := s.substrate.GetActor(ctx, t.GetMetadata().GetAtespace(), t.GetMetadata().GetName())
				if status.Code(err) == codes.NotFound {
					actor, err = nil, nil
				}
				results[idx] = actorLookupResult{actor: actor, err: err}
			}
		}()
	}
	wg.Wait()
	return results
}

func (s *Server) listAllStoredTasks(ctx context.Context, atespace string, filter store.TaskFilter) ([]*v1alpha1.Task, error) {
	var all []*v1alpha1.Task
	for offset := int64(0); ; offset += internalListPageSize {
		page, err := s.listStoredTasks(ctx, atespace, filter, internalListPageSize, offset)
		if err != nil {
			return nil, err
		}
		all = append(all, page...)
		if len(page) < internalListPageSize {
			return all, nil
		}
	}
}

func (s *Server) suspendAgentOrchestrator(ctx context.Context, atespace string, agent *v1alpha1.Agent) error {
	if agent.GetSpec().GetOrchestrator() == nil {
		return nil
	}
	orchGW, err := s.fetchOrchestratorGateway(ctx, atespace, agent)
	if err != nil {
		return err
	}
	if err := s.agents.SuspendOrchestrator(ctx, agent, orchGW); err != nil {
		return substrateError(err, "suspending agent orchestrator on substrate")
	}
	return nil
}

// suspendAgentMemberTasks suspends active member tasks under agent (caller MUST
// hold agent lock -> preserves agent -> task lock order). When markBudgetExceeded
// is true, it also records ConditionBudget=False (Reason=BudgetExceeded) on each
// member task.
func (s *Server) suspendAgentMemberTasks(ctx context.Context, atespace string, agent *v1alpha1.Agent, markBudgetExceeded bool) error {
	agentName := agent.GetMetadata().GetName()
	members, err := s.listAllStoredTasks(ctx, atespace, store.TaskFilter{Agent: agentName})
	if err != nil {
		return status.Errorf(codes.Internal, "listing member tasks of agent %q: %v", agentName, err)
	}
	if len(members) == 0 {
		return nil
	}
	actors := s.fetchActorsBounded(ctx, members)
	workerProfile := agent.GetSpec().GetWorkerProfile()
	now := s.now()

	for i, member := range members {
		mName := member.GetMetadata().GetName()
		if actors[i].err != nil {
			// Fail closed on transient Substrate GetActor errors so SuspendAgent
			// and ExpireAgent never silently leave a running member task behind.
			return substrateError(actors[i].err, fmt.Sprintf("checking actor state for member task %q", mName))
		}
		isActive := actors[i].actor != nil && isActiveActorState(actors[i].actor.GetStatus().GetState())
		if !isActive && (!markBudgetExceeded || controller.IsBudgetExceeded(member.GetStatus().GetConditions())) {
			continue
		}
		tUnlock, err := s.locker.Lock(ctx, "task", atespace, mName)
		if err != nil {
			return status.Errorf(codes.Aborted, "locking member task %s/%s: %v", atespace, mName, err)
		}
		liveTask, getErr := s.getStoredTask(ctx, atespace, mName)
		if errors.Is(getErr, store.ErrNotFound) {
			tUnlock()
			continue
		}
		if getErr != nil {
			tUnlock()
			return status.Errorf(codes.Internal, "getting member task %q: %v", mName, getErr)
		}
		if isActive {
			if markBudgetExceeded {
				// Suspend directly on Substrate so budget enforcement still
				// succeeds even if the Workspace was deleted post-creation.
				if err := s.substrate.SuspendActor(ctx, atespace, mName); err != nil {
					tUnlock()
					return substrateError(err, fmt.Sprintf("suspending member task %q on substrate", mName))
				}
			} else {
				ws, wsErr := s.fetchWorkspace(ctx, atespace, liveTask)
				if wsErr != nil {
					tUnlock()
					return wsErr
				}
				gw, gwErr := s.fetchGateway(ctx, atespace, liveTask)
				if gwErr != nil {
					tUnlock()
					return gwErr
				}
				if err := s.taskManager.SuspendWithFallbackProfile(ctx, liveTask, ws, gw, workerProfile); err != nil {
					tUnlock()
					return substrateError(err, fmt.Sprintf("suspending member task %q on substrate", mName))
				}
			}
		}
		if markBudgetExceeded {
			if liveTask.Status == nil {
				liveTask.Status = &v1alpha1.TaskStatus{}
			}
			msg := fmt.Sprintf("Parent agent %q budget exceeded", agentName)
			liveTask.Status.Conditions = controller.SetCondition(liveTask.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, msg, now)
			if err := s.updateTask(ctx, atespace, mName, liveTask.Status); err != nil {
				tUnlock()
				return status.Errorf(codes.Internal, "updating member task %q budget status: %v", mName, err)
			}
		} else if isActive {
			if err := s.clearStoredTaskState(ctx, liveTask); err != nil {
				tUnlock()
				return err
			}
		}
		tUnlock()
	}
	return nil
}

func (s *Server) checkAgentBudgetLocked(ctx context.Context, agent *v1alpha1.Agent) error {
	atespace := agent.GetMetadata().GetAtespace()
	name := agent.GetMetadata().GetName()
	if controller.IsBudgetExceeded(agent.GetStatus().GetConditions()) {
		return status.Errorf(codes.FailedPrecondition, "agent %q budget exceeded", name)
	}
	if deadline := agent.GetStatus().GetBudgetDeadline(); deadline != nil && !s.now().Before(deadline.AsTime()) {
		if agent.Status == nil {
			agent.Status = &v1alpha1.AgentStatus{}
		}
		msg := fmt.Sprintf("Agent wall-clock budget deadline %s exceeded", deadline.AsTime().UTC().Format(time.RFC3339))
		agent.Status.Conditions = controller.SetCondition(agent.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, msg, s.now())
		if err := s.updateAgent(ctx, atespace, name, agent.Status); err != nil {
			slog.Warn("failed to persist BudgetExceeded on agent", "atespace", atespace, "agent", name, "error", err)
		}
		return status.Errorf(codes.FailedPrecondition, "agent %q budget exceeded (deadline %s)", name, deadline.AsTime().UTC().Format(time.RFC3339))
	}
	return nil
}

func (s *Server) checkTaskBudgetLocked(ctx context.Context, task *v1alpha1.Task) error {
	atespace := task.GetMetadata().GetAtespace()
	name := task.GetMetadata().GetName()
	if controller.IsBudgetExceeded(task.GetStatus().GetConditions()) {
		return status.Errorf(codes.FailedPrecondition, "task %q budget exceeded", name)
	}
	if deadline := task.GetStatus().GetBudgetDeadline(); deadline != nil && !s.now().Before(deadline.AsTime()) {
		if task.Status == nil {
			task.Status = &v1alpha1.TaskStatus{}
		}
		msg := fmt.Sprintf("Task wall-clock budget deadline %s exceeded", deadline.AsTime().UTC().Format(time.RFC3339))
		task.Status.Conditions = controller.SetCondition(task.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, msg, s.now())
		if err := s.updateTask(ctx, atespace, name, task.Status); err != nil {
			slog.Warn("failed to persist BudgetExceeded on task", "atespace", atespace, "task", name, "error", err)
		}
		return status.Errorf(codes.FailedPrecondition, "task %q budget exceeded (deadline %s)", name, deadline.AsTime().UTC().Format(time.RFC3339))
	}
	return nil
}

// stampAgentBudgetDeadline sets status.budget_deadline once on first resume if
// spec.budget.max_wall_clock is configured. Returns true if newly stamped.
func (s *Server) stampAgentBudgetDeadline(agent *v1alpha1.Agent) bool {
	if agent.GetStatus().GetBudgetDeadline() != nil {
		return false
	}
	maxWC := agent.GetSpec().GetBudget().GetMaxWallClock()
	if maxWC == nil || maxWC.AsDuration() <= 0 {
		return false
	}
	if agent.Status == nil {
		agent.Status = &v1alpha1.AgentStatus{}
	}
	agent.Status.BudgetDeadline = timestamppb.New(s.now().Add(maxWC.AsDuration()))
	return true
}

// validateTaskGatewayAgainstAgent enforces explicit default-deny Gateway
// semantics and monotonic subsetting against agent.spec.gateway.
func (s *Server) validateTaskGatewayAgainstAgent(ctx context.Context, atespace string, agent *v1alpha1.Agent, taskGWName string) (*v1alpha1.Gateway, error) {
	if taskGWName == "" {
		// Explicit default-deny: omitting spec.gateway grants ZERO egress.
		return nil, nil
	}
	if agent == nil {
		taskGW, err := s.store.GetGateway(ctx, atespace, taskGWName)
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition, "gateway %q not found in atespace %q", taskGWName, atespace)
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "getting gateway %q: %v", taskGWName, err)
		}
		return taskGW, nil
	}

	agentName := agent.GetMetadata().GetName()
	ceilingName := agent.GetSpec().GetGateway().GetName()
	if ceilingName == "" {
		return nil, status.Errorf(codes.PermissionDenied, "agent %q defines no ceiling gateway; task cannot bind gateway %q", agentName, taskGWName)
	}
	ceilingGW, err := s.store.GetGateway(ctx, atespace, ceilingName)
	if errors.Is(err, store.ErrNotFound) {
		// Fail closed if the ceiling gateway was deleted.
		return nil, status.Errorf(codes.FailedPrecondition, "agent %q ceiling gateway %q not found in atespace %q", agentName, ceilingName, atespace)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting ceiling gateway %q: %v", ceilingName, err)
	}

	// O(1) single-read fast path when the child binds the exact ceiling gateway.
	if taskGWName == ceilingName {
		return ceilingGW, nil
	}

	taskGW, err := s.store.GetGateway(ctx, atespace, taskGWName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.FailedPrecondition, "gateway %q not found in atespace %q", taskGWName, atespace)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting gateway %q: %v", taskGWName, err)
	}
	if err := gatewaypolicy.ValidateSubset(ceilingGW.GetSpec().GetEgress(), taskGW.GetSpec().GetEgress()); err != nil {
		return nil, status.Errorf(codes.PermissionDenied, "gateway %q exceeds agent %q ceiling gateway %q: %v", taskGWName, agentName, ceilingName, err)
	}
	return taskGW, nil
}

// checkTaskLineageDepth verifies parentName exists, is not being deleted, and
// that adding a child under parentName does not exceed maxTaskDepth.
func (s *Server) checkTaskLineageDepth(ctx context.Context, atespace, parentName string) (*v1alpha1.Task, error) {
	parent, err := s.getStoredTask(ctx, atespace, parentName)
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.FailedPrecondition, "parent task %q not found in atespace %q", parentName, atespace)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting parent task %q: %v", parentName, err)
	}
	if parent.GetMetadata().GetDeleteTime() != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "parent task %q is being deleted", parentName)
	}

	// Walk upward counting ancestors: parent is at depth 1 above child.
	seen := map[string]struct{}{parentName: {}}
	depth := 1
	cur := parent
	for cur.GetSpec().GetParentTask() != "" {
		nextName := cur.GetSpec().GetParentTask()
		if _, cycle := seen[nextName]; cycle {
			return nil, status.Errorf(codes.FailedPrecondition, "parent task chain contains a cycle at %q", nextName)
		}
		seen[nextName] = struct{}{}
		depth++
		if depth > maxTaskDepth {
			return nil, status.Errorf(codes.FailedPrecondition, "task lineage depth exceeds maximum of %d", maxTaskDepth)
		}
		nextTask, err := s.getStoredTask(ctx, atespace, nextName)
		if errors.Is(err, store.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "walking parent task chain at %q: %v", nextName, err)
		}
		cur = nextTask
	}
	if depth > maxTaskDepth {
		return nil, status.Errorf(codes.FailedPrecondition, "task lineage depth exceeds maximum of %d", maxTaskDepth)
	}
	return parent, nil
}

// sortTasksBottomUp orders tasks so descendants (leaves) appear before their
// parent_task ancestors, with deterministic name tie-breaking.
func sortTasksBottomUp(tasks []*v1alpha1.Task) []*v1alpha1.Task {
	byName := make(map[string]*v1alpha1.Task, len(tasks))
	for _, t := range tasks {
		byName[t.GetMetadata().GetName()] = t
	}
	depths := make(map[string]int, len(tasks))
	var depthOf func(name string, visiting map[string]bool) int
	depthOf = func(name string, visiting map[string]bool) int {
		if d, ok := depths[name]; ok {
			return d
		}
		t, ok := byName[name]
		if !ok || t.GetSpec().GetParentTask() == "" {
			depths[name] = 0
			return 0
		}
		parent := t.GetSpec().GetParentTask()
		if _, inSet := byName[parent]; !inSet || visiting[parent] {
			depths[name] = 0
			return 0
		}
		visiting[name] = true
		d := depthOf(parent, visiting) + 1
		delete(visiting, name)
		depths[name] = d
		return d
	}
	for _, t := range tasks {
		depthOf(t.GetMetadata().GetName(), make(map[string]bool))
	}
	out := make([]*v1alpha1.Task, len(tasks))
	copy(out, tasks)
	sort.Slice(out, func(i, j int) bool {
		ni, nj := out[i].GetMetadata().GetName(), out[j].GetMetadata().GetName()
		if depths[ni] != depths[nj] {
			return depths[ni] > depths[nj] // deepest leaves first
		}
		return ni < nj
	})
	return out
}

func (s *Server) fetchOrchestratorGateway(ctx context.Context, atespace string, agent *v1alpha1.Agent) (*v1alpha1.Gateway, error) {
	name := agent.GetSpec().GetOrchestrator().GetGateway().GetName()
	if name == "" {
		return nil, nil
	}
	gw, err := s.store.GetGateway(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting orchestrator gateway %q: %v", name, err)
	}
	return gw, nil
}
