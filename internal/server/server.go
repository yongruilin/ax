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
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Options configures the AX API Server.
type Options struct {
	// Locker serializes changes to a resource. It must be shared by all
	// ax-server replicas; it defaults to an in-process lock.MemoryLocker.
	Locker lock.Locker
	// WorkspaceManager manages Workspace snapshot pre-warming and Tag cleanup.
	// When omitted, NewServer constructs one backed by taskManager's Substrate
	// client and Locker; it has no SetupRunner, so it does not pre-warm.
	WorkspaceManager *controller.WorkspaceManager
	// AgentManager manages optional sibling orchestrator Actors for Agents.
	// When omitted, NewServer constructs one backed by taskManager's Substrate
	// client and explicit Locker.
	AgentManager *controller.AgentManager
	// Now overrides the wall-clock source for budget deadline computation and
	// expiry checks (defaults to time.Now).
	Now func() time.Time
}

// Server provides the gRPC API for AX.
type Server struct {
	v1alpha1.UnimplementedAXServer
	store       store.Store
	locker      lock.Locker
	taskManager *controller.TaskManager
	workspaces  *controller.WorkspaceManager
	agents      *controller.AgentManager
	now         func() time.Time
	// substrate is the taskManager's client. It is read for the parts of a
	// task's status owned by its actor, which the store never holds.
	substrate  *substrate.Client
	grpcServer *grpc.Server
}

// NewServer creates a new AX API server.
func NewServer(s store.Store, taskManager *controller.TaskManager, opts ...Options) *Server {
	if taskManager == nil || taskManager.Client() == nil {
		panic("server: NewServer requires a non-nil TaskManager with a Substrate client")
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	locker := opt.Locker
	if locker == nil {
		locker = lock.NewMemoryLocker()
	}
	workspaces := opt.WorkspaceManager
	if workspaces == nil {
		workspaces = controller.NewWorkspaceManager(taskManager.Client(), controller.WorkspaceManagerOptions{
			Locker: locker,
			Store:  s,
		})
	}
	agents := opt.AgentManager
	if agents == nil {
		agents = controller.NewAgentManager(taskManager.Client(), locker, controller.AgentManagerOptions{
			RouterURL:             taskManager.RouterURL,
			RunnerVolumeImage:     taskManager.RunnerVolumeImage,
			WorkspaceReadyTimeout: taskManager.WorkspaceReadyTimeout,
		})
	}
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	srv := &Server{
		store:       s,
		locker:      locker,
		taskManager: taskManager,
		workspaces:  workspaces,
		agents:      agents,
		now:         nowFn,
		substrate:   taskManager.Client(),
	}
	srv.grpcServer = grpc.NewServer(grpc.StatsHandler(telemetry.ServerStatsHandler(func() map[string]grpc.ServiceInfo {
		return srv.grpcServer.GetServiceInfo()
	})))
	v1alpha1.RegisterAXServer(srv.grpcServer, srv)
	return srv
}

// GRPCServer returns the underlying gRPC server instance.
func (s *Server) GRPCServer() *grpc.Server {
	return s.grpcServer
}

// Handler returns the HTTP handler for the server, routing gRPC and HTTP health checks.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor == 2 && strings.HasPrefix(r.Header.Get("Content-Type"), "application/grpc") {
			s.grpcServer.ServeHTTP(w, r)
			return
		}
		if r.URL.Path == "/healthz" {
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte("ok\n"))
			return
		}
		http.NotFound(w, r)
	})
}

// --- gRPC AXServer implementation ---

// --- Tasks ---

func (s *Server) GetTask(ctx context.Context, req *v1alpha1.GetTaskRequest) (*v1alpha1.Task, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	task, err := s.getTask(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting task: %v", err)
	}
	return task, nil
}

func (s *Server) ListTasks(ctx context.Context, req *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error) {
	if errs := apivalidation.ValidateListTasksRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	filter := store.TaskFilter{
		Agent:      req.GetAgent(),
		ParentTask: req.GetParentTask(),
		SessionID:  req.GetSessionId(),
		Labels:     req.GetLabelSelector(),
	}
	// One task more than the page shows whether another page follows.
	tasks, err := s.listTasks(ctx, atespace, filter, size+1, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing tasks: %v", err)
	}
	tasks, next := pageOf(tasks, atespace, offset, size)
	return &v1alpha1.ListTasksResponse{Tasks: tasks, NextPageToken: next}, nil
}

func (s *Server) CreateTask(ctx context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "task required")
	}
	// Validate the request, including the object within it.
	if errs := apivalidation.ValidateCreateTaskRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	task := req.Task
	if task.Metadata == nil {
		task.Metadata = &v1alpha1.ObjectMeta{}
	}
	// metadata.uid, the timestamps, and status are server-assigned; always
	// ignore any client-supplied value.
	task.Metadata.Uid, task.Metadata.CreateTime, task.Metadata.DeleteTime = "", nil, nil
	task.Status = nil
	atespace := atespaceOrDefault(task.Metadata.Atespace)
	task.Metadata.Atespace = atespace
	taskName := task.Metadata.GetName()
	if task.Spec == nil {
		task.Spec = &v1alpha1.TaskSpec{}
	}

	// Global lock order: agent -> task -> workspace -> gateway.
	agentName := task.Spec.GetAgent()
	if agentName != "" {
		agentUnlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
		}
		defer agentUnlock()
	}

	// Acquire exclusive lock for this task.
	unlock, err := s.locker.Lock(ctx, "task", atespace, taskName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, taskName, err)
	}
	defer unlock()

	// A task is stored only once its actor exists, so a stored task is never
	// left over from a failed create.
	_, err = s.getStoredTask(ctx, atespace, taskName)
	if err == nil {
		return nil, status.Errorf(codes.FailedPrecondition, "task %s/%s already exists and is immutable", atespace, taskName)
	}
	if !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "checking existing task: %v", err)
	}

	// Validate governing Agent envelope (existence, budget, max_tasks, workspace
	// scoping) when spec.agent is set.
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
		if agentWS := agent.GetSpec().GetWorkspace(); agentWS != nil && agentWS.GetName() != "" {
			if task.Spec.Workspace == nil || task.Spec.Workspace.Name == "" {
				task.Spec.Workspace = proto.Clone(agentWS).(*v1alpha1.WorkspaceRef)
			} else if task.Spec.Workspace.Name != agentWS.Name {
				return nil, status.Errorf(codes.PermissionDenied, "task workspace %q does not match agent %q workspace %q", task.Spec.Workspace.Name, agentName, agentWS.Name)
			}
		}
	}

	// Validate parent_task lineage (#542): existence, depth cap, session inheritance.
	if parentName := task.Spec.GetParentTask(); parentName != "" {
		parent, err := s.checkTaskLineageDepth(ctx, atespace, parentName)
		if err != nil {
			return nil, err
		}
		if parent.GetSpec().GetAgent() != "" && agentName != "" && parent.GetSpec().GetAgent() != agentName {
			return nil, status.Errorf(codes.PermissionDenied, "parent task %q belongs to agent %q, not %q", parentName, parent.GetSpec().GetAgent(), agentName)
		}
		if task.Spec.SessionId == "" && parent.GetSpec().GetSessionId() != "" {
			task.Spec.SessionId = parent.GetSpec().GetSessionId()
		}
	}

	// Tasks are immutable, so a task created before its Workspace would keep
	// an empty workspace for its whole life. Reject it instead.
	var workspace *v1alpha1.Workspace
	if wsName := task.GetSpec().GetWorkspace().GetName(); wsName != "" {
		workspace, err = s.store.GetWorkspace(ctx, atespace, wsName)
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q not found in atespace %q", wsName, atespace)
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "getting workspace %q: %v", wsName, err)
		}
		switch workspace.GetStatus().GetPhase() {
		case v1alpha1.WorkspacePhasePreparing:
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q in atespace %q is still preparing", wsName, atespace)
		case v1alpha1.WorkspacePhaseFailed:
			return nil, status.Errorf(codes.FailedPrecondition, "workspace %q in atespace %q failed setup: %s", wsName, atespace, workspace.GetStatus().GetLastSetupError())
		}
	}
	// Whole-profile precedence: Task.spec.profile > Agent.spec.worker_profile >
	// Workspace.spec.profile. There is no default image to fall back to.
	agentWorkerProfile := agent.GetSpec().GetWorkerProfile()
	effectiveProfile := controller.EffectiveTaskProfile(workspace.GetSpec().GetProfile(), agentWorkerProfile, task.GetSpec().GetProfile())
	if !apivalidation.ProfileNamesImage(effectiveProfile) {
		if wsName := task.GetSpec().GetWorkspace().GetName(); wsName != "" {
			return nil, status.Errorf(codes.InvalidArgument, "spec.profile: image or ateTemplate.name is required because workspace %q sets no spec.profile", wsName)
		}
		return nil, status.Errorf(codes.InvalidArgument, "spec.profile: image or ateTemplate.name is required because agent %q sets no workerProfile or workspace profile", agentName)
	}
	// A task gets its Gateway's rules when it is created, so the Gateway must
	// already exist. Under an Agent, omitting spec.gateway defaults to zero
	// egress, and any explicit Gateway must be a monotonic subset of the Agent's
	// ceiling gateway.
	gateway, err := s.validateTaskGatewayAgainstAgent(ctx, atespace, agent, task.GetSpec().GetGateway().GetName())
	if err != nil {
		return nil, err
	}

	task.Status = &v1alpha1.TaskStatus{}
	if len(task.Spec.Commands) > 0 {
		task.Status.ResolvedArgv = slices.Clone(task.Spec.Commands)
	}

	// New tasks start suspended.
	if err := s.taskManager.SuspendWithFallbackProfile(ctx, task, workspace, gateway, agentWorkerProfile); err != nil {
		slog.Error("provisioning task on substrate failed", "atespace", atespace, "task", taskName, "error", err)
		s.deleteFailedCreate(ctx, task)
		return nil, substrateError(err, "provisioning task on substrate")
	}
	// The task is stored, and so created, only now that its actor exists.
	now := timestamppb.New(s.now())
	task.Metadata.CreateTime = now
	task.Metadata.Uid = uuid.NewString()
	task.Metadata.UpdateTime = now
	if task.Spec.SessionId == "" {
		task.Spec.SessionId = task.Metadata.Uid
	}
	if err := s.saveTask(ctx, task); err != nil {
		s.deleteFailedCreate(ctx, task)
		return nil, status.Errorf(codes.Internal, "saving task: %v", err)
	}
	if agent != nil {
		if agent.Status == nil {
			agent.Status = &v1alpha1.AgentStatus{}
		}
		agent.Status.TotalTasks++
		if err := s.updateAgent(ctx, atespace, agentName, agent.Status); err != nil {
			s.deleteFailedCreate(ctx, task)
			_ = s.deleteStoredTask(context.WithoutCancel(ctx), atespace, taskName)
			return nil, status.Errorf(codes.Internal, "updating agent total_tasks: %v", err)
		}
	}

	// Report the actor as it is now, as GetTask would.
	s.applyActor(ctx, task)
	return task, nil
}

// deleteFailedCreate removes the actor of a task whose create failed. The
// request's context may already be done, so it does not bound the removal.
func (s *Server) deleteFailedCreate(ctx context.Context, task *v1alpha1.Task) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := s.taskManager.DeleteTask(ctx, task); err != nil {
		slog.Warn("could not remove the actor of a failed create", "atespace", task.GetMetadata().GetAtespace(), "task", task.GetMetadata().GetName(), "error", err)
	}
}

func (s *Server) DeleteTask(ctx context.Context, req *v1alpha1.DeleteTaskRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)

	task, unlock, err := s.lockStoredTask(ctx, atespace, req.Name)
	if err != nil {
		return nil, err
	}

	// Mark the task with delete_time while actor cleanup is in progress.
	if task.Metadata == nil {
		task.Metadata = &v1alpha1.ObjectMeta{Atespace: atespace, Name: req.Name}
	}
	if task.Metadata.DeleteTime == nil {
		task.Metadata.DeleteTime = timestamppb.New(s.now())
		if err := s.saveTask(ctx, task); err != nil {
			unlock()
			return nil, status.Errorf(codes.Internal, "updating task delete_time: %v", err)
		}
	}

	if !req.GetCascade() {
		defer unlock()
		if err := s.deleteTask(ctx, task); err != nil {
			return nil, err
		}
		return &emptypb.Empty{}, nil
	}

	// Release root lock before collecting and deleting descendants bottom-up
	// (leaves first) so we never hold two task locks in arbitrary order.
	unlock()

	descendants, err := s.collectDescendantsBottomUp(ctx, atespace, req.Name)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "collecting descendant tasks of %q: %v", req.Name, err)
	}
	for _, desc := range descendants {
		dName := desc.GetMetadata().GetName()
		dTask, dUnlock, err := s.lockStoredTask(ctx, atespace, dName)
		if status.Code(err) == codes.NotFound {
			continue
		}
		if err != nil {
			return nil, err
		}
		if dTask.Metadata.DeleteTime == nil {
			dTask.Metadata.DeleteTime = timestamppb.New(s.now())
			if err := s.saveTask(ctx, dTask); err != nil {
				dUnlock()
				return nil, status.Errorf(codes.Internal, "updating descendant task %q delete_time: %v", dName, err)
			}
		}
		delErr := s.deleteTask(ctx, dTask)
		dUnlock()
		if delErr != nil {
			return nil, delErr
		}
	}

	rootTask, rootUnlock, err := s.lockStoredTask(ctx, atespace, req.Name)
	if status.Code(err) == codes.NotFound {
		return &emptypb.Empty{}, nil
	}
	if err != nil {
		return nil, err
	}
	defer rootUnlock()
	if err := s.deleteTask(ctx, rootTask); err != nil {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// collectDescendantsBottomUp finds all transitive descendants of rootName in
// atespace and returns them ordered leaves-first.
func (s *Server) collectDescendantsBottomUp(ctx context.Context, atespace, rootName string) ([]*v1alpha1.Task, error) {
	all, err := s.listAllStoredTasks(ctx, atespace, store.TaskFilter{})
	if err != nil {
		return nil, err
	}
	childrenOf := make(map[string][]*v1alpha1.Task)
	for _, t := range all {
		if p := t.GetSpec().GetParentTask(); p != "" {
			childrenOf[p] = append(childrenOf[p], t)
		}
	}
	var descendants []*v1alpha1.Task
	visited := map[string]bool{rootName: true}
	queue := []string{rootName}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, child := range childrenOf[cur] {
			cName := child.GetMetadata().GetName()
			if visited[cName] {
				continue
			}
			visited[cName] = true
			descendants = append(descendants, child)
			queue = append(queue, cName)
		}
	}
	return sortTasksBottomUp(descendants), nil
}

func (s *Server) SuspendTask(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)

	task, unlock, err := s.lockStoredTask(ctx, atespace, req.Name)
	if err != nil {
		return nil, err
	}
	defer unlock()

	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	ws, err := s.fetchWorkspace(ctx, atespace, task)
	if err != nil {
		return nil, err
	}
	gw, err := s.fetchGateway(ctx, atespace, task)
	if err != nil {
		return nil, err
	}
	var workerProfile *v1alpha1.Profile
	if agentName := task.GetSpec().GetAgent(); agentName != "" {
		if ag, agErr := s.store.GetAgent(ctx, atespace, agentName); agErr == nil {
			workerProfile = ag.GetSpec().GetWorkerProfile()
		}
	}
	if err := s.taskManager.SuspendWithFallbackProfile(ctx, task, ws, gw, workerProfile); err != nil {
		return nil, substrateError(err, "suspending task on substrate")
	}
	if err := s.clearStoredTaskState(ctx, task); err != nil {
		return nil, err
	}

	// Report the actor as it is now, as GetTask would.
	s.applyActor(ctx, task)
	return task, nil
}

func (s *Server) ResumeTask(ctx context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)

	// Peek stored task to enforce global lock order (agent -> task) whenever
	// the task binds an Agent. Task.spec is immutable, so spec.agent cannot change.
	peek, err := s.getStoredTask(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting task: %v", err)
	}
	agentName := peek.GetSpec().GetAgent()
	if agentName != "" {
		agentUnlock, err := s.locker.Lock(ctx, "agent", atespace, agentName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking agent %s/%s: %v", atespace, agentName, err)
		}
		defer agentUnlock()
	}

	task, unlock, err := s.lockStoredTask(ctx, atespace, req.Name)
	if err != nil {
		return nil, err
	}
	defer unlock()

	// Guard against delete+recreate TOCTOU between unlocked peek and task lock.
	if task.GetSpec().GetAgent() != agentName {
		return nil, status.Errorf(codes.Aborted, "task %q agent binding changed concurrently; retry", req.Name)
	}

	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}

	// Fail closed on Task budget.
	if err := s.checkTaskBudgetLocked(ctx, task); err != nil {
		return nil, err
	}

	var (
		agent         *v1alpha1.Agent
		workerProfile *v1alpha1.Profile
	)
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
		// Fail closed on Agent budget.
		if err := s.checkAgentBudgetLocked(ctx, agent); err != nil {
			return nil, err
		}
		// Enforce Agent max_concurrent_tasks imperatively; fail closed on
		// Substrate GetActor errors, and return ResourceExhausted directly when
		// at capacity (never routed through substrateError / recordFailure).
		if maxConc := agent.GetSpec().GetBudget().GetMaxConcurrentTasks(); maxConc > 0 {
			activeOthers, err := s.countActiveTasksForAgent(ctx, atespace, agentName, req.Name, true)
			if err != nil {
				return nil, substrateError(err, "counting active tasks for agent "+agentName)
			}
			if activeOthers >= int(maxConc) {
				return nil, status.Errorf(codes.ResourceExhausted, "agent %q concurrency limit reached (%d/%d active tasks)", agentName, activeOthers, maxConc)
			}
		}
		workerProfile = agent.GetSpec().GetWorkerProfile()
	}

	ws, err := s.fetchWorkspace(ctx, atespace, task)
	if err != nil {
		return nil, err
	}
	gw, err := s.fetchGateway(ctx, atespace, task)
	if err != nil {
		return nil, err
	}
	if err := s.taskManager.ResumeWithFallbackProfile(ctx, task, ws, gw, workerProfile); err != nil {
		return nil, s.recordFailure(ctx, task, "resuming", err)
	}

	// Stamp Agent budget_deadline once on first resume if not yet set.
	if agent != nil && s.stampAgentBudgetDeadline(agent) {
		if err := s.updateAgent(ctx, atespace, agentName, agent.Status); err != nil {
			return nil, status.Errorf(codes.Internal, "updating agent budget deadline: %v", err)
		}
	}

	// Stamp Task budget_deadline once on first resume, capped by Agent's deadline.
	if task.Status.BudgetDeadline == nil {
		var deadline time.Time
		if maxWC := task.GetSpec().GetBudget().GetMaxWallClock(); maxWC != nil && maxWC.AsDuration() > 0 {
			deadline = s.now().Add(maxWC.AsDuration())
		}
		if agent != nil && agent.GetStatus().GetBudgetDeadline() != nil {
			agentDeadline := agent.GetStatus().GetBudgetDeadline().AsTime()
			if deadline.IsZero() || agentDeadline.Before(deadline) {
				deadline = agentDeadline
			}
		}
		if !deadline.IsZero() {
			task.Status.BudgetDeadline = timestamppb.New(deadline)
		}
	}

	if err := s.clearStoredTaskState(ctx, task); err != nil {
		return nil, err
	}

	// Report the actor as it is now, as GetTask would.
	s.applyActor(ctx, task)
	return task, nil
}

// clearStoredTaskState transitions task back to actor-derived status after a
// Substrate reconcile (SuspendTask or ResumeTask) succeeds:
//   - Clears metadata.delete_time if set by an earlier failed DeleteTask,
//     canceling that pending deletion.
//   - Resets status.state to UNSPECIFIED so subsequent reads derive the task's
//     state from its live Substrate actor rather than keeping a stored Queued
//     state.
//   - Persists the updated task or status, returning a gRPC Internal status
//     error if the store write fails.
func (s *Server) clearStoredTaskState(ctx context.Context, task *v1alpha1.Task) error {
	atespace, taskName := task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	task.Status.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
	task.Status = storedStatus(task.Status)
	if task.GetMetadata().GetDeleteTime() != nil {
		task.Metadata.DeleteTime = nil
		if err := s.saveTask(ctx, task); err != nil {
			return status.Errorf(codes.Internal, "clearing task delete_time: %v", err)
		}
		return nil
	}
	if err := s.updateTask(ctx, atespace, taskName, task.Status); err != nil {
		return status.Errorf(codes.Internal, "updating task status: %v", err)
	}
	return nil
}

// recordFailure stores the status of a task that could not be resumed: state
// Queued if err is a transient Substrate error, which a retry may fix, and no
// state otherwise. It returns the gRPC error for action.
func (s *Server) recordFailure(ctx context.Context, task *v1alpha1.Task, action string, err error) error {
	atespace, name := task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()
	slog.Error(action+" task on substrate failed", "atespace", atespace, "task", name, "error", err)
	state := v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
	if substrate.IsTransientError(err) {
		state = v1alpha1.TaskState_TASK_STATE_QUEUED
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	task.Status.State = state
	if uerr := s.updateTask(ctx, atespace, name, task.Status); uerr != nil {
		slog.Error("recording task failure", "atespace", atespace, "task", name, "state", state, "error", uerr)
	}
	return substrateError(err, action+" task on substrate")
}

// substrateError returns err from Substrate as a gRPC status error prefixed
// with msg: Unavailable if a retry may fix it (substrate.IsTransientError), and
// Internal otherwise.
func substrateError(err error, msg string) error {
	code := codes.Internal
	if substrate.IsTransientError(err) {
		code = codes.Unavailable
	}
	return status.Errorf(code, "%s: %v", msg, err)
}

// lockStoredTask takes the task's exclusive lock and loads its stored record.
// The caller must call unlock when err is nil. err is a gRPC status error.
func (s *Server) lockStoredTask(ctx context.Context, atespace, name string) (task *v1alpha1.Task, unlock func(), err error) {
	unlock, err = s.locker.Lock(ctx, "task", atespace, name)
	if err != nil {
		return nil, nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, name, err)
	}
	task, err = s.getStoredTask(ctx, atespace, name)
	if err != nil {
		unlock()
		if errors.Is(err, store.ErrNotFound) {
			return nil, nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", name, atespace)
		}
		return nil, nil, status.Errorf(codes.Internal, "getting task: %v", err)
	}
	return task, unlock, nil
}

// Task storage and Substrate.
//
// A task's actor on Agent Substrate is the source of truth for whether the task
// is running and whether it is healthy. The store keeps only what AX itself knows.
//
// Handlers never call s.store for tasks; they use the methods below. saveTask
// and updateTask drop the actor-owned status before writing. getTask and
// listTasks fill it in from Substrate.

// getStoredTask returns a task directly from the store without overlaying live
// actor status from Substrate.
func (s *Server) getStoredTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	return s.store.GetTask(ctx, atespace, name)
}

// getTask returns a task with its Substrate-owned status filled in.
func (s *Server) getTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error) {
	task, err := s.getStoredTask(ctx, atespace, name)
	if err != nil {
		return nil, err
	}
	s.applyActor(ctx, task)
	return task, nil
}

// listStoredTasks returns a filtered page of tasks directly from the store
// without overlaying live Substrate actor status.
func (s *Server) listStoredTasks(ctx context.Context, atespace string, filter store.TaskFilter, limit, offset int64) ([]*v1alpha1.Task, error) {
	return s.store.ListTasks(ctx, atespace, filter, limit, offset)
}

func (s *Server) saveTaskForkTag(ctx context.Context, atespace, taskName, tagName string) error {
	return s.store.SaveTaskForkTag(ctx, atespace, taskName, tagName)
}

func (s *Server) getTaskForkTag(ctx context.Context, atespace, taskName string) (string, error) {
	return s.store.GetTaskForkTag(ctx, atespace, taskName)
}

func (s *Server) deleteTaskForkTag(ctx context.Context, atespace, taskName string) error {
	return s.store.DeleteTaskForkTag(ctx, atespace, taskName)
}

func (s *Server) deleteStoredTask(ctx context.Context, atespace, name string) error {
	return s.store.DeleteTask(ctx, atespace, name)
}

// listTasks returns a filtered page of tasks with their Substrate-owned status
// filled in using bounded concurrent per-task GetActor calls (#520) rather than
// listing every actor in the atespace.
func (s *Server) listTasks(ctx context.Context, atespace string, filter store.TaskFilter, limit, offset int64) ([]*v1alpha1.Task, error) {
	tasks, err := s.store.ListTasks(ctx, atespace, filter, limit, offset)
	if err != nil {
		return tasks, err
	}
	results := s.fetchActorsBounded(ctx, tasks)
	for i, t := range tasks {
		setActorStatus(t, results[i].actor, results[i].err)
	}
	return tasks, nil
}

// saveTask stores task without its Substrate-owned status. task is not modified.
func (s *Server) saveTask(ctx context.Context, task *v1alpha1.Task) error {
	stored := proto.Clone(task).(*v1alpha1.Task)
	stored.Status = storedStatus(task.Status)
	return s.store.SaveTask(ctx, stored)
}

// updateTask stores a task's status without its Substrate-owned parts. st is
// not modified.
func (s *Server) updateTask(ctx context.Context, atespace, name string, st *v1alpha1.TaskStatus) error {
	return s.store.UpdateTaskStatus(ctx, atespace, name, storedStatus(st))
}

// storedStatus returns the part of a task's status that AX owns and stores. The
// actor name, actor UID, and (for states outside [v1alpha1.IsAXTaskState]) the
// state and Ready condition that follow from the actor's live state on Agent
// Substrate are dropped. st is not modified; a nil st returns an empty non-nil
// TaskStatus.
func storedStatus(st *v1alpha1.TaskStatus) *v1alpha1.TaskStatus {
	out := &v1alpha1.TaskStatus{}
	if st != nil {
		out = proto.Clone(st).(*v1alpha1.TaskStatus)
	}
	out.Actor = ""
	out.ActorUid = ""
	if !v1alpha1.IsAXTaskState(out.State) {
		out.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
		conds := out.Conditions[:0]
		for _, c := range out.Conditions {
			if c.GetType() != v1alpha1.ConditionReady {
				conds = append(conds, c)
			}
		}
		out.Conditions = conds
	}
	return out
}

// deleteTask removes a task's actor and templates from Substrate, then any
// temporary internal fork snapshot Tag (strictly AFTER actor deletion), then
// its record from the store. It returns a gRPC status error.
func (s *Server) deleteTask(ctx context.Context, task *v1alpha1.Task) error {
	atespace := task.GetMetadata().GetAtespace()
	name := task.GetMetadata().GetName()
	forkTag, tagErr := s.getTaskForkTag(ctx, atespace, name)
	if tagErr != nil && !errors.Is(tagErr, store.ErrNotFound) {
		return status.Errorf(codes.Internal, "looking up internal fork tag for task %s/%s: %v", atespace, name, tagErr)
	}
	if err := s.taskManager.DeleteTask(ctx, task); err != nil {
		if errors.Is(err, context.Canceled) {
			return status.Error(codes.Canceled, err.Error())
		}
		if errors.Is(err, context.DeadlineExceeded) {
			return status.Error(codes.DeadlineExceeded, err.Error())
		}
		if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
			return err
		}
		return status.Errorf(codes.Internal, "cleaning up substrate resources for task %s/%s: %v", atespace, name, err)
	}
	if forkTag != "" {
		cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
		defer cancel()
		if err := s.taskManager.DeleteForkTag(cleanCtx, atespace, forkTag); err != nil {
			slog.Warn("could not delete internal fork tag after actor deletion", "atespace", atespace, "task", name, "tag", forkTag, "error", err)
		}
		if err := s.deleteTaskForkTag(cleanCtx, atespace, name); err != nil {
			slog.Warn("could not remove internal fork tag record", "atespace", atespace, "task", name, "error", err)
		}
	}
	if err := s.store.DeleteTask(ctx, atespace, name); err != nil {
		return status.Errorf(codes.Internal, "deleting task record: %v", err)
	}
	return nil
}

// applyActor fills in the Substrate-owned status of task from its actor.
func (s *Server) applyActor(ctx context.Context, task *v1alpha1.Task) {
	actor, err := s.substrate.GetActor(ctx, task.GetMetadata().GetAtespace(), task.GetMetadata().GetName())
	if status.Code(err) == codes.NotFound {
		actor, err = nil, nil
	}
	setActorStatus(task, actor, err)
}

// setActorStatus overlays the actor's state on the task's status: actor name,
// actorUID, and, unless the state is one of AX's own or deletion is in progress,
// the state and Ready condition. actor is nil when the task has no actor; err is
// set when the actor could not be looked up, in which case the state and Ready
// condition are left empty.
func setActorStatus(task *v1alpha1.Task, actor *ateapipb.Actor, err error) {
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	st := task.Status
	st.Actor = ""
	st.ActorUid = ""
	terminating := task.GetMetadata().GetDeleteTime() != nil

	switch {
	case err != nil:
		slog.Warn("could not read task actor", "atespace", task.GetMetadata().GetAtespace(), "task", task.GetMetadata().GetName(), "error", err)
		if terminating {
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		if !v1alpha1.IsAXTaskState(st.State) {
			st.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
		}
	case actor == nil:
		if terminating {
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		// A task is stored only once its actor exists, so a missing actor was
		// removed outside AX.
		if !v1alpha1.IsAXTaskState(st.State) {
			st.State = v1alpha1.TaskState_TASK_STATE_UNSPECIFIED
			setReady(task, "False", v1alpha1.ReasonActorNotFound, "The task's actor no longer exists on Substrate")
		}
	default:
		st.Actor = actor.GetMetadata().GetName()
		st.ActorUid = actor.GetMetadata().GetUid()
		if terminating {
			if !v1alpha1.IsAXTaskState(st.State) {
				st.State, _ = actorTaskState(actor.GetStatus().GetState())
			}
			setReady(task, "False", v1alpha1.ReasonTerminating, "Task is being deleted")
			return
		}
		if v1alpha1.IsAXTaskState(st.State) {
			return
		}
		actorState := actor.GetStatus().GetState()
		taskState, readyReason := actorTaskState(actorState)
		st.State = taskState
		switch readyReason {
		case v1alpha1.ReasonTaskRunning:
			if conditionTrue(task, v1alpha1.ConditionWorkspaceReady) {
				setReady(task, "True", v1alpha1.ReasonTaskRunning, "Task is running and its workspace is ready")
			} else {
				setReady(task, "False", v1alpha1.ReasonWorkspaceInitializing, "Waiting for workspace setup to complete")
			}
		case v1alpha1.ReasonUnknown:
			setReady(task, "Unknown", v1alpha1.ReasonUnknown, "Actor is in state "+actorState.String())
		default:
			message := actor.GetStatus().GetCrash().GetMessage()
			if message == "" {
				message = "Actor is " + strings.ToLower(strings.TrimPrefix(actorState.String(), "ACTOR_STATE_"))
			}
			setReady(task, "False", readyReason, message)
		}
	}
}

// actorTaskState maps an actor's state to the task's TaskState, which has the
// same name, and the Ready condition reason.
func actorTaskState(state ateapipb.ActorState) (v1alpha1.TaskState, string) {
	switch state {
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
		return v1alpha1.TaskState_TASK_STATE_RUNNING, v1alpha1.ReasonTaskRunning
	case ateapipb.ActorState_ACTOR_STATE_RESUMING:
		return v1alpha1.TaskState_TASK_STATE_RESUMING, v1alpha1.ReasonResuming
	case ateapipb.ActorState_ACTOR_STATE_REVERTING:
		return v1alpha1.TaskState_TASK_STATE_REVERTING, v1alpha1.ReasonResuming
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDING:
		return v1alpha1.TaskState_TASK_STATE_SUSPENDING, v1alpha1.ReasonSuspending
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		return v1alpha1.TaskState_TASK_STATE_SUSPENDED, v1alpha1.ReasonSuspended
	case ateapipb.ActorState_ACTOR_STATE_CRASHED:
		return v1alpha1.TaskState_TASK_STATE_CRASHED, v1alpha1.ReasonSandboxCrashed
	case ateapipb.ActorState_ACTOR_STATE_DELETING:
		return v1alpha1.TaskState_TASK_STATE_DELETING, v1alpha1.ReasonTerminating
	default:
		return v1alpha1.TaskState_TASK_STATE_UNSPECIFIED, v1alpha1.ReasonUnknown
	}
}

// conditionTrue reports whether the task has the given condition with status
// True.
func conditionTrue(task *v1alpha1.Task, condType string) bool {
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == condType {
			return c.GetStatus() == "True"
		}
	}
	return false
}

// setReady sets the task's Ready condition. Its update time changes only when
// the condition does, so that repeated reads report a stable timestamp.
func setReady(task *v1alpha1.Task, condStatus, reason, message string) {
	for _, c := range task.Status.Conditions {
		if c.GetType() != v1alpha1.ConditionReady {
			continue
		}
		if c.Status != condStatus || c.Reason != reason || c.Message != message {
			c.Status, c.Reason, c.Message = condStatus, reason, message
			c.UpdateTime = timestamppb.Now()
		}
		return
	}
	task.Status.Conditions = append(task.Status.Conditions, &v1alpha1.Condition{
		Type:       v1alpha1.ConditionReady,
		Status:     condStatus,
		Reason:     reason,
		Message:    message,
		UpdateTime: timestamppb.Now(),
	})
}

// fetchWorkspace loads the Workspace the task binds, or nil when the task
// binds none or the Workspace does not exist.
func (s *Server) fetchWorkspace(ctx context.Context, atespace string, task *v1alpha1.Task) (*v1alpha1.Workspace, error) {
	name := task.GetSpec().GetWorkspace().GetName()
	if name == "" {
		return nil, nil
	}
	ws, err := s.store.GetWorkspace(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting workspace %q: %v", name, err)
	}
	return ws, nil
}

// fetchGateway loads the Gateway the task binds, or nil when the task binds
// none or the Gateway does not exist.
func (s *Server) fetchGateway(ctx context.Context, atespace string, task *v1alpha1.Task) (*v1alpha1.Gateway, error) {
	name := task.GetSpec().GetGateway().GetName()
	if name == "" {
		return nil, nil
	}
	gw, err := s.store.GetGateway(ctx, atespace, name)
	if errors.Is(err, store.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting gateway %q: %v", name, err)
	}
	return gw, nil
}

// --- Models ---

func (s *Server) GetModel(ctx context.Context, req *v1alpha1.GetModelRequest) (*v1alpha1.Model, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	model, err := s.store.GetModel(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "model %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting model: %v", err)
	}
	return model, nil
}

func (s *Server) ListModels(ctx context.Context, req *v1alpha1.ListModelsRequest) (*v1alpha1.ListModelsResponse, error) {
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	models, err := s.store.ListModels(ctx, atespace)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing models: %v", err)
	}
	// The store returns every model; the page starts at offset.
	models, next := pageOf(models[min(offset, int64(len(models))):], atespace, offset, size)
	return &v1alpha1.ListModelsResponse{Models: models, NextPageToken: next}, nil
}

func (s *Server) UpdateModel(ctx context.Context, req *v1alpha1.UpdateModelRequest) (*v1alpha1.Model, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "model required")
	}
	// Validate the request, including the object within it.
	if errs := apivalidation.ValidateUpdateModelRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := atespaceOrDefault(req.Model.GetMetadata().GetAtespace())
	existing, err := s.store.GetModel(ctx, atespace, req.Model.GetMetadata().GetName())
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "getting model: %v", err)
	}
	req.Model.Metadata = defaultMetadata(req.Model.Metadata, existing.GetMetadata())

	// A Model has no Substrate side effects to serialize, so it is not locked.
	if err := s.store.SaveModel(ctx, req.Model); err != nil {
		return nil, status.Errorf(codes.Internal, "saving model: %v", err)
	}
	return req.Model, nil
}

func (s *Server) DeleteModel(ctx context.Context, req *v1alpha1.DeleteModelRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	modelName := req.Name

	if err := s.store.DeleteModel(ctx, atespace, modelName); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "model %q not found in atespace %q", modelName, atespace)
		}
		return nil, status.Errorf(codes.Internal, "deleting model: %v", err)
	}
	return &emptypb.Empty{}, nil
}

// defaultMetadata fills in the server-assigned fields of meta for a resource
// whose stored metadata is prev, or nil if it is new.
func defaultMetadata(meta, prev *v1alpha1.ObjectMeta) *v1alpha1.ObjectMeta {
	if meta == nil {
		meta = &v1alpha1.ObjectMeta{}
	}
	meta.Atespace = atespaceOrDefault(meta.Atespace)
	// metadata.uid and the timestamps are server-assigned; always ignore any
	// client-supplied value, preserving prev's uid and createTime on updates
	// and assigning fresh ones on creates.
	if prev.GetUid() != "" {
		meta.Uid = prev.GetUid()
	} else {
		meta.Uid = uuid.NewString()
	}
	now := timestamppb.Now()
	if prev.GetCreateTime() != nil {
		meta.CreateTime = prev.GetCreateTime()
	} else {
		meta.CreateTime = now
	}
	meta.UpdateTime, meta.DeleteTime = now, nil
	return meta
}

// atespaceOrDefault returns atespace, or v1alpha1.DefaultAtespace if it is
// empty.
func atespaceOrDefault(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

// List pagination.
//
// The stores page by offset, so a page token carries the offset its page
// starts at and the atespace it was issued for.

const (
	defaultPageSize = 50
	maxPageSize     = 1000
)

type pageToken struct {
	Atespace string `json:"atespace"`
	Offset   int64  `json:"offset"`
}

// pageStart returns the offset and size of the page a List request asks for.
// An unset page size is defaultPageSize, and one above maxPageSize is coerced
// down to it.
func pageStart(atespace string, pageSize int32, token string) (offset, size int64, err error) {
	if pageSize < 0 {
		return 0, 0, status.Error(codes.InvalidArgument, "page_size must not be negative")
	}
	size = min(int64(pageSize), maxPageSize)
	if size == 0 {
		size = defaultPageSize
	}
	if token == "" {
		return 0, size, nil
	}
	var t pageToken
	err = json.NewDecoder(base64.NewDecoder(base64.RawURLEncoding, strings.NewReader(token))).Decode(&t)
	if err != nil || t.Atespace != atespace || t.Offset < 0 {
		return 0, 0, status.Error(codes.InvalidArgument, "invalid page_token")
	}
	return t.Offset, size, nil
}

// pageOf returns the first size of items, which start at offset, and the token
// of the page after them if there is one.
func pageOf[T any](items []T, atespace string, offset, size int64) ([]T, string) {
	if int64(len(items)) <= size {
		return items, ""
	}
	data, _ := json.Marshal(pageToken{Atespace: atespace, Offset: offset + size})
	return items[:size], base64.RawURLEncoding.EncodeToString(data)
}
