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

	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

// Sessions and budgets.
//
// The agent of a session reports its usage in the session's events. When the
// session's task binds budgets, the budget controller follows those events
// and counts the usage against the budgets. The task's stored MeteringActive
// condition records that a session runs in it: the controller follows a task
// again after a resume only if it has one, and a session in a task that
// CreateSessionRequest.task_name named is found by it.

// createSessionInTask creates the session of req in the task that
// req.task_name names. The task must bind budgets and run an agent, and the
// session's ID is the task's spec.sessionId.
func (a *AgentService) createSessionInTask(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	ns := atespaceOrDefault(req.GetAtespace())
	task, err := a.server.getStoredTask(ctx, ns, req.GetTaskName())
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", req.GetTaskName(), ns)
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting task %q: %v", req.GetTaskName(), err)
	}
	t := sessionTaskOf(task, false)
	if !t.budgeted {
		return nil, status.Errorf(codes.FailedPrecondition, "task %q binds no budgets; leave task_name empty to run the session in a task of its own", t.name)
	}
	// The agent knows the session by the canonical form of its ID.
	if id, err := uuid.Parse(t.sessionID); err != nil || id.String() != t.sessionID {
		return nil, status.Errorf(codes.FailedPrecondition, "task %q has spec.sessionId %q, and the ID of a session is a lowercase UUID", t.name, t.sessionID)
	}
	if want := req.GetSessionId(); want != "" {
		if id, err := uuid.Parse(want); err != nil || id.String() != t.sessionID {
			return nil, status.Errorf(codes.InvalidArgument, "session_id: must be empty or %s, the spec.sessionId of task %q", t.sessionID, t.name)
		}
	}
	if err := a.checkBudgets(ctx, "create a session in", t); err != nil {
		return nil, err
	}
	sess, err := a.startSession(ctx, t)
	if err != nil {
		// The agent has no session, unless it says that it has this one.
		if status.Code(err) != codes.AlreadyExists {
			a.clearMetered(context.WithoutCancel(ctx), t)
		}
		return nil, err
	}
	return sess, nil
}

// deleteSessionInTask closes the session in the agent of t, a task that
// CreateSessionRequest.task_name named, and leaves the task.
func (a *AgentService) deleteSessionInTask(ctx context.Context, t sessionTask) (*emptypb.Empty, error) {
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return nil, err
	}
	if _, err := a.opts.Agents.DeleteSession(agentCtx, &v1alpha1.DeleteSessionRequest{Atespace: t.atespace, SessionId: t.sessionID}); err != nil {
		return nil, err
	}
	if a.server.budgetCtrl != nil {
		a.server.budgetCtrl.StopWatchingTask(t.atespace, t.uid)
	}
	a.clearMetered(ctx, t)
	return &emptypb.Empty{}, nil
}

// checkBudgets fails with FAILED_PRECONDITION when a Budget of the task of t
// is exhausted. action completes "cannot ... task".
func (a *AgentService) checkBudgets(ctx context.Context, action string, t sessionTask) error {
	if !t.budgeted {
		return nil
	}
	budgets, err := a.server.store.ListBudgetsForTask(ctx, t.atespace, t.uid)
	if err != nil {
		return status.Errorf(codes.Internal, "listing the budgets of task %q: %v", t.name, err)
	}
	for _, b := range budgets {
		if isBudgetExhausted(b) {
			return formatBudgetExhaustedError(action, t.name, b)
		}
	}
	return nil
}

// setMetered records on the task of t, if it binds budgets, that the agent of
// a session reports its usage.
func (a *AgentService) setMetered(ctx context.Context, t sessionTask) error {
	if !t.budgeted {
		return nil
	}
	err := a.server.store.UpsertTaskCondition(ctx, t.atespace, t.name, &v1alpha1.Condition{
		Type:    v1alpha1.ConditionMeteringActive,
		Status:  "True",
		Reason:  v1alpha1.ReasonAgentService,
		Message: "The agent of session " + t.sessionID + " reports the task's usage",
	})
	if err != nil {
		return status.Errorf(codes.Internal, "recording the session of task %q: %v", t.name, err)
	}
	return nil
}

// clearMetered undoes setMetered.
func (a *AgentService) clearMetered(ctx context.Context, t sessionTask) {
	if !t.budgeted {
		return
	}
	if err := a.server.store.RemoveTaskCondition(ctx, t.atespace, t.name, v1alpha1.ConditionMeteringActive); err != nil && !errors.Is(err, store.ErrNotFound) {
		slog.WarnContext(ctx, "could not clear the MeteringActive condition", "atespace", t.atespace, "task", t.name, "error", err)
	}
}

// watch makes the budget controller follow the events of the session of t,
// if its task binds budgets. The task must be running.
func (a *AgentService) watch(ctx context.Context, t sessionTask) {
	if t.budgeted && a.server.budgetCtrl != nil {
		a.server.budgetCtrl.EnsureWatchingTask(ctx, t.atespace, t.name, t.uid, t.sessionID)
	}
}

// TaskAgentDialer returns the budget controller's way to the agent of a task:
// agents, a client on a controller.DialActors connection, with every call
// going to the task.
func TaskAgentDialer(agents v1alpha1.AgentServiceClient) budget.AgentDialer {
	return func(_ context.Context, atespace, task string) (budget.AgentEvents, func(), error) {
		return taskEvents{agents: agents, atespace: atespace, task: task}, func() {}, nil
	}
}

// taskEvents follows the events of the agent of one task.
type taskEvents struct {
	agents         v1alpha1.AgentServiceClient
	atespace, task string
}

func (e taskEvents) StreamEvents(ctx context.Context, req *v1alpha1.StreamEventsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[v1alpha1.Event], error) {
	return e.agents.StreamEvents(controller.WithActor(ctx, e.atespace, e.task), req, opts...)
}
