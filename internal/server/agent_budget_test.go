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
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/server"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// createBudget creates a Budget of tokens in the default atespace.
func (f *agentFixture) createBudget(t *testing.T, name string, tokens int64) {
	t.Helper()
	_, err := f.srv.CreateBudget(testContext(t), &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: name},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: tokens}},
	}})
	if err != nil {
		t.Fatalf("CreateBudget(%s): %v", name, err)
	}
}

// taskCondition returns the status and reason of a condition of the task, as
// "<status>/<reason>", or "" when the task does not have it.
func (f *agentFixture) taskCondition(t *testing.T, task, condType string) string {
	t.Helper()
	got, err := f.srv.GetTask(testContext(t), &v1alpha1.GetTaskRequest{Name: task})
	if err != nil {
		t.Fatalf("GetTask(%s): %v", task, err)
	}
	for _, c := range got.GetStatus().GetConditions() {
		if c.GetType() == condType {
			return c.GetStatus() + "/" + c.GetReason()
		}
	}
	return ""
}

// eventually waits for cond, and fails the test if it does not hold in time.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestAgentService_SessionBudget(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	f.agents.tokensPerInput = 600
	f.createBudget(t, "team", 1000)
	ctx := testContext(t)
	taskName := server.SessionTaskPrefix + testSessionID
	send := func() error {
		_, err := f.client.Send(ctx, &v1alpha1.SendRequest{SessionId: testSessionID, Input: &v1alpha1.InputEvent{Text: "work"}})
		return err
	}
	tokens := func() int64 {
		usage, err := f.srv.GetTaskUsage(ctx, &v1alpha1.GetTaskUsageRequest{Name: taskName})
		if err != nil {
			t.Fatalf("GetTaskUsage: %v", err)
		}
		return usage.GetUsage()[v1alpha1.BudgetUnitTokens]
	}

	// The session's new task binds the budgets of the request, and the
	// session's agent is what measures its usage.
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		SessionId: testSessionID,
		Budgets:   []*v1alpha1.BudgetRef{{Name: "team"}},
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	task, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: taskName})
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got := task.GetSpec().GetBudgets(); len(got) != 1 || got[0].GetName() != "team" {
		t.Fatalf("the task binds budgets %v, want team", got)
	}
	if got := f.taskCondition(t, taskName, v1alpha1.ConditionMeteringActive); got != "True/AgentService" {
		t.Errorf("MeteringActive = %q, want True/AgentService", got)
	}
	if got := f.taskCondition(t, taskName, v1alpha1.ConditionBudgetSatisfied); got != "True/WithinLimits" {
		t.Errorf("BudgetSatisfied = %q, want True/WithinLimits", got)
	}

	// An input within the Budget is counted.
	if err := send(); err != nil {
		t.Fatalf("Send: %v", err)
	}
	eventually(t, "the first input's 600 tokens", func() bool { return tokens() == 600 })

	// The input that exhausts the Budget gets the task suspended.
	if err := send(); err != nil {
		t.Fatalf("Send: %v", err)
	}
	eventually(t, "the task to be suspended", func() bool {
		state, _ := f.actorState(testSessionID)
		return state == ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	})
	eventually(t, "BudgetSatisfied to be False", func() bool {
		return f.taskCondition(t, taskName, v1alpha1.ConditionBudgetSatisfied) == "False/BudgetExhausted"
	})
	if got := tokens(); got != 1200 {
		t.Errorf("usage = %d tokens, want 1200", got)
	}

	// An exhausted Budget fails Send, which leaves the task suspended.
	err = send()
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `budget "team" is exhausted`) {
		t.Fatalf("Send with an exhausted budget = %v, want FailedPrecondition naming the budget", err)
	}
	if state, _ := f.actorState(testSessionID); state != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state = %v, want SUSPENDED", state)
	}

	// Raising the limit does not resume the task. The next input does.
	if _, err := f.srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "team"},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 5000}},
	}}); err != nil {
		t.Fatalf("UpdateBudget: %v", err)
	}
	if state, _ := f.actorState(testSessionID); state != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state after the top-up = %v, want SUSPENDED", state)
	}
	if got := f.taskCondition(t, taskName, v1alpha1.ConditionBudgetSatisfied); got != "True/WithinLimits" {
		t.Errorf("BudgetSatisfied after the top-up = %q, want True/WithinLimits", got)
	}
	if err := send(); err != nil {
		t.Fatalf("Send after the top-up: %v", err)
	}
	if state, _ := f.actorState(testSessionID); state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("actor state after Send = %v, want RUNNING", state)
	}
	eventually(t, "the third input's tokens", func() bool { return tokens() == 1800 })

	// The Budget's tasks can be listed.
	tasks, err := f.srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{Budget: "team"})
	if err != nil || len(tasks.GetTasks()) != 1 || tasks.GetTasks()[0].GetMetadata().GetName() != taskName {
		t.Errorf("ListTasks(budget=team) = %v, %v; want the session's task", resourceNames(tasks.GetTasks()), err)
	}
}

func TestAgentService_StreamEventsEndsWhenBudgetIsExhausted(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	f.agents.tokensPerInput = 600
	// The budget controller may still follow the session's events when the
	// streams break, so there is an error for its stream too.
	f.agents.streamBreaks = make(chan error, 2)
	f.createBudget(t, "team", 1000)
	ctx := testContext(t)
	send := func() {
		t.Helper()
		if _, err := f.client.Send(ctx, &v1alpha1.SendRequest{SessionId: testSessionID, Input: &v1alpha1.InputEvent{Text: "work"}}); err != nil {
			t.Fatalf("Send: %v", err)
		}
	}
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{
		SessionId: testSessionID,
		Budgets:   []*v1alpha1.BudgetRef{{Name: "team"}},
	}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	stream, err := f.client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: testSessionID})
	if err != nil {
		t.Fatal(err)
	}
	// The stream has reached the agent once it delivers an event of the
	// first input, which is within the Budget.
	send()
	if _, err := stream.Recv(); err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}

	// The second input exhausts the Budget, and the task is suspended under
	// the stream.
	send()
	eventually(t, "the task to be suspended", func() bool {
		state, _ := f.actorState(testSessionID)
		return state == ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	})
	broken := status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR")
	f.agents.streamBreaks <- broken
	f.agents.streamBreaks <- broken
	for err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `budget "team" is exhausted`) {
		t.Fatalf("StreamEvents ended with %v, want FailedPrecondition naming the budget", err)
	}
}

func TestAgentService_SessionBudgetErrors(t *testing.T) {
	ctx := testContext(t)
	budgets := []*v1alpha1.BudgetRef{{Name: "team"}}

	t.Run("no such budget", func(t *testing.T) {
		f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
		_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID, Budgets: budgets})
		if status.Code(err) != codes.NotFound {
			t.Fatalf("CreateSession = %v, want NotFound", err)
		}
		if _, ok := f.actorState(testSessionID); ok {
			t.Error("the session's task has an actor")
		}
	})
	t.Run("exhausted budget", func(t *testing.T) {
		f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
		f.createBudget(t, "team", 0)
		_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID, Budgets: budgets})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CreateSession = %v, want FailedPrecondition", err)
		}
	})
	t.Run("no agent image", func(t *testing.T) {
		f := newAgentFixture(t, server.AgentServiceOptions{})
		f.createBudget(t, "team", 1000)
		_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID, Budgets: budgets})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("CreateSession = %v, want FailedPrecondition", err)
		}
		if len(f.inProcess.created) != 0 {
			t.Errorf("the in-process agent created sessions %v, want none", f.inProcess.created)
		}
	})
	t.Run("budgets and a task", func(t *testing.T) {
		f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
		_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{TaskName: "agent", Budgets: budgets})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("CreateSession = %v, want InvalidArgument", err)
		}
	})
}

func TestAgentService_SessionInExistingTask(t *testing.T) {
	// The task is the user's own, so the session needs no default agent image.
	f := newAgentFixture(t, server.AgentServiceOptions{})
	f.agents.tokensPerInput = 600
	f.createBudget(t, "team", 1000)
	ctx := testContext(t)
	createTask := func(name string, spec *v1alpha1.TaskSpec) {
		t.Helper()
		spec.Profile = &v1alpha1.Profile{Image: testAgentImage}
		if _, err := f.srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: name},
			Spec:     spec,
		}}); err != nil {
			t.Fatalf("CreateTask(%s): %v", name, err)
		}
	}
	createTask("agent", &v1alpha1.TaskSpec{SessionId: testSessionID, Budgets: []*v1alpha1.BudgetRef{{Name: "team"}}})
	createTask("no-budget", &v1alpha1.TaskSpec{})
	createTask("named-session", &v1alpha1.TaskSpec{SessionId: "nightly", Budgets: []*v1alpha1.BudgetRef{{Name: "team"}}})

	for _, tt := range []struct {
		name string
		req  *v1alpha1.CreateSessionRequest
		want codes.Code
	}{
		{name: "no such task", req: &v1alpha1.CreateSessionRequest{TaskName: "missing"}, want: codes.NotFound},
		{name: "a task without budgets", req: &v1alpha1.CreateSessionRequest{TaskName: "no-budget"}, want: codes.FailedPrecondition},
		{name: "a task whose session ID is no UUID", req: &v1alpha1.CreateSessionRequest{TaskName: "named-session"}, want: codes.FailedPrecondition},
		{name: "another session ID than the task's", req: &v1alpha1.CreateSessionRequest{TaskName: "agent", SessionId: "00000000-0000-4000-8000-000000000000"}, want: codes.InvalidArgument},
	} {
		if _, err := f.client.CreateSession(ctx, tt.req); status.Code(err) != tt.want {
			t.Errorf("CreateSession in %s = %v, want %v", tt.name, err, tt.want)
		}
	}
	// A task without a session is not measured, and no session is found in it.
	if got := f.taskCondition(t, "agent", v1alpha1.ConditionMeteringActive); got != "False/UnmeteredTask" {
		t.Errorf("MeteringActive before the session = %q, want False/UnmeteredTask", got)
	}
	if _, err := f.client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSession before the session = %v, want NotFound", err)
	}

	// The session takes the task's session ID, and the task is resumed for it.
	sess, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{TaskName: "agent"})
	if err != nil {
		t.Fatalf("CreateSession in a task: %v", err)
	}
	if sess.GetId() != testSessionID {
		t.Fatalf("session ID = %q, want the task's %q", sess.GetId(), testSessionID)
	}
	if actor, ok := f.sub.Actor("default", "agent"); !ok || actor.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("the task's actor = %v, want it running", actor.GetStatus())
	}
	if got := f.taskCondition(t, "agent", v1alpha1.ConditionMeteringActive); got != "True/AgentService" {
		t.Errorf("MeteringActive = %q, want True/AgentService", got)
	}

	// The session's requests go to the task, and its usage counts.
	if _, err := f.client.Send(ctx, &v1alpha1.SendRequest{SessionId: testSessionID, Input: &v1alpha1.InputEvent{Text: "work"}}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	eventually(t, "the input's 600 tokens", func() bool {
		usage, err := f.srv.GetTaskUsage(ctx, &v1alpha1.GetTaskUsageRequest{Name: "agent"})
		return err == nil && usage.GetUsage()[v1alpha1.BudgetUnitTokens] == 600
	})

	// Deleting the session leaves the task, unmeasured again.
	if _, err := f.client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: "agent"}); err != nil {
		t.Fatalf("GetTask after DeleteSession: %v", err)
	}
	if got := f.taskCondition(t, "agent", v1alpha1.ConditionMeteringActive); got != "False/UnmeteredTask" {
		t.Errorf("MeteringActive after DeleteSession = %q, want False/UnmeteredTask", got)
	}
	if _, err := f.client.GetSession(context.Background(), &v1alpha1.GetSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSession after DeleteSession = %v, want NotFound", err)
	}
}
