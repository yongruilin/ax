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
	"sync"
	"testing"

	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// budgetLockTracker wraps a lock.Locker and counts currently held budget locks
// so tests can verify no budget lock is held across Substrate RPCs.
type budgetLockTracker struct {
	inner       lock.Locker
	mu          sync.Mutex
	heldBudgets int
}

func newBudgetLockTracker() *budgetLockTracker {
	return &budgetLockTracker{inner: lock.NewMemoryLocker()}
}

func (t *budgetLockTracker) Lock(ctx context.Context, kind, atespace, name string) (func(), error) {
	u, err := t.inner.Lock(ctx, kind, atespace, name)
	if err != nil {
		return nil, err
	}
	if kind == "budget" {
		t.mu.Lock()
		t.heldBudgets++
		t.mu.Unlock()
	}
	return func() {
		if kind == "budget" {
			t.mu.Lock()
			t.heldBudgets--
			t.mu.Unlock()
		}
		u()
	}, nil
}

func (t *budgetLockTracker) RLock(ctx context.Context, kind, atespace, name string) (func(), error) {
	u, err := t.inner.RLock(ctx, kind, atespace, name)
	if err != nil {
		return nil, err
	}
	if kind == "budget" {
		t.mu.Lock()
		t.heldBudgets++
		t.mu.Unlock()
	}
	return func() {
		if kind == "budget" {
			t.mu.Lock()
			t.heldBudgets--
			t.mu.Unlock()
		}
		u()
	}, nil
}

func (t *budgetLockTracker) held() int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.heldBudgets
}

func TestBudgetCRUDAndValidation(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	// Create valid budget; client-supplied status must be ignored.
	created, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b1", Atespace: "default"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    5000,
				v1alpha1.BudgetUnitToolCalls: 3,
			}},
			Status: &v1alpha1.BudgetStatus{State: v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED},
		},
	})
	if err != nil {
		t.Fatalf("CreateBudget(b1): %v", err)
	}
	if created.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("b1 state = %v, want ACTIVE", created.GetStatus().GetState())
	}
	if created.GetMetadata().GetUid() == "" || created.GetMetadata().GetCreateTime() == nil {
		t.Fatalf("b1 missing server-assigned metadata: %+v", created.GetMetadata())
	}

	// Duplicate returns AlreadyExists.
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b1", Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 100}},
		},
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate CreateBudget code = %v, want AlreadyExists (err=%v)", status.Code(err), err)
	}

	// Negative limit returns InvalidArgument.
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-neg", Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: -1}},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("negative limit CreateBudget code = %v, want InvalidArgument (err=%v)", status.Code(err), err)
	}

	// Valid domain-prefixed custom unit not configured on cluster returns FailedPrecondition.
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-custom", Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{"example.com/inference_cost_micros": 1000}},
		},
	}); status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "not configured on this cluster") {
		t.Fatalf("unconfigured custom unit CreateBudget = %v, want FailedPrecondition", err)
	}

	// Create a second budget to test pagination in ListBudgets.
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b2", Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 9000}},
		},
	}); err != nil {
		t.Fatalf("CreateBudget(b2): %v", err)
	}

	page1, err := srv.ListBudgets(ctx, &v1alpha1.ListBudgetsRequest{Atespace: "default", PageSize: 1})
	if err != nil || len(page1.GetBudgets()) != 1 || page1.GetNextPageToken() == "" {
		t.Fatalf("ListBudgets page 1 = %+v, err=%v", page1, err)
	}
	page2, err := srv.ListBudgets(ctx, &v1alpha1.ListBudgetsRequest{Atespace: "default", PageSize: 1, PageToken: page1.GetNextPageToken()})
	if err != nil || len(page2.GetBudgets()) != 1 || page2.GetNextPageToken() != "" {
		t.Fatalf("ListBudgets page 2 = %+v, err=%v", page2, err)
	}

	if _, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetBudget(missing) code = %v, want NotFound", status.Code(err))
	}
	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "missing"}); status.Code(err) != codes.NotFound {
		t.Fatalf("DeleteBudget(missing) code = %v, want NotFound", status.Code(err))
	}
}

func TestBudgetEndToEndLifecycleAllRFCScenarios(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	locker := newBudgetLockTracker()
	sub := substratetest.NewServer(t)
	tm := newTestTaskManager(sub)

	budgetCtrl := budget.NewController(st, locker, sub.Client())
	t.Cleanup(func() { _ = budgetCtrl.Shutdown(context.Background()) })

	srv := server.NewServer(st, tm, server.Options{
		Locker:           locker,
		BudgetController: budgetCtrl,
	})

	// 1. Create tight budget + zero-limit exhausted budget.
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "llm-demo-budget", Atespace: "default"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    5000,
				v1alpha1.BudgetUnitToolCalls: 3,
			}},
		},
	}); err != nil {
		t.Fatalf("CreateBudget(llm-demo-budget): %v", err)
	}
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "zero-budget", Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 0}},
		},
	}); err != nil {
		t.Fatalf("CreateBudget(zero-budget): %v", err)
	}

	// 2. Fail-fast on CreateTask with missing or exhausted budget leaks zero actors.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "orphan-missing", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "alpine"},
			Budgets: []*v1alpha1.BudgetRef{{Name: "does-not-exist"}},
		},
	}}); status.Code(err) != codes.NotFound {
		t.Fatalf("CreateTask(missing budget) code = %v, want NotFound (err=%v)", status.Code(err), err)
	}
	if _, ok := sub.Actor("default", "orphan-missing"); ok {
		t.Fatalf("orphan Substrate actor created for task with missing budget")
	}

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "orphan-exhausted", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "alpine"},
			Budgets: []*v1alpha1.BudgetRef{{Name: "zero-budget"}},
		},
	}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CreateTask(exhausted budget) code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}
	if _, ok := sub.Actor("default", "orphan-exhausted"); ok {
		t.Fatalf("orphan Substrate actor created for task with exhausted budget")
	}

	// Create and resume agent-1 bound to llm-demo-budget.
	t1, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-1", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "alpine"},
			Budgets: []*v1alpha1.BudgetRef{{Name: "llm-demo-budget"}},
		},
	}})
	if err != nil {
		t.Fatalf("CreateTask(agent-1): %v", err)
	}
	if locker.held() != 0 {
		t.Fatalf("budget locks leaked after CreateTask: %d", locker.held())
	}

	// DeleteBudget fails FailedPrecondition while agent-1 is active.
	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "llm-demo-budget"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("DeleteBudget(in-use) code = %v, want FailedPrecondition (err=%v)", status.Code(err), err)
	}

	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "agent-1"}); err != nil {
		t.Fatalf("ResumeTask(agent-1): %v", err)
	}
	if locker.held() != 0 {
		t.Fatalf("budget locks leaked after ResumeTask: %d", locker.held())
	}

	// 3. Turn 1 usage: 2500 tokens, 1 tool call -> stays ACTIVE.
	if err := budgetCtrl.RecordAgentUsage(ctx, "default", t1.GetMetadata().GetUid(), "turn-1", 2500, 1); err != nil {
		t.Fatalf("RecordAgentUsage(turn-1): %v", err)
	}
	b, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "llm-demo-budget"})
	if err != nil || b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE ||
		b.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 2500 ||
		b.GetStatus().GetUsage()[v1alpha1.BudgetUnitToolCalls] != 1 {
		t.Fatalf("GetBudget after turn 1 = %+v, err=%v", b.GetStatus(), err)
	}
	tu1, err := srv.GetTaskUsage(ctx, &v1alpha1.GetTaskUsageRequest{Atespace: "default", Name: "agent-1"})
	if err != nil || tu1.GetUsage()[v1alpha1.BudgetUnitTokens] != 2500 || tu1.GetUsage()[v1alpha1.BudgetUnitToolCalls] != 1 {
		t.Fatalf("GetTaskUsage(agent-1) = %+v, err=%v", tu1, err)
	}

	// 4. Turn 2 mid-input usage crosses both limits -> EXHAUSTED + auto-suspend + BudgetSatisfied=False.
	if err := budgetCtrl.RecordAgentUsage(ctx, "default", t1.GetMetadata().GetUid(), "turn-2", 3000, 2); err != nil {
		t.Fatalf("RecordAgentUsage(turn-2): %v", err)
	}
	b, err = srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "llm-demo-budget"})
	if err != nil || b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("GetBudget after turn 2 = %+v, want EXHAUSTED", b.GetStatus())
	}
	gotT1, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "agent-1"})
	if err != nil {
		t.Fatalf("GetTask(agent-1): %v", err)
	}
	if gotT1.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("agent-1 state = %v, want SUSPENDED", gotT1.GetStatus().GetState())
	}
	var hasWithinFalse bool
	for _, c := range gotT1.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionBudgetSatisfied && c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExhausted {
			hasWithinFalse = true
		}
	}
	if !hasWithinFalse {
		t.Fatalf("agent-1 conditions = %+v, want BudgetSatisfied=False (BudgetExhausted)", gotT1.GetStatus().GetConditions())
	}

	// 5. Fail-closed ResumeTask while budget is EXHAUSTED.
	_, err = srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "agent-1"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "llm-demo-budget") {
		t.Fatalf("ResumeTask while exhausted = %v, want FailedPrecondition naming budget", err)
	}

	// 6. Whole-object top-up flips EXHAUSTED -> ACTIVE, turns BudgetSatisfied True again, does NOT auto-resume.
	toppedUp, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "llm-demo-budget", Atespace: "default"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    20000,
				v1alpha1.BudgetUnitToolCalls: 10,
			}},
		},
	})
	if err != nil {
		t.Fatalf("UpdateBudget(top-up): %v", err)
	}
	if toppedUp.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE || toppedUp.GetStatus().GetMessage() != "" {
		t.Fatalf("after top-up: status=%+v, want ACTIVE with empty message", toppedUp.GetStatus())
	}
	gotT1, err = srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "agent-1"})
	if err != nil {
		t.Fatal(err)
	}
	if gotT1.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("agent-1 state after top-up = %v, want SUSPENDED (no auto-resume)", gotT1.GetStatus().GetState())
	}
	for _, c := range gotT1.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionBudgetSatisfied && (c.GetStatus() != "True" || c.GetReason() != v1alpha1.ReasonWithinLimits) {
			t.Fatalf("BudgetSatisfied after top-up = %+v, want True (WithinLimits)", c)
		}
	}

	// Explicit ResumeTask now succeeds.
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "agent-1"})
	if err != nil || resumed.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("ResumeTask after top-up = %+v, err=%v; want RUNNING", resumed.GetStatus(), err)
	}

	// 7. Multi-task shared pool + deleted task spend retention + tightening via UpdateBudget.
	t2, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-2", Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "alpine"},
			Budgets: []*v1alpha1.BudgetRef{{Name: "llm-demo-budget"}},
		},
	}})
	if err != nil {
		t.Fatalf("CreateTask(agent-2): %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "agent-2"}); err != nil {
		t.Fatalf("ResumeTask(agent-2): %v", err)
	}
	if err := budgetCtrl.RecordAgentUsage(ctx, "default", t2.GetMetadata().GetUid(), "t2-turn-1", 1200, 1); err != nil {
		t.Fatalf("RecordAgentUsage(agent-2): %v", err)
	}

	// Aggregate budget usage = 5500 + 1200 = 6700 tokens, 3 + 1 = 4 tool_calls.
	b, err = srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "llm-demo-budget"})
	if err != nil || b.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 6700 || b.GetStatus().GetUsage()[v1alpha1.BudgetUnitToolCalls] != 4 {
		t.Fatalf("shared GetBudget = %+v, err=%v; want 6700/4", b.GetStatus(), err)
	}
	tu2, err := srv.GetTaskUsage(ctx, &v1alpha1.GetTaskUsageRequest{Atespace: "default", Name: "agent-2"})
	if err != nil || tu2.GetUsage()[v1alpha1.BudgetUnitTokens] != 1200 {
		t.Fatalf("GetTaskUsage(agent-2) = %+v, err=%v; want 1200", tu2, err)
	}

	// Delete agent-2; budget retains agent-2's historical spend!
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: "default", Name: "agent-2"}); err != nil {
		t.Fatalf("DeleteTask(agent-2): %v", err)
	}
	b, err = srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "llm-demo-budget"})
	if err != nil || b.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 6700 {
		t.Fatalf("GetBudget after deleting agent-2 = %+v, err=%v; want retained 6700", b.GetStatus(), err)
	}

	// Tighten limit below current spend -> EXHAUSTED and suspends remaining active agent-1.
	tightened, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "llm-demo-budget", Atespace: "default"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens: 6000,
			}},
		},
	})
	if err != nil || tightened.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("UpdateBudget(tighten) = %+v, err=%v; want EXHAUSTED", tightened.GetStatus(), err)
	}
	actor1, ok := sub.Actor("default", "agent-1")
	if !ok || actor1.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("agent-1 actor after tightening = %+v, want SUSPENDED", actor1.GetStatus())
	}

	// Delete agent-1 -> DeleteBudget now succeeds cleanly.
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: "default", Name: "agent-1"}); err != nil {
		t.Fatalf("DeleteTask(agent-1): %v", err)
	}
	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "llm-demo-budget"}); err != nil {
		t.Fatalf("DeleteBudget after all tasks deleted: %v", err)
	}
	if _, err := srv.GetTaskUsage(ctx, &v1alpha1.GetTaskUsageRequest{Atespace: "default", Name: "agent-1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetTaskUsage(deleted task) code = %v, want NotFound", status.Code(err))
	}
}
