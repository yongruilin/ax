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
	"context"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type recordingSuspender struct {
	mu            sync.Mutex
	expiredTasks  []string
	expiredAgents []string
	store         *memory.MemoryStore
	now           func() time.Time
}

func (r *recordingSuspender) ExpireTask(ctx context.Context, atespace, name string) error {
	r.mu.Lock()
	r.expiredTasks = append(r.expiredTasks, atespace+"/"+name)
	r.mu.Unlock()
	t, err := r.store.GetTask(ctx, atespace, name)
	if err != nil {
		return err
	}
	t.Status.Conditions = controller.SetCondition(t.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, "exceeded", r.now())
	return r.store.UpdateTaskStatus(ctx, atespace, name, t.Status)
}

func (r *recordingSuspender) ExpireAgent(ctx context.Context, atespace, name string) error {
	r.mu.Lock()
	r.expiredAgents = append(r.expiredAgents, atespace+"/"+name)
	r.mu.Unlock()
	a, err := r.store.GetAgent(ctx, atespace, name)
	if err != nil {
		return err
	}
	a.Status.Conditions = controller.SetCondition(a.Status.Conditions, v1alpha1.ConditionBudget, "False", v1alpha1.ReasonBudgetExceeded, "exceeded", r.now())
	return r.store.UpdateAgentStatus(ctx, atespace, name, a.Status)
}

func TestBudgetEnforcer_FakeClockSweepAndStartStop(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()

	var mu sync.Mutex
	cur := time.Date(2026, 11, 1, 12, 0, 0, 0, time.UTC)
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

	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-short", Atespace: "default"},
		Status:   &v1alpha1.TaskStatus{BudgetDeadline: timestamppb.New(cur.Add(5 * time.Minute))},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-long", Atespace: "default"},
		Status:   &v1alpha1.TaskStatus{BudgetDeadline: timestamppb.New(cur.Add(30 * time.Minute))},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveAgent(ctx, &v1alpha1.Agent{
		Metadata: &v1alpha1.ObjectMeta{Name: "ag-short", Atespace: "default"},
		Status:   &v1alpha1.AgentStatus{BudgetDeadline: timestamppb.New(cur.Add(5 * time.Minute))},
	}); err != nil {
		t.Fatal(err)
	}

	susp := &recordingSuspender{store: st, now: nowFn}
	enforcer := controller.NewBudgetEnforcer(st, susp, controller.BudgetEnforcerOptions{
		Interval: 10 * time.Millisecond,
		Now:      nowFn,
	})

	// Before deadline: nothing expires.
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce(before): %v", err)
	}
	if len(susp.expiredTasks) != 0 || len(susp.expiredAgents) != 0 {
		t.Fatalf("expired before deadline: tasks=%v agents=%v", susp.expiredTasks, susp.expiredAgents)
	}

	// Advance 6m: t-short and ag-short expire once; t-long stays active.
	advance(6 * time.Minute)
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce(after): %v", err)
	}
	if len(susp.expiredTasks) != 1 || susp.expiredTasks[0] != "default/t-short" {
		t.Fatalf("expiredTasks = %v, want [default/t-short]", susp.expiredTasks)
	}
	if len(susp.expiredAgents) != 1 || susp.expiredAgents[0] != "default/ag-short" {
		t.Fatalf("expiredAgents = %v, want [default/ag-short]", susp.expiredAgents)
	}

	// Second sweep does NOT re-expire already BudgetExceeded resources.
	if err := enforcer.SweepOnce(ctx); err != nil {
		t.Fatalf("SweepOnce(second): %v", err)
	}
	if len(susp.expiredTasks) != 1 || len(susp.expiredAgents) != 1 {
		t.Fatalf("re-expired already exceeded resources: tasks=%v agents=%v", susp.expiredTasks, susp.expiredAgents)
	}

	// Exercise Start / Stop lifecycle cleanly (zero goroutine leaks).
	enforcer.Start(ctx)
	enforcer.Start(ctx) // idempotent
	enforcer.Stop()
	enforcer.Stop() // idempotent
}
