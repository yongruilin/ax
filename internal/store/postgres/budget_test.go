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

package postgres

import (
	"errors"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func newTestTaskBudget(atespace, name, taskName string, limit time.Duration) *v1alpha1.Budget {
	return &v1alpha1.Budget{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindBudget,
		Metadata: &v1alpha1.ObjectMeta{
			Atespace: atespace,
			Name:     name,
		},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{
				Task: &v1alpha1.TaskTarget{Name: taskName},
			},
			Limits: &v1alpha1.BudgetLimits{
				ActiveDuration: durationpb.New(limit),
			},
		},
	}
}

func TestPostgresBudget_PinConflictFreezeAndUsage(t *testing.T) {
	s := openTest(t, Options{})
	ctx := t.Context()

	// Create unbound budget before task exists.
	b1, bound, err := s.CreateBudgetAndPin(ctx, newTestTaskBudget("default", "b1", "task-pg", 150*time.Millisecond))
	if err != nil {
		t.Fatalf("CreateBudgetAndPin: %v", err)
	}
	if bound != nil || b1.GetStatus().GetTargetUid() != "" || b1.GetStatus().GetVersion() != 1 {
		t.Fatalf("unexpected unbound budget: bound=%v status=%+v", bound, b1.GetStatus())
	}

	// Duplicate name -> ErrAlreadyExists.
	if _, _, err := s.CreateBudgetAndPin(ctx, newTestTaskBudget("default", "b1", "other", time.Second)); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("duplicate name err = %v, want ErrAlreadyExists", err)
	}
	// Duplicate unbound target -> ErrBudgetTargetConflict.
	if _, _, err := s.CreateBudgetAndPin(ctx, newTestTaskBudget("default", "b1-conflict", "task-pg", time.Second)); !errors.Is(err, store.ErrBudgetTargetConflict) {
		t.Fatalf("duplicate unbound target err = %v, want ErrBudgetTargetConflict", err)
	}

	// SaveTaskAndPinBudgets pins b1.
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-pg", Uid: "pg-uid-1"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "pg-sess-1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{Type: v1alpha1.ConditionWorkspaceReady, Status: "True", Reason: v1alpha1.ReasonSetupComplete}},
		},
	}
	pinned, err := s.SaveTaskAndPinBudgets(ctx, task)
	if err != nil || len(pinned) != 1 || pinned[0].GetStatus().GetTargetUid() != "pg-uid-1" {
		t.Fatalf("SaveTaskAndPinBudgets = %+v, %v", pinned, err)
	}
	if _, _, err := s.CreateBudgetAndPin(ctx, newTestTaskBudget("default", "b1-pinned-conflict", "task-pg", time.Second)); !errors.Is(err, store.ErrBudgetTargetConflict) {
		t.Fatalf("duplicate pinned target err = %v, want ErrBudgetTargetConflict", err)
	}

	// EnsureActorWindow + LookupTaskActorUID.
	if err := s.EnsureActorWindow(ctx, "default", "pg-actor-1", "task-pg", "pg-uid-1", "pg-sess-1"); err != nil {
		t.Fatalf("EnsureActorWindow: %v", err)
	}
	actorUID, err := s.LookupTaskActorUID(ctx, "default", "pg-uid-1")
	if err != nil || actorUID != "pg-actor-1" {
		t.Fatalf("LookupTaskActorUID = %q, %v; want pg-actor-1", actorUID, err)
	}

	// Open active window and wait past 150ms limit, then ClaimDueBudgets + MarkBudgetExhaustedCAS.
	if _, err := s.OpenActiveWindow(ctx, "default", "pg-actor-1", "task-pg", "pg-uid-1", "pg-sess-1"); err != nil {
		t.Fatalf("OpenActiveWindow: %v", err)
	}
	time.Sleep(220 * time.Millisecond)

	due, err := s.ClaimDueBudgets(ctx, 16, 10*time.Second)
	if err != nil || len(due) != 1 || due[0].BudgetName != "b1" {
		t.Fatalf("ClaimDueBudgets = %+v, %v; want [b1]", due, err)
	}
	// Claimed row must be skipped while lease holds.
	dueAgain, err := s.ClaimDueBudgets(ctx, 16, 10*time.Second)
	if err != nil || len(dueAgain) != 0 {
		t.Fatalf("ClaimDueBudgets during lease = %+v, %v; want []", dueAgain, err)
	}

	ex, err := s.MarkBudgetExhaustedCAS(ctx, "default", "b1", due[0].BudgetVersion, "task-pg", "pg-actor-1",
		&v1alpha1.Condition{Type: v1alpha1.ConditionWithinBudget, Status: "False", Reason: v1alpha1.ReasonBudgetExhausted},
		&v1alpha1.Condition{Type: v1alpha1.BudgetConditionWithinLimits, Status: "False", Reason: v1alpha1.BudgetReasonExhausted},
	)
	if err != nil || ex.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("MarkBudgetExhaustedCAS = %+v, %v", ex, err)
	}

	// Task must still have WorkspaceReady + WithinBudget.
	gotTask, err := s.GetTask(ctx, "default", "task-pg")
	if err != nil || len(gotTask.GetStatus().GetConditions()) != 2 {
		t.Fatalf("expected 2 task conditions, got %+v, %v", gotTask.GetStatus().GetConditions(), err)
	}

	// FreezeTaskBudgetsOnDelete with empty actorUID still freezes to INACTIVE/TargetDeleted.
	taskNoActor := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-never-run", Uid: "pg-uid-2"},
	}
	if _, err := s.SaveTaskAndPinBudgets(ctx, taskNoActor); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateBudgetAndPin(ctx, newTestTaskBudget("default", "b-never-run", "task-never-run", time.Minute)); err != nil {
		t.Fatal(err)
	}
	frozen, err := s.FreezeTaskBudgetsOnDelete(ctx, "default", "task-never-run", "pg-uid-2", "")
	if err != nil || len(frozen) != 1 || frozen[0].GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE || frozen[0].GetStatus().GetTargetUid() != "pg-uid-2" {
		t.Fatalf("FreezeTaskBudgetsOnDelete(empty actorUID) = %+v, %v", frozen, err)
	}
}
