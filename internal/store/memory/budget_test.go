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

package memory_test

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type fakeClock struct {
	unixNano atomic.Int64
}

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.unixNano.Store(start.UTC().UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time {
	return time.Unix(0, c.unixNano.Load()).UTC()
}

func (c *fakeClock) Advance(d time.Duration) {
	c.unixNano.Add(int64(d))
}

func newTaskBudget(atespace, name, taskName string, limit time.Duration) *v1alpha1.Budget {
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

func TestBudget_CreatePinConflictAndSaveTaskPin(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	s := memory.NewStoreWithClock(clk.Now)

	// 1. Create budget before task exists -> PendingTarget, target_uid == "".
	b1, bound, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b1", "task-1", 10*time.Second))
	if err != nil {
		t.Fatalf("CreateBudgetAndPin: %v", err)
	}
	if bound != nil {
		t.Fatalf("expected nil boundTask before task exists, got %v", bound)
	}
	if b1.GetStatus().GetTargetUid() != "" || b1.GetStatus().GetVersion() != 1 || b1.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("unexpected initial budget status: %+v", b1.GetStatus())
	}

	// Duplicate budget name -> ErrAlreadyExists.
	if _, _, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b1", "task-other", 10*time.Second)); !errors.Is(err, store.ErrAlreadyExists) {
		t.Fatalf("duplicate name err = %v, want ErrAlreadyExists", err)
	}

	// Second unbound live budget targeting same task name -> ErrBudgetTargetConflict.
	if _, _, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b1-dup", "task-1", 20*time.Second)); !errors.Is(err, store.ErrBudgetTargetConflict) {
		t.Fatalf("duplicate unbound target err = %v, want ErrBudgetTargetConflict", err)
	}

	// 2. SaveTaskAndPinBudgets pins b1 to task-1's UID and bumps version to 2.
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-1", Uid: "uid-1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{Type: v1alpha1.ConditionWorkspaceReady, Status: "True", Reason: v1alpha1.ReasonSetupComplete}},
		},
	}
	pinned, err := s.SaveTaskAndPinBudgets(ctx, task)
	if err != nil {
		t.Fatalf("SaveTaskAndPinBudgets: %v", err)
	}
	if len(pinned) != 1 || pinned[0].GetMetadata().GetName() != "b1" || pinned[0].GetStatus().GetTargetUid() != "uid-1" || pinned[0].GetStatus().GetVersion() != 2 {
		t.Fatalf("unexpected pinned budgets: %+v", pinned)
	}

	// Second budget targeting the pinned task -> ErrBudgetTargetConflict.
	if _, _, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b2", "task-1", 30*time.Second)); !errors.Is(err, store.ErrBudgetTargetConflict) {
		t.Fatalf("duplicate pinned target err = %v, want ErrBudgetTargetConflict", err)
	}

	// 3. Task with DeleteTime set is NOT pinned by CreateBudgetAndPin.
	deletingTask := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{
			Atespace:   "default",
			Name:       "task-del",
			Uid:        "uid-del",
			DeleteTime: timestamppb.New(clk.Now()),
		},
	}
	if err := s.SaveTask(ctx, deletingTask); err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	bDel, boundDel, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b-del", "task-del", 10*time.Second))
	if err != nil {
		t.Fatalf("CreateBudgetAndPin on deleting task: %v", err)
	}
	if boundDel != nil || bDel.GetStatus().GetTargetUid() != "" {
		t.Fatalf("budget must not pin to deleting task: bound=%v status=%+v", boundDel, bDel.GetStatus())
	}
}

func TestBudget_TaskConditionsPreserveUnrelated(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t1", Uid: "u1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{
				Type:   v1alpha1.ConditionWorkspaceReady,
				Status: "True",
				Reason: v1alpha1.ReasonSetupComplete,
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}

	if err := s.UpsertTaskCondition(ctx, "default", "t1", &v1alpha1.Condition{
		Type:    v1alpha1.ConditionWithinBudget,
		Status:  "False",
		Reason:  v1alpha1.ReasonBudgetExhausted,
		Message: "budget b1 exhausted",
	}); err != nil {
		t.Fatalf("UpsertTaskCondition: %v", err)
	}

	got, err := s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetStatus().GetConditions()) != 2 {
		t.Fatalf("expected 2 conditions (WorkspaceReady + WithinBudget), got %+v", got.GetStatus().GetConditions())
	}

	if err := s.RemoveTaskCondition(ctx, "default", "t1", v1alpha1.ConditionWithinBudget); err != nil {
		t.Fatalf("RemoveTaskCondition: %v", err)
	}
	got, err = s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.GetStatus().GetConditions()) != 1 || got.GetStatus().GetConditions()[0].GetType() != v1alpha1.ConditionWorkspaceReady {
		t.Fatalf("WorkspaceReady should be preserved after RemoveTaskCondition, got %+v", got.GetStatus().GetConditions())
	}
}

func TestBudget_ActiveWindowsUsageAndClaimDue(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	s := memory.NewStoreWithClock(clk.Now)

	// Unseen actor & session return zero UsageRecord + as_of.
	unseenActor, err := s.GetActorUsage(ctx, "default", "missing-actor")
	if err != nil {
		t.Fatalf("GetActorUsage(unseen): %v", err)
	}
	if unseenActor.GetEffectiveActive().AsDuration() != 0 || unseenActor.GetAsOf() == nil || unseenActor.GetActiveActors() != 0 {
		t.Fatalf("unexpected unseen actor usage: %+v", unseenActor)
	}
	unseenSess, err := s.GetSessionUsage(ctx, "default", "missing-sess")
	if err != nil {
		t.Fatalf("GetSessionUsage(unseen): %v", err)
	}
	if unseenSess.GetEffectiveActive().AsDuration() != 0 || unseenSess.GetAsOf() == nil {
		t.Fatalf("unexpected unseen session usage: %+v", unseenSess)
	}

	// Create task + EnsureActorWindow + budget(10s).
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t1", Uid: "task-uid-1"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "sess-1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{Type: v1alpha1.ConditionWorkspaceReady, Status: "True", Reason: v1alpha1.ReasonSetupComplete}},
		},
	}
	if _, err := s.SaveTaskAndPinBudgets(ctx, task); err != nil {
		t.Fatal(err)
	}
	if err := s.EnsureActorWindow(ctx, "default", "actor-uid-1", "t1", "task-uid-1", "sess-1"); err != nil {
		t.Fatalf("EnsureActorWindow: %v", err)
	}
	actorUID, err := s.LookupTaskActorUID(ctx, "default", "task-uid-1")
	if err != nil || actorUID != "actor-uid-1" {
		t.Fatalf("LookupTaskActorUID = %q, %v; want actor-uid-1", actorUID, err)
	}

	b, boundTask, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b1", "t1", 10*time.Second))
	if err != nil || boundTask == nil {
		t.Fatalf("CreateBudgetAndPin: err=%v boundTask=%v", err, boundTask)
	}

	// Open active window -> projected exhaustion is T0 + 10s.
	w, err := s.OpenActiveWindow(ctx, "default", "actor-uid-1", "t1", "task-uid-1", "sess-1")
	if err != nil {
		t.Fatalf("OpenActiveWindow: %v", err)
	}
	if w.ActiveSince == nil || w.ProjectedExhaustionAt == nil || !w.ProjectedExhaustionAt.Equal(clk.Now().Add(10*time.Second)) {
		t.Fatalf("unexpected open window: %+v", w)
	}

	// Idempotent open does not move active_since.
	clk.Advance(3 * time.Second)
	w2, err := s.OpenActiveWindow(ctx, "default", "actor-uid-1", "t1", "task-uid-1", "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if !w2.ActiveSince.Equal(*w.ActiveSince) {
		t.Fatalf("second OpenActiveWindow moved ActiveSince from %v to %v", *w.ActiveSince, *w2.ActiveSince)
	}

	// Live actor usage ticks at 3s.
	u, err := s.GetActorUsage(ctx, "default", "actor-uid-1")
	if err != nil {
		t.Fatal(err)
	}
	if u.GetEffectiveActive().AsDuration() != 3*time.Second || u.GetActiveActors() != 1 || u.GetActiveSince() == nil {
		t.Fatalf("unexpected live usage at 3s: %+v", u)
	}

	// Close window (suspend) banks 3s and freezes clock across 5s of suspend.
	closed, err := s.CloseActiveWindow(ctx, "default", "actor-uid-1")
	if err != nil {
		t.Fatal(err)
	}
	if closed.AccumulatedActiveMs != 3000 || closed.ActiveSince != nil || closed.ProjectedExhaustionAt != nil {
		t.Fatalf("unexpected closed window: %+v", closed)
	}
	clk.Advance(5 * time.Second)
	uFrozen, err := s.GetActorUsage(ctx, "default", "actor-uid-1")
	if err != nil {
		t.Fatal(err)
	}
	if uFrozen.GetEffectiveActive().AsDuration() != 3*time.Second || uFrozen.GetActiveActors() != 0 {
		t.Fatalf("usage should remain frozen at 3s while suspended: %+v", uFrozen)
	}

	// Resume again -> remaining is 7s, so projected_exhaustion_at = now + 7s.
	reopened, err := s.OpenActiveWindow(ctx, "default", "actor-uid-1", "t1", "task-uid-1", "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if reopened.ProjectedExhaustionAt == nil || !reopened.ProjectedExhaustionAt.Equal(clk.Now().Add(7*time.Second)) {
		t.Fatalf("unexpected reopened projected exhaustion: %+v", reopened)
	}

	// Not due at +6s.
	clk.Advance(6 * time.Second)
	due, err := s.ClaimDueBudgets(ctx, 64, 20*time.Second)
	if err != nil || len(due) != 0 {
		t.Fatalf("expected 0 due budgets at 9s/10s, got %v, %v", due, err)
	}

	// Due at +7s (10s total).
	clk.Advance(1 * time.Second)
	due, err = s.ClaimDueBudgets(ctx, 64, 20*time.Second)
	if err != nil || len(due) != 1 || due[0].BudgetName != "b1" || due[0].ActorUID != "actor-uid-1" {
		t.Fatalf("expected b1 due at 10s, got %+v, %v", due, err)
	}

	// Claim lease prevents duplicate claim while active.
	dueAgain, err := s.ClaimDueBudgets(ctx, 64, 20*time.Second)
	if err != nil || len(dueAgain) != 0 {
		t.Fatalf("expected 0 due budgets while claim lease active, got %+v, %v", dueAgain, err)
	}

	// ReleaseDueBudgetClaim allows immediate re-claim.
	if err := s.ReleaseDueBudgetClaim(ctx, "default", "b1"); err != nil {
		t.Fatal(err)
	}
	dueAgain, err = s.ClaimDueBudgets(ctx, 64, 20*time.Second)
	if err != nil || len(dueAgain) != 1 {
		t.Fatalf("expected re-claim after release, got %+v, %v", dueAgain, err)
	}

	// MarkBudgetExhaustedCAS rejects stale expectedVersion.
	if _, err := s.MarkBudgetExhaustedCAS(ctx, "default", "b1", b.GetStatus().GetVersion()+99, "t1", "actor-uid-1", nil, nil); !errors.Is(err, store.ErrVersionMismatch) {
		t.Fatalf("stale CAS err = %v, want ErrVersionMismatch", err)
	}

	// MarkBudgetExhaustedCAS succeeds with matching version, closes window, marks EXHAUSTED, and preserves WorkspaceReady on task.
	ex, err := s.MarkBudgetExhaustedCAS(ctx, "default", "b1", b.GetStatus().GetVersion(), "t1", "actor-uid-1",
		&v1alpha1.Condition{Type: v1alpha1.ConditionWithinBudget, Status: "False", Reason: v1alpha1.ReasonBudgetExhausted, Message: "exhausted"},
		&v1alpha1.Condition{Type: v1alpha1.BudgetConditionWithinLimits, Status: "False", Reason: v1alpha1.BudgetReasonExhausted, Message: "exhausted"},
	)
	if err != nil {
		t.Fatalf("MarkBudgetExhaustedCAS: %v", err)
	}
	if ex.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED || ex.GetStatus().GetUsage().GetActiveDuration().AsDuration() != 10*time.Second {
		t.Fatalf("unexpected exhausted budget: %+v", ex.GetStatus())
	}
	gotTask, err := s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatal(err)
	}
	if len(gotTask.GetStatus().GetConditions()) != 2 {
		t.Fatalf("expected WorkspaceReady + WithinBudget on task, got %+v", gotTask.GetStatus().GetConditions())
	}
	openWins, err := s.ListOpenActiveWindows(ctx)
	if err != nil || len(openWins) != 0 {
		t.Fatalf("expected 0 open windows after MarkBudgetExhaustedCAS, got %+v, %v", openWins, err)
	}

	// Top-up via UpdateBudget (CAS) clears exhaustion and updates limit.
	ex.Spec.Limits.ActiveDuration = durationpb.New(30 * time.Second)
	ex.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
	updated, err := s.UpdateBudget(ctx, ex, ex.GetStatus().GetVersion())
	if err != nil {
		t.Fatalf("UpdateBudget: %v", err)
	}
	if updated.GetStatus().GetVersion() != ex.GetStatus().GetVersion()+1 || updated.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("unexpected updated budget: %+v", updated.GetStatus())
	}

	// Session usage across two actors in the same session.
	if _, err := s.OpenActiveWindow(ctx, "default", "actor-uid-2", "t2", "task-uid-2", "sess-1"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(4 * time.Second)
	sessUsage, err := s.GetSessionUsage(ctx, "default", "sess-1")
	if err != nil {
		t.Fatal(err)
	}
	if sessUsage.GetAccumulatedActive().AsDuration() != 10*time.Second ||
		sessUsage.GetEffectiveActive().AsDuration() != 14*time.Second ||
		sessUsage.GetActiveActors() != 1 {
		t.Fatalf("unexpected session usage: %+v", sessUsage)
	}

	// DeleteBudget clears projected_exhaustion_at and returns ErrNotFound on second delete.
	if _, err := s.OpenActiveWindow(ctx, "default", "actor-uid-1", "t1", "task-uid-1", "sess-1"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteBudget(ctx, "default", "b1"); err != nil {
		t.Fatalf("DeleteBudget: %v", err)
	}
	if err := s.DeleteBudget(ctx, "default", "b1"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteBudget(missing) = %v, want ErrNotFound", err)
	}
	openAfterDel, err := s.ListOpenActiveWindows(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, ow := range openAfterDel {
		if ow.ActorUID == "actor-uid-1" && ow.ProjectedExhaustionAt != nil {
			t.Fatalf("expected ProjectedExhaustionAt cleared after DeleteBudget, got %v", ow.ProjectedExhaustionAt)
		}
	}
}

func TestBudget_FreezeOnDeleteEvenWithoutActorUID(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	// Task was created, never resumed, and has NO actor_active_windows row at all.
	task1 := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "never-resumed", Uid: "uid-1"},
	}
	if _, err := s.SaveTaskAndPinBudgets(ctx, task1); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b-never", "never-resumed", 15*time.Second)); err != nil {
		t.Fatal(err)
	}

	// FreezeTaskBudgetsOnDelete with actorUID == "" MUST still freeze to INACTIVE/TargetDeleted!
	frozen, err := s.FreezeTaskBudgetsOnDelete(ctx, "default", "never-resumed", "uid-1", "")
	if err != nil {
		t.Fatalf("FreezeTaskBudgetsOnDelete: %v", err)
	}
	if len(frozen) != 1 {
		t.Fatalf("expected 1 frozen budget, got %d", len(frozen))
	}
	fb := frozen[0]
	if fb.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE ||
		fb.GetStatus().GetTargetUid() != "uid-1" ||
		fb.GetStatus().GetUsage().GetActiveDuration().AsDuration() != 0 {
		t.Fatalf("unexpected frozen budget status: %+v", fb.GetStatus())
	}
	var gotTargetDeleted bool
	for _, c := range fb.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.BudgetConditionBound && c.GetStatus() == "False" && c.GetReason() == v1alpha1.BudgetReasonTargetDeleted {
			gotTargetDeleted = true
		}
	}
	if !gotTargetDeleted {
		t.Fatalf("expected Bound=False TargetDeleted condition, got %+v", fb.GetStatus().GetConditions())
	}

	// Recreate task with the same name and new UID -> old INACTIVE budget must NOT re-bind.
	task2 := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "never-resumed", Uid: "uid-2"},
	}
	pinned, err := s.SaveTaskAndPinBudgets(ctx, task2)
	if err != nil {
		t.Fatal(err)
	}
	if len(pinned) != 0 {
		t.Fatalf("old INACTIVE budget must not re-bind to recreated task: %+v", pinned)
	}
	governing, err := s.ListBudgetsForTask(ctx, "default", "never-resumed", "uid-2")
	if err != nil || len(governing) != 0 {
		t.Fatalf("expected 0 governing budgets for recreated task, got %+v, %v", governing, err)
	}

	// And creating a fresh budget for uid-2 must succeed without conflicting with the INACTIVE budget!
	bNew, boundNew, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b-fresh", "never-resumed", 20*time.Second))
	if err != nil || boundNew == nil || bNew.GetStatus().GetTargetUid() != "uid-2" {
		t.Fatalf("fresh budget for recreated task failed: err=%v bound=%v status=%+v", err, boundNew, bNew.GetStatus())
	}
}

func TestBudget_ZeroLimitClaimedImmediately(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t-zero", Uid: "uid-zero"},
	}
	if _, err := s.SaveTaskAndPinBudgets(ctx, task); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.CreateBudgetAndPin(ctx, newTaskBudget("default", "b-zero", "t-zero", 0)); err != nil {
		t.Fatal(err)
	}
	due, err := s.ClaimDueBudgets(ctx, 10, 20*time.Second)
	if err != nil || len(due) != 1 || due[0].BudgetName != "b-zero" || due[0].LimitActiveMs != 0 {
		t.Fatalf("expected 0-limit pinned budget to be claimed immediately, got %+v, %v", due, err)
	}
}

func TestBudget_SpecUIDPreventsCrossTaskMatchAndFreeze(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	// Task "t" exists with uid-1.
	if _, err := s.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t", Uid: "uid-1"},
	}); err != nil {
		t.Fatal(err)
	}

	// Create a budget explicitly targeting task "t" with spec.target.task.uid = "uid-2".
	// It must remain pending (unbound) and not match or be frozen by uid-1.
	b := newTaskBudget("default", "b-uid2", "t", 15*time.Second)
	b.Spec.Target.Task.Uid = "uid-2"
	created, boundTask, err := s.CreateBudgetAndPin(ctx, b)
	if err != nil {
		t.Fatalf("CreateBudgetAndPin: %v", err)
	}
	if boundTask != nil || created.GetStatus().GetTargetUid() != "" {
		t.Fatalf("expected budget targeting uid-2 to remain unbound against uid-1, got boundTask=%v targetUid=%q", boundTask, created.GetStatus().GetTargetUid())
	}

	governing, err := s.ListBudgetsForTask(ctx, "default", "t", "uid-1")
	if err != nil || len(governing) != 0 {
		t.Fatalf("ListBudgetsForTask(uid-1) = (%+v, %v), want empty", governing, err)
	}

	frozen, err := s.FreezeTaskBudgetsOnDelete(ctx, "default", "t", "uid-1", "")
	if err != nil || len(frozen) != 0 {
		t.Fatalf("FreezeTaskBudgetsOnDelete(uid-1) = (%+v, %v), want empty", frozen, err)
	}

	after, err := s.GetBudget(ctx, "default", "b-uid2")
	if err != nil {
		t.Fatalf("GetBudget: %v", err)
	}
	if after.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE || after.GetStatus().GetTargetUid() != "" {
		t.Fatalf("unrelated pending budget mutated on uid-1 delete: state=%v targetUid=%q", after.GetStatus().GetState(), after.GetStatus().GetTargetUid())
	}

	// When task "t" with uid-2 is saved, the budget pins cleanly to uid-2.
	pinned, err := s.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "t", Uid: "uid-2"},
	})
	if err != nil || len(pinned) != 1 || pinned[0].GetStatus().GetTargetUid() != "uid-2" {
		t.Fatalf("SaveTaskAndPinBudgets(uid-2) = (%+v, %v), want b-uid2 pinned to uid-2", pinned, err)
	}
}
