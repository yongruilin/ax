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

package storetest

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestBudgets verifies budget CRUD, task-budget bindings, monotonic usage
// ledger upserts, exhaustion transitions, deleted-task spend retention,
// orphaned usage GC, agent cursors, session lookup, and atomic task conditions.
func TestBudgets(t *testing.T, s store.Store) {
	t.Helper()
	ctx := context.Background()

	t.Run("CreateGetListAndZeroLimit", func(t *testing.T) {
		now := timestamppb.New(time.Now().UTC().Truncate(time.Second))
		b1, err := s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-alpha", Atespace: "ns-a", Uid: "uid-b1", CreateTime: now},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    1000,
				v1alpha1.BudgetUnitToolCalls: 10,
			}},
		})
		if err != nil {
			t.Fatalf("CreateBudget(b-alpha): %v", err)
		}
		if b1.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
			t.Fatalf("b-alpha state = %v, want ACTIVE", b1.GetStatus().GetState())
		}
		if b1.GetApiVersion() != v1alpha1.APIVersion || b1.GetKind() != v1alpha1.KindBudget {
			t.Fatalf("b-alpha apiVersion/kind = %q/%q", b1.GetApiVersion(), b1.GetKind())
		}

		// Duplicate create fails ErrAlreadyExists.
		if _, err := s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-alpha", Atespace: "ns-a"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 500}},
		}); !errors.Is(err, store.ErrAlreadyExists) {
			t.Fatalf("duplicate CreateBudget = %v, want ErrAlreadyExists", err)
		}

		// Zero limit starts immediately EXHAUSTED.
		bZero, err := s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-zero", Atespace: "ns-a"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 0}},
		})
		if err != nil {
			t.Fatalf("CreateBudget(b-zero): %v", err)
		}
		if bZero.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			t.Fatalf("b-zero state = %v, want EXHAUSTED", bZero.GetStatus().GetState())
		}
		if !strings.Contains(bZero.GetStatus().GetMessage(), v1alpha1.BudgetUnitTokens) {
			t.Fatalf("b-zero message = %q, want unit name", bZero.GetStatus().GetMessage())
		}

		// Same name in a different atespace succeeds.
		if _, err := s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-alpha", Atespace: "ns-b"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 200}},
		}); err != nil {
			t.Fatalf("CreateBudget(ns-b/b-alpha): %v", err)
		}

		if _, err := s.GetBudget(ctx, "ns-a", "missing"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("GetBudget(missing) = %v, want ErrNotFound", err)
		}
		got, err := s.GetBudget(ctx, "ns-a", "b-alpha")
		if err != nil || got.GetMetadata().GetUid() != "uid-b1" {
			t.Fatalf("GetBudget(b-alpha) = %+v, %v", got, err)
		}

		listA, err := s.ListBudgets(ctx, "ns-a", 50, 0)
		if err != nil || len(listA) != 2 {
			t.Fatalf("ListBudgets(ns-a) = %d items, %v; want 2", len(listA), err)
		}
		listPage, err := s.ListBudgets(ctx, "ns-a", 1, 1)
		if err != nil || len(listPage) != 1 {
			t.Fatalf("ListBudgets(ns-a, limit=1, offset=1) = %d items, %v; want 1", len(listPage), err)
		}
		listAll, err := s.ListBudgets(ctx, "*", 50, 0)
		if err != nil || len(listAll) != 3 {
			t.Fatalf("ListBudgets(*) = %d items, %v; want 3", len(listAll), err)
		}
	})

	t.Run("BindUsageExhaustionDeletedRetentionAndGC", func(t *testing.T) {
		const ns = "ns-ledger"
		_, err := s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-shared", Atespace: ns, Uid: "uid-shared"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    1000,
				v1alpha1.BudgetUnitToolCalls: 20,
			}},
		})
		if err != nil {
			t.Fatalf("CreateBudget(b-shared): %v", err)
		}
		_, err = s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-secondary", Atespace: ns, Uid: "uid-sec"},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens: 5000,
			}},
		})
		if err != nil {
			t.Fatalf("CreateBudget(b-secondary): %v", err)
		}
		_, err = s.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-closed", Atespace: ns},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 0}},
		})
		if err != nil {
			t.Fatalf("CreateBudget(b-closed): %v", err)
		}

		// Save live tasks so DeleteBudget GC check exercises live tasks table too.
		if err := s.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: ns, Uid: "tuid-1"},
			Spec:     &v1alpha1.TaskSpec{SessionId: "sess-1"},
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "t2", Atespace: ns, Uid: "tuid-2"},
			Spec:     &v1alpha1.TaskSpec{SessionId: "sess-2"},
		}); err != nil {
			t.Fatal(err)
		}

		// Binding against a missing or exhausted budget fails atomically with no partial binding.
		if err := s.BindTaskBudgets(ctx, ns, "tuid-1", "t1", []string{"b-shared", "nope"}); !errors.Is(err, store.ErrBudgetNotFound) {
			t.Fatalf("BindTaskBudgets(missing) = %v, want ErrBudgetNotFound", err)
		}
		if err := s.BindTaskBudgets(ctx, ns, "tuid-1", "t1", []string{"b-shared", "b-closed"}); !errors.Is(err, store.ErrBudgetExhausted) {
			t.Fatalf("BindTaskBudgets(exhausted) = %v, want ErrBudgetExhausted", err)
		}
		if bs, err := s.ListBudgetsForTask(ctx, ns, "tuid-1"); err != nil || len(bs) != 0 {
			t.Fatalf("failed BindTaskBudgets left partial bindings: %v, %v", bs, err)
		}

		// Bind t1 -> [b-shared], t2 -> [b-secondary, b-shared].
		if err := s.BindTaskBudgets(ctx, ns, "tuid-1", "t1", []string{"b-shared"}); err != nil {
			t.Fatalf("BindTaskBudgets(t1): %v", err)
		}
		if err := s.BindTaskBudgets(ctx, ns, "tuid-2", "t2", []string{"b-shared", "b-secondary"}); err != nil {
			t.Fatalf("BindTaskBudgets(t2): %v", err)
		}

		// ListBudgetsForTask returns budgets sorted by name ascending.
		t2Budgets, err := s.ListBudgetsForTask(ctx, ns, "tuid-2")
		if err != nil || len(t2Budgets) != 2 ||
			t2Budgets[0].GetMetadata().GetName() != "b-secondary" ||
			t2Budgets[1].GetMetadata().GetName() != "b-shared" {
			t.Fatalf("ListBudgetsForTask(t2) = %v, %v; want [b-secondary b-shared]", t2Budgets, err)
		}

		activeNames, err := s.ListActiveTaskNamesForBudget(ctx, ns, "b-shared")
		if err != nil || !slices.Equal(activeNames, []string{"t1", "t2"}) {
			t.Fatalf("ListActiveTaskNamesForBudget = %v, %v; want [t1 t2]", activeNames, err)
		}

		// Ignored inputs: empty epochID and negative values.
		if ex, tasks, err := s.UpsertTaskUsage(ctx, ns, "tuid-1", "agent_service", "", map[string]int64{v1alpha1.BudgetUnitTokens: 9999}); err != nil || len(ex) != 0 || len(tasks) != 0 {
			t.Fatalf("empty epochID upsert = %v, %v, %v; want no-op", ex, tasks, err)
		}
		if ex, tasks, err := s.UpsertTaskUsage(ctx, ns, "tuid-1", "agent_service", "ep-1", map[string]int64{v1alpha1.BudgetUnitTokens: -50}); err != nil || len(ex) != 0 || len(tasks) != 0 {
			t.Fatalf("negative upsert = %v, %v, %v; want no-op", ex, tasks, err)
		}

		// Monotonic GREATEST within same epoch + sum across epochs.
		if ex, _, err := s.UpsertTaskUsage(ctx, ns, "tuid-1", "agent_service", "ep-1", map[string]int64{
			v1alpha1.BudgetUnitTokens:    400,
			v1alpha1.BudgetUnitToolCalls: 3,
		}); err != nil || len(ex) != 0 {
			t.Fatalf("UpsertTaskUsage(t1 ep-1 400): ex=%v err=%v", ex, err)
		}
		// Smaller value in same epoch must not decrease max_seen.
		if ex, _, err := s.UpsertTaskUsage(ctx, ns, "tuid-1", "agent_service", "ep-1", map[string]int64{
			v1alpha1.BudgetUnitTokens: 150,
		}); err != nil || len(ex) != 0 {
			t.Fatalf("UpsertTaskUsage(t1 ep-1 150): ex=%v err=%v", ex, err)
		}
		// Second epoch sums with first.
		if ex, _, err := s.UpsertTaskUsage(ctx, ns, "tuid-1", "agent_service", "ep-2", map[string]int64{
			v1alpha1.BudgetUnitTokens: 200,
		}); err != nil || len(ex) != 0 {
			t.Fatalf("UpsertTaskUsage(t1 ep-2 200): ex=%v err=%v", ex, err)
		}

		t1Usage, err := s.GetTaskUsage(ctx, ns, "tuid-1")
		wantT1 := map[string]int64{v1alpha1.BudgetUnitTokens: 600, v1alpha1.BudgetUnitToolCalls: 3}
		if err != nil || !maps.Equal(t1Usage, wantT1) {
			t.Fatalf("GetTaskUsage(t1) = %v, %v; want %v", t1Usage, err, wantT1)
		}

		// Persist cursor for t1, then delete t1: spend stays, cursor removed, t1 no longer active.
		if err := s.SetTaskAgentCursor(ctx, ns, "tuid-1", 42); err != nil {
			t.Fatal(err)
		}
		if err := s.MarkTaskDeletedInBudgets(ctx, ns, "tuid-1"); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteTask(ctx, ns, "t1"); err != nil {
			t.Fatal(err)
		}
		if cur, err := s.GetTaskAgentCursor(ctx, ns, "tuid-1"); err != nil || cur != 0 {
			t.Fatalf("GetTaskAgentCursor after MarkTaskDeletedInBudgets = %d, %v; want 0", cur, err)
		}

		// b-shared still reflects deleted t1's 600 tokens in both GetBudget and ListBudgets.
		gotShared, err := s.GetBudget(ctx, ns, "b-shared")
		if err != nil || gotShared.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 600 {
			t.Fatalf("GetBudget(b-shared) after t1 delete = %+v, %v; want 600 tokens", gotShared.GetStatus(), err)
		}
		listed, err := s.ListBudgets(ctx, ns, 50, 0)
		if err != nil {
			t.Fatal(err)
		}
		var foundShared *v1alpha1.Budget
		for _, b := range listed {
			if b.GetMetadata().GetName() == "b-shared" {
				foundShared = b
			}
		}
		if foundShared == nil || foundShared.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 600 {
			t.Fatalf("ListBudgets(b-shared) usage = %+v; want 600 tokens", foundShared.GetStatus())
		}

		// Task 2 reports 400 tokens -> combined 600 + 400 = 1000 exhausts b-shared!
		// Only active task t2 (not deleted t1) should be returned in activeTasksToSuspend.
		newlyExhausted, toSuspend, err := s.UpsertTaskUsage(ctx, ns, "tuid-2", "agent_service", "ep-a", map[string]int64{
			v1alpha1.BudgetUnitTokens: 400,
		})
		if err != nil {
			t.Fatalf("UpsertTaskUsage(t2 400): %v", err)
		}
		if len(newlyExhausted) != 1 || newlyExhausted[0].GetMetadata().GetName() != "b-shared" {
			t.Fatalf("newlyExhausted = %v, want [b-shared]", newlyExhausted)
		}
		if newlyExhausted[0].GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			t.Fatalf("state = %v, want EXHAUSTED", newlyExhausted[0].GetStatus().GetState())
		}
		wantMsg := `budget "b-shared" exhausted: tokens usage 1000 reached limit 1000`
		if newlyExhausted[0].GetStatus().GetMessage() != wantMsg {
			t.Fatalf("message = %q, want %q", newlyExhausted[0].GetStatus().GetMessage(), wantMsg)
		}
		if !slices.Equal(toSuspend, []string{"t2"}) {
			t.Fatalf("activeTasksToSuspend = %v, want [t2]", toSuspend)
		}

		// Replay does not re-trigger newlyExhausted.
		if ex, tasks, err := s.UpsertTaskUsage(ctx, ns, "tuid-2", "agent_service", "ep-a", map[string]int64{
			v1alpha1.BudgetUnitTokens: 400,
		}); err != nil || len(ex) != 0 || len(tasks) != 0 {
			t.Fatalf("idempotent replay = %v, %v, %v; want empty", ex, tasks, err)
		}

		// ListExhaustedBudgetsWithActiveTasks includes b-shared (t2 active) and excludes b-closed (no tasks) and b-secondary (ACTIVE).
		exhaustedItems, err := s.ListExhaustedBudgetsWithActiveTasks(ctx)
		if err != nil {
			t.Fatalf("ListExhaustedBudgetsWithActiveTasks: %v", err)
		}
		var matchedItem *store.ExhaustedBudgetTasks
		for i := range exhaustedItems {
			if exhaustedItems[i].Atespace == ns && exhaustedItems[i].Budget.GetMetadata().GetName() == "b-shared" {
				matchedItem = &exhaustedItems[i]
			}
			if exhaustedItems[i].Atespace == ns && exhaustedItems[i].Budget.GetMetadata().GetName() == "b-closed" {
				t.Fatalf("b-closed with no active tasks should not be returned")
			}
		}
		if matchedItem == nil || !slices.Equal(matchedItem.TaskNames, []string{"t2"}) {
			t.Fatalf("exhaustedItems = %+v; want b-shared with [t2]", exhaustedItems)
		}

		// UpdateBudget top-up flips EXHAUSTED -> ACTIVE and clears status.message.
		toppedUp, suspendAfterTopUp, err := s.UpdateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-shared", Atespace: ns},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    2000,
				v1alpha1.BudgetUnitToolCalls: 20,
			}},
		})
		if err != nil {
			t.Fatalf("UpdateBudget(top-up): %v", err)
		}
		if toppedUp.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE ||
			toppedUp.GetStatus().GetMessage() != "" ||
			len(suspendAfterTopUp) != 0 ||
			toppedUp.GetMetadata().GetUid() != "uid-shared" {
			t.Fatalf("after top-up: budget=%+v suspend=%v", toppedUp, suspendAfterTopUp)
		}

		// UpdateBudget tightening below current usage (and limit == 0) flips ACTIVE -> EXHAUSTED and returns active tasks.
		tightened, suspendAfterTighten, err := s.UpdateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "b-shared", Atespace: ns},
			Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
				v1alpha1.BudgetUnitTokens:    2000,
				v1alpha1.BudgetUnitToolCalls: 0,
			}},
		})
		if err != nil {
			t.Fatalf("UpdateBudget(tighten): %v", err)
		}
		if tightened.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED ||
			!strings.Contains(tightened.GetStatus().GetMessage(), v1alpha1.BudgetUnitToolCalls) ||
			!slices.Equal(suspendAfterTighten, []string{"t2"}) {
			t.Fatalf("after tighten: budget=%+v suspend=%v", tightened.GetStatus(), suspendAfterTighten)
		}

		// UpdateBudget on missing budget returns ErrNotFound.
		if _, _, err := s.UpdateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "missing", Atespace: ns},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 100}},
		}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("UpdateBudget(missing) = %v, want ErrNotFound", err)
		}

		// DeleteBudget fails ErrBudgetInUse while t2 is active.
		if err := s.DeleteBudget(ctx, ns, "b-shared"); !errors.Is(err, store.ErrBudgetInUse) {
			t.Fatalf("DeleteBudget(in-use) = %v, want ErrBudgetInUse", err)
		}

		// Delete t2, then DeleteBudget(b-shared): t1's orphaned usage is GC'd,
		// while t2's usage is preserved because b-secondary still binds t2.
		if err := s.MarkTaskDeletedInBudgets(ctx, ns, "tuid-2"); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteTask(ctx, ns, "t2"); err != nil {
			t.Fatal(err)
		}
		if err := s.DeleteBudget(ctx, ns, "b-shared"); err != nil {
			t.Fatalf("DeleteBudget(b-shared): %v", err)
		}
		if err := s.DeleteBudget(ctx, ns, "b-shared"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("DeleteBudget(already deleted) = %v, want ErrNotFound", err)
		}

		if u1, err := s.GetTaskUsage(ctx, ns, "tuid-1"); err != nil || len(u1) != 0 {
			t.Fatalf("GetTaskUsage(t1) after GC = %v, %v; want empty", u1, err)
		}
		sec, err := s.GetBudget(ctx, ns, "b-secondary")
		if err != nil || sec.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 400 {
			t.Fatalf("b-secondary usage after deleting b-shared = %+v, %v; want 400", sec.GetStatus(), err)
		}

		// Deleting b-secondary now GCs t2's usage_ledger rows as well.
		if err := s.DeleteBudget(ctx, ns, "b-secondary"); err != nil {
			t.Fatalf("DeleteBudget(b-secondary): %v", err)
		}
		if u2, err := s.GetTaskUsage(ctx, ns, "tuid-2"); err != nil || len(u2) != 0 {
			t.Fatalf("GetTaskUsage(t2) after GC = %v, %v; want empty", u2, err)
		}
	})

	t.Run("CursorsSessionLookupAndConditions", func(t *testing.T) {
		const ns = "ns-ops"
		// Monotonic cursors.
		if cur, err := s.GetTaskAgentCursor(ctx, ns, "u1"); err != nil || cur != 0 {
			t.Fatalf("initial cursor = %d, %v; want 0", cur, err)
		}
		if err := s.SetTaskAgentCursor(ctx, ns, "u1", 10); err != nil {
			t.Fatal(err)
		}
		if err := s.SetTaskAgentCursor(ctx, ns, "u1", 4); err != nil {
			t.Fatal(err)
		}
		if cur, err := s.GetTaskAgentCursor(ctx, ns, "u1"); err != nil || cur != 10 {
			t.Fatalf("cursor after stale write = %d, %v; want 10", cur, err)
		}
		if err := s.SetTaskAgentCursor(ctx, ns, "u1", 25); err != nil {
			t.Fatal(err)
		}
		if cur, err := s.GetTaskAgentCursor(ctx, ns, "u1"); err != nil || cur != 25 {
			t.Fatalf("cursor after advance = %d, %v; want 25", cur, err)
		}

		// FindTaskBySessionID matches spec.session_id or metadata.uid.
		task := &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "t-sess", Atespace: ns, Uid: "uid-sess-task"},
			Spec:     &v1alpha1.TaskSpec{SessionId: "custom-session-id"},
			Status: &v1alpha1.TaskStatus{
				Conditions: []*v1alpha1.Condition{{
					Type:    v1alpha1.ConditionWorkspaceReady,
					Status:  "True",
					Reason:  v1alpha1.ReasonSetupComplete,
					Message: "ready",
				}},
			},
		}
		if err := s.SaveTask(ctx, task); err != nil {
			t.Fatal(err)
		}
		bySess, err := s.FindTaskBySessionID(ctx, ns, "custom-session-id")
		if err != nil || bySess.GetMetadata().GetName() != "t-sess" {
			t.Fatalf("FindTaskBySessionID(spec.session_id) = %v, %v", bySess, err)
		}
		byUID, err := s.FindTaskBySessionID(ctx, ns, "uid-sess-task")
		if err != nil || byUID.GetMetadata().GetName() != "t-sess" {
			t.Fatalf("FindTaskBySessionID(metadata.uid) = %v, %v", byUID, err)
		}
		if _, err := s.FindTaskBySessionID(ctx, "other-ns", "custom-session-id"); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("FindTaskBySessionID(other-ns) = %v, want ErrNotFound", err)
		}

		// Atomic UpsertTaskCondition & RemoveTaskCondition preserve WorkspaceReady.
		if err := s.UpsertTaskCondition(ctx, ns, "missing", &v1alpha1.Condition{Type: v1alpha1.ConditionBudgetSatisfied}); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("UpsertTaskCondition(missing) = %v, want ErrNotFound", err)
		}
		if err := s.RemoveTaskCondition(ctx, ns, "missing", v1alpha1.ConditionBudgetSatisfied); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("RemoveTaskCondition(missing) = %v, want ErrNotFound", err)
		}

		if err := s.UpsertTaskCondition(ctx, ns, "t-sess", &v1alpha1.Condition{
			Type:    v1alpha1.ConditionBudgetSatisfied,
			Status:  "False",
			Reason:  v1alpha1.ReasonBudgetExhausted,
			Message: "budget exhausted",
		}); err != nil {
			t.Fatalf("UpsertTaskCondition: %v", err)
		}
		got, err := s.GetTask(ctx, ns, "t-sess")
		if err != nil {
			t.Fatal(err)
		}
		if len(got.GetStatus().GetConditions()) != 2 {
			t.Fatalf("conditions after upsert = %+v, want 2 (WorkspaceReady + BudgetSatisfied)", got.GetStatus().GetConditions())
		}
		var wsReady, budgetSatisfied *v1alpha1.Condition
		for _, c := range got.GetStatus().GetConditions() {
			switch c.GetType() {
			case v1alpha1.ConditionWorkspaceReady:
				wsReady = c
			case v1alpha1.ConditionBudgetSatisfied:
				budgetSatisfied = c
			}
		}
		if wsReady == nil || wsReady.GetStatus() != "True" {
			t.Fatalf("WorkspaceReady clobbered: %+v", wsReady)
		}
		if budgetSatisfied == nil || budgetSatisfied.GetStatus() != "False" || budgetSatisfied.GetReason() != v1alpha1.ReasonBudgetExhausted {
			t.Fatalf("BudgetSatisfied = %+v", budgetSatisfied)
		}

		// RemoveTaskCondition removes only BudgetSatisfied and preserves WorkspaceReady.
		if err := s.RemoveTaskCondition(ctx, ns, "t-sess", v1alpha1.ConditionBudgetSatisfied); err != nil {
			t.Fatalf("RemoveTaskCondition: %v", err)
		}
		got, err = s.GetTask(ctx, ns, "t-sess")
		if err != nil {
			t.Fatal(err)
		}
		if len(got.GetStatus().GetConditions()) != 1 || got.GetStatus().GetConditions()[0].GetType() != v1alpha1.ConditionWorkspaceReady {
			t.Fatalf("conditions after remove = %+v, want only WorkspaceReady", got.GetStatus().GetConditions())
		}
	})
}
