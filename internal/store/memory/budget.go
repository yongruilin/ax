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

package memory

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

type budgetEntry struct {
	budget     *v1alpha1.Budget
	claimUntil *time.Time
}

func defaultAtespace(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

func cloneWindow(w *store.ActiveWindow) *store.ActiveWindow {
	if w == nil {
		return nil
	}
	cp := *w
	cp.ActiveSince = cloneTimePtr(w.ActiveSince)
	cp.ProjectedExhaustionAt = cloneTimePtr(w.ProjectedExhaustionAt)
	return &cp
}

func budgetTargetInfo(b *v1alpha1.Budget) (kind, value, specUID string, err error) {
	t := b.GetSpec().GetTarget()
	if t == nil {
		return "", "", "", errors.New("budget target is required")
	}
	if tt := t.GetTask(); tt != nil {
		if tt.GetName() == "" {
			return "", "", "", errors.New("budget task target name is required")
		}
		return "task", tt.GetName(), tt.GetUid(), nil
	}
	if st := t.GetSession(); st != nil {
		if st.GetId() == "" {
			return "", "", "", errors.New("budget session target id is required")
		}
		return "session", st.GetId(), "", nil
	}
	return "", "", "", errors.New("budget target must specify task or session")
}

func budgetLimitMs(b *v1alpha1.Budget) (int64, bool) {
	if d := b.GetSpec().GetLimits().GetActiveDuration(); d != nil {
		return d.AsDuration().Milliseconds(), true
	}
	return 0, false
}

// SaveTaskAndPinBudgets atomically upserts task and pins any unbound
// non-INACTIVE task budgets targeting task.Metadata.Name to task.Metadata.Uid.
func (s *MemoryStore) SaveTaskAndPinBudgets(_ context.Context, task *v1alpha1.Task) ([]*v1alpha1.Budget, error) {
	if task.Metadata == nil {
		task.Metadata = &v1alpha1.ObjectMeta{}
	}
	if task.Metadata.Name == "" {
		return nil, errors.New("task name is required")
	}
	task.Metadata.Atespace = defaultAtespace(task.Metadata.Atespace)
	if task.ApiVersion == "" {
		task.ApiVersion = v1alpha1.APIVersion
	}
	if task.Kind == "" {
		task.Kind = v1alpha1.KindTask
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	atespace := task.Metadata.Atespace
	taskName := task.Metadata.Name
	taskUID := task.Metadata.Uid

	s.tasks[taskKey(atespace, taskName)] = clone(task)

	if taskUID == "" || task.Metadata.DeleteTime != nil {
		return nil, nil
	}

	var pinned []*v1alpha1.Budget
	for _, entry := range s.budgets {
		b := entry.budget
		if b.GetMetadata().GetAtespace() != atespace {
			continue
		}
		if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
			continue
		}
		if b.GetStatus().GetTargetUid() != "" {
			continue
		}
		tt := b.GetSpec().GetTarget().GetTask()
		if tt == nil || tt.GetName() != taskName {
			continue
		}
		if tt.GetUid() != "" && tt.GetUid() != taskUID {
			continue
		}
		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		b.Status.TargetUid = taskUID
		b.Status.Version++
		b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, &v1alpha1.Condition{
			Type:       v1alpha1.BudgetConditionBound,
			Status:     "True",
			Reason:     v1alpha1.BudgetReasonBound,
			Message:    fmt.Sprintf("Bound to task %q (uid %s)", taskName, taskUID),
			UpdateTime: timestamppb.New(now),
		}, now)
		b.Metadata.UpdateTime = timestamppb.New(now)
		pinned = append(pinned, clone(b))
	}

	if len(pinned) > 0 {
		sortBudgetsAsc(pinned)
		s.recomputeProjectedExhaustionLocked(atespace, taskUID)
	}
	return pinned, nil
}

// UpsertTaskCondition atomically updates or inserts cond on the stored task
// without clobbering unrelated conditions (such as WorkspaceReady).
func (s *MemoryStore) UpsertTaskCondition(_ context.Context, atespace, name string, cond *v1alpha1.Condition) error {
	key := taskKey(atespace, name)
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if t.Status == nil {
		t.Status = &v1alpha1.TaskStatus{}
	}
	t.Status.Conditions = store.UpsertCondition(t.Status.Conditions, cond, s.now().UTC())
	return nil
}

// RemoveTaskCondition atomically removes condType from the stored task without
// modifying unrelated conditions.
func (s *MemoryStore) RemoveTaskCondition(_ context.Context, atespace, name, condType string) error {
	key := taskKey(atespace, name)
	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if t.Status == nil {
		return nil
	}
	t.Status.Conditions = store.RemoveCondition(t.Status.Conditions, condType)
	return nil
}

// CreateBudgetAndPin atomically inserts a new Budget and pins status.target_uid
// to a live Task if one exists (DeleteTime == nil).
func (s *MemoryStore) CreateBudgetAndPin(_ context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, *v1alpha1.Task, error) {
	if budget == nil || budget.Metadata == nil || budget.Metadata.Name == "" {
		return nil, nil, errors.New("budget name is required")
	}
	targetKind, targetValue, specUID, err := budgetTargetInfo(budget)
	if err != nil {
		return nil, nil, err
	}

	cp := clone(budget)
	cp.Metadata.Atespace = defaultAtespace(cp.Metadata.Atespace)
	if cp.ApiVersion == "" {
		cp.ApiVersion = v1alpha1.APIVersion
	}
	if cp.Kind == "" {
		cp.Kind = v1alpha1.KindBudget
	}

	atespace := cp.Metadata.Atespace
	name := cp.Metadata.Name
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.budgets[key]; exists {
		return nil, nil, store.ErrAlreadyExists
	}

	now := s.now().UTC()
	if cp.Metadata.CreateTime == nil {
		cp.Metadata.CreateTime = timestamppb.New(now)
	}
	cp.Metadata.UpdateTime = timestamppb.New(now)

	var boundTask *v1alpha1.Task
	var targetUID string
	if targetKind == "task" {
		if t, ok := s.tasks[taskKey(atespace, targetValue)]; ok && t.GetMetadata().GetDeleteTime() == nil {
			if specUID == "" || specUID == t.GetMetadata().GetUid() {
				boundTask = clone(t)
				targetUID = t.GetMetadata().GetUid()
			}
		}
		// Enforce partial unique indexes:
		//  - budgets_task_unpinned_uniq: (atespace, target_value) WHERE target_kind='task' AND target_uid='' AND state<>'INACTIVE'
		//  - budgets_task_pinned_uniq:   (atespace, target_uid)   WHERE target_kind='task' AND target_uid<>'' AND state<>'INACTIVE'
		for _, existing := range s.budgets {
			eb := existing.budget
			if eb.GetMetadata().GetAtespace() != atespace {
				continue
			}
			if eb.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
				continue
			}
			ett := eb.GetSpec().GetTarget().GetTask()
			if ett == nil {
				continue
			}
			existingUID := eb.GetStatus().GetTargetUid()
			if targetUID == "" {
				if existingUID == "" && ett.GetName() == targetValue {
					return nil, nil, store.ErrBudgetTargetConflict
				}
			} else {
				if existingUID == targetUID {
					return nil, nil, store.ErrBudgetTargetConflict
				}
			}
		}
	}

	var boundCond *v1alpha1.Condition
	if boundTask != nil {
		boundCond = &v1alpha1.Condition{
			Type:       v1alpha1.BudgetConditionBound,
			Status:     "True",
			Reason:     v1alpha1.BudgetReasonBound,
			Message:    fmt.Sprintf("Bound to task %q (uid %s)", targetValue, targetUID),
			UpdateTime: timestamppb.New(now),
		}
	} else {
		boundCond = &v1alpha1.Condition{
			Type:       v1alpha1.BudgetConditionBound,
			Status:     "False",
			Reason:     v1alpha1.BudgetReasonPendingTarget,
			Message:    fmt.Sprintf("Waiting for target %s %q", targetKind, targetValue),
			UpdateTime: timestamppb.New(now),
		}
	}

	cp.Status = &v1alpha1.BudgetStatus{
		State:     v1alpha1.BudgetState_BUDGET_STATE_ACTIVE,
		TargetUid: targetUID,
		Usage:     &v1alpha1.BudgetUsage{ActiveDuration: durationpb.New(0)},
		Conditions: []*v1alpha1.Condition{
			boundCond,
			{
				Type:       v1alpha1.BudgetConditionWithinLimits,
				Status:     "True",
				Reason:     v1alpha1.BudgetReasonWithinLimits,
				Message:    "Within configured limits",
				UpdateTime: timestamppb.New(now),
			},
		},
		Version: 1,
	}

	s.budgets[key] = &budgetEntry{budget: clone(cp)}
	if targetKind == "task" && targetUID != "" {
		s.recomputeProjectedExhaustionLocked(atespace, targetUID)
	}
	return clone(cp), boundTask, nil
}

// GetBudget returns the stored budget by atespace and name.
func (s *MemoryStore) GetBudget(_ context.Context, atespace, name string) (*v1alpha1.Budget, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	entry, ok := s.budgets[taskKey(atespace, name)]
	if !ok {
		return nil, store.ErrNotFound
	}
	return clone(entry.budget), nil
}

// ListBudgets lists budgets in atespace (or all when atespace is "" or "*").
func (s *MemoryStore) ListBudgets(_ context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Budget, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*v1alpha1.Budget
	for _, entry := range s.budgets {
		b := entry.budget
		if atespace == "" || atespace == "*" || b.GetMetadata().GetAtespace() == atespace {
			result = append(result, clone(b))
		}
	}
	sortByKey(result)
	return paginate(result, limit, offset), nil
}

// ListBudgetsForTask returns all non-INACTIVE task budgets governing
// (taskName, taskUID), sorted by (atespace, name) ascending.
func (s *MemoryStore) ListBudgetsForTask(_ context.Context, atespace, taskName, taskUID string) ([]*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*v1alpha1.Budget
	for _, entry := range s.budgets {
		b := entry.budget
		if b.GetMetadata().GetAtespace() != atespace {
			continue
		}
		if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
			continue
		}
		tt := b.GetSpec().GetTarget().GetTask()
		if tt == nil {
			continue
		}
		pinnedUID := b.GetStatus().GetTargetUid()
		specUID := tt.GetUid()
		matchesPinned := pinnedUID != "" && taskUID != "" && pinnedUID == taskUID
		matchesUnpinned := pinnedUID == "" && tt.GetName() == taskName && (specUID == "" || (taskUID != "" && specUID == taskUID))
		if matchesPinned || matchesUnpinned {
			result = append(result, clone(b))
		}
	}
	sortBudgetsAsc(result)
	return result, nil
}

// UpdateBudget updates a budget with optional CAS (expectedVersion > 0),
// bumps status.version, clears claim_until, and recomputes projected_exhaustion_at.
func (s *MemoryStore) UpdateBudget(_ context.Context, budget *v1alpha1.Budget, expectedVersion int64) (*v1alpha1.Budget, error) {
	if budget == nil || budget.Metadata == nil || budget.Metadata.Name == "" {
		return nil, errors.New("budget name is required")
	}
	targetKind, _, _, err := budgetTargetInfo(budget)
	if err != nil {
		return nil, err
	}
	atespace := defaultAtespace(budget.Metadata.Atespace)
	name := budget.Metadata.Name
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.budgets[key]
	if !ok {
		return nil, store.ErrNotFound
	}
	cur := entry.budget
	curVersion := cur.GetStatus().GetVersion()
	if expectedVersion > 0 && curVersion != expectedVersion {
		return nil, store.ErrVersionMismatch
	}

	now := s.now().UTC()
	updated := clone(budget)
	updated.Metadata.Atespace = atespace
	if updated.ApiVersion == "" {
		updated.ApiVersion = v1alpha1.APIVersion
	}
	if updated.Kind == "" {
		updated.Kind = v1alpha1.KindBudget
	}
	if updated.Metadata.Uid == "" {
		updated.Metadata.Uid = cur.GetMetadata().GetUid()
	}
	if updated.Metadata.CreateTime == nil {
		updated.Metadata.CreateTime = cur.GetMetadata().GetCreateTime()
	}
	updated.Metadata.UpdateTime = timestamppb.New(now)

	if updated.Status == nil {
		updated.Status = clone(cur.GetStatus())
	}
	if updated.Status == nil {
		updated.Status = &v1alpha1.BudgetStatus{}
	}
	if updated.Status.State == v1alpha1.BudgetState_BUDGET_STATE_UNSPECIFIED {
		updated.Status.State = cur.GetStatus().GetState()
	}
	if updated.Status.TargetUid == "" && cur.GetStatus().GetTargetUid() != "" {
		updated.Status.TargetUid = cur.GetStatus().GetTargetUid()
	}
	updated.Status.Version = curVersion + 1

	entry.budget = clone(updated)
	entry.claimUntil = nil

	if targetKind == "task" && updated.Status.TargetUid != "" {
		s.recomputeProjectedExhaustionLocked(atespace, updated.Status.TargetUid)
	}
	return clone(updated), nil
}

// MarkBudgetExhaustedCAS atomically verifies version, closes the active window,
// marks the budget EXHAUSTED with snapshotted usage & budgetCond, bumps version,
// and upserts taskCond on the task.
func (s *MemoryStore) MarkBudgetExhaustedCAS(
	_ context.Context,
	atespace, budgetName string,
	expectedVersion int64,
	taskName, actorUID string,
	taskCond, budgetCond *v1alpha1.Condition,
) (*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, budgetName)

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.budgets[key]
	if !ok {
		return nil, store.ErrNotFound
	}
	cur := entry.budget
	curVersion := cur.GetStatus().GetVersion()
	if expectedVersion > 0 && curVersion != expectedVersion {
		return nil, store.ErrVersionMismatch
	}
	if cur.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		return nil, store.ErrVersionMismatch
	}

	now := s.now().UTC()
	var accumMs int64
	var foundWindow bool
	if actorUID != "" {
		if w, ok := s.windows[taskKey(atespace, actorUID)]; ok {
			s.closeWindowInPlaceLocked(w, now)
			accumMs = w.AccumulatedActiveMs
			foundWindow = true
		}
	} else if targetUID := cur.GetStatus().GetTargetUid(); targetUID != "" {
		for _, w := range s.windows {
			if w.Atespace == atespace && w.TaskUID == targetUID {
				s.closeWindowInPlaceLocked(w, now)
				accumMs += w.AccumulatedActiveMs
				foundWindow = true
			}
		}
	}

	if cur.Status == nil {
		cur.Status = &v1alpha1.BudgetStatus{}
	}
	cur.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
	if foundWindow || cur.Status.Usage == nil {
		cur.Status.Usage = &v1alpha1.BudgetUsage{
			ActiveDuration: durationpb.New(time.Duration(accumMs) * time.Millisecond),
		}
	}
	if budgetCond != nil {
		cur.Status.Conditions = store.UpsertCondition(cur.Status.Conditions, budgetCond, now)
	}
	cur.Status.Version = curVersion + 1
	cur.Metadata.UpdateTime = timestamppb.New(now)
	entry.claimUntil = nil

	if taskCond != nil && taskName != "" {
		if t, ok := s.tasks[taskKey(atespace, taskName)]; ok {
			if t.Status == nil {
				t.Status = &v1alpha1.TaskStatus{}
			}
			t.Status.Conditions = store.UpsertCondition(t.Status.Conditions, taskCond, now)
		}
	}

	return clone(cur), nil
}

// FreezeTaskBudgetsOnDelete atomically closes any active window for the task,
// snapshots final usage, marks governing budgets INACTIVE with TargetDeleted,
// and preserves target_uid (even when actorUID is empty).
func (s *MemoryStore) FreezeTaskBudgetsOnDelete(_ context.Context, atespace, taskName, taskUID, actorUID string) ([]*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	var accumMs int64
	if actorUID != "" {
		if w, ok := s.windows[taskKey(atespace, actorUID)]; ok {
			s.closeWindowInPlaceLocked(w, now)
			accumMs = w.AccumulatedActiveMs
		}
	} else if taskUID != "" {
		for _, w := range s.windows {
			if w.Atespace == atespace && w.TaskUID == taskUID {
				s.closeWindowInPlaceLocked(w, now)
				accumMs += w.AccumulatedActiveMs
			}
		}
	}

	var frozen []*v1alpha1.Budget
	for _, entry := range s.budgets {
		b := entry.budget
		if b.GetMetadata().GetAtespace() != atespace {
			continue
		}
		if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
			continue
		}
		tt := b.GetSpec().GetTarget().GetTask()
		if tt == nil {
			continue
		}
		pinnedUID := b.GetStatus().GetTargetUid()
		specUID := tt.GetUid()
		matchesPinned := pinnedUID != "" && taskUID != "" && pinnedUID == taskUID
		matchesUnpinned := pinnedUID == "" && tt.GetName() == taskName && (specUID == "" || (taskUID != "" && specUID == taskUID))
		if !matchesPinned && !matchesUnpinned {
			continue
		}
		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		if b.Status.TargetUid == "" && taskUID != "" {
			b.Status.TargetUid = taskUID
		}
		b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_INACTIVE
		b.Status.Usage = &v1alpha1.BudgetUsage{
			ActiveDuration: durationpb.New(time.Duration(accumMs) * time.Millisecond),
		}
		b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, &v1alpha1.Condition{
			Type:       v1alpha1.BudgetConditionBound,
			Status:     "False",
			Reason:     v1alpha1.BudgetReasonTargetDeleted,
			Message:    fmt.Sprintf("Target task %q was deleted", taskName),
			UpdateTime: timestamppb.New(now),
		}, now)
		b.Status.Version++
		b.Metadata.UpdateTime = timestamppb.New(now)
		entry.claimUntil = nil
		frozen = append(frozen, clone(b))
	}
	sortBudgetsAsc(frozen)
	return frozen, nil
}

// DeleteBudget deletes a budget by atespace and name, returning ErrNotFound if
// missing, and recomputes/clears projected_exhaustion_at on any open window.
func (s *MemoryStore) DeleteBudget(_ context.Context, atespace, name string) error {
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	entry, ok := s.budgets[key]
	if !ok {
		return store.ErrNotFound
	}
	targetUID := entry.budget.GetStatus().GetTargetUid()
	isTask := entry.budget.GetSpec().GetTarget().GetTask() != nil
	delete(s.budgets, key)

	if isTask && targetUID != "" {
		s.recomputeProjectedExhaustionLocked(atespace, targetUID)
	}
	return nil
}

// EnsureActorWindow idempotently inserts a 0ms closed active-window row on
// CreateTask so task_uid -> actor_uid lookups work before the first resume.
func (s *MemoryStore) EnsureActorWindow(_ context.Context, atespace, actorUID, taskName, taskUID, sessionID string) error {
	if actorUID == "" {
		return errors.New("actor UID is required")
	}
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, actorUID)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.windows[key]; exists {
		return nil
	}
	s.windows[key] = &store.ActiveWindow{
		Atespace:  atespace,
		ActorUID:  actorUID,
		TaskName:  taskName,
		TaskUID:   taskUID,
		SessionID: sessionID,
		UpdatedAt: s.now().UTC(),
	}
	return nil
}

// OpenActiveWindow idempotently opens an actor's active window and computes
// projected_exhaustion_at from any governing ACTIVE budget.
func (s *MemoryStore) OpenActiveWindow(_ context.Context, atespace, actorUID, taskName, taskUID, sessionID string) (*store.ActiveWindow, error) {
	if actorUID == "" {
		return nil, errors.New("actor UID is required")
	}
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, actorUID)

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	w, ok := s.windows[key]
	if !ok {
		w = &store.ActiveWindow{
			Atespace:  atespace,
			ActorUID:  actorUID,
			TaskName:  taskName,
			TaskUID:   taskUID,
			SessionID: sessionID,
		}
		s.windows[key] = w
	} else {
		if taskName != "" {
			w.TaskName = taskName
		}
		if taskUID != "" {
			w.TaskUID = taskUID
		}
		if sessionID != "" {
			w.SessionID = sessionID
		}
	}
	if w.ActiveSince == nil {
		t := now
		w.ActiveSince = &t
	}
	w.UpdatedAt = now
	if w.TaskUID != "" {
		s.recomputeProjectedExhaustionLocked(atespace, w.TaskUID)
	}
	return cloneWindow(w), nil
}

// CloseActiveWindow banks elapsed active milliseconds into accumulated_active_ms
// and clears active_since and projected_exhaustion_at.
func (s *MemoryStore) CloseActiveWindow(_ context.Context, atespace, actorUID string) (*store.ActiveWindow, error) {
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, actorUID)

	s.mu.Lock()
	defer s.mu.Unlock()

	w, ok := s.windows[key]
	if !ok {
		return nil, store.ErrNotFound
	}
	s.closeWindowInPlaceLocked(w, s.now().UTC())
	return cloneWindow(w), nil
}

// GetActorUsage returns active-duration telemetry for an actor. Returns a zero
// UsageRecord with as_of when the actor has not been seen yet.
func (s *MemoryStore) GetActorUsage(_ context.Context, atespace, actorUID string) (*v1alpha1.UsageRecord, error) {
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, actorUID)

	s.mu.RLock()
	defer s.mu.RUnlock()

	now := s.now().UTC()
	rec := &v1alpha1.UsageRecord{
		Key: &v1alpha1.UsageKey{
			Atespace: atespace,
			ActorUid: actorUID,
		},
		AccumulatedActive: durationpb.New(0),
		AsOf:              timestamppb.New(now),
		EffectiveActive:   durationpb.New(0),
		ActiveActors:      0,
	}
	w, ok := s.windows[key]
	if !ok {
		return rec, nil
	}
	accumMs := w.AccumulatedActiveMs
	effMs := accumMs
	if w.ActiveSince != nil {
		elapsedMs := max(int64(0), now.Sub(*w.ActiveSince).Milliseconds())
		effMs += elapsedMs
		rec.ActiveSince = timestamppb.New(*w.ActiveSince)
		rec.ActiveActors = 1
	}
	rec.AccumulatedActive = durationpb.New(time.Duration(accumMs) * time.Millisecond)
	rec.EffectiveActive = durationpb.New(time.Duration(effMs) * time.Millisecond)
	return rec, nil
}

// GetSessionUsage aggregates active-duration telemetry across all actors in a
// session. Returns a zero UsageRecord with as_of when unseen.
func (s *MemoryStore) GetSessionUsage(_ context.Context, atespace, sessionID string) (*v1alpha1.UsageRecord, error) {
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	now := s.now().UTC()
	var accumMs int64
	var openElapsedMs int64
	var activeActors int32
	var earliestActive *time.Time

	for _, w := range s.windows {
		if w.Atespace != atespace || w.SessionID != sessionID {
			continue
		}
		accumMs += w.AccumulatedActiveMs
		if w.ActiveSince != nil {
			activeActors++
			openElapsedMs += max(int64(0), now.Sub(*w.ActiveSince).Milliseconds())
			if earliestActive == nil || w.ActiveSince.Before(*earliestActive) {
				t := *w.ActiveSince
				earliestActive = &t
			}
		}
	}

	rec := &v1alpha1.UsageRecord{
		Key: &v1alpha1.UsageKey{
			Atespace:  atespace,
			SessionId: sessionID,
		},
		AccumulatedActive: durationpb.New(time.Duration(accumMs) * time.Millisecond),
		AsOf:              timestamppb.New(now),
		EffectiveActive:   durationpb.New(time.Duration(accumMs+openElapsedMs) * time.Millisecond),
		ActiveActors:      activeActors,
	}
	if earliestActive != nil {
		rec.ActiveSince = timestamppb.New(*earliestActive)
	}
	return rec, nil
}

// LookupTaskActorUID resolves task_uid -> actor_uid via actor_active_windows
// with zero Substrate RPCs.
func (s *MemoryStore) LookupTaskActorUID(_ context.Context, atespace, taskUID string) (string, error) {
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var latest *store.ActiveWindow
	for _, w := range s.windows {
		if w.Atespace != atespace || w.TaskUID != taskUID {
			continue
		}
		if latest == nil || w.UpdatedAt.After(latest.UpdatedAt) {
			latest = w
		}
	}
	if latest == nil {
		return "", store.ErrNotFound
	}
	return latest.ActorUID, nil
}

// ListOpenActiveWindows returns all currently open active windows ordered by
// (atespace, task_name, actor_uid).
func (s *MemoryStore) ListOpenActiveWindows(_ context.Context) ([]store.ActiveWindow, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []store.ActiveWindow
	for _, w := range s.windows {
		if w.ActiveSince != nil {
			out = append(out, *cloneWindow(w))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Atespace != out[j].Atespace {
			return out[i].Atespace < out[j].Atespace
		}
		if out[i].TaskName != out[j].TaskName {
			return out[i].TaskName < out[j].TaskName
		}
		return out[i].ActorUID < out[j].ActorUID
	})
	return out, nil
}

// ClaimDueBudgets selects up to limit due ACTIVE bound budgets whose claim lease
// is unset or expired, stamps claim_until = now + leaseTTL, and returns them.
func (s *MemoryStore) ClaimDueBudgets(_ context.Context, limit int, leaseTTL time.Duration) ([]store.DueBudget, error) {
	if limit <= 0 {
		limit = 64
	}
	if leaseTTL <= 0 {
		leaseTTL = 20 * time.Second
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	now := s.now().UTC()
	entries := make([]*budgetEntry, 0, len(s.budgets))
	for _, e := range s.budgets {
		entries = append(entries, e)
	}
	sort.Slice(entries, func(i, j int) bool {
		mi, mj := entries[i].budget.GetMetadata(), entries[j].budget.GetMetadata()
		if mi.GetAtespace() != mj.GetAtespace() {
			return mi.GetAtespace() < mj.GetAtespace()
		}
		return mi.GetName() < mj.GetName()
	})

	var claimed []store.DueBudget
	for _, e := range entries {
		if len(claimed) >= limit {
			break
		}
		b := e.budget
		if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
			continue
		}
		tt := b.GetSpec().GetTarget().GetTask()
		targetUID := b.GetStatus().GetTargetUid()
		if tt == nil || targetUID == "" {
			continue
		}
		limitMs, hasLimit := budgetLimitMs(b)
		if !hasLimit {
			continue
		}
		if e.claimUntil != nil && e.claimUntil.After(now) {
			continue
		}

		atespace := b.GetMetadata().GetAtespace()
		var win *store.ActiveWindow
		for _, w := range s.windows {
			if w.Atespace == atespace && w.TaskUID == targetUID {
				if win == nil || w.UpdatedAt.After(win.UpdatedAt) {
					win = w
				}
			}
		}

		dueOpen := win != nil && win.ActiveSince != nil && win.ProjectedExhaustionAt != nil && !win.ProjectedExhaustionAt.After(now)
		dueClosedOrZero := limitMs <= 0 || (win != nil && win.AccumulatedActiveMs >= limitMs)
		if !dueOpen && !dueClosedOrZero {
			continue
		}

		leaseExp := now.Add(leaseTTL)
		e.claimUntil = &leaseExp

		taskName := tt.GetName()
		var actorUID string
		if win != nil {
			if win.TaskName != "" {
				taskName = win.TaskName
			}
			actorUID = win.ActorUID
		}
		claimed = append(claimed, store.DueBudget{
			Atespace:      atespace,
			BudgetName:    b.GetMetadata().GetName(),
			BudgetVersion: b.GetStatus().GetVersion(),
			TaskName:      taskName,
			TaskUID:       targetUID,
			ActorUID:      actorUID,
			LimitActiveMs: limitMs,
		})
	}
	return claimed, nil
}

// ReleaseDueBudgetClaim clears the claim lease on a budget.
func (s *MemoryStore) ReleaseDueBudgetClaim(_ context.Context, atespace, budgetName string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if entry, ok := s.budgets[taskKey(atespace, budgetName)]; ok {
		entry.claimUntil = nil
	}
	return nil
}

func (s *MemoryStore) closeWindowInPlaceLocked(w *store.ActiveWindow, now time.Time) {
	if w.ActiveSince == nil {
		return
	}
	deltaMs := max(int64(0), now.Sub(*w.ActiveSince).Milliseconds())
	w.AccumulatedActiveMs += deltaMs
	w.ActiveSince = nil
	w.ProjectedExhaustionAt = nil
	w.UpdatedAt = now
}

func (s *MemoryStore) recomputeProjectedExhaustionLocked(atespace, taskUID string) {
	var minLimit *int64
	for _, entry := range s.budgets {
		b := entry.budget
		if b.GetMetadata().GetAtespace() != atespace {
			continue
		}
		if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
			continue
		}
		if b.GetSpec().GetTarget().GetTask() == nil || b.GetStatus().GetTargetUid() != taskUID {
			continue
		}
		lim, ok := budgetLimitMs(b)
		if !ok {
			continue
		}
		if minLimit == nil || lim < *minLimit {
			v := lim
			minLimit = &v
		}
	}

	for _, w := range s.windows {
		if w.Atespace != atespace || w.TaskUID != taskUID || w.ActiveSince == nil {
			continue
		}
		if minLimit == nil {
			w.ProjectedExhaustionAt = nil
			continue
		}
		remMs := max(int64(0), *minLimit-w.AccumulatedActiveMs)
		proj := w.ActiveSince.Add(time.Duration(remMs) * time.Millisecond)
		w.ProjectedExhaustionAt = &proj
	}
}

func sortBudgetsAsc(items []*v1alpha1.Budget) {
	sort.Slice(items, func(i, j int) bool {
		mi, mj := items[i].GetMetadata(), items[j].GetMetadata()
		if mi.GetAtespace() != mj.GetAtespace() {
			return mi.GetAtespace() < mj.GetAtespace()
		}
		return mi.GetName() < mj.GetName()
	})
}
