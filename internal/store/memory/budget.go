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
	"slices"
	"sort"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

type taskBudgetKey struct {
	atespace   string
	taskUID    string
	budgetName string
}

type taskBudgetRow struct {
	taskName string
	deleted  bool
}

type usageLedgerKey struct {
	atespace  string
	taskUID   string
	unit      string
	backendID string
	epochID   string
}

type taskUIDKey struct {
	atespace string
	taskUID  string
}

func defaultAtespace(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

func cloneConditions(conds []*v1alpha1.Condition) []*v1alpha1.Condition {
	if len(conds) == 0 {
		return nil
	}
	out := make([]*v1alpha1.Condition, len(conds))
	for i, c := range conds {
		out[i] = clone(c)
	}
	return out
}

// UpsertTaskCondition implements store.Store.
func (s *MemoryStore) UpsertTaskCondition(_ context.Context, atespace, taskName string, cond *v1alpha1.Condition) error {
	key := taskKey(atespace, taskName)

	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if t.Status == nil {
		t.Status = &v1alpha1.TaskStatus{}
	}
	if conds, changed := store.UpsertCondition(t.Status.Conditions, cond); changed {
		t.Status.Conditions = conds
	}
	return nil
}

// RemoveTaskCondition implements store.Store.
func (s *MemoryStore) RemoveTaskCondition(_ context.Context, atespace, taskName, condType string) error {
	key := taskKey(atespace, taskName)

	s.mu.Lock()
	defer s.mu.Unlock()

	t, ok := s.tasks[key]
	if !ok {
		return store.ErrNotFound
	}
	if t.Status == nil {
		return nil
	}
	if conds, changed := store.RemoveCondition(t.Status.Conditions, condType); changed {
		t.Status.Conditions = conds
	}
	return nil
}

// FindTaskBySessionID implements store.Store.
func (s *MemoryStore) FindTaskBySessionID(_ context.Context, atespace, sessionID string) (*v1alpha1.Task, error) {
	if sessionID == "" {
		return nil, store.ErrNotFound
	}
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var matches []*v1alpha1.Task
	for _, t := range s.tasks {
		if t.GetMetadata().GetAtespace() != atespace {
			continue
		}
		if t.GetSpec().GetSessionId() == sessionID || t.GetMetadata().GetUid() == sessionID {
			matches = append(matches, t)
		}
	}
	if len(matches) == 0 {
		return nil, store.ErrNotFound
	}
	sortByKey(matches)
	return clone(matches[0]), nil
}

// CreateBudget implements store.Store.
func (s *MemoryStore) CreateBudget(_ context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, error) {
	if budget == nil || budget.GetMetadata().GetName() == "" {
		return nil, errors.New("budget name is required")
	}
	cp := clone(budget)
	if cp.Metadata == nil {
		cp.Metadata = &v1alpha1.ObjectMeta{}
	}
	cp.Metadata.Atespace = defaultAtespace(cp.Metadata.Atespace)
	if cp.ApiVersion == "" {
		cp.ApiVersion = v1alpha1.APIVersion
	}
	if cp.Kind == "" {
		cp.Kind = v1alpha1.KindBudget
	}
	cp.Status = &v1alpha1.BudgetStatus{
		Conditions: cloneConditions(cp.GetStatus().GetConditions()),
	}
	if unit, used, lim, exhausted := store.EvaluateBudgetLimits(cp.GetSpec().GetLimits(), nil); exhausted {
		cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
		cp.Status.Message = store.FormatBudgetExhaustedMessage(cp.Metadata.Name, unit, used, lim)
	} else {
		cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
		cp.Status.Message = ""
	}

	key := metaKey(cp.Metadata)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.budgets[key]; exists {
		return nil, store.ErrAlreadyExists
	}
	s.budgets[key] = cp
	return clone(cp), nil
}

// GetBudget implements store.Store.
func (s *MemoryStore) GetBudget(_ context.Context, atespace, name string) (*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	b, ok := s.budgets[taskKey(atespace, name)]
	if !ok {
		return nil, store.ErrNotFound
	}
	return s.cloneBudgetWithUsageLocked(b), nil
}

// ListBudgets implements store.Store.
func (s *MemoryStore) ListBudgets(_ context.Context, atespace string, limit, offset int) ([]*v1alpha1.Budget, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*v1alpha1.Budget
	for _, b := range s.budgets {
		if atespace == "" || atespace == "*" || b.GetMetadata().GetAtespace() == atespace {
			result = append(result, b)
		}
	}
	sortByKey(result)
	page := paginate(result, int64(limit), int64(offset))
	out := make([]*v1alpha1.Budget, len(page))
	for i, b := range page {
		out[i] = s.cloneBudgetWithUsageLocked(b)
	}
	return out, nil
}

// UpdateBudget implements store.Store.
func (s *MemoryStore) UpdateBudget(_ context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, []string, error) {
	if budget == nil || budget.GetMetadata().GetName() == "" {
		return nil, nil, errors.New("budget name is required")
	}
	atespace := defaultAtespace(budget.GetMetadata().GetAtespace())
	name := budget.GetMetadata().GetName()
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	existing, ok := s.budgets[key]
	if !ok {
		return nil, nil, store.ErrNotFound
	}

	updated := clone(budget)
	if updated.Metadata == nil {
		updated.Metadata = &v1alpha1.ObjectMeta{}
	}
	updated.Metadata.Atespace = atespace
	if updated.Metadata.Uid == "" {
		updated.Metadata.Uid = existing.GetMetadata().GetUid()
	}
	if updated.Metadata.CreateTime == nil && existing.GetMetadata().GetCreateTime() != nil {
		updated.Metadata.CreateTime = clone(existing.GetMetadata().GetCreateTime())
	}
	if updated.ApiVersion == "" {
		updated.ApiVersion = v1alpha1.APIVersion
	}
	if updated.Kind == "" {
		updated.Kind = v1alpha1.KindBudget
	}

	usage := s.budgetUsageLocked(atespace, name)
	updated.Status = &v1alpha1.BudgetStatus{
		Usage:      usage,
		Conditions: cloneConditions(existing.GetStatus().GetConditions()),
	}

	var activeTasks []string
	if unit, used, lim, exhausted := store.EvaluateBudgetLimits(updated.GetSpec().GetLimits(), usage); exhausted {
		updated.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
		updated.Status.Message = store.FormatBudgetExhaustedMessage(name, unit, used, lim)
		activeTasks = s.activeTaskNamesForBudgetLocked(atespace, name)
	} else {
		updated.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
		updated.Status.Message = ""
	}

	s.budgets[key] = updated
	return clone(updated), activeTasks, nil
}

// DeleteBudget implements store.Store.
func (s *MemoryStore) DeleteBudget(_ context.Context, atespace, name string) error {
	atespace = defaultAtespace(atespace)
	key := taskKey(atespace, name)

	s.mu.Lock()
	defer s.mu.Unlock()

	if _, ok := s.budgets[key]; !ok {
		return store.ErrNotFound
	}

	var affectedKeys []taskBudgetKey
	affectedTaskUIDs := make(map[string]struct{})
	for k, row := range s.taskBudgets {
		if k.atespace != atespace || k.budgetName != name {
			continue
		}
		if !row.deleted {
			return store.ErrBudgetInUse
		}
		affectedKeys = append(affectedKeys, k)
		affectedTaskUIDs[k.taskUID] = struct{}{}
	}

	delete(s.budgets, key)
	for _, k := range affectedKeys {
		delete(s.taskBudgets, k)
	}

	// GC orphaned usage_ledger entries for task_uids with no remaining
	// task_budgets rows and no live task.
	for taskUID := range affectedTaskUIDs {
		if s.hasAnyTaskBudgetLocked(atespace, taskUID) || s.hasLiveTaskUIDLocked(atespace, taskUID) {
			continue
		}
		for uk := range s.usageLedger {
			if uk.atespace == atespace && uk.taskUID == taskUID {
				delete(s.usageLedger, uk)
			}
		}
	}
	return nil
}

// BindTaskBudgets implements store.Store.
func (s *MemoryStore) BindTaskBudgets(_ context.Context, atespace, taskUID, taskName string, budgetNames []string) error {
	if len(budgetNames) == 0 {
		return nil
	}
	atespace = defaultAtespace(atespace)
	names := slices.Clone(budgetNames)
	slices.Sort(names)
	names = slices.Compact(names)

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, name := range names {
		b, ok := s.budgets[taskKey(atespace, name)]
		if !ok {
			return fmt.Errorf("%w: %s", store.ErrBudgetNotFound, name)
		}
		if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			return fmt.Errorf("%w: %s", store.ErrBudgetExhausted, name)
		}
	}
	for _, name := range names {
		s.taskBudgets[taskBudgetKey{
			atespace:   atespace,
			taskUID:    taskUID,
			budgetName: name,
		}] = &taskBudgetRow{
			taskName: taskName,
			deleted:  false,
		}
	}
	return nil
}

// MarkTaskDeletedInBudgets implements store.Store.
func (s *MemoryStore) MarkTaskDeletedInBudgets(_ context.Context, atespace, taskUID string) error {
	if taskUID == "" {
		return nil
	}
	atespace = defaultAtespace(atespace)

	s.mu.Lock()
	defer s.mu.Unlock()

	for k, row := range s.taskBudgets {
		if k.atespace == atespace && k.taskUID == taskUID {
			row.deleted = true
		}
	}
	delete(s.taskAgentCursors, taskUIDKey{atespace: atespace, taskUID: taskUID})
	return nil
}

// ListBudgetsForTask implements store.Store.
func (s *MemoryStore) ListBudgetsForTask(_ context.Context, atespace, taskUID string) ([]*v1alpha1.Budget, error) {
	if taskUID == "" {
		return nil, nil
	}
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var names []string
	for k := range s.taskBudgets {
		if k.atespace == atespace && k.taskUID == taskUID {
			names = append(names, k.budgetName)
		}
	}
	if len(names) == 0 {
		return nil, nil
	}
	slices.Sort(names)
	out := make([]*v1alpha1.Budget, 0, len(names))
	for _, name := range names {
		if b, ok := s.budgets[taskKey(atespace, name)]; ok {
			out = append(out, s.cloneBudgetWithUsageLocked(b))
		}
	}
	return out, nil
}

// ListActiveTaskNamesForBudget implements store.Store.
func (s *MemoryStore) ListActiveTaskNamesForBudget(_ context.Context, atespace, budgetName string) ([]string, error) {
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.activeTaskNamesForBudgetLocked(atespace, budgetName), nil
}

// ListExhaustedBudgetsWithActiveTasks implements store.Store.
func (s *MemoryStore) ListExhaustedBudgetsWithActiveTasks(_ context.Context) ([]store.ExhaustedBudgetTasks, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var out []store.ExhaustedBudgetTasks
	for _, b := range s.budgets {
		if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			continue
		}
		atespace := b.GetMetadata().GetAtespace()
		name := b.GetMetadata().GetName()
		tasks := s.activeTaskNamesForBudgetLocked(atespace, name)
		if len(tasks) == 0 {
			continue
		}
		out = append(out, store.ExhaustedBudgetTasks{
			Atespace:  atespace,
			Budget:    s.cloneBudgetWithUsageLocked(b),
			TaskNames: tasks,
		})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Atespace != out[j].Atespace {
			return out[i].Atespace < out[j].Atespace
		}
		return out[i].Budget.GetMetadata().GetName() < out[j].Budget.GetMetadata().GetName()
	})
	return out, nil
}

// UpsertTaskUsage implements store.Store.
func (s *MemoryStore) UpsertTaskUsage(_ context.Context, atespace, taskUID, backendID, epochID string, units map[string]int64) ([]*v1alpha1.Budget, []string, error) {
	if taskUID == "" || backendID == "" || epochID == "" || len(units) == 0 {
		return nil, nil, nil
	}
	atespace = defaultAtespace(atespace)

	unitKeys := make([]string, 0, len(units))
	for unit, val := range units {
		if unit == "" || val <= 0 {
			continue
		}
		unitKeys = append(unitKeys, unit)
	}
	if len(unitKeys) == 0 {
		return nil, nil, nil
	}
	slices.Sort(unitKeys)

	s.mu.Lock()
	defer s.mu.Unlock()

	anyIncreased := false
	for _, unit := range unitKeys {
		val := units[unit]
		k := usageLedgerKey{
			atespace:  atespace,
			taskUID:   taskUID,
			unit:      unit,
			backendID: backendID,
			epochID:   epochID,
		}
		if prev, ok := s.usageLedger[k]; !ok || val > prev {
			s.usageLedger[k] = val
			anyIncreased = true
		}
	}
	if !anyIncreased {
		return nil, nil, nil
	}

	var activeBudgetNames []string
	for k := range s.taskBudgets {
		if k.atespace != atespace || k.taskUID != taskUID {
			continue
		}
		b, ok := s.budgets[taskKey(atespace, k.budgetName)]
		if !ok || b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
			continue
		}
		activeBudgetNames = append(activeBudgetNames, k.budgetName)
	}
	if len(activeBudgetNames) == 0 {
		return nil, nil, nil
	}
	slices.Sort(activeBudgetNames)
	activeBudgetNames = slices.Compact(activeBudgetNames)

	var newlyExhausted []*v1alpha1.Budget
	suspendSet := make(map[string]struct{})
	for _, bName := range activeBudgetNames {
		b := s.budgets[taskKey(atespace, bName)]
		usage := s.budgetUsageLocked(atespace, bName)
		unit, used, lim, exhausted := store.EvaluateBudgetLimits(b.GetSpec().GetLimits(), usage)
		if !exhausted {
			continue
		}
		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
		b.Status.Usage = usage
		b.Status.Message = store.FormatBudgetExhaustedMessage(bName, unit, used, lim)
		newlyExhausted = append(newlyExhausted, clone(b))
		for _, tn := range s.activeTaskNamesForBudgetLocked(atespace, bName) {
			suspendSet[tn] = struct{}{}
		}
	}

	if len(newlyExhausted) == 0 {
		return nil, nil, nil
	}
	activeTasks := make([]string, 0, len(suspendSet))
	for tn := range suspendSet {
		activeTasks = append(activeTasks, tn)
	}
	slices.Sort(activeTasks)
	return newlyExhausted, activeTasks, nil
}

// GetTaskUsage implements store.Store.
func (s *MemoryStore) GetTaskUsage(_ context.Context, atespace, taskUID string) (map[string]int64, error) {
	if taskUID == "" {
		return nil, nil
	}
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	var usage map[string]int64
	for k, val := range s.usageLedger {
		if k.atespace != atespace || k.taskUID != taskUID {
			continue
		}
		if usage == nil {
			usage = make(map[string]int64)
		}
		usage[k.unit] += val
	}
	return usage, nil
}

// GetTaskAgentCursor implements store.Store.
func (s *MemoryStore) GetTaskAgentCursor(_ context.Context, atespace, taskUID string) (int64, error) {
	if taskUID == "" {
		return 0, nil
	}
	atespace = defaultAtespace(atespace)

	s.mu.RLock()
	defer s.mu.RUnlock()

	return s.taskAgentCursors[taskUIDKey{atespace: atespace, taskUID: taskUID}], nil
}

// SetTaskAgentCursor implements store.Store.
func (s *MemoryStore) SetTaskAgentCursor(_ context.Context, atespace, taskUID string, seq int64) error {
	if taskUID == "" || seq <= 0 {
		return nil
	}
	atespace = defaultAtespace(atespace)

	s.mu.Lock()
	defer s.mu.Unlock()

	k := taskUIDKey{atespace: atespace, taskUID: taskUID}
	if seq > s.taskAgentCursors[k] {
		s.taskAgentCursors[k] = seq
	}
	return nil
}

func (s *MemoryStore) cloneBudgetWithUsageLocked(b *v1alpha1.Budget) *v1alpha1.Budget {
	out := clone(b)
	if out.Status == nil {
		out.Status = &v1alpha1.BudgetStatus{}
	}
	out.Status.Usage = s.budgetUsageLocked(out.GetMetadata().GetAtespace(), out.GetMetadata().GetName())
	return out
}

func (s *MemoryStore) budgetUsageLocked(atespace, budgetName string) map[string]int64 {
	boundUIDs := make(map[string]struct{})
	for k := range s.taskBudgets {
		if k.atespace == atespace && k.budgetName == budgetName {
			boundUIDs[k.taskUID] = struct{}{}
		}
	}
	if len(boundUIDs) == 0 {
		return nil
	}
	var usage map[string]int64
	for uk, val := range s.usageLedger {
		if uk.atespace != atespace {
			continue
		}
		if _, ok := boundUIDs[uk.taskUID]; !ok {
			continue
		}
		if usage == nil {
			usage = make(map[string]int64)
		}
		usage[uk.unit] += val
	}
	return usage
}

func (s *MemoryStore) activeTaskNamesForBudgetLocked(atespace, budgetName string) []string {
	var names []string
	for k, row := range s.taskBudgets {
		if k.atespace == atespace && k.budgetName == budgetName && !row.deleted {
			names = append(names, row.taskName)
		}
	}
	slices.Sort(names)
	return names
}

func (s *MemoryStore) hasAnyTaskBudgetLocked(atespace, taskUID string) bool {
	for k := range s.taskBudgets {
		if k.atespace == atespace && k.taskUID == taskUID {
			return true
		}
	}
	return false
}

func (s *MemoryStore) hasLiveTaskUIDLocked(atespace, taskUID string) bool {
	for _, t := range s.tasks {
		if t.GetMetadata().GetAtespace() == atespace && t.GetMetadata().GetUid() == taskUID {
			return true
		}
	}
	return false
}
