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

package store

import (
	"context"
	"errors"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrNotFound             = errors.New("resource not found")
	ErrAlreadyExists        = errors.New("resource already exists")
	ErrVersionMismatch      = errors.New("resource version mismatch")
	ErrBudgetTargetConflict = errors.New("budget target conflict")
)

// ActiveWindow records a Substrate actor's cumulative active execution time
// and current open active interval (when ActiveSince != nil).
type ActiveWindow struct {
	Atespace            string
	ActorUID            string
	TaskName            string
	TaskUID             string
	SessionID           string
	AccumulatedActiveMs int64
	ActiveSince         *time.Time
	NextTriggerAt       *time.Time
	UpdatedAt           time.Time
}

// DueBudget identifies an ACTIVE or WARNING bound budget claimed for warning
// or exhaustion evaluation.
type DueBudget struct {
	Atespace        string
	BudgetName      string
	BudgetVersion   int64
	BudgetState     v1alpha1.BudgetState
	WarnedPercent   int32
	TaskName        string
	TaskUID         string
	ActorUID        string
	LimitActiveMs   int64
	NextThresholdMs int64
}

// WarnThresholdMs returns the millisecond threshold for percent (in [1, 99])
// of limitMs using ceiling division, clamped to at least 1ms for positive limits.
func WarnThresholdMs(limitMs int64, percent int32) int64 {
	if limitMs <= 0 || percent <= 0 {
		return 0
	}
	ms := (limitMs*int64(percent) + 99) / 100
	if ms < 1 {
		return 1
	}
	return ms
}

// HighestCrossedWarnPercent returns the highest configured warning percentage
// in warnAt that usageMs has reached while strictly below limitMs. Returns 0 if
// limitMs <= 0, usageMs >= limitMs, or no threshold has been crossed.
func HighestCrossedWarnPercent(warnAt []int32, limitMs, usageMs int64) int32 {
	if limitMs <= 0 || usageMs < 0 || usageMs >= limitMs {
		return 0
	}
	var highest int32
	for _, p := range warnAt {
		if p < 1 || p > 99 {
			continue
		}
		thresh := WarnThresholdMs(limitMs, p)
		if thresh < limitMs && usageMs >= thresh && p > highest {
			highest = p
		}
	}
	return highest
}

// ComputeNextThresholdMs returns the next active-duration threshold in
// milliseconds (either the smallest unfired warn threshold strictly below the
// limit, or the limit itself) for ACTIVE/WARNING budgets, or nil for EXHAUSTED
// or INACTIVE budgets.
func ComputeNextThresholdMs(b *v1alpha1.Budget, warnedPercent int32) *int64 {
	if b == nil {
		return nil
	}
	st := b.GetStatus().GetState()
	if st != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE && st != v1alpha1.BudgetState_BUDGET_STATE_WARNING {
		return nil
	}
	limPb := b.GetSpec().GetLimits().GetActiveDuration()
	if limPb == nil {
		return nil
	}
	limitMs := limPb.AsDuration().Milliseconds()
	if limitMs <= 0 {
		zero := int64(0)
		return &zero
	}
	next := limitMs
	for _, p := range b.GetSpec().GetWarnAtPercent() {
		if p < 1 || p > 99 || p <= warnedPercent {
			continue
		}
		wMs := WarnThresholdMs(limitMs, p)
		if wMs < next {
			next = wMs
		}
	}
	return &next
}

// UpsertCondition updates the condition matching cond.Type in place or appends
// a clone of cond. Other conditions (such as WorkspaceReady) are left untouched.
func UpsertCondition(conds []*v1alpha1.Condition, cond *v1alpha1.Condition, now time.Time) []*v1alpha1.Condition {
	if cond == nil {
		return conds
	}
	cp := proto.Clone(cond).(*v1alpha1.Condition)
	if cp.UpdateTime == nil {
		cp.UpdateTime = timestamppb.New(now)
	}
	for i, c := range conds {
		if c.GetType() == cp.GetType() {
			conds[i] = cp
			return conds
		}
	}
	return append(conds, cp)
}

// RemoveCondition returns conds with any entry matching condType removed,
// preserving the relative order of all other conditions.
func RemoveCondition(conds []*v1alpha1.Condition, condType string) []*v1alpha1.Condition {
	out := make([]*v1alpha1.Condition, 0, len(conds))
	for _, c := range conds {
		if c.GetType() != condType {
			out = append(out, c)
		}
	}
	return out
}

// TODO(jbd): Better pagination.

// Store defines the storage interface for AX resources.
type Store interface {
	SaveTask(ctx context.Context, task *v1alpha1.Task) error
	// SaveTaskAndPinBudgets atomically upserts task and pins any unbound
	// non-INACTIVE task budgets targeting task.Metadata.Name to task.Metadata.Uid,
	// returning the newly pinned budgets sorted by (atespace, name).
	SaveTaskAndPinBudgets(ctx context.Context, task *v1alpha1.Task) ([]*v1alpha1.Budget, error)
	GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)
	ListTasks(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Task, error)
	UpdateTaskStatus(ctx context.Context, atespace, name string, status *v1alpha1.TaskStatus) error
	// UpsertTaskCondition atomically upserts cond by Type on the stored task
	// without overwriting unrelated conditions (such as WorkspaceReady).
	UpsertTaskCondition(ctx context.Context, atespace, name string, cond *v1alpha1.Condition) error
	// RemoveTaskCondition atomically removes condType from the stored task
	// without overwriting unrelated conditions.
	RemoveTaskCondition(ctx context.Context, atespace, name, condType string) error
	DeleteTask(ctx context.Context, atespace, name string) error

	SaveWorkspace(ctx context.Context, ws *v1alpha1.Workspace) error
	GetWorkspace(ctx context.Context, atespace, name string) (*v1alpha1.Workspace, error)
	ListWorkspaces(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Workspace, error)
	UpdateWorkspaceStatus(ctx context.Context, atespace, name string, status *v1alpha1.WorkspaceStatus) error
	DeleteWorkspace(ctx context.Context, atespace, name string) error

	SaveGateway(ctx context.Context, gw *v1alpha1.Gateway) error
	GetGateway(ctx context.Context, atespace, name string) (*v1alpha1.Gateway, error)
	ListGateways(ctx context.Context, atespace string) ([]*v1alpha1.Gateway, error)
	DeleteGateway(ctx context.Context, atespace, name string) error

	SaveModel(ctx context.Context, model *v1alpha1.Model) error
	GetModel(ctx context.Context, atespace, name string) (*v1alpha1.Model, error)
	ListModels(ctx context.Context, atespace string) ([]*v1alpha1.Model, error)
	// DeleteModel returns ErrNotFound if the model does not exist.
	DeleteModel(ctx context.Context, atespace, name string) error

	// Budgets
	CreateBudgetAndPin(ctx context.Context, budget *v1alpha1.Budget) (created *v1alpha1.Budget, boundTask *v1alpha1.Task, err error)
	GetBudget(ctx context.Context, atespace, name string) (*v1alpha1.Budget, error)
	// GetBudgetWarnedPercent returns the internal highest warning percentage
	// watermark persisted for the budget (0..100).
	GetBudgetWarnedPercent(ctx context.Context, atespace, name string) (int32, error)
	ListBudgets(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Budget, error)
	// ListBudgetsForTask returns all non-INACTIVE budgets governing (taskName, taskUID),
	// sorted by (atespace, name) ascending.
	ListBudgetsForTask(ctx context.Context, atespace, taskName, taskUID string) ([]*v1alpha1.Budget, error)
	// UpdateBudget updates budget with optional CAS (expectedVersion > 0),
	// persists warnedPercent, bumps status.version, clears claim_until, and
	// recomputes next_threshold_ms / next_trigger_at.
	UpdateBudget(ctx context.Context, budget *v1alpha1.Budget, expectedVersion int64, warnedPercent int32) (*v1alpha1.Budget, error)
	// MarkBudgetWarnedCAS atomically verifies version, state IN (ACTIVE, WARNING),
	// and warnedPercent > current warned_percent, updates the budget to WARNING
	// with snapshotted usage and budgetCond, advances next_threshold_ms and
	// next_trigger_at without closing any active window, and bumps version.
	MarkBudgetWarnedCAS(ctx context.Context, atespace, budgetName string, expectedVersion int64, warnedPercent int32, usage time.Duration, budgetCond *v1alpha1.Condition) (*v1alpha1.Budget, error)
	// MarkBudgetExhaustedCAS atomically verifies version (allowing ACTIVE,
	// WARNING, or EXHAUSTED, rejecting INACTIVE), closes the active window iff
	// closeWindow is true (otherwise snapshots live usage and recomputes
	// next_trigger_at while keeping the window open), marks the budget EXHAUSTED
	// with warned_percent=100, next_threshold_ms=NULL, and budgetCond, bumps
	// version, and upserts taskCond on the task when non-nil. If formatMsg is
	// non-nil, it is invoked with the exact finalized usage snapshot inside the
	// transaction and its result populates both budgetCond.Message and
	// taskCond.Message so status.usage and condition messages stay identical.
	MarkBudgetExhaustedCAS(ctx context.Context, atespace, budgetName string, expectedVersion int64, taskName, actorUID string, closeWindow bool, taskCond, budgetCond *v1alpha1.Condition, formatMsg func(finalUsage time.Duration) string) (*v1alpha1.Budget, error)
	// FreezeTaskBudgetsOnDelete atomically closes any active window for the task,
	// snapshots final usage, marks governing budgets INACTIVE with TargetDeleted,
	// preserves target_uid even if actorUID is empty, and deletes the task's
	// actor_active_windows row(s) so table size stays bounded by live tasks.
	FreezeTaskBudgetsOnDelete(ctx context.Context, atespace, taskName, taskUID, actorUID string) ([]*v1alpha1.Budget, error)
	// DeleteBudget removes a budget, returning ErrNotFound if missing, and
	// recomputes or clears next_trigger_at on any open window.
	DeleteBudget(ctx context.Context, atespace, name string) error

	// Policy-agnostic active-duration tracking (actor_active_windows)
	EnsureActorWindow(ctx context.Context, atespace, actorUID, taskName, taskUID, sessionID string) error
	OpenActiveWindow(ctx context.Context, atespace, actorUID, taskName, taskUID, sessionID string) (*ActiveWindow, error)
	CloseActiveWindow(ctx context.Context, atespace, actorUID string) (*ActiveWindow, error)
	GetActorUsage(ctx context.Context, atespace, actorUID string) (*v1alpha1.UsageRecord, error)
	GetSessionUsage(ctx context.Context, atespace, sessionID string) (*v1alpha1.UsageRecord, error)
	LookupTaskActorUID(ctx context.Context, atespace, taskUID string) (string, error)
	ListOpenActiveWindows(ctx context.Context) ([]ActiveWindow, error)
	ClaimDueBudgets(ctx context.Context, limit int, leaseTTL time.Duration) ([]DueBudget, error)
	ReleaseDueBudgetClaim(ctx context.Context, atespace, budgetName string) error

	Close() error
}
