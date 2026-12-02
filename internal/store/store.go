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
	Atespace              string
	ActorUID              string
	TaskName              string
	TaskUID               string
	SessionID             string
	AccumulatedActiveMs   int64
	ActiveSince           *time.Time
	ProjectedExhaustionAt *time.Time
	UpdatedAt             time.Time
}

// DueBudget identifies an ACTIVE bound budget claimed for exhaustion enforcement.
type DueBudget struct {
	Atespace      string
	BudgetName    string
	BudgetVersion int64
	TaskName      string
	TaskUID       string
	ActorUID      string
	LimitActiveMs int64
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
	ListBudgets(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Budget, error)
	// ListBudgetsForTask returns all non-INACTIVE budgets governing (taskName, taskUID),
	// sorted by (atespace, name) ascending.
	ListBudgetsForTask(ctx context.Context, atespace, taskName, taskUID string) ([]*v1alpha1.Budget, error)
	// UpdateBudget updates budget with optional CAS (expectedVersion > 0), bumps
	// status.version, clears claim_until, and recomputes projected_exhaustion_at.
	UpdateBudget(ctx context.Context, budget *v1alpha1.Budget, expectedVersion int64) (*v1alpha1.Budget, error)
	// MarkBudgetExhaustedCAS atomically verifies version, closes the active
	// window, marks the budget EXHAUSTED with snapshotted usage and budgetCond,
	// bumps version, and upserts taskCond on the task.
	MarkBudgetExhaustedCAS(ctx context.Context, atespace, budgetName string, expectedVersion int64, taskName, actorUID string, taskCond, budgetCond *v1alpha1.Condition) (*v1alpha1.Budget, error)
	// FreezeTaskBudgetsOnDelete atomically closes any active window for the task,
	// snapshots final usage, marks governing budgets INACTIVE with TargetDeleted,
	// and preserves target_uid even if actorUID is empty.
	FreezeTaskBudgetsOnDelete(ctx context.Context, atespace, taskName, taskUID, actorUID string) ([]*v1alpha1.Budget, error)
	// DeleteBudget removes a budget, returning ErrNotFound if missing, and
	// recomputes or clears projected_exhaustion_at on any open window.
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
