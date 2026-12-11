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
	"fmt"
	"slices"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

var (
	ErrNotFound = errors.New("resource not found")
	// ErrConflict reports that a resource changed since it was read.
	ErrConflict = errors.New("resource changed since it was read")
	// ErrAlreadyExists reports that a resource with the same key already exists.
	ErrAlreadyExists = errors.New("resource already exists")
	// ErrBudgetInUse reports that a budget is still bound to one or more active tasks.
	ErrBudgetInUse = errors.New("budget is bound to active tasks")
	// ErrBudgetExhausted reports that a budget has already reached a configured limit.
	ErrBudgetExhausted = errors.New("budget is exhausted")
	// ErrBudgetNotFound reports that a referenced budget does not exist.
	ErrBudgetNotFound = errors.New("budget not found")
)

// ExhaustedBudgetTasks pairs an exhausted Budget with the names of active
// (non-deleted) tasks currently bound to it.
type ExhaustedBudgetTasks struct {
	Atespace  string
	Budget    *v1alpha1.Budget
	TaskNames []string
}

// UpsertCondition inserts or updates cond in conds by Type and returns the
// updated slice along with whether anything changed. When cond.UpdateTime is
// nil and the existing condition already has the same Status, Reason, and
// Message, conds is returned unchanged so repeated upserts stay idempotent.
func UpsertCondition(conds []*v1alpha1.Condition, cond *v1alpha1.Condition) ([]*v1alpha1.Condition, bool) {
	if cond == nil {
		return conds, false
	}
	cp := proto.Clone(cond).(*v1alpha1.Condition)
	for i, existing := range conds {
		if existing.GetType() != cp.GetType() {
			continue
		}
		if existing.GetStatus() == cp.GetStatus() &&
			existing.GetReason() == cp.GetReason() &&
			existing.GetMessage() == cp.GetMessage() &&
			(cp.GetUpdateTime() == nil || proto.Equal(existing.GetUpdateTime(), cp.GetUpdateTime())) {
			return conds, false
		}
		if cp.UpdateTime == nil {
			cp.UpdateTime = timestamppb.Now()
		}
		out := slices.Clone(conds)
		out[i] = cp
		return out, true
	}
	if cp.UpdateTime == nil {
		cp.UpdateTime = timestamppb.Now()
	}
	out := slices.Clone(conds)
	out = append(out, cp)
	return out, true
}

// RemoveCondition returns conds with any condition matching condType removed,
// along with whether a condition was removed.
func RemoveCondition(conds []*v1alpha1.Condition, condType string) ([]*v1alpha1.Condition, bool) {
	removed := false
	out := make([]*v1alpha1.Condition, 0, len(conds))
	for _, c := range conds {
		if c.GetType() == condType {
			removed = true
			continue
		}
		out = append(out, c)
	}
	if !removed {
		return conds, false
	}
	return out, true
}

// EvaluateBudgetLimits checks usage against limits in deterministic
// lexicographic key order. It returns the first breached unit, its usage, its
// limit, and whether any limit is reached (usage[u] >= limits[u], including
// limit == 0).
func EvaluateBudgetLimits(limits, usage map[string]int64) (breachedUnit string, used, limit int64, exhausted bool) {
	if len(limits) == 0 {
		return "", 0, 0, false
	}
	keys := make([]string, 0, len(limits))
	for k := range limits {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		lim := limits[k]
		u := usage[k]
		if u >= lim {
			return k, u, lim, true
		}
	}
	return "", 0, 0, false
}

// FormatBudgetExhaustedMessage formats the standard status message when a
// budget reaches a configured limit.
func FormatBudgetExhaustedMessage(budgetName, unit string, used, limit int64) string {
	return fmt.Sprintf("budget %q exhausted: %s usage %d reached limit %d", budgetName, unit, used, limit)
}

// SessionRecord holds an AgentService session's metadata and optimistic
// concurrency counters. Events live in an append-only log (ListSessionEvents),
// and agent-private state is stored separately as opaque bytes
// (GetSessionState).
type SessionRecord struct {
	// Session is the session metadata.
	Session *v1alpha1.Session
	// Version is 1 when the session is created and increments on every
	// UpdateSession.
	Version int64
	// LastSeq is the sequence number of the session's last event, or 0 if it
	// has none.
	LastSeq int64
}

// TODO(jbd): Better pagination.

// Store defines the storage interface for AX resources.
type Store interface {
	SaveTask(ctx context.Context, task *v1alpha1.Task) error
	GetTask(ctx context.Context, atespace, name string) (*v1alpha1.Task, error)
	ListTasks(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Task, error)
	// ListTaskNamesByWorkspace returns the names of tasks in atespace binding
	// workspace. A limit <= 0 returns all matching task names.
	ListTaskNamesByWorkspace(ctx context.Context, atespace, workspace string, limit int64) ([]string, error)
	// ListTaskNamesByGateway returns the names of tasks in atespace binding
	// gateway. A limit <= 0 returns all matching task names.
	ListTaskNamesByGateway(ctx context.Context, atespace, gateway string, limit int64) ([]string, error)
	UpdateTaskStatus(ctx context.Context, atespace, name string, status *v1alpha1.TaskStatus) error
	// UpsertTaskCondition atomically inserts or updates cond on a task's status
	// without overwriting unrelated status fields or conditions (such as
	// WorkspaceReady). Returns ErrNotFound if the task does not exist.
	UpsertTaskCondition(ctx context.Context, atespace, taskName string, cond *v1alpha1.Condition) error
	// RemoveTaskCondition atomically removes condType from a task's status
	// without overwriting unrelated status fields or conditions. Returns
	// ErrNotFound if the task does not exist.
	RemoveTaskCondition(ctx context.Context, atespace, taskName, condType string) error
	// FindTaskBySessionID returns the live task in atespace whose
	// spec.session_id or metadata.uid matches sessionID, or ErrNotFound.
	FindTaskBySessionID(ctx context.Context, atespace, sessionID string) (*v1alpha1.Task, error)
	DeleteTask(ctx context.Context, atespace, name string) error

	// Budgets & usage metering ledger.

	// CreateBudget persists a new Budget, returning ErrAlreadyExists on a
	// duplicate (atespace, name).
	CreateBudget(ctx context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, error)
	// GetBudget retrieves a Budget with status.usage populated from the
	// aggregate usage_ledger across all bound tasks (including deleted tasks).
	GetBudget(ctx context.Context, atespace, name string) (*v1alpha1.Budget, error)
	// ListBudgets lists Budgets in atespace (or across all atespaces when
	// atespace is "" or "*") with batched aggregate status.usage.
	ListBudgets(ctx context.Context, atespace string, limit, offset int) ([]*v1alpha1.Budget, error)
	// UpdateBudget performs a whole-object update of an existing Budget,
	// recomputing aggregate usage and transitioning ACTIVE <-> EXHAUSTED as
	// appropriate. When the updated budget is EXHAUSTED, activeTasksToSuspend
	// contains all active (non-deleted) bound task names.
	UpdateBudget(ctx context.Context, budget *v1alpha1.Budget) (updated *v1alpha1.Budget, activeTasksToSuspend []string, err error)
	// DeleteBudget deletes a Budget when no active (deleted=false) task binds
	// it, failing with ErrBudgetInUse otherwise. It removes the budget's
	// task_budgets rows and garbage-collects orphaned usage_ledger rows whose
	// task_uid has no remaining bindings and no live task.
	DeleteBudget(ctx context.Context, atespace, name string) error
	// BindTaskBudgets atomically verifies every referenced budget exists
	// (ErrBudgetNotFound) and is not EXHAUSTED (ErrBudgetExhausted) before
	// recording active task_budgets bindings.
	BindTaskBudgets(ctx context.Context, atespace, taskUID, taskName string, budgetNames []string) error
	// MarkTaskDeletedInBudgets marks task_budgets rows for taskUID as deleted
	// and deletes its task_agent_cursors row while preserving usage_ledger rows.
	MarkTaskDeletedInBudgets(ctx context.Context, atespace, taskUID string) error
	// ListBudgetsForTask returns all Budgets bound to taskUID sorted by name
	// ascending, with live aggregate usage populated.
	ListBudgetsForTask(ctx context.Context, atespace, taskUID string) ([]*v1alpha1.Budget, error)
	// ListActiveTaskNamesForBudget returns sorted names of active
	// (deleted=false) tasks bound to budgetName.
	ListActiveTaskNamesForBudget(ctx context.Context, atespace, budgetName string) ([]string, error)
	// ListExhaustedBudgetsWithActiveTasks returns every EXHAUSTED budget across
	// all atespaces that still has at least one active (deleted=false) task.
	ListExhaustedBudgetsWithActiveTasks(ctx context.Context) ([]ExhaustedBudgetTasks, error)
	// UpsertTaskUsage monotonically records per-epoch usage via GREATEST
	// upserts (ignoring non-positive values and empty epochID) and evaluates all
	// ACTIVE budgets bound to taskUID, transitioning any newly breached budgets
	// to EXHAUSTED and returning them alongside all active bound task names.
	UpsertTaskUsage(ctx context.Context, atespace, taskUID, backendID, epochID string, units map[string]int64) (newlyExhausted []*v1alpha1.Budget, activeTasksToSuspend []string, err error)
	// GetTaskUsage returns the cumulative SUM(max_seen) per unit for taskUID.
	GetTaskUsage(ctx context.Context, atespace, taskUID string) (map[string]int64, error)
	// GetTaskAgentCursor returns the last processed AgentService event seq for
	// taskUID, or 0 if none has been persisted.
	GetTaskAgentCursor(ctx context.Context, atespace, taskUID string) (int64, error)
	// SetTaskAgentCursor monotonically persists the highest processed
	// AgentService event seq for taskUID.
	SetTaskAgentCursor(ctx context.Context, atespace, taskUID string, seq int64) error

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

	// CreateSession stores a new session, keyed by rec.Session's atespace and
	// id, appends events numbered sequentially from 1, and stores state when
	// non-nil. On success it sets rec.Version to 1, rec.LastSeq to len(events),
	// and each event's Seq. It returns ErrConflict if the session exists.
	CreateSession(ctx context.Context, rec *SessionRecord, events []*v1alpha1.Event, state []byte) error
	// GetSession returns the session's metadata, or ErrNotFound if it does not
	// exist.
	GetSession(ctx context.Context, atespace, id string) (*SessionRecord, error)
	// UpdateSession updates rec conditionally when the stored version still
	// equals rec.Version, atomically appending events (numbered sequentially
	// after the stored LastSeq) and replacing state when non-nil (leaving it
	// unchanged when nil). On success it increments rec.Version, updates
	// rec.LastSeq, and sets each appended event's Seq. It returns ErrNotFound
	// if the session does not exist, or ErrConflict if it changed since it was
	// read.
	UpdateSession(ctx context.Context, rec *SessionRecord, events []*v1alpha1.Event, state []byte) error
	// ListSessionEvents returns the session's events with seq greater than
	// sinceSeq, oldest first, or nil if none match.
	ListSessionEvents(ctx context.Context, atespace, id string, sinceSeq int64) ([]*v1alpha1.Event, error)
	// GetSessionState returns the opaque agent state stored for the session, or
	// nil if none has been saved.
	GetSessionState(ctx context.Context, atespace, id string) ([]byte, error)
	// DeleteSession removes the session, its events, and its state. It returns
	// ErrNotFound if the session does not exist.
	DeleteSession(ctx context.Context, atespace, id string) error

	Close() error
}
