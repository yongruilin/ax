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
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const budgetsTable table = "budgets"

const (
	pgUniqueViolationCode = "23505"

	constraintBudgetsPKey          = "budgets_pkey"
	constraintBudgetsTaskUnpinned  = "budgets_task_unpinned_uniq"
	constraintBudgetsTaskPinned    = "budgets_task_pinned_uniq"
	taskBindAdvisoryLockDomainName = "ax:task-bind"
)

func acquireTaskBindLock(ctx context.Context, tx pgx.Tx, atespace, taskName string) error {
	_, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))`,
		taskBindAdvisoryLockDomainName, atespace+"/"+taskName)
	return err
}

func budgetStateToDB(st v1alpha1.BudgetState) string {
	switch st {
	case v1alpha1.BudgetState_BUDGET_STATE_WARNING:
		return "WARNING"
	case v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED:
		return "EXHAUSTED"
	case v1alpha1.BudgetState_BUDGET_STATE_INACTIVE:
		return "INACTIVE"
	default:
		return "ACTIVE"
	}
}

func budgetStateFromDB(st string) v1alpha1.BudgetState {
	switch st {
	case "WARNING":
		return v1alpha1.BudgetState_BUDGET_STATE_WARNING
	case "EXHAUSTED":
		return v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
	case "INACTIVE":
		return v1alpha1.BudgetState_BUDGET_STATE_INACTIVE
	case "ACTIVE":
		return v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
	default:
		return v1alpha1.BudgetState_BUDGET_STATE_UNSPECIFIED
	}
}

func clampWarnedPercent(p int32) int32 {
	if p < 0 {
		return 0
	}
	if p > 100 {
		return 100
	}
	return p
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

func budgetLimitMsPtr(b *v1alpha1.Budget) *int64 {
	if d := b.GetSpec().GetLimits().GetActiveDuration(); d != nil {
		ms := d.AsDuration().Milliseconds()
		return &ms
	}
	return nil
}

func dbClockNow(ctx context.Context, tx pgx.Tx) (time.Time, error) {
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return time.Time{}, err
	}
	return now.UTC(), nil
}

// SaveTaskAndPinBudgets atomically upserts task and pins any unbound
// non-INACTIVE task budgets targeting task.Metadata.Name to task.Metadata.Uid.
func (s *Store) SaveTaskAndPinBudgets(ctx context.Context, task *v1alpha1.Task) ([]*v1alpha1.Budget, error) {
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

	taskData, err := protojson.Marshal(task)
	if err != nil {
		return nil, fmt.Errorf("marshaling task: %w", err)
	}

	atespace := task.Metadata.Atespace
	taskName := task.Metadata.Name
	taskUID := task.Metadata.Uid

	var pinned []*v1alpha1.Budget
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := acquireTaskBindLock(ctx, tx, atespace, taskName); err != nil {
			return err
		}

		if _, err := tx.Exec(ctx, `
			INSERT INTO tasks (atespace, name, data, saved_at)
			VALUES ($1, $2, $3, clock_timestamp())
			ON CONFLICT (atespace, name) DO UPDATE
			SET data = EXCLUDED.data`,
			atespace, taskName, string(taskData)); err != nil {
			return fmt.Errorf("saving task: %w", err)
		}

		if taskUID == "" || task.Metadata.DeleteTime != nil {
			return nil
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}

		type row struct {
			name    string
			version int64
			data    []byte
		}
		rows, err := tx.Query(ctx, `
			SELECT name, version, data
			FROM budgets
			WHERE atespace = $1
			  AND target_kind = 'task'
			  AND target_value = $2
			  AND target_uid = ''
			  AND state <> 'INACTIVE'
			ORDER BY atespace ASC, name ASC
			FOR UPDATE`,
			atespace, taskName)
		if err != nil {
			return fmt.Errorf("querying unbound task budgets: %w", err)
		}
		candidates, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
			var out row
			err := r.Scan(&out.name, &out.version, &out.data)
			return out, err
		})
		if err != nil {
			return fmt.Errorf("reading unbound task budgets: %w", err)
		}

		for _, c := range candidates {
			var b v1alpha1.Budget
			if err := unmarshalOpts.Unmarshal(c.data, &b); err != nil {
				return fmt.Errorf("unmarshaling budget %s/%s: %w", atespace, c.name, err)
			}
			if specUID := b.GetSpec().GetTarget().GetTask().GetUid(); specUID != "" && specUID != taskUID {
				continue
			}
			if b.Status == nil {
				b.Status = &v1alpha1.BudgetStatus{}
			}
			newVersion := c.version + 1
			b.Status.TargetUid = taskUID
			b.Status.Version = newVersion
			b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, &v1alpha1.Condition{
				Type:       v1alpha1.BudgetConditionBound,
				Status:     "True",
				Reason:     v1alpha1.BudgetReasonBound,
				Message:    fmt.Sprintf("Bound to task %q (uid %s)", taskName, taskUID),
				UpdateTime: timestamppb.New(now),
			}, now)
			if b.Metadata != nil {
				b.Metadata.UpdateTime = timestamppb.New(now)
			}
			encoded, err := protojson.Marshal(&b)
			if err != nil {
				return fmt.Errorf("marshaling pinned budget %s/%s: %w", atespace, c.name, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE budgets
				SET target_uid = $3, version = $4, data = $5
				WHERE atespace = $1 AND name = $2`,
				atespace, c.name, taskUID, newVersion, string(encoded)); err != nil {
				return fmt.Errorf("pinning budget %s/%s: %w", atespace, c.name, err)
			}
			pinned = append(pinned, &b)
		}

		if len(pinned) > 0 {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, taskUID); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return pinned, nil
}

// UpsertTaskCondition atomically updates or inserts cond on the stored task
// without overwriting unrelated conditions (such as WorkspaceReady).
func (s *Store) UpsertTaskCondition(ctx context.Context, atespace, name string, cond *v1alpha1.Condition) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}
		return upsertTaskConditionTx(ctx, tx, atespace, name, cond, now, false)
	})
}

func upsertTaskConditionTx(ctx context.Context, tx pgx.Tx, atespace, name string, cond *v1alpha1.Condition, now time.Time, ignoreNotFound bool) error {
	var data []byte
	err := tx.QueryRow(ctx, `SELECT data FROM tasks WHERE atespace = $1 AND name = $2 FOR UPDATE`,
		atespace, name).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		if ignoreNotFound {
			return nil
		}
		return store.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("getting task: %w", err)
	}
	var task v1alpha1.Task
	if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
		return fmt.Errorf("unmarshaling task: %w", err)
	}
	if task.Status == nil {
		task.Status = &v1alpha1.TaskStatus{}
	}
	task.Status.Conditions = store.UpsertCondition(task.Status.Conditions, cond, now)
	encoded, err := protojson.Marshal(&task)
	if err != nil {
		return fmt.Errorf("marshaling task: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE tasks SET data = $3 WHERE atespace = $1 AND name = $2`,
		atespace, name, string(encoded)); err != nil {
		return fmt.Errorf("updating task condition: %w", err)
	}
	return nil
}

// RemoveTaskCondition atomically removes condType from the stored task without
// overwriting unrelated conditions.
func (s *Store) RemoveTaskCondition(ctx context.Context, atespace, name, condType string) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var data []byte
		err := tx.QueryRow(ctx, `SELECT data FROM tasks WHERE atespace = $1 AND name = $2 FOR UPDATE`,
			atespace, name).Scan(&data)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("getting task: %w", err)
		}
		var task v1alpha1.Task
		if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
			return fmt.Errorf("unmarshaling task: %w", err)
		}
		if task.Status == nil {
			return nil
		}
		task.Status.Conditions = store.RemoveCondition(task.Status.Conditions, condType)
		encoded, err := protojson.Marshal(&task)
		if err != nil {
			return fmt.Errorf("marshaling task: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET data = $3 WHERE atespace = $1 AND name = $2`,
			atespace, name, string(encoded)); err != nil {
			return fmt.Errorf("removing task condition: %w", err)
		}
		return nil
	})
}

// CreateBudgetAndPin atomically inserts a new Budget, pinning target_uid if a
// live Task (DeleteTime == nil) exists, and maps unique index conflicts to
// store.ErrAlreadyExists / store.ErrBudgetTargetConflict.
func (s *Store) CreateBudgetAndPin(ctx context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, *v1alpha1.Task, error) {
	if budget == nil || budget.Metadata == nil || budget.Metadata.Name == "" {
		return nil, nil, errors.New("budget name is required")
	}
	targetKind, targetValue, specUID, err := budgetTargetInfo(budget)
	if err != nil {
		return nil, nil, err
	}

	cp := proto.Clone(budget).(*v1alpha1.Budget)
	cp.Metadata.Atespace = defaultAtespace(cp.Metadata.Atespace)
	if cp.ApiVersion == "" {
		cp.ApiVersion = v1alpha1.APIVersion
	}
	if cp.Kind == "" {
		cp.Kind = v1alpha1.KindBudget
	}

	atespace := cp.Metadata.Atespace
	name := cp.Metadata.Name
	limitMs := budgetLimitMsPtr(cp)

	var created *v1alpha1.Budget
	var boundTask *v1alpha1.Task

	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if targetKind == "task" {
			if err := acquireTaskBindLock(ctx, tx, atespace, targetValue); err != nil {
				return err
			}
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}
		if cp.Metadata.CreateTime == nil {
			cp.Metadata.CreateTime = timestamppb.New(now)
		}
		cp.Metadata.UpdateTime = timestamppb.New(now)

		var targetUID string
		if targetKind == "task" {
			var taskData []byte
			err := tx.QueryRow(ctx, `SELECT data FROM tasks WHERE atespace = $1 AND name = $2`,
				atespace, targetValue).Scan(&taskData)
			if err != nil && !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("looking up target task: %w", err)
			}
			if err == nil {
				var t v1alpha1.Task
				if err := unmarshalOpts.Unmarshal(taskData, &t); err != nil {
					return fmt.Errorf("unmarshaling target task: %w", err)
				}
				if t.GetMetadata().GetDeleteTime() == nil && (specUID == "" || specUID == t.GetMetadata().GetUid()) {
					boundTask = &t
					targetUID = t.GetMetadata().GetUid()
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

		nextThreshMs := store.ComputeNextThresholdMs(cp, 0)

		encoded, err := protojson.Marshal(cp)
		if err != nil {
			return fmt.Errorf("marshaling budget: %w", err)
		}

		_, err = tx.Exec(ctx, `
			INSERT INTO budgets (
				atespace, name, target_kind, target_value, target_uid,
				state, limit_active_ms, warned_percent, next_threshold_ms,
				version, claim_until, data, saved_at
			)
			VALUES ($1, $2, $3, $4, $5, 'ACTIVE', $6, 0, $7, 1, NULL, $8, clock_timestamp())`,
			atespace, name, targetKind, targetValue, targetUID, limitMs, nextThreshMs, string(encoded))
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == pgUniqueViolationCode {
				switch pgErr.ConstraintName {
				case constraintBudgetsPKey:
					return store.ErrAlreadyExists
				case constraintBudgetsTaskUnpinned, constraintBudgetsTaskPinned:
					return store.ErrBudgetTargetConflict
				}
			}
			return fmt.Errorf("inserting budget: %w", err)
		}

		if targetKind == "task" && targetUID != "" {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, targetUID); err != nil {
				return err
			}
		}

		created = proto.Clone(cp).(*v1alpha1.Budget)
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return created, boundTask, nil
}

// GetBudget retrieves a budget by atespace and name.
func (s *Store) GetBudget(ctx context.Context, atespace, name string) (*v1alpha1.Budget, error) {
	var b v1alpha1.Budget
	if err := s.get(ctx, budgetsTable, atespace, name, &b); err != nil {
		return nil, err
	}
	return &b, nil
}

// GetBudgetWarnedPercent returns the persisted warning threshold watermark (0..100).
func (s *Store) GetBudgetWarnedPercent(ctx context.Context, atespace, name string) (int32, error) {
	atespace = defaultAtespace(atespace)
	var wp int32
	err := s.pool.QueryRow(ctx, `
		SELECT warned_percent
		FROM budgets
		WHERE atespace = $1 AND name = $2`,
		atespace, name).Scan(&wp)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, store.ErrNotFound
	}
	if err != nil {
		return 0, fmt.Errorf("getting warned_percent for budget %s/%s: %w", atespace, name, err)
	}
	return wp, nil
}

// ListBudgets lists budgets ordered by most recently saved first. A limit <= 0
// defaults to 50.
func (s *Store) ListBudgets(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Budget, error) {
	if limit <= 0 {
		limit = defaultPageLimit
	}
	return list(ctx, s, budgetsTable, atespace, limit, offset, func() *v1alpha1.Budget { return &v1alpha1.Budget{} })
}

// ListBudgetsForTask returns all non-INACTIVE task budgets governing
// (taskName, taskUID), sorted by (atespace, name) ascending.
func (s *Store) ListBudgetsForTask(ctx context.Context, atespace, taskName, taskUID string) ([]*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	var (
		rows pgx.Rows
		err  error
	)
	if taskUID != "" {
		rows, err = s.pool.Query(ctx, `
			SELECT data
			FROM budgets
			WHERE atespace = $1
			  AND target_kind = 'task'
			  AND state <> 'INACTIVE'
			  AND ((target_uid <> '' AND target_uid = $3) OR (target_uid = '' AND target_value = $2))
			ORDER BY atespace ASC, name ASC`,
			atespace, taskName, taskUID)
	} else {
		rows, err = s.pool.Query(ctx, `
			SELECT data
			FROM budgets
			WHERE atespace = $1
			  AND target_kind = 'task'
			  AND state <> 'INACTIVE'
			  AND target_uid = ''
			  AND target_value = $2
			ORDER BY atespace ASC, name ASC`,
			atespace, taskName)
	}
	if err != nil {
		return nil, fmt.Errorf("listing budgets for task %s/%s: %w", atespace, taskName, err)
	}
	datas, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("reading budgets for task %s/%s: %w", atespace, taskName, err)
	}
	out := make([]*v1alpha1.Budget, 0, len(datas))
	for _, data := range datas {
		var b v1alpha1.Budget
		if err := unmarshalOpts.Unmarshal(data, &b); err != nil {
			slog.Warn("skipping unreadable budget record", "atespace", atespace, "task", taskName, "error", err)
			continue
		}
		if b.GetStatus().GetTargetUid() == "" {
			if specUID := b.GetSpec().GetTarget().GetTask().GetUid(); specUID != "" && specUID != taskUID {
				continue
			}
		}
		out = append(out, &b)
	}
	return out, nil
}

// UpdateBudget updates a budget with optional CAS (expectedVersion > 0),
// persists warnedPercent, bumps version, clears claim_until, and recomputes
// next_threshold_ms and next_trigger_at on any open window.
func (s *Store) UpdateBudget(ctx context.Context, budget *v1alpha1.Budget, expectedVersion int64, warnedPercent int32) (*v1alpha1.Budget, error) {
	if budget == nil || budget.Metadata == nil || budget.Metadata.Name == "" {
		return nil, errors.New("budget name is required")
	}
	targetKind, _, _, err := budgetTargetInfo(budget)
	if err != nil {
		return nil, err
	}
	atespace := defaultAtespace(budget.Metadata.Atespace)
	name := budget.Metadata.Name
	wp := clampWarnedPercent(warnedPercent)

	var out *v1alpha1.Budget
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			curVersion   int64
			curTargetUID string
			curData      []byte
		)
		err := tx.QueryRow(ctx, `
			SELECT version, target_uid, data
			FROM budgets
			WHERE atespace = $1 AND name = $2
			FOR UPDATE`,
			atespace, name).Scan(&curVersion, &curTargetUID, &curData)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("locking budget %s/%s: %w", atespace, name, err)
		}
		if expectedVersion > 0 && curVersion != expectedVersion {
			return store.ErrVersionMismatch
		}

		var cur v1alpha1.Budget
		if err := unmarshalOpts.Unmarshal(curData, &cur); err != nil {
			return fmt.Errorf("unmarshaling budget %s/%s: %w", atespace, name, err)
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}

		updated := proto.Clone(budget).(*v1alpha1.Budget)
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
			updated.Status = proto.Clone(cur.GetStatus()).(*v1alpha1.BudgetStatus)
		}
		if updated.Status == nil {
			updated.Status = &v1alpha1.BudgetStatus{}
		}
		if updated.Status.State == v1alpha1.BudgetState_BUDGET_STATE_UNSPECIFIED {
			updated.Status.State = cur.GetStatus().GetState()
		}
		if updated.Status.TargetUid == "" && curTargetUID != "" {
			updated.Status.TargetUid = curTargetUID
		}
		newVersion := curVersion + 1
		updated.Status.Version = newVersion

		encoded, err := protojson.Marshal(updated)
		if err != nil {
			return fmt.Errorf("marshaling updated budget: %w", err)
		}

		limitMs := budgetLimitMsPtr(updated)
		nextThreshMs := store.ComputeNextThresholdMs(updated, wp)
		if _, err := tx.Exec(ctx, `
			UPDATE budgets
			SET state = $3,
			    target_uid = $4,
			    limit_active_ms = $5,
			    warned_percent = $6,
			    next_threshold_ms = $7,
			    version = $8,
			    claim_until = NULL,
			    data = $9
			WHERE atespace = $1 AND name = $2`,
			atespace, name, budgetStateToDB(updated.Status.State), updated.Status.TargetUid,
			limitMs, wp, nextThreshMs, newVersion, string(encoded)); err != nil {
			return fmt.Errorf("updating budget %s/%s: %w", atespace, name, err)
		}

		if targetKind == "task" && updated.Status.TargetUid != "" {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, updated.Status.TargetUid); err != nil {
				return err
			}
		}

		out = updated
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// MarkBudgetWarnedCAS atomically verifies version, state IN (ACTIVE, WARNING),
// and warnedPercent > current warned_percent, updates the budget to WARNING
// with snapshotted usage & budgetCond, advances next_threshold_ms and
// next_trigger_at without closing any active window, and bumps version.
func (s *Store) MarkBudgetWarnedCAS(
	ctx context.Context,
	atespace, budgetName string,
	expectedVersion int64,
	warnedPercent int32,
	usage time.Duration,
	budgetCond *v1alpha1.Condition,
) (*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)
	wp := clampWarnedPercent(warnedPercent)

	var out *v1alpha1.Budget
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			curVersion   int64
			curState     string
			curTargetUID string
			curWarned    int32
			curData      []byte
		)
		err := tx.QueryRow(ctx, `
			SELECT version, state, target_uid, warned_percent, data
			FROM budgets
			WHERE atespace = $1 AND name = $2
			FOR UPDATE`,
			atespace, budgetName).Scan(&curVersion, &curState, &curTargetUID, &curWarned, &curData)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("locking budget %s/%s: %w", atespace, budgetName, err)
		}
		if expectedVersion > 0 && curVersion != expectedVersion {
			return store.ErrVersionMismatch
		}
		if curState != "ACTIVE" && curState != "WARNING" {
			return store.ErrVersionMismatch
		}
		if wp <= curWarned {
			return store.ErrVersionMismatch
		}

		var b v1alpha1.Budget
		if err := unmarshalOpts.Unmarshal(curData, &b); err != nil {
			return fmt.Errorf("unmarshaling budget %s/%s: %w", atespace, budgetName, err)
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}

		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		newVersion := curVersion + 1
		b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_WARNING
		b.Status.Usage = &v1alpha1.BudgetUsage{
			ActiveDuration: durationpb.New(usage),
		}
		if budgetCond != nil {
			b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, budgetCond, now)
		}
		b.Status.Version = newVersion
		if b.Metadata != nil {
			b.Metadata.UpdateTime = timestamppb.New(now)
		}

		nextThreshMs := store.ComputeNextThresholdMs(&b, wp)
		encoded, err := protojson.Marshal(&b)
		if err != nil {
			return fmt.Errorf("marshaling warning budget: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE budgets
			SET state = 'WARNING',
			    warned_percent = $3,
			    next_threshold_ms = $4,
			    version = $5,
			    claim_until = NULL,
			    data = $6
			WHERE atespace = $1 AND name = $2`,
			atespace, budgetName, wp, nextThreshMs, newVersion, string(encoded)); err != nil {
			return fmt.Errorf("marking budget warning: %w", err)
		}

		if curTargetUID != "" && b.GetSpec().GetTarget().GetTask() != nil {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, curTargetUID); err != nil {
				return err
			}
		}

		out = &b
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// MarkBudgetExhaustedCAS atomically verifies version (allowing ACTIVE, WARNING,
// or EXHAUSTED, rejecting INACTIVE), closes the active window iff closeWindow
// is true (otherwise snapshots live usage and recomputes next_trigger_at while
// leaving the window open), marks the budget EXHAUSTED with warned_percent=100,
// next_threshold_ms=NULL, and budgetCond, bumps version, and upserts taskCond
// on the task when non-nil. When formatMsg is non-nil, it formats condition
// messages using the exact finalized usage snapshot committed in this TX.
func (s *Store) MarkBudgetExhaustedCAS(
	ctx context.Context,
	atespace, budgetName string,
	expectedVersion int64,
	taskName, actorUID string,
	closeWindow bool,
	taskCond, budgetCond *v1alpha1.Condition,
	formatMsg func(finalUsage time.Duration) string,
) (*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	var out *v1alpha1.Budget
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var (
			curVersion   int64
			curState     string
			curTargetUID string
			curData      []byte
		)
		err := tx.QueryRow(ctx, `
			SELECT version, state, target_uid, data
			FROM budgets
			WHERE atespace = $1 AND name = $2
			FOR UPDATE`,
			atespace, budgetName).Scan(&curVersion, &curState, &curTargetUID, &curData)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("locking budget %s/%s: %w", atespace, budgetName, err)
		}
		if expectedVersion > 0 && curVersion != expectedVersion {
			return store.ErrVersionMismatch
		}
		if curState == "INACTIVE" {
			return store.ErrVersionMismatch
		}

		var b v1alpha1.Budget
		if err := unmarshalOpts.Unmarshal(curData, &b); err != nil {
			return fmt.Errorf("unmarshaling budget %s/%s: %w", atespace, budgetName, err)
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}

		var usageMs int64
		var foundWindow bool
		if closeWindow {
			if actorUID != "" {
				win, err := closeWindowTx(ctx, tx, atespace, actorUID)
				if err != nil && !errors.Is(err, store.ErrNotFound) {
					return err
				}
				if win != nil {
					usageMs = win.AccumulatedActiveMs
					foundWindow = true
				}
			} else if curTargetUID != "" {
				usageMs, foundWindow, err = closeTaskWindowsTx(ctx, tx, atespace, curTargetUID)
				if err != nil {
					return err
				}
			}
		} else {
			usageMs, foundWindow, err = readEffectiveUsageTx(ctx, tx, atespace, actorUID, curTargetUID)
			if err != nil {
				return err
			}
		}

		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		newVersion := curVersion + 1
		b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
		if foundWindow || b.Status.Usage == nil {
			b.Status.Usage = &v1alpha1.BudgetUsage{
				ActiveDuration: durationpb.New(time.Duration(usageMs) * time.Millisecond),
			}
		}
		if formatMsg != nil {
			msg := formatMsg(b.Status.Usage.GetActiveDuration().AsDuration())
			if budgetCond != nil {
				budgetCond = proto.Clone(budgetCond).(*v1alpha1.Condition)
				budgetCond.Message = msg
			}
			if taskCond != nil {
				taskCond = proto.Clone(taskCond).(*v1alpha1.Condition)
				taskCond.Message = msg
			}
		}
		if budgetCond != nil {
			b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, budgetCond, now)
		}
		b.Status.Version = newVersion
		if b.Metadata != nil {
			b.Metadata.UpdateTime = timestamppb.New(now)
		}

		encoded, err := protojson.Marshal(&b)
		if err != nil {
			return fmt.Errorf("marshaling exhausted budget: %w", err)
		}

		if _, err := tx.Exec(ctx, `
			UPDATE budgets
			SET state = 'EXHAUSTED',
			    warned_percent = 100,
			    next_threshold_ms = NULL,
			    version = $3,
			    claim_until = NULL,
			    data = $4
			WHERE atespace = $1 AND name = $2`,
			atespace, budgetName, newVersion, string(encoded)); err != nil {
			return fmt.Errorf("marking budget exhausted: %w", err)
		}

		if taskCond != nil && taskName != "" {
			if err := upsertTaskConditionTx(ctx, tx, atespace, taskName, taskCond, now, true); err != nil {
				return err
			}
		}

		if !closeWindow && curTargetUID != "" && b.GetSpec().GetTarget().GetTask() != nil {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, curTargetUID); err != nil {
				return err
			}
		}

		out = &b
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// FreezeTaskBudgetsOnDelete atomically closes any active window for the task,
// snapshots final usage, sets bound budgets to INACTIVE + TargetDeleted, and
// preserves target_uid even if actorUID is empty.
func (s *Store) FreezeTaskBudgetsOnDelete(ctx context.Context, atespace, taskName, taskUID, actorUID string) ([]*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)

	var frozen []*v1alpha1.Budget
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := acquireTaskBindLock(ctx, tx, atespace, taskName); err != nil {
			return err
		}

		now, err := dbClockNow(ctx, tx)
		if err != nil {
			return err
		}

		var accumMs int64
		if actorUID != "" {
			win, err := closeWindowTx(ctx, tx, atespace, actorUID)
			if err != nil && !errors.Is(err, store.ErrNotFound) {
				return err
			}
			if win != nil {
				accumMs = win.AccumulatedActiveMs
			}
		} else if taskUID != "" {
			accumMs, _, err = closeTaskWindowsTx(ctx, tx, atespace, taskUID)
			if err != nil {
				return err
			}
		}

		type row struct {
			name      string
			version   int64
			targetUID string
			data      []byte
		}
		var rows pgx.Rows
		if taskUID != "" {
			rows, err = tx.Query(ctx, `
				SELECT name, version, target_uid, data
				FROM budgets
				WHERE atespace = $1
				  AND target_kind = 'task'
				  AND state <> 'INACTIVE'
				  AND ((target_uid <> '' AND target_uid = $3) OR (target_uid = '' AND target_value = $2))
				ORDER BY atespace ASC, name ASC
				FOR UPDATE`,
				atespace, taskName, taskUID)
		} else {
			rows, err = tx.Query(ctx, `
				SELECT name, version, target_uid, data
				FROM budgets
				WHERE atespace = $1
				  AND target_kind = 'task'
				  AND state <> 'INACTIVE'
				  AND target_uid = ''
				  AND target_value = $2
				ORDER BY atespace ASC, name ASC
				FOR UPDATE`,
				atespace, taskName)
		}
		if err != nil {
			return fmt.Errorf("querying governing task budgets: %w", err)
		}
		targets, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (row, error) {
			var out row
			err := r.Scan(&out.name, &out.version, &out.targetUID, &out.data)
			return out, err
		})
		if err != nil {
			return fmt.Errorf("reading governing task budgets: %w", err)
		}

		for _, r := range targets {
			var b v1alpha1.Budget
			if err := unmarshalOpts.Unmarshal(r.data, &b); err != nil {
				return fmt.Errorf("unmarshaling budget %s/%s: %w", atespace, r.name, err)
			}
			if r.targetUID == "" {
				if specUID := b.GetSpec().GetTarget().GetTask().GetUid(); specUID != "" && specUID != taskUID {
					continue
				}
			}
			if b.Status == nil {
				b.Status = &v1alpha1.BudgetStatus{}
			}
			preservedUID := r.targetUID
			if preservedUID == "" {
				preservedUID = taskUID
			}
			newVersion := r.version + 1
			b.Status.TargetUid = preservedUID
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
			b.Status.Version = newVersion
			if b.Metadata != nil {
				b.Metadata.UpdateTime = timestamppb.New(now)
			}

			encoded, err := protojson.Marshal(&b)
			if err != nil {
				return fmt.Errorf("marshaling frozen budget %s/%s: %w", atespace, r.name, err)
			}
			if _, err := tx.Exec(ctx, `
				UPDATE budgets
				SET state = 'INACTIVE',
				    target_uid = $3,
				    next_threshold_ms = NULL,
				    version = $4,
				    claim_until = NULL,
				    data = $5
				WHERE atespace = $1 AND name = $2`,
				atespace, r.name, preservedUID, newVersion, string(encoded)); err != nil {
				return fmt.Errorf("freezing budget %s/%s: %w", atespace, r.name, err)
			}
			frozen = append(frozen, &b)
		}

		// Delete the task's actor_active_windows row(s) after snapshotting final
		// usage onto frozen budgets so table size stays bounded by live tasks.
		if actorUID != "" {
			if _, err := tx.Exec(ctx, `
				DELETE FROM actor_active_windows
				WHERE atespace = $1 AND actor_uid = $2`,
				atespace, actorUID); err != nil {
				return fmt.Errorf("deleting actor active window %s/%s: %w", atespace, actorUID, err)
			}
		}
		if taskUID != "" {
			if _, err := tx.Exec(ctx, `
				DELETE FROM actor_active_windows
				WHERE atespace = $1 AND task_uid = $2`,
				atespace, taskUID); err != nil {
				return fmt.Errorf("deleting task active windows %s/%s: %w", atespace, taskUID, err)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return frozen, nil
}

// DeleteBudget deletes a budget by atespace and name (returning ErrNotFound if
// 0 rows matched) and recomputes/clears next_trigger_at on open windows.
func (s *Store) DeleteBudget(ctx context.Context, atespace, name string) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var targetKind, targetUID string
		err := tx.QueryRow(ctx, `
			DELETE FROM budgets
			WHERE atespace = $1 AND name = $2
			RETURNING target_kind, target_uid`,
			atespace, name).Scan(&targetKind, &targetUID)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("deleting budget %s/%s: %w", atespace, name, err)
		}
		if targetKind == "task" && targetUID != "" {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, targetUID); err != nil {
				return err
			}
		}
		return nil
	})
}

// EnsureActorWindow idempotently inserts a 0ms closed active-window row on
// CreateTask so LookupTaskActorUID works before first resume.
func (s *Store) EnsureActorWindow(ctx context.Context, atespace, actorUID, taskName, taskUID, sessionID string) error {
	if actorUID == "" {
		return errors.New("actor UID is required")
	}
	atespace = defaultAtespace(atespace)
	_, err := s.pool.Exec(ctx, `
		INSERT INTO actor_active_windows (
			atespace, actor_uid, task_name, task_uid, session_id,
			accumulated_active_ms, active_since, next_trigger_at, updated_at
		)
		VALUES ($1, $2, $3, $4, $5, 0, NULL, NULL, clock_timestamp())
		ON CONFLICT (atespace, actor_uid) DO NOTHING`,
		atespace, actorUID, taskName, taskUID, sessionID)
	if err != nil {
		return fmt.Errorf("ensuring actor window %s/%s: %w", atespace, actorUID, err)
	}
	return nil
}

// OpenActiveWindow idempotently opens an actor's active window using
// COALESCE(active_since, clock_timestamp()) and computes next_trigger_at.
func (s *Store) OpenActiveWindow(ctx context.Context, atespace, actorUID, taskName, taskUID, sessionID string) (*store.ActiveWindow, error) {
	if actorUID == "" {
		return nil, errors.New("actor UID is required")
	}
	atespace = defaultAtespace(atespace)

	var out *store.ActiveWindow
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var w store.ActiveWindow
		err := tx.QueryRow(ctx, `
			INSERT INTO actor_active_windows (
				atespace, actor_uid, task_name, task_uid, session_id,
				accumulated_active_ms, active_since, next_trigger_at, updated_at
			)
			VALUES ($1, $2, $3, $4, $5, 0, clock_timestamp(), NULL, clock_timestamp())
			ON CONFLICT (atespace, actor_uid) DO UPDATE
			SET task_name = CASE WHEN EXCLUDED.task_name <> '' THEN EXCLUDED.task_name ELSE actor_active_windows.task_name END,
			    task_uid  = CASE WHEN EXCLUDED.task_uid  <> '' THEN EXCLUDED.task_uid  ELSE actor_active_windows.task_uid  END,
			    session_id = CASE WHEN EXCLUDED.session_id <> '' THEN EXCLUDED.session_id ELSE actor_active_windows.session_id END,
			    active_since = COALESCE(actor_active_windows.active_since, clock_timestamp()),
			    updated_at = clock_timestamp()
			RETURNING atespace, actor_uid, task_name, task_uid, session_id,
			          accumulated_active_ms, active_since, next_trigger_at, updated_at`,
			atespace, actorUID, taskName, taskUID, sessionID).Scan(
			&w.Atespace, &w.ActorUID, &w.TaskName, &w.TaskUID, &w.SessionID,
			&w.AccumulatedActiveMs, &w.ActiveSince, &w.NextTriggerAt, &w.UpdatedAt,
		)
		if err != nil {
			return fmt.Errorf("opening actor active window %s/%s: %w", atespace, actorUID, err)
		}

		if w.TaskUID != "" {
			if err := recomputeNextTriggerTx(ctx, tx, atespace, w.TaskUID); err != nil {
				return err
			}
			if err := tx.QueryRow(ctx, `
				SELECT next_trigger_at
				FROM actor_active_windows
				WHERE atespace = $1 AND actor_uid = $2`,
				atespace, actorUID).Scan(&w.NextTriggerAt); err != nil {
				return fmt.Errorf("reading next trigger time: %w", err)
			}
		}
		out = &w
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// CloseActiveWindow banks elapsed active milliseconds into accumulated_active_ms
// and clears active_since and next_trigger_at.
func (s *Store) CloseActiveWindow(ctx context.Context, atespace, actorUID string) (*store.ActiveWindow, error) {
	atespace = defaultAtespace(atespace)
	var out *store.ActiveWindow
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		w, err := closeWindowTx(ctx, tx, atespace, actorUID)
		if err != nil {
			return err
		}
		out = w
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func closeWindowTx(ctx context.Context, tx pgx.Tx, atespace, actorUID string) (*store.ActiveWindow, error) {
	var w store.ActiveWindow
	err := tx.QueryRow(ctx, `
		SELECT atespace, actor_uid, task_name, task_uid, session_id,
		       accumulated_active_ms, active_since, next_trigger_at, updated_at
		FROM actor_active_windows
		WHERE atespace = $1 AND actor_uid = $2
		FOR UPDATE`,
		atespace, actorUID).Scan(
		&w.Atespace, &w.ActorUID, &w.TaskName, &w.TaskUID, &w.SessionID,
		&w.AccumulatedActiveMs, &w.ActiveSince, &w.NextTriggerAt, &w.UpdatedAt,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("locking actor window %s/%s: %w", atespace, actorUID, err)
	}
	if w.ActiveSince == nil {
		return &w, nil
	}
	err = tx.QueryRow(ctx, `
		UPDATE actor_active_windows
		SET accumulated_active_ms = accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - active_since)) * 1000))::bigint,
		    active_since = NULL,
		    next_trigger_at = NULL,
		    updated_at = clock_timestamp()
		WHERE atespace = $1 AND actor_uid = $2
		RETURNING atespace, actor_uid, task_name, task_uid, session_id,
		          accumulated_active_ms, active_since, next_trigger_at, updated_at`,
		atespace, actorUID).Scan(
		&w.Atespace, &w.ActorUID, &w.TaskName, &w.TaskUID, &w.SessionID,
		&w.AccumulatedActiveMs, &w.ActiveSince, &w.NextTriggerAt, &w.UpdatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("closing actor window %s/%s: %w", atespace, actorUID, err)
	}
	return &w, nil
}

func closeTaskWindowsTx(ctx context.Context, tx pgx.Tx, atespace, taskUID string) (int64, bool, error) {
	rows, err := tx.Query(ctx, `
		UPDATE actor_active_windows
		SET accumulated_active_ms = CASE
		        WHEN active_since IS NOT NULL THEN
		            accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - active_since)) * 1000))::bigint
		        ELSE accumulated_active_ms
		    END,
		    active_since = NULL,
		    next_trigger_at = NULL,
		    updated_at = clock_timestamp()
		WHERE atespace = $1 AND task_uid = $2
		RETURNING accumulated_active_ms`,
		atespace, taskUID)
	if err != nil {
		return 0, false, fmt.Errorf("closing task windows %s/%s: %w", atespace, taskUID, err)
	}
	vals, err := pgx.CollectRows(rows, pgx.RowTo[int64])
	if err != nil {
		return 0, false, fmt.Errorf("reading closed task windows: %w", err)
	}
	var total int64
	for _, v := range vals {
		total += v
	}
	return total, len(vals) > 0, nil
}

func readEffectiveUsageTx(ctx context.Context, tx pgx.Tx, atespace, actorUID, taskUID string) (int64, bool, error) {
	if actorUID != "" {
		var effMs int64
		err := tx.QueryRow(ctx, `
			SELECT CASE
			        WHEN active_since IS NOT NULL THEN
			            (accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - active_since)) * 1000)))::bigint
			        ELSE accumulated_active_ms
			    END
			FROM actor_active_windows
			WHERE atespace = $1 AND actor_uid = $2`,
			atespace, actorUID).Scan(&effMs)
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, false, nil
		}
		if err != nil {
			return 0, false, fmt.Errorf("reading effective actor usage %s/%s: %w", atespace, actorUID, err)
		}
		return effMs, true, nil
	}
	if taskUID != "" {
		var total int64
		var count int64
		err := tx.QueryRow(ctx, `
			SELECT COALESCE(SUM(
			        CASE
			            WHEN active_since IS NOT NULL THEN
			                (accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (clock_timestamp() - active_since)) * 1000)))::bigint
			            ELSE accumulated_active_ms
			        END
			    ), 0)::bigint,
			    COUNT(*)
			FROM actor_active_windows
			WHERE atespace = $1 AND task_uid = $2`,
			atespace, taskUID).Scan(&total, &count)
		if err != nil {
			return 0, false, fmt.Errorf("reading effective task usage %s/%s: %w", atespace, taskUID, err)
		}
		return total, count > 0, nil
	}
	return 0, false, nil
}

// GetActorUsage returns active-duration usage for an actor using Postgres
// clock_timestamp() as the clock authority. Returns a zero UsageRecord + as_of
// when unseen.
func (s *Store) GetActorUsage(ctx context.Context, atespace, actorUID string) (*v1alpha1.UsageRecord, error) {
	atespace = defaultAtespace(atespace)
	var (
		accumMs      int64
		activeSince  *time.Time
		asOf         time.Time
		effectiveMs  int64
		activeActors int32
	)
	err := s.pool.QueryRow(ctx, `
		SELECT
		    COALESCE(w.accumulated_active_ms, 0)::bigint,
		    w.active_since,
		    t.as_of,
		    CASE
		        WHEN w.active_since IS NOT NULL THEN
		            (w.accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (t.as_of - w.active_since)) * 1000)))::bigint
		        ELSE COALESCE(w.accumulated_active_ms, 0)::bigint
		    END,
		    (CASE WHEN w.active_since IS NOT NULL THEN 1 ELSE 0 END)::int
		FROM (SELECT clock_timestamp() AS as_of) t
		LEFT JOIN actor_active_windows w
		  ON w.atespace = $1 AND w.actor_uid = $2`,
		atespace, actorUID).Scan(&accumMs, &activeSince, &asOf, &effectiveMs, &activeActors)
	if err != nil {
		return nil, fmt.Errorf("getting actor usage %s/%s: %w", atespace, actorUID, err)
	}
	rec := &v1alpha1.UsageRecord{
		Key: &v1alpha1.UsageKey{
			Atespace: atespace,
			ActorUid: actorUID,
		},
		AccumulatedActive: durationpb.New(time.Duration(accumMs) * time.Millisecond),
		AsOf:              timestamppb.New(asOf.UTC()),
		EffectiveActive:   durationpb.New(time.Duration(effectiveMs) * time.Millisecond),
		ActiveActors:      activeActors,
	}
	if activeSince != nil {
		rec.ActiveSince = timestamppb.New(activeSince.UTC())
	}
	return rec, nil
}

// GetSessionUsage aggregates active-duration usage across all actors in a
// session using Postgres clock_timestamp(). Returns a zero UsageRecord + as_of
// when unseen.
func (s *Store) GetSessionUsage(ctx context.Context, atespace, sessionID string) (*v1alpha1.UsageRecord, error) {
	atespace = defaultAtespace(atespace)
	var (
		accumMs      int64
		activeSince  *time.Time
		asOf         time.Time
		effectiveMs  int64
		activeActors int32
	)
	err := s.pool.QueryRow(ctx, `
		WITH t AS (SELECT clock_timestamp() AS as_of)
		SELECT
		    COALESCE(SUM(w.accumulated_active_ms), 0)::bigint,
		    MIN(w.active_since),
		    t.as_of,
		    COALESCE(SUM(
		        w.accumulated_active_ms + CASE
		            WHEN w.active_since IS NOT NULL THEN
		                GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (t.as_of - w.active_since)) * 1000))::bigint
		            ELSE 0
		        END
		    ), 0)::bigint,
		    COUNT(*) FILTER (WHERE w.active_since IS NOT NULL)::int
		FROM t
		LEFT JOIN actor_active_windows w
		  ON w.atespace = $1 AND w.session_id = $2
		GROUP BY t.as_of`,
		atespace, sessionID).Scan(&accumMs, &activeSince, &asOf, &effectiveMs, &activeActors)
	if err != nil {
		return nil, fmt.Errorf("getting session usage %s/%s: %w", atespace, sessionID, err)
	}
	rec := &v1alpha1.UsageRecord{
		Key: &v1alpha1.UsageKey{
			Atespace:  atespace,
			SessionId: sessionID,
		},
		AccumulatedActive: durationpb.New(time.Duration(accumMs) * time.Millisecond),
		AsOf:              timestamppb.New(asOf.UTC()),
		EffectiveActive:   durationpb.New(time.Duration(effectiveMs) * time.Millisecond),
		ActiveActors:      activeActors,
	}
	if activeSince != nil {
		rec.ActiveSince = timestamppb.New(activeSince.UTC())
	}
	return rec, nil
}

// LookupTaskActorUID resolves task_uid -> actor_uid via actor_active_windows
// with zero Substrate RPCs.
func (s *Store) LookupTaskActorUID(ctx context.Context, atespace, taskUID string) (string, error) {
	atespace = defaultAtespace(atespace)
	var actorUID string
	err := s.pool.QueryRow(ctx, `
		SELECT actor_uid
		FROM actor_active_windows
		WHERE atespace = $1 AND task_uid = $2
		ORDER BY updated_at DESC
		LIMIT 1`,
		atespace, taskUID).Scan(&actorUID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", store.ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("looking up actor UID for task %s/%s: %w", atespace, taskUID, err)
	}
	return actorUID, nil
}

// ListOpenActiveWindows returns all currently open active windows using
// actor_active_windows_open_idx.
func (s *Store) ListOpenActiveWindows(ctx context.Context) ([]store.ActiveWindow, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT atespace, actor_uid, task_name, task_uid, session_id,
		       accumulated_active_ms, active_since, next_trigger_at, updated_at
		FROM actor_active_windows
		WHERE active_since IS NOT NULL
		ORDER BY atespace ASC, task_name ASC, actor_uid ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing open active windows: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (store.ActiveWindow, error) {
		var w store.ActiveWindow
		err := r.Scan(
			&w.Atespace, &w.ActorUID, &w.TaskName, &w.TaskUID, &w.SessionID,
			&w.AccumulatedActiveMs, &w.ActiveSince, &w.NextTriggerAt, &w.UpdatedAt,
		)
		return w, err
	})
	if err != nil {
		return nil, fmt.Errorf("reading open active windows: %w", err)
	}
	return out, nil
}

// ClaimDueBudgets selects due ACTIVE/WARNING bound budgets in a short
// transaction using FOR UPDATE OF b SKIP LOCKED and stamps
// claim_until = clock_timestamp() + leaseTTL.
func (s *Store) ClaimDueBudgets(ctx context.Context, limit int, leaseTTL time.Duration) ([]store.DueBudget, error) {
	if limit <= 0 {
		limit = 64
	}
	if leaseTTL <= 0 {
		leaseTTL = 20 * time.Second
	}
	leaseMs := max(leaseTTL.Milliseconds(), 1)

	var claimed []store.DueBudget
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			WITH now_ts AS MATERIALIZED (
				SELECT clock_timestamp() AS now
			),
			raw_candidates AS (
				SELECT b.atespace, b.name,
				       COALESCE(NULLIF(w.task_name, ''), b.target_value) AS task_name,
				       b.target_uid,
				       w.actor_uid,
				       w.updated_at AS win_updated_at
				FROM now_ts t
				JOIN actor_active_windows w
				  ON w.active_since IS NOT NULL
				 AND w.next_trigger_at IS NOT NULL
				 AND w.next_trigger_at <= t.now
				JOIN budgets b
				  ON b.atespace = w.atespace
				 AND b.target_kind = 'task'
				 AND b.target_uid = w.task_uid
				WHERE b.state IN ('ACTIVE', 'WARNING')
				  AND b.limit_active_ms IS NOT NULL
				  AND b.next_threshold_ms IS NOT NULL
				  AND (b.claim_until IS NULL OR b.claim_until <= t.now)
				  AND (w.accumulated_active_ms + GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (t.now - w.active_since)) * 1000))::bigint) >= b.next_threshold_ms

				UNION ALL

				SELECT b.atespace, b.name,
				       COALESCE(NULLIF(w.task_name, ''), b.target_value) AS task_name,
				       b.target_uid,
				       COALESCE(w.actor_uid, '') AS actor_uid,
				       w.updated_at AS win_updated_at
				FROM now_ts t
				JOIN budgets b
				  ON b.state IN ('ACTIVE', 'WARNING')
				 AND b.target_kind = 'task'
				 AND b.target_uid <> ''
				 AND b.limit_active_ms IS NOT NULL
				 AND b.next_threshold_ms IS NOT NULL
				 AND (b.claim_until IS NULL OR b.claim_until <= t.now)
				LEFT JOIN actor_active_windows w
				  ON w.atespace = b.atespace
				 AND w.task_uid = b.target_uid
				WHERE b.limit_active_ms <= 0 OR COALESCE(w.accumulated_active_ms, 0) >= b.next_threshold_ms
			),
			candidates AS (
				SELECT DISTINCT ON (atespace, name)
				       atespace, name, task_name, target_uid, actor_uid
				FROM raw_candidates
				ORDER BY atespace, name, win_updated_at DESC NULLS LAST
			),
			locked AS (
				SELECT b.atespace, b.name, b.version, b.state, b.warned_percent,
				       c.task_name, c.target_uid, c.actor_uid, b.limit_active_ms, b.next_threshold_ms
				FROM budgets b
				JOIN candidates c ON c.atespace = b.atespace AND c.name = b.name
				CROSS JOIN now_ts t
				WHERE b.state IN ('ACTIVE', 'WARNING')
				  AND b.limit_active_ms IS NOT NULL
				  AND b.next_threshold_ms IS NOT NULL
				  AND (b.claim_until IS NULL OR b.claim_until <= t.now)
				ORDER BY b.atespace ASC, b.name ASC
				LIMIT $1
				FOR UPDATE OF b SKIP LOCKED
			)
			UPDATE budgets b
			SET claim_until = clock_timestamp() + $2 * interval '1 millisecond'
			FROM locked l
			WHERE b.atespace = l.atespace AND b.name = l.name
			RETURNING l.atespace, l.name, l.version, l.state, l.warned_percent,
			          l.task_name, l.target_uid, l.actor_uid, l.limit_active_ms, l.next_threshold_ms`,
			limit, leaseMs)
		if err != nil {
			return fmt.Errorf("claiming due budgets: %w", err)
		}
		claimed, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (store.DueBudget, error) {
			var d store.DueBudget
			var stateStr string
			err := r.Scan(
				&d.Atespace, &d.BudgetName, &d.BudgetVersion, &stateStr, &d.WarnedPercent,
				&d.TaskName, &d.TaskUID, &d.ActorUID, &d.LimitActiveMs, &d.NextThresholdMs,
			)
			d.BudgetState = budgetStateFromDB(stateStr)
			return d, err
		})
		if err != nil {
			return fmt.Errorf("reading claimed due budgets: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return claimed, nil
}

// ReleaseDueBudgetClaim clears claim_until on the specified budget.
func (s *Store) ReleaseDueBudgetClaim(ctx context.Context, atespace, budgetName string) error {
	atespace = defaultAtespace(atespace)
	if _, err := s.pool.Exec(ctx, `
		UPDATE budgets
		SET claim_until = NULL
		WHERE atespace = $1 AND name = $2`,
		atespace, budgetName); err != nil {
		return fmt.Errorf("releasing due budget claim %s/%s: %w", atespace, budgetName, err)
	}
	return nil
}

func recomputeNextTriggerTx(ctx context.Context, tx pgx.Tx, atespace, taskUID string) error {
	var minThresh *int64
	if err := tx.QueryRow(ctx, `
		SELECT MIN(next_threshold_ms)
		FROM budgets
		WHERE atespace = $1
		  AND target_kind = 'task'
		  AND target_uid = $2
		  AND state IN ('ACTIVE', 'WARNING')
		  AND next_threshold_ms IS NOT NULL`,
		atespace, taskUID).Scan(&minThresh); err != nil {
		return fmt.Errorf("computing minimum next budget threshold: %w", err)
	}
	if minThresh == nil {
		if _, err := tx.Exec(ctx, `
			UPDATE actor_active_windows
			SET next_trigger_at = NULL
			WHERE atespace = $1 AND task_uid = $2 AND active_since IS NOT NULL`,
			atespace, taskUID); err != nil {
			return fmt.Errorf("clearing next trigger time: %w", err)
		}
		return nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE actor_active_windows
		SET next_trigger_at = active_since + GREATEST(0, $3 - accumulated_active_ms) * interval '1 millisecond'
		WHERE atespace = $1 AND task_uid = $2 AND active_since IS NOT NULL`,
		atespace, taskUID, *minThresh); err != nil {
		return fmt.Errorf("updating next trigger time: %w", err)
	}
	return nil
}
