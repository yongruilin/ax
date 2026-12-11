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
	"slices"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/jackc/pgx/v5"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	budgetStateActive    = "ACTIVE"
	budgetStateExhausted = "EXHAUSTED"
)

func budgetStateColumn(st v1alpha1.BudgetState) string {
	if st == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		return budgetStateExhausted
	}
	return budgetStateActive
}

// UpsertTaskCondition implements store.Store.
func (s *Store) UpsertTaskCondition(ctx context.Context, atespace, taskName string, cond *v1alpha1.Condition) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var data []byte
		err := tx.QueryRow(ctx, `SELECT data FROM tasks WHERE atespace = $1 AND name = $2 FOR UPDATE`,
			atespace, taskName).Scan(&data)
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
			task.Status = &v1alpha1.TaskStatus{}
		}
		conds, changed := store.UpsertCondition(task.Status.Conditions, cond)
		if !changed {
			return nil
		}
		task.Status.Conditions = conds
		updatedData, err := protojson.Marshal(&task)
		if err != nil {
			return fmt.Errorf("marshaling task: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET data = $3 WHERE atespace = $1 AND name = $2`,
			atespace, taskName, string(updatedData)); err != nil {
			return fmt.Errorf("updating task condition: %w", err)
		}
		return nil
	})
}

// RemoveTaskCondition implements store.Store.
func (s *Store) RemoveTaskCondition(ctx context.Context, atespace, taskName, condType string) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var data []byte
		err := tx.QueryRow(ctx, `SELECT data FROM tasks WHERE atespace = $1 AND name = $2 FOR UPDATE`,
			atespace, taskName).Scan(&data)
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
		conds, changed := store.RemoveCondition(task.Status.Conditions, condType)
		if !changed {
			return nil
		}
		task.Status.Conditions = conds
		updatedData, err := protojson.Marshal(&task)
		if err != nil {
			return fmt.Errorf("marshaling task: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE tasks SET data = $3 WHERE atespace = $1 AND name = $2`,
			atespace, taskName, string(updatedData)); err != nil {
			return fmt.Errorf("removing task condition: %w", err)
		}
		return nil
	})
}

// FindTaskBySessionID implements store.Store.
func (s *Store) FindTaskBySessionID(ctx context.Context, atespace, sessionID string) (*v1alpha1.Task, error) {
	if sessionID == "" {
		return nil, store.ErrNotFound
	}
	var data []byte
	err := s.pool.QueryRow(ctx, `
		SELECT data FROM tasks
		WHERE atespace = $1
		  AND ((data #>> '{spec,sessionId}') = $2 OR (data #>> '{metadata,uid}') = $2)
		ORDER BY saved_at DESC, name
		LIMIT 1`,
		defaultAtespace(atespace), sessionID).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("finding task by session id: %w", err)
	}
	var task v1alpha1.Task
	if err := unmarshalOpts.Unmarshal(data, &task); err != nil {
		return nil, fmt.Errorf("unmarshaling task: %w", err)
	}
	return &task, nil
}

// CreateBudget implements store.Store.
func (s *Store) CreateBudget(ctx context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, error) {
	if budget == nil || budget.GetMetadata().GetName() == "" {
		return nil, errors.New("budget name is required")
	}
	cp := proto.CloneOf(budget)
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
		Conditions: cp.GetStatus().GetConditions(),
	}
	if unit, used, lim, exhausted := store.EvaluateBudgetLimits(cp.GetSpec().GetLimits(), nil); exhausted {
		cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
		cp.Status.Message = store.FormatBudgetExhaustedMessage(cp.Metadata.Name, unit, used, lim)
	} else {
		cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
		cp.Status.Message = ""
	}

	data, err := protojson.Marshal(cp)
	if err != nil {
		return nil, fmt.Errorf("marshaling budget: %w", err)
	}
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO budgets (atespace, name, state, data, saved_at)
		VALUES ($1, $2, $3, $4, clock_timestamp())
		ON CONFLICT (atespace, name) DO NOTHING`,
		cp.Metadata.Atespace, cp.Metadata.Name, budgetStateColumn(cp.Status.State), string(data))
	if err != nil {
		return nil, fmt.Errorf("creating budget: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil, store.ErrAlreadyExists
	}
	return proto.CloneOf(cp), nil
}

// GetBudget implements store.Store.
func (s *Store) GetBudget(ctx context.Context, atespace, name string) (*v1alpha1.Budget, error) {
	atespace = defaultAtespace(atespace)
	var data []byte
	err := s.pool.QueryRow(ctx, `SELECT data FROM budgets WHERE atespace = $1 AND name = $2`,
		atespace, name).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("getting budget: %w", err)
	}
	var b v1alpha1.Budget
	if err := unmarshalOpts.Unmarshal(data, &b); err != nil {
		return nil, fmt.Errorf("unmarshaling budget: %w", err)
	}
	usage, err := queryBudgetUsage(ctx, s.pool, atespace, name)
	if err != nil {
		return nil, err
	}
	if b.Status == nil {
		b.Status = &v1alpha1.BudgetStatus{}
	}
	b.Status.Usage = usage
	return &b, nil
}

// ListBudgets implements store.Store.
func (s *Store) ListBudgets(ctx context.Context, atespace string, limit, offset int) ([]*v1alpha1.Budget, error) {
	if limit <= 0 {
		limit = defaultPageLimit
	}
	if offset < 0 {
		offset = 0
	}

	query := `SELECT data FROM budgets`
	args := []any{}
	if atespace != "" && atespace != "*" {
		query += ` WHERE atespace = $1`
		args = append(args, atespace)
	}
	query += ` ORDER BY saved_at DESC, atespace, name`
	args = append(args, limit)
	query += fmt.Sprintf(` LIMIT $%d`, len(args))
	if offset > 0 {
		args = append(args, offset)
		query += fmt.Sprintf(` OFFSET $%d`, len(args))
	}

	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("listing budgets: %w", err)
	}
	datas, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("listing budgets: %w", err)
	}
	out := make([]*v1alpha1.Budget, 0, len(datas))
	for _, data := range datas {
		b := &v1alpha1.Budget{}
		if err := unmarshalOpts.Unmarshal(data, b); err != nil {
			slog.Warn("skipping unreadable budget record", "error", err)
			continue
		}
		out = append(out, b)
	}
	if err := populateBudgetsUsageBatch(ctx, s.pool, out); err != nil {
		return nil, err
	}
	return out, nil
}

// UpdateBudget implements store.Store.
func (s *Store) UpdateBudget(ctx context.Context, budget *v1alpha1.Budget) (*v1alpha1.Budget, []string, error) {
	if budget == nil || budget.GetMetadata().GetName() == "" {
		return nil, nil, errors.New("budget name is required")
	}
	atespace := defaultAtespace(budget.GetMetadata().GetAtespace())
	name := budget.GetMetadata().GetName()

	var updated *v1alpha1.Budget
	var activeTasks []string
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var data []byte
		err := tx.QueryRow(ctx, `SELECT data FROM budgets WHERE atespace = $1 AND name = $2 FOR UPDATE`,
			atespace, name).Scan(&data)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("getting budget for update: %w", err)
		}
		var existing v1alpha1.Budget
		if err := unmarshalOpts.Unmarshal(data, &existing); err != nil {
			return fmt.Errorf("unmarshaling existing budget: %w", err)
		}

		cp := proto.CloneOf(budget)
		if cp.Metadata == nil {
			cp.Metadata = &v1alpha1.ObjectMeta{}
		}
		cp.Metadata.Atespace = atespace
		if cp.Metadata.Uid == "" {
			cp.Metadata.Uid = existing.GetMetadata().GetUid()
		}
		if cp.Metadata.CreateTime == nil && existing.GetMetadata().GetCreateTime() != nil {
			cp.Metadata.CreateTime = proto.CloneOf(existing.GetMetadata().GetCreateTime())
		}
		if cp.ApiVersion == "" {
			cp.ApiVersion = v1alpha1.APIVersion
		}
		if cp.Kind == "" {
			cp.Kind = v1alpha1.KindBudget
		}

		usage, err := queryBudgetUsage(ctx, tx, atespace, name)
		if err != nil {
			return err
		}
		cp.Status = &v1alpha1.BudgetStatus{
			Usage:      usage,
			Conditions: existing.GetStatus().GetConditions(),
		}

		if unit, used, lim, exhausted := store.EvaluateBudgetLimits(cp.GetSpec().GetLimits(), usage); exhausted {
			cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
			cp.Status.Message = store.FormatBudgetExhaustedMessage(name, unit, used, lim)
			activeTasks, err = queryActiveTaskNamesForBudget(ctx, tx, atespace, name)
			if err != nil {
				return err
			}
		} else {
			cp.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
			cp.Status.Message = ""
			activeTasks = nil
		}

		encoded, err := protojson.Marshal(cp)
		if err != nil {
			return fmt.Errorf("marshaling updated budget: %w", err)
		}
		if _, err := tx.Exec(ctx, `UPDATE budgets SET state = $3, data = $4 WHERE atespace = $1 AND name = $2`,
			atespace, name, budgetStateColumn(cp.Status.State), string(encoded)); err != nil {
			return fmt.Errorf("updating budget: %w", err)
		}
		updated = cp
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return updated, activeTasks, nil
}

// DeleteBudget implements store.Store.
func (s *Store) DeleteBudget(ctx context.Context, atespace, name string) error {
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var dummy int
		err := tx.QueryRow(ctx, `SELECT 1 FROM budgets WHERE atespace = $1 AND name = $2 FOR UPDATE`,
			atespace, name).Scan(&dummy)
		if errors.Is(err, pgx.ErrNoRows) {
			return store.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("checking budget for delete: %w", err)
		}

		var inUse bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM task_budgets
				WHERE atespace = $1 AND budget_name = $2 AND deleted = false
			)`, atespace, name).Scan(&inUse); err != nil {
			return fmt.Errorf("checking active task bindings: %w", err)
		}
		if inUse {
			return store.ErrBudgetInUse
		}

		rows, err := tx.Query(ctx, `
			DELETE FROM task_budgets
			WHERE atespace = $1 AND budget_name = $2
			RETURNING task_uid`, atespace, name)
		if err != nil {
			return fmt.Errorf("deleting task_budgets rows: %w", err)
		}
		removedUIDs, err := pgx.CollectRows(rows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("reading deleted task_budgets rows: %w", err)
		}

		if _, err := tx.Exec(ctx, `DELETE FROM budgets WHERE atespace = $1 AND name = $2`,
			atespace, name); err != nil {
			return fmt.Errorf("deleting budget: %w", err)
		}

		if len(removedUIDs) > 0 {
			if _, err := tx.Exec(ctx, `
				DELETE FROM usage_ledger ul
				WHERE ul.atespace = $1
				  AND ul.task_uid = ANY($2::text[])
				  AND NOT EXISTS (
				      SELECT 1 FROM task_budgets tb
				      WHERE tb.atespace = ul.atespace AND tb.task_uid = ul.task_uid
				  )
				  AND NOT EXISTS (
				      SELECT 1 FROM tasks t
				      WHERE t.atespace = ul.atespace AND (t.data #>> '{metadata,uid}') = ul.task_uid
				  )`, atespace, removedUIDs); err != nil {
				return fmt.Errorf("gc orphaned usage_ledger rows: %w", err)
			}
		}
		return nil
	})
}

// BindTaskBudgets implements store.Store.
func (s *Store) BindTaskBudgets(ctx context.Context, atespace, taskUID, taskName string, budgetNames []string) error {
	if len(budgetNames) == 0 {
		return nil
	}
	atespace = defaultAtespace(atespace)
	names := slices.Clone(budgetNames)
	slices.Sort(names)
	names = slices.Compact(names)

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, name := range names {
			var state string
			err := tx.QueryRow(ctx, `
				SELECT state FROM budgets
				WHERE atespace = $1 AND name = $2
				FOR SHARE`, atespace, name).Scan(&state)
			if errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("%w: %s", store.ErrBudgetNotFound, name)
			}
			if err != nil {
				return fmt.Errorf("checking budget %q: %w", name, err)
			}
			if state == budgetStateExhausted {
				return fmt.Errorf("%w: %s", store.ErrBudgetExhausted, name)
			}
		}
		for _, name := range names {
			if _, err := tx.Exec(ctx, `
				INSERT INTO task_budgets (atespace, task_uid, task_name, budget_name, deleted)
				VALUES ($1, $2, $3, $4, false)
				ON CONFLICT (atespace, task_uid, budget_name) DO UPDATE
				  SET task_name = EXCLUDED.task_name, deleted = false`,
				atespace, taskUID, taskName, name); err != nil {
				return fmt.Errorf("binding task to budget %q: %w", name, err)
			}
		}
		return nil
	})
}

// MarkTaskDeletedInBudgets implements store.Store.
func (s *Store) MarkTaskDeletedInBudgets(ctx context.Context, atespace, taskUID string) error {
	if taskUID == "" {
		return nil
	}
	atespace = defaultAtespace(atespace)
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `
			UPDATE task_budgets SET deleted = true
			WHERE atespace = $1 AND task_uid = $2`,
			atespace, taskUID); err != nil {
			return fmt.Errorf("marking task deleted in budgets: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM task_agent_cursors
			WHERE atespace = $1 AND task_uid = $2`,
			atespace, taskUID); err != nil {
			return fmt.Errorf("deleting task agent cursor: %w", err)
		}
		return nil
	})
}

// ListBudgetsForTask implements store.Store.
func (s *Store) ListBudgetsForTask(ctx context.Context, atespace, taskUID string) ([]*v1alpha1.Budget, error) {
	if taskUID == "" {
		return nil, nil
	}
	atespace = defaultAtespace(atespace)
	rows, err := s.pool.Query(ctx, `
		SELECT b.data
		FROM task_budgets tb
		JOIN budgets b
		  ON b.atespace = tb.atespace AND b.name = tb.budget_name
		WHERE tb.atespace = $1 AND tb.task_uid = $2
		ORDER BY b.name ASC`,
		atespace, taskUID)
	if err != nil {
		return nil, fmt.Errorf("listing budgets for task: %w", err)
	}
	datas, err := pgx.CollectRows(rows, pgx.RowTo[[]byte])
	if err != nil {
		return nil, fmt.Errorf("listing budgets for task: %w", err)
	}
	if len(datas) == 0 {
		return nil, nil
	}
	out := make([]*v1alpha1.Budget, 0, len(datas))
	for _, data := range datas {
		b := &v1alpha1.Budget{}
		if err := unmarshalOpts.Unmarshal(data, b); err != nil {
			return nil, fmt.Errorf("unmarshaling budget: %w", err)
		}
		out = append(out, b)
	}
	if err := populateBudgetsUsageBatch(ctx, s.pool, out); err != nil {
		return nil, err
	}
	return out, nil
}

// ListActiveTaskNamesForBudget implements store.Store.
func (s *Store) ListActiveTaskNamesForBudget(ctx context.Context, atespace, budgetName string) ([]string, error) {
	return queryActiveTaskNamesForBudget(ctx, s.pool, defaultAtespace(atespace), budgetName)
}

// ListExhaustedBudgetsWithActiveTasks implements store.Store.
func (s *Store) ListExhaustedBudgetsWithActiveTasks(ctx context.Context) ([]store.ExhaustedBudgetTasks, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT b.atespace, b.name, b.data, tb.task_name
		FROM budgets b
		JOIN task_budgets tb
		  ON tb.atespace = b.atespace AND tb.budget_name = b.name AND tb.deleted = false
		WHERE b.state = 'EXHAUSTED'
		ORDER BY b.atespace ASC, b.name ASC, tb.task_name ASC`)
	if err != nil {
		return nil, fmt.Errorf("listing exhausted budgets with active tasks: %w", err)
	}
	defer rows.Close()

	var out []store.ExhaustedBudgetTasks
	var budgets []*v1alpha1.Budget
	type key struct{ atespace, name string }
	var curKey key
	for rows.Next() {
		var atespace, name, taskName string
		var data []byte
		if err := rows.Scan(&atespace, &name, &data, &taskName); err != nil {
			return nil, fmt.Errorf("scanning exhausted budget task: %w", err)
		}
		k := key{atespace: atespace, name: name}
		if len(out) == 0 || k != curKey {
			b := &v1alpha1.Budget{}
			if err := unmarshalOpts.Unmarshal(data, b); err != nil {
				return nil, fmt.Errorf("unmarshaling exhausted budget %s/%s: %w", atespace, name, err)
			}
			out = append(out, store.ExhaustedBudgetTasks{
				Atespace:  atespace,
				Budget:    b,
				TaskNames: []string{taskName},
			})
			budgets = append(budgets, b)
			curKey = k
		} else {
			out[len(out)-1].TaskNames = append(out[len(out)-1].TaskNames, taskName)
		}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating exhausted budget tasks: %w", err)
	}
	if err := populateBudgetsUsageBatch(ctx, s.pool, budgets); err != nil {
		return nil, err
	}
	return out, nil
}

// UpsertTaskUsage implements store.Store.
func (s *Store) UpsertTaskUsage(ctx context.Context, atespace, taskUID, backendID, epochID string, units map[string]int64) ([]*v1alpha1.Budget, []string, error) {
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

	var newlyExhausted []*v1alpha1.Budget
	var activeTasks []string

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		anyIncreased := false
		for _, unit := range unitKeys {
			tag, err := tx.Exec(ctx, `
				INSERT INTO usage_ledger (atespace, task_uid, unit, backend_id, epoch_id, max_seen, updated_at)
				VALUES ($1, $2, $3, $4, $5, $6, clock_timestamp())
				ON CONFLICT (atespace, task_uid, unit, backend_id, epoch_id) DO UPDATE
				  SET max_seen = GREATEST(usage_ledger.max_seen, EXCLUDED.max_seen),
				      updated_at = clock_timestamp()
				  WHERE EXCLUDED.max_seen > usage_ledger.max_seen`,
				atespace, taskUID, unit, backendID, epochID, units[unit])
			if err != nil {
				return fmt.Errorf("upserting usage_ledger (%s): %w", unit, err)
			}
			if tag.RowsAffected() > 0 {
				anyIncreased = true
			}
		}
		if !anyIncreased {
			return nil
		}

		// Lock ACTIVE budgets bound to taskUID in sorted name order to avoid deadlocks.
		rows, err := tx.Query(ctx, `
			SELECT b.name, b.data
			FROM task_budgets tb
			JOIN budgets b
			  ON b.atespace = tb.atespace AND b.name = tb.budget_name
			WHERE tb.atespace = $1 AND tb.task_uid = $2 AND b.state = 'ACTIVE'
			ORDER BY b.name ASC
			FOR UPDATE OF b`,
			atespace, taskUID)
		if err != nil {
			return fmt.Errorf("locking active bound budgets: %w", err)
		}
		type lockedBudget struct {
			name string
			b    *v1alpha1.Budget
		}
		var activeBudgets []lockedBudget
		var activeNames []string
		for rows.Next() {
			var name string
			var data []byte
			if err := rows.Scan(&name, &data); err != nil {
				rows.Close()
				return fmt.Errorf("scanning bound budget: %w", err)
			}
			b := &v1alpha1.Budget{}
			if err := unmarshalOpts.Unmarshal(data, b); err != nil {
				rows.Close()
				return fmt.Errorf("unmarshaling bound budget %q: %w", name, err)
			}
			activeBudgets = append(activeBudgets, lockedBudget{name: name, b: b})
			activeNames = append(activeNames, name)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return fmt.Errorf("iterating bound budgets: %w", err)
		}
		if len(activeBudgets) == 0 {
			return nil
		}

		// Compute aggregate usage for all active bound budgets in a single query.
		usageByBudget, err := queryBudgetsUsageInAtespace(ctx, tx, atespace, activeNames)
		if err != nil {
			return err
		}

		var exhaustedNames []string
		for _, lb := range activeBudgets {
			usage := usageByBudget[lb.name]
			unit, used, lim, exhausted := store.EvaluateBudgetLimits(lb.b.GetSpec().GetLimits(), usage)
			if !exhausted {
				continue
			}
			if lb.b.Status == nil {
				lb.b.Status = &v1alpha1.BudgetStatus{}
			}
			lb.b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED
			lb.b.Status.Usage = usage
			lb.b.Status.Message = store.FormatBudgetExhaustedMessage(lb.name, unit, used, lim)

			encoded, err := protojson.Marshal(lb.b)
			if err != nil {
				return fmt.Errorf("marshaling exhausted budget %q: %w", lb.name, err)
			}
			if _, err := tx.Exec(ctx, `UPDATE budgets SET state = 'EXHAUSTED', data = $3 WHERE atespace = $1 AND name = $2`,
				atespace, lb.name, string(encoded)); err != nil {
				return fmt.Errorf("marking budget %q exhausted: %w", lb.name, err)
			}
			newlyExhausted = append(newlyExhausted, lb.b)
			exhaustedNames = append(exhaustedNames, lb.name)
		}
		if len(exhaustedNames) == 0 {
			return nil
		}

		tRows, err := tx.Query(ctx, `
			SELECT DISTINCT task_name
			FROM task_budgets
			WHERE atespace = $1 AND budget_name = ANY($2::text[]) AND deleted = false
			ORDER BY task_name ASC`,
			atespace, exhaustedNames)
		if err != nil {
			return fmt.Errorf("listing active tasks for exhausted budgets: %w", err)
		}
		activeTasks, err = pgx.CollectRows(tRows, pgx.RowTo[string])
		if err != nil {
			return fmt.Errorf("reading active tasks for exhausted budgets: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return newlyExhausted, activeTasks, nil
}

// GetTaskUsage implements store.Store.
func (s *Store) GetTaskUsage(ctx context.Context, atespace, taskUID string) (map[string]int64, error) {
	if taskUID == "" {
		return nil, nil
	}
	rows, err := s.pool.Query(ctx, `
		SELECT unit, SUM(max_seen)::bigint
		FROM usage_ledger
		WHERE atespace = $1 AND task_uid = $2
		GROUP BY unit`,
		defaultAtespace(atespace), taskUID)
	if err != nil {
		return nil, fmt.Errorf("getting task usage: %w", err)
	}
	defer rows.Close()

	var usage map[string]int64
	for rows.Next() {
		var unit string
		var total int64
		if err := rows.Scan(&unit, &total); err != nil {
			return nil, fmt.Errorf("scanning task usage: %w", err)
		}
		if usage == nil {
			usage = make(map[string]int64)
		}
		usage[unit] = total
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating task usage: %w", err)
	}
	return usage, nil
}

// GetTaskAgentCursor implements store.Store.
func (s *Store) GetTaskAgentCursor(ctx context.Context, atespace, taskUID string) (int64, error) {
	if taskUID == "" {
		return 0, nil
	}
	var seq int64
	err := s.pool.QueryRow(ctx, `
		SELECT last_seq FROM task_agent_cursors
		WHERE atespace = $1 AND task_uid = $2`,
		defaultAtespace(atespace), taskUID).Scan(&seq)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("getting task agent cursor: %w", err)
	}
	return seq, nil
}

// SetTaskAgentCursor implements store.Store.
func (s *Store) SetTaskAgentCursor(ctx context.Context, atespace, taskUID string, seq int64) error {
	if taskUID == "" || seq <= 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `
		INSERT INTO task_agent_cursors (atespace, task_uid, last_seq, updated_at)
		VALUES ($1, $2, $3, clock_timestamp())
		ON CONFLICT (atespace, task_uid) DO UPDATE
		  SET last_seq = GREATEST(task_agent_cursors.last_seq, EXCLUDED.last_seq),
		      updated_at = clock_timestamp()
		  WHERE EXCLUDED.last_seq > task_agent_cursors.last_seq`,
		defaultAtespace(atespace), taskUID, seq)
	if err != nil {
		return fmt.Errorf("setting task agent cursor: %w", err)
	}
	return nil
}

type queryer interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

func queryBudgetUsage(ctx context.Context, q queryer, atespace, budgetName string) (map[string]int64, error) {
	rows, err := q.Query(ctx, `
		SELECT ul.unit, SUM(ul.max_seen)::bigint
		FROM task_budgets tb
		JOIN usage_ledger ul
		  ON ul.atespace = tb.atespace AND ul.task_uid = tb.task_uid
		WHERE tb.atespace = $1 AND tb.budget_name = $2
		GROUP BY ul.unit`,
		atespace, budgetName)
	if err != nil {
		return nil, fmt.Errorf("querying budget usage: %w", err)
	}
	defer rows.Close()

	var usage map[string]int64
	for rows.Next() {
		var unit string
		var total int64
		if err := rows.Scan(&unit, &total); err != nil {
			return nil, fmt.Errorf("scanning budget usage: %w", err)
		}
		if usage == nil {
			usage = make(map[string]int64)
		}
		usage[unit] = total
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating budget usage: %w", err)
	}
	return usage, nil
}

func queryBudgetsUsageInAtespace(ctx context.Context, q queryer, atespace string, budgetNames []string) (map[string]map[string]int64, error) {
	if len(budgetNames) == 0 {
		return nil, nil
	}
	rows, err := q.Query(ctx, `
		SELECT tb.budget_name, ul.unit, SUM(ul.max_seen)::bigint
		FROM task_budgets tb
		JOIN usage_ledger ul
		  ON ul.atespace = tb.atespace AND ul.task_uid = tb.task_uid
		WHERE tb.atespace = $1 AND tb.budget_name = ANY($2::text[])
		GROUP BY tb.budget_name, ul.unit`,
		atespace, budgetNames)
	if err != nil {
		return nil, fmt.Errorf("querying budgets usage: %w", err)
	}
	defer rows.Close()

	byBudget := make(map[string]map[string]int64, len(budgetNames))
	for rows.Next() {
		var budgetName, unit string
		var total int64
		if err := rows.Scan(&budgetName, &unit, &total); err != nil {
			return nil, fmt.Errorf("scanning budgets usage: %w", err)
		}
		m := byBudget[budgetName]
		if m == nil {
			m = make(map[string]int64)
			byBudget[budgetName] = m
		}
		m[unit] = total
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating budgets usage: %w", err)
	}
	return byBudget, nil
}

func populateBudgetsUsageBatch(ctx context.Context, q queryer, budgets []*v1alpha1.Budget) error {
	if len(budgets) == 0 {
		return nil
	}
	atespaces := make([]string, len(budgets))
	names := make([]string, len(budgets))
	for i, b := range budgets {
		atespaces[i] = defaultAtespace(b.GetMetadata().GetAtespace())
		names[i] = b.GetMetadata().GetName()
	}

	rows, err := q.Query(ctx, `
		SELECT tb.atespace, tb.budget_name, ul.unit, SUM(ul.max_seen)::bigint
		FROM unnest($1::text[], $2::text[]) AS req(atespace, budget_name)
		JOIN task_budgets tb
		  ON tb.atespace = req.atespace AND tb.budget_name = req.budget_name
		JOIN usage_ledger ul
		  ON ul.atespace = tb.atespace AND ul.task_uid = tb.task_uid
		GROUP BY tb.atespace, tb.budget_name, ul.unit`,
		atespaces, names)
	if err != nil {
		return fmt.Errorf("batch querying budget usage: %w", err)
	}
	defer rows.Close()

	type budgetKey struct{ atespace, name string }
	byKey := make(map[budgetKey]map[string]int64, len(budgets))
	for rows.Next() {
		var atespace, budgetName, unit string
		var total int64
		if err := rows.Scan(&atespace, &budgetName, &unit, &total); err != nil {
			return fmt.Errorf("scanning batch budget usage: %w", err)
		}
		k := budgetKey{atespace: atespace, name: budgetName}
		m := byKey[k]
		if m == nil {
			m = make(map[string]int64)
			byKey[k] = m
		}
		m[unit] = total
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterating batch budget usage: %w", err)
	}

	for _, b := range budgets {
		if b.Status == nil {
			b.Status = &v1alpha1.BudgetStatus{}
		}
		k := budgetKey{
			atespace: defaultAtespace(b.GetMetadata().GetAtespace()),
			name:     b.GetMetadata().GetName(),
		}
		b.Status.Usage = byKey[k]
	}
	return nil
}

func queryActiveTaskNamesForBudget(ctx context.Context, q queryer, atespace, budgetName string) ([]string, error) {
	rows, err := q.Query(ctx, `
		SELECT DISTINCT task_name
		FROM task_budgets
		WHERE atespace = $1 AND budget_name = $2 AND deleted = false
		ORDER BY task_name ASC`,
		atespace, budgetName)
	if err != nil {
		return nil, fmt.Errorf("listing active task names for budget: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("reading active task names for budget: %w", err)
	}
	return names, nil
}
