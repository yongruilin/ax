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

package controller

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultBudgetSweepInterval = 10 * time.Second
	budgetSweepPageSize        = 200
)

// IsBudgetExceeded reports whether conditions already record an exceeded budget.
func IsBudgetExceeded(conds []*v1alpha1.Condition) bool {
	for _, c := range conds {
		if c.GetType() == v1alpha1.ConditionBudget {
			return c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExceeded
		}
	}
	return false
}

// SetCondition updates or appends condType in conds and returns the resulting
// slice.
func SetCondition(conds []*v1alpha1.Condition, condType, condStatus, reason, message string, t time.Time) []*v1alpha1.Condition {
	ts := timestamppb.New(t)
	for _, c := range conds {
		if c.GetType() == condType {
			c.Status = condStatus
			c.Reason = reason
			c.Message = message
			c.UpdateTime = ts
			return conds
		}
	}
	return append(conds, &v1alpha1.Condition{
		Type:       condType,
		Status:     condStatus,
		Reason:     reason,
		Message:    message,
		UpdateTime: ts,
	})
}

// BudgetStore is the store subset read by BudgetEnforcer. It never touches
// Substrate directly, guaranteeing zero actor polling and zero actor wakes.
type BudgetStore interface {
	ListTasks(ctx context.Context, atespace string, filter store.TaskFilter, limit, offset int64) ([]*v1alpha1.Task, error)
	ListAgents(ctx context.Context, atespace string, limit, offset int64) ([]*v1alpha1.Agent, error)
}

// BudgetSuspender suspends an expired Task or Agent under locks in global
// lock order (agent -> task -> workspace -> gateway) and persists
// ConditionBudget=False (Reason=BudgetExceeded).
type BudgetSuspender interface {
	ExpireTask(ctx context.Context, atespace, name string) error
	ExpireAgent(ctx context.Context, atespace, name string) error
}

// BudgetEnforcerOptions configures a BudgetEnforcer.
type BudgetEnforcerOptions struct {
	Interval time.Duration
	Now      func() time.Time
}

// BudgetEnforcer is an opt-in, store-only deadline sweeper that suspends Tasks
// and Agents once their status.budget_deadline passes and records
// ConditionBudget=False (Reason=BudgetExceeded). It never polls Substrate
// actors or wakes suspended actors.
type BudgetEnforcer struct {
	store     BudgetStore
	suspender BudgetSuspender
	interval  time.Duration
	now       func() time.Time

	mu     sync.Mutex
	cancel context.CancelFunc
	done   chan struct{}
}

// NewBudgetEnforcer creates a BudgetEnforcer. Call Start to run periodic sweeps
// and Stop to shut down cleanly.
func NewBudgetEnforcer(st BudgetStore, suspender BudgetSuspender, opts ...BudgetEnforcerOptions) *BudgetEnforcer {
	if st == nil {
		panic("controller: NewBudgetEnforcer requires a non-nil BudgetStore")
	}
	if suspender == nil {
		panic("controller: NewBudgetEnforcer requires a non-nil BudgetSuspender")
	}
	var opt BudgetEnforcerOptions
	if len(opts) > 0 {
		opt = opts[0]
	}
	interval := opt.Interval
	if interval <= 0 {
		interval = defaultBudgetSweepInterval
	}
	nowFn := opt.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &BudgetEnforcer{
		store:     st,
		suspender: suspender,
		interval:  interval,
		now:       nowFn,
	}
}

// Start launches the periodic deadline sweep goroutine. Calling Start on an
// already-running enforcer is a no-op.
func (e *BudgetEnforcer) Start(ctx context.Context) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.cancel != nil {
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	e.cancel = cancel
	e.done = done

	go func() {
		defer close(done)
		ticker := time.NewTicker(e.interval)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				if err := e.SweepOnce(runCtx); err != nil && runCtx.Err() == nil {
					slog.Warn("budget enforcer sweep encountered errors", "error", err)
				}
			}
		}
	}()
}

// Stop cancels the periodic sweeper and waits for its goroutine to exit.
// Calling Stop multiple times or before Start is safe.
func (e *BudgetEnforcer) Stop() {
	e.mu.Lock()
	cancel := e.cancel
	done := e.done
	e.cancel = nil
	e.done = nil
	e.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if done != nil {
		<-done
	}
}

// SweepOnce scans stored Agents and Tasks for expired budget_deadlines that are
// not yet marked BudgetExceeded and invokes the suspender once per expired
// resource.
func (e *BudgetEnforcer) SweepOnce(ctx context.Context) error {
	now := e.now()
	var errs []error

	// Sweep Agents first so expired agents suspend their orchestrator and
	// member tasks together under the agent -> task lock order.
	for offset := int64(0); ; offset += budgetSweepPageSize {
		agents, err := e.store.ListAgents(ctx, "*", budgetSweepPageSize, offset)
		if err != nil {
			errs = append(errs, err)
			break
		}
		for _, ag := range agents {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			deadline := ag.GetStatus().GetBudgetDeadline()
			if deadline == nil || IsBudgetExceeded(ag.GetStatus().GetConditions()) {
				continue
			}
			if !now.Before(deadline.AsTime()) {
				if err := e.suspender.ExpireAgent(ctx, ag.GetMetadata().GetAtespace(), ag.GetMetadata().GetName()); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if len(agents) < budgetSweepPageSize {
			break
		}
	}

	// Sweep Tasks (standalone or with a tighter task deadline than their Agent).
	for offset := int64(0); ; offset += budgetSweepPageSize {
		tasks, err := e.store.ListTasks(ctx, "*", store.TaskFilter{}, budgetSweepPageSize, offset)
		if err != nil {
			errs = append(errs, err)
			break
		}
		for _, task := range tasks {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			deadline := task.GetStatus().GetBudgetDeadline()
			if deadline == nil || IsBudgetExceeded(task.GetStatus().GetConditions()) {
				continue
			}
			if !now.Before(deadline.AsTime()) {
				if err := e.suspender.ExpireTask(ctx, task.GetMetadata().GetAtespace(), task.GetMetadata().GetName()); err != nil {
					errs = append(errs, err)
				}
			}
		}
		if len(tasks) < budgetSweepPageSize {
			break
		}
	}

	return errors.Join(errs...)
}
