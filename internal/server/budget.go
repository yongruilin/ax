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

package server

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
)

// validateConfiguredBudgetUnits rejects unit keys that are syntactically valid
// custom units (e.g. domain-prefixed keys) but have no metering backend
// configured on this cluster. In Phase 1 only well-known built-in units
// ("tokens", "tool_calls") are configured.
func validateConfiguredBudgetUnits(limits map[string]int64) error {
	keys := make([]string, 0, len(limits))
	for k := range limits {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, u := range keys {
		if !v1alpha1.IsWellKnownBudgetUnit(u) {
			return status.Errorf(codes.FailedPrecondition, "unit %q is not configured on this cluster", u)
		}
	}
	return nil
}

func (s *Server) CreateBudget(ctx context.Context, req *v1alpha1.CreateBudgetRequest) (*v1alpha1.Budget, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "budget required")
	}
	// status is output-only; clear before validation so client-supplied status is ignored.
	if req.Budget != nil {
		req.Budget.Status = nil
	}
	if errs := apivalidation.ValidateCreateBudgetRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	if err := validateConfiguredBudgetUnits(req.Budget.GetSpec().GetLimits()); err != nil {
		return nil, err
	}

	b := proto.Clone(req.Budget).(*v1alpha1.Budget)
	atespace := atespaceOrDefault(b.GetMetadata().GetAtespace())
	name := b.GetMetadata().GetName()

	unlock, err := s.locker.Lock(ctx, "budget", atespace, name)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
	}
	defer unlock()

	b.Metadata = defaultMetadata(b.Metadata, nil)
	created, err := s.store.CreateBudget(ctx, b)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "budget %q already exists in atespace %q", name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "creating budget: %v", err)
	}
	return created, nil
}

func (s *Server) GetBudget(ctx context.Context, req *v1alpha1.GetBudgetRequest) (*v1alpha1.Budget, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	b, err := s.store.GetBudget(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting budget: %v", err)
	}
	return b, nil
}

func (s *Server) ListBudgets(ctx context.Context, req *v1alpha1.ListBudgetsRequest) (*v1alpha1.ListBudgetsResponse, error) {
	if errs := apivalidation.ValidateListBudgetsRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	atespace := req.GetAtespace()
	offset, size, err := pageStart(atespace, req.GetPageSize(), req.GetPageToken())
	if err != nil {
		return nil, err
	}
	budgets, err := s.store.ListBudgets(ctx, atespace, int(size+1), int(offset))
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing budgets: %v", err)
	}
	budgets, next := pageOf(budgets, atespace, offset, size)
	return &v1alpha1.ListBudgetsResponse{Budgets: budgets, NextPageToken: next}, nil
}

func (s *Server) UpdateBudget(ctx context.Context, req *v1alpha1.UpdateBudgetRequest) (*v1alpha1.Budget, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "budget required")
	}
	if req.Budget != nil {
		req.Budget.Status = nil
	}
	if errs := apivalidation.ValidateUpdateBudgetRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	if err := validateConfiguredBudgetUnits(req.Budget.GetSpec().GetLimits()); err != nil {
		return nil, err
	}

	atespace := atespaceOrDefault(req.Budget.GetMetadata().GetAtespace())
	name := req.Budget.GetMetadata().GetName()

	var (
		updated     *v1alpha1.Budget
		prevState   v1alpha1.BudgetState
		toSuspend   []string
		activeTasks []string
	)
	// Hold Lock("budget") ONLY around the store read+update and release BEFORE
	// any SuspendActor or task-condition updates (RFC Appendix B).
	err := func() error {
		unlock, err := s.locker.Lock(ctx, "budget", atespace, name)
		if err != nil {
			return status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
		}
		defer unlock()

		existing, err := s.store.GetBudget(ctx, atespace, name)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
			}
			return status.Errorf(codes.Internal, "getting budget: %v", err)
		}
		prevState = existing.GetStatus().GetState()

		b := proto.Clone(req.Budget).(*v1alpha1.Budget)
		b.Metadata = defaultMetadata(b.Metadata, existing.GetMetadata())
		updated, toSuspend, err = s.store.UpdateBudget(ctx, b)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
			}
			return status.Errorf(codes.Internal, "updating budget: %v", err)
		}
		if prevState == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			updated.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
			activeTasks, err = s.store.ListActiveTaskNamesForBudget(ctx, atespace, name)
			if err != nil {
				slog.WarnContext(ctx, "listing active tasks after budget top-up", "atespace", atespace, "budget", name, "error", err)
			}
		}
		return nil
	}()
	if err != nil {
		return nil, err
	}

	// Lock("budget") is now released.
	if updated.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		if prevState != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED && s.budgetCtrl != nil {
			s.budgetCtrl.EmitBudgetExhausted(ctx, atespace, updated, len(toSuspend))
		}
		if len(toSuspend) > 0 && s.budgetCtrl != nil {
			s.budgetCtrl.SuspendTasksForBudget(ctx, atespace, updated, toSuspend)
		}
	} else if prevState == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
		updated.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		// Top-up never auto-resumes bound tasks, but clears BudgetSatisfied=False
		// on tasks whose bound budgets are now all ACTIVE.
		for _, taskName := range activeTasks {
			s.clearBudgetExhaustedCondition(ctx, atespace, taskName)
		}
	}

	return updated, nil
}

func (s *Server) clearBudgetExhaustedCondition(ctx context.Context, atespace, taskName string) {
	task, err := s.getStoredTask(ctx, atespace, taskName)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			slog.WarnContext(ctx, "loading task after budget top-up", "atespace", atespace, "task", taskName, "error", err)
		}
		return
	}
	budgets, err := s.store.ListBudgetsForTask(ctx, atespace, task.GetMetadata().GetUid())
	if err != nil {
		slog.WarnContext(ctx, "listing budgets for task after top-up", "atespace", atespace, "task", taskName, "error", err)
		return
	}
	for _, b := range budgets {
		if isBudgetExhausted(b) {
			// Another bound budget is still exhausted; keep BudgetSatisfied=False.
			return
		}
	}
	if err := s.store.RemoveTaskCondition(ctx, atespace, taskName, v1alpha1.ConditionBudgetSatisfied); err != nil && !errors.Is(err, store.ErrNotFound) {
		slog.WarnContext(ctx, "clearing BudgetSatisfied condition after top-up", "atespace", atespace, "task", taskName, "error", err)
	}
}

func (s *Server) DeleteBudget(ctx context.Context, req *v1alpha1.DeleteBudgetRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	name := req.Name

	unlock, err := s.locker.Lock(ctx, "budget", atespace, name)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
	}
	defer unlock()

	if err := s.store.DeleteBudget(ctx, atespace, name); err != nil {
		switch {
		case errors.Is(err, store.ErrNotFound):
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
		case errors.Is(err, store.ErrBudgetInUse):
			return nil, status.Errorf(codes.FailedPrecondition, "budget %q in atespace %q is still bound by active tasks", name, atespace)
		default:
			return nil, status.Errorf(codes.Internal, "deleting budget: %v", err)
		}
	}
	return &emptypb.Empty{}, nil
}

func (s *Server) GetTaskUsage(ctx context.Context, req *v1alpha1.GetTaskUsageRequest) (*v1alpha1.TaskUsage, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	task, err := s.getStoredTask(ctx, atespace, req.Name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", req.Name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting task: %v", err)
	}
	usage, err := s.store.GetTaskUsage(ctx, atespace, task.GetMetadata().GetUid())
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting task usage: %v", err)
	}
	return &v1alpha1.TaskUsage{Usage: usage}, nil
}

// extractSortedBudgetNames returns the deduplicated, lexicographically sorted
// list of budget names referenced by refs.
func extractSortedBudgetNames(refs []*v1alpha1.BudgetRef) []string {
	if len(refs) == 0 {
		return nil
	}
	names := make([]string, 0, len(refs))
	for _, r := range refs {
		if n := r.GetName(); n != "" {
			names = append(names, n)
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// isBudgetExhausted reports whether b is marked EXHAUSTED or any limit in
// b.Spec.Limits is reached by b.Status.Usage.
func isBudgetExhausted(b *v1alpha1.Budget) bool {
	if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		return true
	}
	_, _, _, exhausted := store.EvaluateBudgetLimits(b.GetSpec().GetLimits(), b.GetStatus().GetUsage())
	return exhausted
}

// formatBudgetExhaustedError returns a clear FailedPrecondition error naming
// the exhausted budget, breached unit, current usage, and limit when available.
func formatBudgetExhaustedError(action, taskName string, b *v1alpha1.Budget) error {
	bName := b.GetMetadata().GetName()
	if unit, used, lim, ok := store.EvaluateBudgetLimits(b.GetSpec().GetLimits(), b.GetStatus().GetUsage()); ok {
		return status.Errorf(codes.FailedPrecondition,
			"cannot %s task %q: budget %q is exhausted (%s usage %d reached limit %d)",
			action, taskName, bName, unit, used, lim)
	}
	if msg := b.GetStatus().GetMessage(); msg != "" {
		return status.Errorf(codes.FailedPrecondition, "cannot %s task %q: %s", action, taskName, msg)
	}
	return status.Errorf(codes.FailedPrecondition, "cannot %s task %q: budget %q is exhausted", action, taskName, bName)
}

// lockBudgetsShared acquires shared RLock("budget") leases in lexicographic
// order and returns a single unlock function that releases them in reverse
// order.
func (s *Server) lockBudgetsShared(ctx context.Context, atespace string, sortedNames []string) (func(), error) {
	if len(sortedNames) == 0 {
		return func() {}, nil
	}
	unlocks := make([]func(), 0, len(sortedNames))
	for _, name := range sortedNames {
		unlock, err := s.locker.RLock(ctx, "budget", atespace, name)
		if err != nil {
			for i := len(unlocks) - 1; i >= 0; i-- {
				unlocks[i]()
			}
			return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
		}
		unlocks = append(unlocks, unlock)
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}, nil
}

// checkBudgetsActiveForTask acquires lexicographically ordered RLock("budget")
// around the DB state check for budgetNames, verifies every budget exists and
// is ACTIVE, and releases all budget locks before returning.
func (s *Server) checkBudgetsActiveForTask(ctx context.Context, atespace, action, taskName string, sortedNames []string) error {
	if len(sortedNames) == 0 {
		return nil
	}
	unlock, err := s.lockBudgetsShared(ctx, atespace, sortedNames)
	if err != nil {
		return err
	}
	defer unlock()

	for _, name := range sortedNames {
		b, err := s.store.GetBudget(ctx, atespace, name)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
			}
			return status.Errorf(codes.Internal, "getting budget %q: %v", name, err)
		}
		if isBudgetExhausted(b) {
			return formatBudgetExhaustedError(action, taskName, b)
		}
	}
	return nil
}
