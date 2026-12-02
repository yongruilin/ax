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
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	maxBudgetLockRetries = 3
	maxUsageBatchKeys    = 500
)

// --- Budgets ---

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
	s.overlayBudgetUsage(ctx, b)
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
	budgets, err := s.store.ListBudgets(ctx, atespace, size+1, offset)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "listing budgets: %v", err)
	}
	budgets, next := pageOf(budgets, atespace, offset, size)
	s.overlayBudgetsUsage(ctx, budgets)
	return &v1alpha1.ListBudgetsResponse{Budgets: budgets, NextPageToken: next}, nil
}

func (s *Server) CreateBudget(ctx context.Context, req *v1alpha1.CreateBudgetRequest) (*v1alpha1.Budget, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "budget required")
	}
	// status is server-assigned; clear before validation.
	if req.Budget != nil {
		req.Budget.Status = nil
	}
	if errs := apivalidation.ValidateCreateBudgetRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}

	b := proto.Clone(req.Budget).(*v1alpha1.Budget)
	if b.GetSpec().GetTarget().GetSession() != nil {
		return nil, status.Error(codes.Unimplemented, "session-targeted budgets are not yet implemented")
	}
	if err := s.validateSupportedBudgetDimensions(b); err != nil {
		return nil, err
	}
	b.ApiVersion = v1alpha1.APIVersion
	b.Kind = v1alpha1.KindBudget
	b.Metadata = defaultMetadata(b.Metadata, nil)

	atespace := b.Metadata.Atespace
	name := b.Metadata.Name

	unlockBudget, err := s.locker.Lock(ctx, "budget", atespace, name)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
	}
	defer unlockBudget()

	created, boundTask, err := s.store.CreateBudgetAndPin(ctx, b)
	if err != nil {
		if errors.Is(err, store.ErrAlreadyExists) {
			return nil, status.Errorf(codes.AlreadyExists, "budget %q already exists in atespace %q", name, atespace)
		}
		if errors.Is(err, store.ErrBudgetTargetConflict) {
			return nil, status.Errorf(codes.AlreadyExists, "target task %q in atespace %q already has an active budget", b.GetSpec().GetTarget().GetTask().GetName(), atespace)
		}
		return nil, status.Errorf(codes.Internal, "creating budget: %v", err)
	}

	if boundTask == nil {
		return created, nil
	}

	// Pinned to a live task: acquire task lock in strict budget -> task order.
	taskName := boundTask.GetMetadata().GetName()
	targetUID := created.GetStatus().GetTargetUid()

	unlockTask, err := s.locker.Lock(ctx, "task", atespace, taskName)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, taskName, err)
	}
	defer unlockTask()

	// Re-read the budget once both locks are held: a concurrent DeleteTask may
	// have frozen it to INACTIVE between CreateBudgetAndPin and Lock("task").
	latest, err := s.store.GetBudget(ctx, atespace, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q was deleted concurrently", name)
		}
		return nil, status.Errorf(codes.Internal, "re-reading budget: %v", err)
	}
	created = latest
	if created.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		return created, nil
	}

	var actorUID string
	actor, getErr := s.substrate.GetActor(ctx, atespace, taskName)
	if getErr == nil {
		actorUID = actor.GetMetadata().GetUid()
		if actorUID != "" && isActorActive(actor.GetStatus().GetState()) {
			if _, err := s.store.OpenActiveWindow(ctx, atespace, actorUID, taskName, targetUID, boundTask.GetSpec().GetSessionId()); err != nil {
				return nil, status.Errorf(codes.Internal, "opening active window for running task %s/%s: %v", atespace, taskName, err)
			}
		}
	} else if status.Code(getErr) != codes.NotFound {
		slog.Warn("reading actor during CreateBudget failed; falling back to stored window",
			"atespace", atespace, "task", taskName, "error", getErr)
	}
	if actorUID == "" && targetUID != "" {
		if lookedUp, err := s.store.LookupTaskActorUID(ctx, atespace, targetUID); err == nil {
			actorUID = lookedUp
		}
	}

	var liveUsage time.Duration
	if actorUID != "" {
		rec, err := s.usageCollector.GetUsage(ctx, &v1alpha1.UsageKey{
			Atespace: atespace,
			ActorUid: actorUID,
		})
		if err != nil {
			return nil, usageCollectorError(err, atespace, taskName)
		}
		liveUsage = rec.GetEffectiveActive().AsDuration()
	}

	if limPb := created.GetSpec().GetLimits().GetActiveDuration(); limPb != nil {
		limit := limPb.AsDuration()
		if limit == 0 || liveUsage >= limit {
			exhausted, err := s.budgetController.ExhaustBudgetLocked(ctx, created, taskName, actorUID, liveUsage)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "enforcing budget exhaustion on create: %v", err)
			}
			return exhausted, nil
		}
		if highest := store.HighestCrossedWarnPercent(created.GetSpec().GetWarnAtPercent(), limit.Milliseconds(), liveUsage.Milliseconds()); highest > 0 {
			warned, err := s.budgetController.WarnBudgetLocked(ctx, created, actorUID, limit, liveUsage, highest)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "recording budget warning on create: %v", err)
			}
			return warned, nil
		}
	}

	setBudgetUsage(created, liveUsage)
	return created, nil
}

func (s *Server) UpdateBudget(ctx context.Context, req *v1alpha1.UpdateBudgetRequest) (*v1alpha1.Budget, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "budget required")
	}
	// status is server-assigned; clear before validation.
	if req.Budget != nil {
		req.Budget.Status = nil
	}
	if errs := apivalidation.ValidateUpdateBudgetRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}

	in := proto.Clone(req.Budget).(*v1alpha1.Budget)
	if in.GetSpec().GetTarget().GetSession() != nil {
		return nil, status.Error(codes.Unimplemented, "session-targeted budgets are not yet implemented")
	}
	if err := s.validateSupportedBudgetDimensions(in); err != nil {
		return nil, err
	}
	atespace := atespaceOrDefault(in.GetMetadata().GetAtespace())
	name := in.GetMetadata().GetName()

	unlockBudget, err := s.locker.Lock(ctx, "budget", atespace, name)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
	}
	defer unlockBudget()

	existing, err := s.store.GetBudget(ctx, atespace, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting budget: %v", err)
	}

	if existing.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		return nil, status.Errorf(codes.FailedPrecondition, "budget %q in atespace %q is inactive and cannot be updated", name, atespace)
	}
	if !proto.Equal(existing.GetSpec().GetTarget(), in.GetSpec().GetTarget()) {
		return nil, status.Error(codes.InvalidArgument, "spec.target is immutable after creation")
	}

	expectedVer := req.GetExpectedVersion()
	if expectedVer > 0 && existing.GetStatus().GetVersion() != expectedVer {
		return nil, status.Errorf(codes.Aborted, "budget %q version mismatch: expected %d, current %d", name, expectedVer, existing.GetStatus().GetVersion())
	}

	prevWarned, err := s.store.GetBudgetWarnedPercent(ctx, atespace, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "reading budget warning state: %v", err)
	}

	targetUID := existing.GetStatus().GetTargetUid()
	taskName := existing.GetSpec().GetTarget().GetTask().GetName()
	isBound := targetUID != "" && taskName != ""

	var (
		actorUID  string
		liveUsage time.Duration
	)
	if isBound {
		unlockTask, err := s.locker.Lock(ctx, "task", atespace, taskName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, taskName, err)
		}
		defer unlockTask()

		actorUID = s.resolveTaskActorUIDBestEffort(ctx, atespace, taskName, targetUID)
		if actorUID != "" {
			rec, err := s.usageCollector.GetUsage(ctx, &v1alpha1.UsageKey{
				Atespace: atespace,
				ActorUid: actorUID,
			})
			if err != nil {
				return nil, usageCollectorError(err, atespace, taskName)
			}
			liveUsage = rec.GetEffectiveActive().AsDuration()
		}
		if snap := existing.GetStatus().GetUsage().GetActiveDuration(); snap != nil && snap.AsDuration() > liveUsage {
			liveUsage = snap.AsDuration()
		}
	}

	oldLimit := existing.GetSpec().GetLimits().GetActiveDuration().AsDuration()
	newLimit := in.GetSpec().GetLimits().GetActiveDuration().AsDuration()
	oldAction := v1alpha1.EffectiveBudgetAction(existing)
	newAction := v1alpha1.EffectiveBudgetAction(in)

	next := proto.Clone(existing).(*v1alpha1.Budget)
	next.Metadata = defaultMetadata(in.Metadata, existing.Metadata)
	next.Spec = proto.Clone(in.Spec).(*v1alpha1.BudgetSpec)
	if next.Status == nil {
		next.Status = &v1alpha1.BudgetStatus{}
	}

	now := time.Now().UTC()
	existingState := existing.GetStatus().GetState()

	switch {
	case existingState == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED && newLimit > liveUsage:
		// Top-up above current usage: flip EXHAUSTED -> ACTIVE or WARNING,
		// clear WithinBudget if no other blocking budget is exhausted, emit
		// topped_up (and warning only if highestCrossed > prevWarned).
		// Explicitly NO auto-resume, and NO ActorHolder.Release for Suspend->Suspend!
		var highest int32
		if isBound {
			highest = store.HighestCrossedWarnPercent(next.GetSpec().GetWarnAtPercent(), newLimit.Milliseconds(), liveUsage.Milliseconds())
		}
		applyNonExhaustedState(next, name, highest, newLimit, liveUsage, now)
		updated, err := s.updateBudgetInStore(ctx, next, expectedVer, highest)
		if err != nil {
			return nil, err
		}
		if isBound {
			otherBlocking, err := s.hasOtherBlockingExhaustedBudget(ctx, atespace, taskName, targetUID, name)
			if err != nil {
				return nil, err
			}
			if !otherBlocking {
				if oldAction == v1alpha1.BudgetActionSuspend && newAction == v1alpha1.BudgetActionWarnOnly {
					if err := s.budgetController.Holder().Release(ctx, atespace, taskName, budget.HoldReasonBudget); err != nil {
						return nil, status.Errorf(codes.Internal, "releasing budget hold for task %s/%s: %v", atespace, taskName, err)
					}
				}
				if err := s.removeTaskCondition(ctx, atespace, taskName, v1alpha1.ConditionWithinBudget); err != nil && !errors.Is(err, store.ErrNotFound) {
					return nil, status.Errorf(codes.Internal, "clearing WithinBudget condition for task %s/%s: %v", atespace, taskName, err)
				}
			}
			setBudgetUsage(updated, liveUsage)
		}
		s.budgetController.EmitToppedUp(ctx, updated, oldLimit, newLimit, liveUsage)
		if isBound && highest > prevWarned {
			s.budgetController.EmitWarning(ctx, updated, actorUID, highest, newLimit, liveUsage)
		}
		return updated, nil

	case existingState == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED:
		// newLimit <= liveUsage: remain EXHAUSTED (overshoot-safe), handling
		// mutable action transitions between WarnOnly and Suspend.
		if isBound && oldAction == v1alpha1.BudgetActionWarnOnly && newAction == v1alpha1.BudgetActionSuspend {
			// Escalating WarnOnly -> Suspend on an already-exhausted budget:
			// flip state back to ACTIVE (keeping warned_percent=100 so no
			// warning re-emits and next_threshold_ms=limitMs <= liveUsage)
			// before persisting, then immediately enforce hard-stop. If Hold
			// or SuspendActor fails transiently, the budget stays ACTIVE with
			// an armed trigger so the 1s ClaimDueBudgets sweep automatically
			// converges to EXHAUSTED + Suspended.
			next.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
			updated, err := s.updateBudgetInStore(ctx, next, expectedVer, 100)
			if err != nil {
				return nil, err
			}
			exhausted, err := s.budgetController.ExhaustBudgetLocked(ctx, updated, taskName, actorUID, liveUsage)
			if err != nil {
				return nil, status.Errorf(codes.Internal, "enforcing hard-stop escalation on update: %v", err)
			}
			return exhausted, nil
		}

		next.Status.Conditions = store.UpsertCondition(next.Status.Conditions, exhaustedBudgetCondition(name, newAction, liveUsage, newLimit), now)
		updated, err := s.updateBudgetInStore(ctx, next, expectedVer, 100)
		if err != nil {
			return nil, err
		}
		if isBound && oldAction == v1alpha1.BudgetActionSuspend && newAction == v1alpha1.BudgetActionWarnOnly {
			// De-escalating Suspend -> WarnOnly on an exhausted budget: clear
			// blocking task state if no other blocking budget remains (still NO
			// auto-resume).
			s.budgetController.ClearRecentlyExhausted(atespace, name)
			otherBlocking, err := s.hasOtherBlockingExhaustedBudget(ctx, atespace, taskName, targetUID, name)
			if err != nil {
				return nil, err
			}
			if !otherBlocking {
				if err := s.budgetController.Holder().Release(ctx, atespace, taskName, budget.HoldReasonBudget); err != nil {
					return nil, status.Errorf(codes.Internal, "releasing budget hold for task %s/%s: %v", atespace, taskName, err)
				}
				if err := s.removeTaskCondition(ctx, atespace, taskName, v1alpha1.ConditionWithinBudget); err != nil && !errors.Is(err, store.ErrNotFound) {
					return nil, status.Errorf(codes.Internal, "clearing WithinBudget condition for task %s/%s: %v", atespace, taskName, err)
				}
			}
		}
		if isBound {
			setBudgetUsage(updated, liveUsage)
		}
		return updated, nil

	case (existingState == v1alpha1.BudgetState_BUDGET_STATE_ACTIVE || existingState == v1alpha1.BudgetState_BUDGET_STATE_WARNING) && isBound && newLimit <= liveUsage:
		// Tightening at or below current usage (including 0s): persist new spec,
		// then immediately enforce exhaustion (respecting newAction).
		updated, err := s.updateBudgetInStore(ctx, next, expectedVer, prevWarned)
		if err != nil {
			return nil, err
		}
		exhausted, err := s.budgetController.ExhaustBudgetLocked(ctx, updated, taskName, actorUID, liveUsage)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "enforcing budget exhaustion on update: %v", err)
		}
		return exhausted, nil

	default:
		// ACTIVE/WARNING and (unbound or newLimit > liveUsage): re-evaluate
		// warning thresholds deterministically, persist, and emit topped_up /
		// edge-triggered warning as appropriate.
		var highest int32
		if isBound {
			highest = store.HighestCrossedWarnPercent(next.GetSpec().GetWarnAtPercent(), newLimit.Milliseconds(), liveUsage.Milliseconds())
		}
		applyNonExhaustedState(next, name, highest, newLimit, liveUsage, now)
		updated, err := s.updateBudgetInStore(ctx, next, expectedVer, highest)
		if err != nil {
			return nil, err
		}
		if newLimit > oldLimit {
			s.budgetController.EmitToppedUp(ctx, updated, oldLimit, newLimit, liveUsage)
		}
		if isBound && highest > prevWarned {
			s.budgetController.EmitWarning(ctx, updated, actorUID, highest, newLimit, liveUsage)
		}
		if isBound {
			setBudgetUsage(updated, liveUsage)
		}
		return updated, nil
	}
}

func (s *Server) DeleteBudget(ctx context.Context, req *v1alpha1.DeleteBudgetRequest) (*emptypb.Empty, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "missing request")
	}
	atespace := atespaceOrDefault(req.Atespace)
	name := req.Name

	unlockBudget, err := s.locker.Lock(ctx, "budget", atespace, name)
	if err != nil {
		return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", atespace, name, err)
	}
	defer unlockBudget()

	existing, err := s.store.GetBudget(ctx, atespace, name)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "getting budget: %v", err)
	}

	targetUID := existing.GetStatus().GetTargetUid()
	taskName := existing.GetSpec().GetTarget().GetTask().GetName()
	if targetUID != "" && taskName != "" &&
		existing.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE &&
		v1alpha1.EffectiveBudgetAction(existing) == v1alpha1.BudgetActionSuspend {
		unlockTask, err := s.locker.Lock(ctx, "task", atespace, taskName)
		if err != nil {
			return nil, status.Errorf(codes.Aborted, "locking task %s/%s: %v", atespace, taskName, err)
		}
		defer unlockTask()

		otherBlocking, err := s.hasOtherBlockingExhaustedBudget(ctx, atespace, taskName, targetUID, name)
		if err != nil {
			return nil, err
		}
		if !otherBlocking {
			// Release hold and clear task condition BEFORE deleting the budget row
			// so a crash before DeleteBudget remains retryable/crash-safe.
			if err := s.budgetController.Holder().Release(ctx, atespace, taskName, budget.HoldReasonBudget); err != nil {
				return nil, status.Errorf(codes.Internal, "releasing budget hold for task %s/%s: %v", atespace, taskName, err)
			}
			if err := s.removeTaskCondition(ctx, atespace, taskName, v1alpha1.ConditionWithinBudget); err != nil && !errors.Is(err, store.ErrNotFound) {
				return nil, status.Errorf(codes.Internal, "clearing WithinBudget condition for task %s/%s: %v", atespace, taskName, err)
			}
		}
	}

	if err := s.store.DeleteBudget(ctx, atespace, name); err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", name, atespace)
		}
		return nil, status.Errorf(codes.Internal, "deleting budget: %v", err)
	}
	s.budgetController.ClearRecentlyExhausted(atespace, name)
	return &emptypb.Empty{}, nil
}

// --- Lock ordering & lifecycle helpers ---

type budgetLockKey struct {
	atespace string
	name     string
}

func budgetLockKeys(budgets []*v1alpha1.Budget) []budgetLockKey {
	keys := make([]budgetLockKey, 0, len(budgets))
	for _, b := range budgets {
		if b == nil || b.Metadata == nil || b.Metadata.Name == "" {
			continue
		}
		keys = append(keys, budgetLockKey{
			atespace: atespaceOrDefault(b.Metadata.Atespace),
			name:     b.Metadata.Name,
		})
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].atespace != keys[j].atespace {
			return keys[i].atespace < keys[j].atespace
		}
		return keys[i].name < keys[j].name
	})
	return slices.Compact(keys)
}

func (s *Server) lockBudgets(ctx context.Context, keys []budgetLockKey) (func(), error) {
	unlocks := make([]func(), 0, len(keys))
	for _, k := range keys {
		u, err := s.locker.Lock(ctx, "budget", k.atespace, k.name)
		if err != nil {
			for i := len(unlocks) - 1; i >= 0; i-- {
				unlocks[i]()
			}
			return nil, status.Errorf(codes.Aborted, "locking budget %s/%s: %v", k.atespace, k.name, err)
		}
		unlocks = append(unlocks, u)
	}
	return func() {
		for i := len(unlocks) - 1; i >= 0; i-- {
			unlocks[i]()
		}
	}, nil
}

// lockTaskWithGoverningBudgets acquires locks in strict global order:
// all governing budgets (sorted by (atespace, name) asc) -> task.
// It re-verifies the governing budget set once all locks are held and retries
// up to maxBudgetLockRetries times if budgets changed concurrently.
func (s *Server) lockTaskWithGoverningBudgets(ctx context.Context, atespace, taskName string) (*v1alpha1.Task, []*v1alpha1.Budget, func(), error) {
	for range maxBudgetLockRetries {
		peekTask, err := s.getStoredTask(ctx, atespace, taskName)
		if err != nil {
			if errors.Is(err, store.ErrNotFound) {
				return nil, nil, nil, status.Errorf(codes.NotFound, "task %q not found in atespace %q", taskName, atespace)
			}
			return nil, nil, nil, status.Errorf(codes.Internal, "getting task: %v", err)
		}

		peekBudgets, err := s.store.ListBudgetsForTask(ctx, atespace, taskName, peekTask.GetMetadata().GetUid())
		if err != nil {
			return nil, nil, nil, status.Errorf(codes.Internal, "listing budgets for task %s/%s: %v", atespace, taskName, err)
		}
		wantKeys := budgetLockKeys(peekBudgets)

		unlockBudgets, err := s.lockBudgets(ctx, wantKeys)
		if err != nil {
			return nil, nil, nil, err
		}

		task, unlockTask, err := s.lockStoredTask(ctx, atespace, taskName)
		if err != nil {
			unlockBudgets()
			return nil, nil, nil, err
		}

		currentBudgets, err := s.store.ListBudgetsForTask(ctx, atespace, taskName, task.GetMetadata().GetUid())
		if err != nil {
			unlockTask()
			unlockBudgets()
			return nil, nil, nil, status.Errorf(codes.Internal, "verifying budgets for task %s/%s: %v", atespace, taskName, err)
		}
		gotKeys := budgetLockKeys(currentBudgets)
		if slices.Equal(wantKeys, gotKeys) {
			unlock := func() {
				unlockTask()
				unlockBudgets()
			}
			return task, currentBudgets, unlock, nil
		}

		unlockTask()
		unlockBudgets()
	}
	return nil, nil, nil, status.Errorf(codes.Aborted, "governing budgets for task %s/%s changed concurrently; retry", atespace, taskName)
}

// enforceBudgetsBeforeResume evaluates all governing budgets under locks
// (budget -> task). It rejects with codes.FailedPrecondition naming budget,
// usage, and limit if any budget is EXHAUSTED or has liveUsage >= limit
// (calling ExhaustBudgetLocked first if newly tripped).
func (s *Server) enforceBudgetsBeforeResume(ctx context.Context, atespace string, task *v1alpha1.Task, budgets []*v1alpha1.Budget) (string, error) {
	taskName := task.GetMetadata().GetName()
	taskUID := task.GetMetadata().GetUid()

	if len(budgets) == 0 {
		return s.resolveTaskActorUIDBestEffort(ctx, atespace, taskName, taskUID), nil
	}

	actorUID, err := s.resolveTaskActorUIDStrict(ctx, atespace, taskName, taskUID)
	if err != nil {
		return "", err
	}

	var liveUsage time.Duration
	if actorUID != "" {
		rec, err := s.usageCollector.GetUsage(ctx, &v1alpha1.UsageKey{
			Atespace: atespace,
			ActorUid: actorUID,
		})
		if err != nil {
			return "", usageCollectorError(err, atespace, taskName)
		}
		liveUsage = rec.GetEffectiveActive().AsDuration()
	}

	// Pass 1: fail closed immediately if any governing Suspend budget is already EXHAUSTED.
	// WarnOnly budgets never block ResumeTask.
	for _, b := range budgets {
		if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			continue
		}
		if v1alpha1.EffectiveBudgetAction(b) == v1alpha1.BudgetActionWarnOnly {
			continue
		}
		usage := liveUsage
		if snap := b.GetStatus().GetUsage().GetActiveDuration(); snap != nil && snap.AsDuration() > usage {
			usage = snap.AsDuration()
		}
		limit := b.GetSpec().GetLimits().GetActiveDuration().AsDuration()
		return "", status.Errorf(codes.FailedPrecondition,
			"task %q cannot be resumed: budget %q is exhausted (active duration %s reached limit %s)",
			taskName, b.GetMetadata().GetName(), usage.Truncate(time.Millisecond), limit)
	}

	// Pass 2: trip any ACTIVE/WARNING governing budget that has reached its limit.
	// Suspend budgets fail closed; WarnOnly budgets mark EXHAUSTED non-blocking and proceed.
	for _, b := range budgets {
		st := b.GetStatus().GetState()
		if st != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE && st != v1alpha1.BudgetState_BUDGET_STATE_WARNING {
			continue
		}
		limPb := b.GetSpec().GetLimits().GetActiveDuration()
		if limPb == nil {
			continue
		}
		limit := limPb.AsDuration()
		if liveUsage < limit {
			continue
		}
		updated, err := s.budgetController.ExhaustBudgetLocked(ctx, b, taskName, actorUID, liveUsage)
		if err != nil && !errors.Is(err, store.ErrVersionMismatch) {
			return "", status.Errorf(codes.Internal, "enforcing exhausted budget %q: %v", b.GetMetadata().GetName(), err)
		}
		if v1alpha1.EffectiveBudgetAction(b) == v1alpha1.BudgetActionWarnOnly {
			continue
		}
		usage := liveUsage
		if updated != nil {
			if snap := updated.GetStatus().GetUsage().GetActiveDuration(); snap != nil && snap.AsDuration() > usage {
				usage = snap.AsDuration()
			}
		}
		return "", status.Errorf(codes.FailedPrecondition,
			"task %q cannot be resumed: budget %q is exhausted (active duration %s reached limit %s)",
			taskName, b.GetMetadata().GetName(), usage.Truncate(time.Millisecond), limit)
	}

	return actorUID, nil
}

func (s *Server) resolveTaskActorUIDStrict(ctx context.Context, atespace, taskName, taskUID string) (string, error) {
	if taskUID != "" {
		uid, err := s.store.LookupTaskActorUID(ctx, atespace, taskUID)
		if err == nil && uid != "" {
			return uid, nil
		}
		if err != nil && !errors.Is(err, store.ErrNotFound) {
			return "", status.Errorf(codes.Internal, "looking up actor UID for task %s/%s: %v", atespace, taskName, err)
		}
	}
	actor, err := s.substrate.GetActor(ctx, atespace, taskName)
	if status.Code(err) == codes.NotFound {
		return "", nil
	}
	if err != nil {
		return "", substrateError(err, "reading actor for budget enforcement")
	}
	return actor.GetMetadata().GetUid(), nil
}

func (s *Server) resolveTaskActorUIDBestEffort(ctx context.Context, atespace, taskName, taskUID string) string {
	if taskUID != "" {
		if uid, err := s.store.LookupTaskActorUID(ctx, atespace, taskUID); err == nil && uid != "" {
			return uid
		}
	}
	actor, err := s.substrate.GetActor(ctx, atespace, taskName)
	if err != nil {
		return ""
	}
	return actor.GetMetadata().GetUid()
}

func (s *Server) validateSupportedBudgetDimensions(b *v1alpha1.Budget) error {
	if b.GetSpec().GetLimits().GetActiveDuration() != nil {
		if !s.usageCollector.SupportsDimension(usage.DimensionActiveDuration) {
			return status.Errorf(codes.FailedPrecondition,
				"budget dimension %q is not supported by the configured usage collector",
				usage.DimensionActiveDuration)
		}
	}
	return nil
}

func applyNonExhaustedState(b *v1alpha1.Budget, budgetName string, highestWarned int32, limit, liveUsage time.Duration, now time.Time) {
	if highestWarned > 0 {
		b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_WARNING
		b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, &v1alpha1.Condition{
			Type:   v1alpha1.BudgetConditionWithinLimits,
			Status: "True",
			Reason: v1alpha1.BudgetReasonWarning,
			Message: fmt.Sprintf("Budget %q reached %d%% warning threshold: active duration %s of %s limit",
				budgetName, highestWarned, liveUsage.Truncate(time.Millisecond), limit),
		}, now)
		return
	}
	b.Status.State = v1alpha1.BudgetState_BUDGET_STATE_ACTIVE
	b.Status.Conditions = store.UpsertCondition(b.Status.Conditions, &v1alpha1.Condition{
		Type:    v1alpha1.BudgetConditionWithinLimits,
		Status:  "True",
		Reason:  v1alpha1.BudgetReasonWithinLimits,
		Message: "Within configured limits",
	}, now)
}

func exhaustedBudgetCondition(budgetName, action string, liveUsage, limit time.Duration) *v1alpha1.Condition {
	var msg string
	if action == v1alpha1.BudgetActionWarnOnly {
		msg = fmt.Sprintf("Budget %q exhausted (action=WarnOnly; task not suspended): active duration %s reached limit %s",
			budgetName, liveUsage.Truncate(time.Millisecond), limit)
	} else {
		msg = fmt.Sprintf("Budget %q exhausted: active duration %s reached limit %s",
			budgetName, liveUsage.Truncate(time.Millisecond), limit)
	}
	return &v1alpha1.Condition{
		Type:    v1alpha1.BudgetConditionWithinLimits,
		Status:  "False",
		Reason:  v1alpha1.BudgetReasonExhausted,
		Message: msg,
	}
}

func (s *Server) hasOtherBlockingExhaustedBudget(ctx context.Context, atespace, taskName, taskUID, excludeBudgetName string) (bool, error) {
	governing, err := s.store.ListBudgetsForTask(ctx, atespace, taskName, taskUID)
	if err != nil {
		return false, status.Errorf(codes.Internal, "listing governing budgets for task %s/%s: %v", atespace, taskName, err)
	}
	for _, b := range governing {
		if b.GetMetadata().GetName() == excludeBudgetName {
			continue
		}
		if b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			v1alpha1.EffectiveBudgetAction(b) == v1alpha1.BudgetActionSuspend {
			return true, nil
		}
	}
	return false, nil
}

func (s *Server) updateBudgetInStore(ctx context.Context, b *v1alpha1.Budget, expectedVersion int64, warnedPercent int32) (*v1alpha1.Budget, error) {
	updated, err := s.store.UpdateBudget(ctx, b, expectedVersion, warnedPercent)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return nil, status.Errorf(codes.NotFound, "budget %q not found in atespace %q", b.GetMetadata().GetName(), b.GetMetadata().GetAtespace())
		}
		if errors.Is(err, store.ErrVersionMismatch) {
			return nil, status.Errorf(codes.Aborted, "budget %q version mismatch", b.GetMetadata().GetName())
		}
		return nil, status.Errorf(codes.Internal, "updating budget: %v", err)
	}
	return updated, nil
}

// overlayBudgetUsage overlays live usage from UsageCollector onto a single
// non-INACTIVE bound budget using LookupTaskActorUID (zero Substrate RPCs).
func (s *Server) overlayBudgetUsage(ctx context.Context, b *v1alpha1.Budget) {
	if b == nil || b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		return
	}
	targetUID := b.GetStatus().GetTargetUid()
	if targetUID == "" || b.GetSpec().GetTarget().GetTask() == nil {
		return
	}
	atespace := atespaceOrDefault(b.GetMetadata().GetAtespace())
	actorUID, err := s.store.LookupTaskActorUID(ctx, atespace, targetUID)
	if err != nil || actorUID == "" {
		return
	}
	rec, err := s.usageCollector.GetUsage(ctx, &v1alpha1.UsageKey{
		Atespace: atespace,
		ActorUid: actorUID,
	})
	if err != nil {
		slog.Warn("overlaying live usage on budget failed", "atespace", atespace, "budget", b.GetMetadata().GetName(), "error", err)
		return
	}
	if rec != nil {
		setBudgetUsage(b, rec.GetEffectiveActive().AsDuration())
	}
}

// overlayBudgetsUsage overlays live usage onto a slice of budgets using batched
// UsageCollector.BatchGetUsage calls and LookupTaskActorUID (zero Substrate RPCs).
func (s *Server) overlayBudgetsUsage(ctx context.Context, budgets []*v1alpha1.Budget) {
	type overlayTarget struct {
		idx int
		key *v1alpha1.UsageKey
	}
	targets := make([]overlayTarget, 0, len(budgets))
	for i, b := range budgets {
		if b == nil || b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
			continue
		}
		targetUID := b.GetStatus().GetTargetUid()
		if targetUID == "" || b.GetSpec().GetTarget().GetTask() == nil {
			continue
		}
		atespace := atespaceOrDefault(b.GetMetadata().GetAtespace())
		actorUID, err := s.store.LookupTaskActorUID(ctx, atespace, targetUID)
		if err != nil || actorUID == "" {
			continue
		}
		targets = append(targets, overlayTarget{
			idx: i,
			key: &v1alpha1.UsageKey{
				Atespace: atespace,
				ActorUid: actorUID,
			},
		})
	}
	if len(targets) == 0 {
		return
	}
	for start := 0; start < len(targets); start += maxUsageBatchKeys {
		end := min(start+maxUsageBatchKeys, len(targets))
		chunk := targets[start:end]
		keys := make([]*v1alpha1.UsageKey, len(chunk))
		for i, t := range chunk {
			keys[i] = t.key
		}
		recs, err := s.usageCollector.BatchGetUsage(ctx, keys)
		if err != nil {
			slog.Warn("batch overlaying live usage on budgets failed", "count", len(keys), "error", err)
			return
		}
		for i, rec := range recs {
			if i >= len(chunk) || rec == nil {
				continue
			}
			setBudgetUsage(budgets[chunk[i].idx], rec.GetEffectiveActive().AsDuration())
		}
	}
}

func setBudgetUsage(b *v1alpha1.Budget, d time.Duration) {
	if b.Status == nil {
		b.Status = &v1alpha1.BudgetStatus{}
	}
	b.Status.Usage = &v1alpha1.BudgetUsage{
		ActiveDuration: durationpb.New(d),
	}
}

func isActorActive(st ateapipb.ActorState) bool {
	return st == ateapipb.ActorState_ACTOR_STATE_RUNNING || st == ateapipb.ActorState_ACTOR_STATE_RESUMING
}

func usageCollectorError(err error, atespace, taskName string) error {
	if st, ok := status.FromError(err); ok && st.Code() != codes.Unknown {
		return err
	}
	return status.Errorf(codes.Internal, "reading usage for task %s/%s: %v", atespace, taskName, err)
}
