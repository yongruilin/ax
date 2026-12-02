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

package budget

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"go.opentelemetry.io/otel/metric"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultExpiryInterval       = 1 * time.Second
	defaultReconcileInterval    = 15 * time.Second
	defaultClaimLimit           = 64
	defaultClaimLeaseTTL        = 20 * time.Second
	defaultMaxWorkers           = 16
	defaultWorkerTimeout        = 30 * time.Second
	defaultReconcileLockTimeout = 250 * time.Millisecond
	defaultRecentlyExhaustedCap = 512
	defaultRecentlyExhaustedTTL = 10 * time.Minute
)

// ActorClient is the narrow Substrate client interface needed by Controller.
// It deliberately excludes ListActors: drift reconciliation uses targeted
// GetActor lookups over open windows and recently-exhausted targets only.
type ActorClient interface {
	GetActor(ctx context.Context, atespace, actorName string) (*ateapipb.Actor, error)
	SuspendActor(ctx context.Context, atespace, actorName string) error
}

// Options configures Controller intervals, concurrency, and test seams.
type Options struct {
	ExpiryInterval       time.Duration
	ReconcileInterval    time.Duration
	ClaimLimit           int
	ClaimLeaseTTL        time.Duration
	MaxWorkers           int
	WorkerTimeout        time.Duration
	ReconcileLockTimeout time.Duration
	RecentlyExhaustedCap int
	RecentlyExhaustedTTL time.Duration
	Holder               ActorHolder
	MeterProvider        metric.MeterProvider
	Clock                func() time.Time
}

type exhaustedEntry struct {
	atespace    string
	budgetName  string
	taskName    string
	taskUID     string
	actorUID    string
	exhaustedAt time.Time
}

// Controller enforces Budget active_duration limits via:
//   - a fast 1s expiry loop backed by ClaimDueBudgets and a bounded worker pool,
//   - a targeted 15s drift reconcile loop over ListOpenActiveWindows and a
//     bounded recentlyExhausted cache (zero ListActors calls).
type Controller struct {
	store     store.Store
	locker    lock.Locker
	collector usage.Collector
	actors    ActorClient
	holder    ActorHolder
	opts      Options
	metrics   *budgetMetrics
	now       func() time.Time

	wakeCh chan struct{}

	startMu    sync.Mutex
	started    bool
	loopCancel context.CancelFunc
	loopWG     sync.WaitGroup
	workerWG   sync.WaitGroup

	exhaustedMu       sync.Mutex
	recentlyExhausted map[string]exhaustedEntry
}

// NewController builds a Budget Controller.
func NewController(
	st store.Store,
	locker lock.Locker,
	collector usage.Collector,
	actors ActorClient,
	opts ...Options,
) *Controller {
	if st == nil {
		panic("budget: NewController requires a non-nil Store")
	}
	if locker == nil {
		panic("budget: NewController requires a non-nil Locker")
	}
	if collector == nil {
		panic("budget: NewController requires a non-nil usage.Collector")
	}
	if actors == nil {
		panic("budget: NewController requires a non-nil ActorClient")
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.ExpiryInterval <= 0 {
		opt.ExpiryInterval = defaultExpiryInterval
	}
	if opt.ReconcileInterval <= 0 {
		opt.ReconcileInterval = defaultReconcileInterval
	}
	if opt.ClaimLimit <= 0 {
		opt.ClaimLimit = defaultClaimLimit
	}
	if opt.ClaimLeaseTTL <= 0 {
		opt.ClaimLeaseTTL = defaultClaimLeaseTTL
	}
	if opt.MaxWorkers <= 0 {
		opt.MaxWorkers = defaultMaxWorkers
	}
	if opt.WorkerTimeout <= 0 {
		opt.WorkerTimeout = defaultWorkerTimeout
	}
	if opt.ReconcileLockTimeout <= 0 {
		opt.ReconcileLockTimeout = defaultReconcileLockTimeout
	}
	if opt.RecentlyExhaustedCap <= 0 {
		opt.RecentlyExhaustedCap = defaultRecentlyExhaustedCap
	}
	if opt.RecentlyExhaustedTTL <= 0 {
		opt.RecentlyExhaustedTTL = defaultRecentlyExhaustedTTL
	}
	if opt.Holder == nil {
		opt.Holder = NoopActorHolder{}
	}
	clock := opt.Clock
	if clock == nil {
		clock = func() time.Time { return time.Now().UTC() }
	}

	return &Controller{
		store:             st,
		locker:            locker,
		collector:         collector,
		actors:            actors,
		holder:            opt.Holder,
		opts:              opt,
		metrics:           newBudgetMetrics(opt.MeterProvider),
		now:               clock,
		wakeCh:            make(chan struct{}, 1),
		recentlyExhausted: make(map[string]exhaustedEntry),
	}
}

// Holder returns the ActorHolder configured on the controller.
func (c *Controller) Holder() ActorHolder {
	return c.holder
}

// Start launches the expiry and drift reconcile background loops. Calling Start
// more than once is a no-op.
func (c *Controller) Start(ctx context.Context) {
	c.startMu.Lock()
	defer c.startMu.Unlock()
	if c.started {
		return
	}
	c.started = true
	loopCtx, cancel := context.WithCancel(ctx)
	c.loopCancel = cancel

	c.loopWG.Add(2)
	go func() {
		defer c.loopWG.Done()
		c.runExpiryLoop(loopCtx)
	}()
	go func() {
		defer c.loopWG.Done()
		c.runReconcileLoop(loopCtx)
	}()
}

// TriggerExpiry wakes the fast expiry loop immediately without waiting for the
// next 1s tick. Safe to call concurrently.
func (c *Controller) TriggerExpiry() {
	select {
	case c.wakeCh <- struct{}{}:
	default:
	}
}

// Shutdown stops new sweeps and waits for all in-flight SuspendActor workers
// to drain, bounded by shutdownCtx.
func (c *Controller) Shutdown(shutdownCtx context.Context) error {
	c.startMu.Lock()
	cancel := c.loopCancel
	started := c.started
	c.startMu.Unlock()
	if !started {
		return nil
	}
	if cancel != nil {
		cancel()
	}

	done := make(chan struct{})
	go func() {
		c.loopWG.Wait()
		c.workerWG.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-shutdownCtx.Done():
		return shutdownCtx.Err()
	}
}

func (c *Controller) runExpiryLoop(ctx context.Context) {
	sem := make(chan struct{}, c.opts.MaxWorkers)
	ticker := time.NewTicker(c.opts.ExpiryInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runExpirySweep(ctx, sem)
		case <-c.wakeCh:
			c.runExpirySweep(ctx, sem)
		}
	}
}

func (c *Controller) runExpirySweep(ctx context.Context, sem chan struct{}) {
	start := c.now()
	defer func() {
		c.metrics.recordSweepDuration(ctx, "expiry", max(0, c.now().Sub(start)))
	}()

	due, err := c.store.ClaimDueBudgets(ctx, c.opts.ClaimLimit, c.opts.ClaimLeaseTTL)
	if err != nil {
		if ctx.Err() == nil {
			c.metrics.recordError(ctx, "claim")
			slog.Warn("claiming due budgets failed", "error", err)
		}
		return
	}
	for _, d := range due {
		select {
		case <-ctx.Done():
			return
		case sem <- struct{}{}:
		}
		c.workerWG.Add(1)
		go func(item store.DueBudget) {
			defer c.workerWG.Done()
			defer func() { <-sem }()
			// Detach from loop cancellation so an in-flight SuspendActor +
			// MarkBudgetExhaustedCAS finishes cleanly during Shutdown drain.
			workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.WorkerTimeout)
			defer cancel()
			c.processDueBudget(workCtx, item)
		}(d)
	}
}

func (c *Controller) processDueBudget(ctx context.Context, due store.DueBudget) {
	// Strict global lock order: budget -> task.
	unlockBudget, err := c.locker.Lock(ctx, "budget", due.Atespace, due.BudgetName)
	if err != nil {
		c.metrics.recordError(ctx, "lock")
		_ = c.store.ReleaseDueBudgetClaim(ctx, due.Atespace, due.BudgetName)
		return
	}
	defer unlockBudget()

	unlockTask, err := c.locker.Lock(ctx, "task", due.Atespace, due.TaskName)
	if err != nil {
		c.metrics.recordError(ctx, "lock")
		_ = c.store.ReleaseDueBudgetClaim(ctx, due.Atespace, due.BudgetName)
		return
	}
	defer unlockTask()

	b, err := c.store.GetBudget(ctx, due.Atespace, due.BudgetName)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) {
			c.metrics.recordError(ctx, "get_budget")
		}
		return
	}
	st := b.GetStatus().GetState()
	if (st != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE && st != v1alpha1.BudgetState_BUDGET_STATE_WARNING) ||
		b.GetStatus().GetVersion() != due.BudgetVersion {
		return
	}
	limPb := b.GetSpec().GetLimits().GetActiveDuration()
	if limPb == nil {
		_ = c.store.ReleaseDueBudgetClaim(ctx, due.Atespace, due.BudgetName)
		return
	}
	limit := limPb.AsDuration()

	actorUID := due.ActorUID
	if actorUID == "" && b.GetStatus().GetTargetUid() != "" {
		if lookedUp, err := c.store.LookupTaskActorUID(ctx, due.Atespace, b.GetStatus().GetTargetUid()); err == nil {
			actorUID = lookedUp
		}
	}

	var liveUsage time.Duration
	if actorUID != "" {
		rec, err := c.collector.GetUsage(ctx, &v1alpha1.UsageKey{
			Atespace: due.Atespace,
			ActorUid: actorUID,
		})
		if err != nil {
			c.metrics.recordError(ctx, "usage")
			slog.Warn("reading usage for due budget failed", "atespace", due.Atespace, "budget", due.BudgetName, "error", err)
			return
		}
		liveUsage = rec.GetEffectiveActive().AsDuration()
	}

	if limit == 0 || liveUsage >= limit {
		if _, err := c.ExhaustBudgetLocked(ctx, b, due.TaskName, actorUID, liveUsage); err != nil {
			if errors.Is(err, store.ErrVersionMismatch) {
				return
			}
			slog.Warn("enforcing budget exhaustion failed",
				"atespace", due.Atespace,
				"budget", due.BudgetName,
				"task", due.TaskName,
				"error", err,
			)
		}
		return
	}

	highest := store.HighestCrossedWarnPercent(b.GetSpec().GetWarnAtPercent(), limit.Milliseconds(), liveUsage.Milliseconds())
	if highest > due.WarnedPercent {
		if _, err := c.WarnBudgetLocked(ctx, b, actorUID, limit, liveUsage, highest); err != nil {
			if errors.Is(err, store.ErrVersionMismatch) {
				return
			}
			slog.Warn("recording budget warning failed",
				"atespace", due.Atespace,
				"budget", due.BudgetName,
				"task", due.TaskName,
				"threshold_percent", highest,
				"error", err,
			)
		}
		return
	}

	_ = c.store.ReleaseDueBudgetClaim(ctx, due.Atespace, due.BudgetName)
}

// WarnBudgetLocked transitions an ACTIVE/WARNING budget to WARNING via
// MarkBudgetWarnedCAS when the caller ALREADY holds Lock("budget") -> Lock("task"),
// without closing the actor's active window, and emits the edge-triggered
// ax.budget.warning event.
func (c *Controller) WarnBudgetLocked(
	ctx context.Context,
	budget *v1alpha1.Budget,
	actorUID string,
	limit, liveUsage time.Duration,
	warnedPercent int32,
) (*v1alpha1.Budget, error) {
	if budget == nil || budget.Metadata == nil {
		return nil, errors.New("budget metadata is required")
	}
	atespace := budget.Metadata.Atespace
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	budgetName := budget.Metadata.Name

	msg := fmt.Sprintf("Budget %q reached %d%% warning threshold: active duration %s of %s limit",
		budgetName, warnedPercent, liveUsage.Truncate(time.Millisecond), limit)
	budgetCond := &v1alpha1.Condition{
		Type:    v1alpha1.BudgetConditionWithinLimits,
		Status:  "True",
		Reason:  v1alpha1.BudgetReasonWarning,
		Message: msg,
	}

	updated, err := c.store.MarkBudgetWarnedCAS(
		ctx,
		atespace,
		budgetName,
		budget.GetStatus().GetVersion(),
		warnedPercent,
		liveUsage,
		budgetCond,
	)
	if err != nil {
		if !errors.Is(err, store.ErrVersionMismatch) {
			c.metrics.recordError(ctx, "warn_cas")
		}
		return nil, err
	}

	c.metrics.recordWarning(ctx, DimensionActiveDuration)
	emitBudgetWarning(ctx, updated, actorUID, warnedPercent, limit, liveUsage)
	return updated, nil
}

// EmitWarning records the warning metric and emits the structured
// ax.budget.warning OTLP event (used when UpdateBudget transitions into a
// higher warning threshold inline).
func (c *Controller) EmitWarning(ctx context.Context, budget *v1alpha1.Budget, actorUID string, thresholdPercent int32, limit, usage time.Duration) {
	if budget == nil || budget.Metadata == nil {
		return
	}
	c.metrics.recordWarning(ctx, DimensionActiveDuration)
	emitBudgetWarning(ctx, budget, actorUID, thresholdPercent, limit, usage)
}

// ClearRecentlyExhausted removes the budget from the in-memory drift watch set
// (used when a budget is deleted or downgraded from Suspend to WarnOnly).
func (c *Controller) ClearRecentlyExhausted(atespace, budgetName string) {
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	c.deleteRecentlyExhausted(atespace, budgetName)
}

// ExhaustBudgetLocked enforces exhaustion on an ACTIVE, WARNING, or
// escalating-EXHAUSTED budget when the caller ALREADY holds
// Lock("budget") -> Lock("task"). For Suspend (default), it places the
// ActorHolder hold, idempotently suspends the Substrate actor, atomically
// closes the active window, marks EXHAUSTED, and sets WithinBudget=False on the
// task. For WarnOnly, it marks EXHAUSTED and emits ax.budget.exhausted without
// holding/suspending the actor, closing actor_active_windows, or setting
// WithinBudget=False.
func (c *Controller) ExhaustBudgetLocked(
	ctx context.Context,
	budget *v1alpha1.Budget,
	taskName, actorUID string,
	liveUsage time.Duration,
) (*v1alpha1.Budget, error) {
	if budget == nil || budget.Metadata == nil {
		return nil, errors.New("budget metadata is required")
	}
	atespace := budget.Metadata.Atespace
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	budgetName := budget.Metadata.Name
	limit := budget.GetSpec().GetLimits().GetActiveDuration().AsDuration()
	action := v1alpha1.EffectiveBudgetAction(budget)
	warnOnly := action == v1alpha1.BudgetActionWarnOnly

	if !warnOnly {
		if err := c.holder.Hold(ctx, atespace, taskName, HoldReasonBudget); err != nil {
			c.metrics.recordError(ctx, "hold")
			return nil, fmt.Errorf("holding actor %s/%s: %w", atespace, taskName, err)
		}

		if err := c.suspendActorIdempotent(ctx, atespace, taskName); err != nil {
			c.metrics.recordError(ctx, "suspend")
			return nil, err
		}
	}

	var taskCond *v1alpha1.Condition
	var budgetMsg string
	if warnOnly {
		budgetMsg = fmt.Sprintf("Budget %q exhausted (action=WarnOnly; task not suspended): active duration %s reached limit %s",
			budgetName, liveUsage.Truncate(time.Millisecond), limit)
	} else {
		budgetMsg = fmt.Sprintf("Budget %q exhausted: active duration %s reached limit %s",
			budgetName, liveUsage.Truncate(time.Millisecond), limit)
		taskCond = &v1alpha1.Condition{
			Type:    v1alpha1.ConditionWithinBudget,
			Status:  "False",
			Reason:  v1alpha1.ReasonBudgetExhausted,
			Message: budgetMsg,
		}
	}
	budgetCond := &v1alpha1.Condition{
		Type:    v1alpha1.BudgetConditionWithinLimits,
		Status:  "False",
		Reason:  v1alpha1.BudgetReasonExhausted,
		Message: budgetMsg,
	}

	updated, err := c.store.MarkBudgetExhaustedCAS(
		ctx,
		atespace,
		budgetName,
		budget.GetStatus().GetVersion(),
		taskName,
		actorUID,
		!warnOnly,
		taskCond,
		budgetCond,
	)
	if err != nil {
		if !errors.Is(err, store.ErrVersionMismatch) {
			c.metrics.recordError(ctx, "cas")
		}
		return nil, err
	}

	if !warnOnly {
		c.recordRecentlyExhausted(exhaustedEntry{
			atespace:    atespace,
			budgetName:  budgetName,
			taskName:    taskName,
			taskUID:     updated.GetStatus().GetTargetUid(),
			actorUID:    actorUID,
			exhaustedAt: c.now(),
		})
	} else {
		c.deleteRecentlyExhausted(atespace, budgetName)
	}

	c.metrics.recordExhaustion(ctx, DimensionActiveDuration, action)
	snapUsage := liveUsage
	if u := updated.GetStatus().GetUsage().GetActiveDuration(); u != nil && u.AsDuration() > snapUsage {
		snapUsage = u.AsDuration()
	}
	emitBudgetExhausted(ctx, updated, actorUID, limit, snapUsage)
	return updated, nil
}

// EmitToppedUp removes the budget from the recentlyExhausted drift watch set
// (if present) and emits the ax.budget.topped_up structured OTLP event.
func (c *Controller) EmitToppedUp(ctx context.Context, budget *v1alpha1.Budget, oldLimit, newLimit, usage time.Duration) {
	if budget == nil || budget.Metadata == nil {
		return
	}
	atespace := budget.Metadata.Atespace
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	c.deleteRecentlyExhausted(atespace, budget.Metadata.Name)
	emitBudgetToppedUp(ctx, budget, oldLimit, newLimit, usage)
}

func (c *Controller) suspendActorIdempotent(ctx context.Context, atespace, actorName string) error {
	err := c.actors.SuspendActor(ctx, atespace, actorName)
	if err == nil || status.Code(err) == codes.NotFound {
		return nil
	}
	// Check whether the actor is already in a stopped/terminal state.
	actor, getErr := c.actors.GetActor(ctx, atespace, actorName)
	if status.Code(getErr) == codes.NotFound {
		return nil
	}
	if getErr == nil && isActorStopped(actor.GetStatus().GetState()) {
		return nil
	}
	return fmt.Errorf("suspending actor %s/%s: %w", atespace, actorName, err)
}

func isActorStopped(st ateapipb.ActorState) bool {
	switch st {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED,
		ateapipb.ActorState_ACTOR_STATE_CRASHED,
		ateapipb.ActorState_ACTOR_STATE_DELETING:
		return true
	default:
		return false
	}
}

func isActorActive(st ateapipb.ActorState) bool {
	return st == ateapipb.ActorState_ACTOR_STATE_RUNNING || st == ateapipb.ActorState_ACTOR_STATE_RESUMING
}

func (c *Controller) runReconcileLoop(ctx context.Context) {
	ticker := time.NewTicker(c.opts.ReconcileInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			c.runReconcileSweep(ctx)
		}
	}
}

func (c *Controller) runReconcileSweep(ctx context.Context) {
	// Single-leader lease via Lock("controller", "_global", "budget-reconcile").
	lockCtx, cancel := context.WithTimeout(ctx, c.opts.ReconcileLockTimeout)
	unlock, err := c.locker.Lock(lockCtx, "controller", "_global", "budget-reconcile")
	cancel()
	if err != nil {
		return
	}
	defer unlock()

	start := c.now()
	defer func() {
		c.metrics.recordSweepDuration(ctx, "reconcile", max(0, c.now().Sub(start)))
	}()

	// Step A: Close open active windows whose actors stopped/crashed/disappeared.
	c.reconcileOpenWindows(ctx)

	// Step B: Re-suspend recently-exhausted actors that woke out-of-band.
	c.reconcileRecentlyExhausted(ctx)
}

func (c *Controller) reconcileOpenWindows(ctx context.Context) {
	windows, err := c.store.ListOpenActiveWindows(ctx)
	if err != nil {
		if ctx.Err() == nil {
			c.metrics.recordError(ctx, "reconcile_list")
			slog.Warn("listing open active windows failed", "error", err)
		}
		return
	}
	if len(windows) == 0 {
		return
	}

	sem := make(chan struct{}, c.opts.MaxWorkers)
	var wg sync.WaitGroup
	for _, w := range windows {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(win store.ActiveWindow) {
			defer wg.Done()
			defer func() { <-sem }()
			c.reconcileOneOpenWindow(ctx, win)
		}(w)
	}
	wg.Wait()
}

func (c *Controller) reconcileOneOpenWindow(ctx context.Context, win store.ActiveWindow) {
	stopped, ok := c.checkActorStoppedForWindow(ctx, win)
	if !ok || !stopped {
		return
	}

	// Acquire task lock and re-verify before closing so we never race a concurrent ResumeTask.
	workCtx, cancel := context.WithTimeout(ctx, c.opts.WorkerTimeout)
	defer cancel()
	unlockTask, err := c.locker.Lock(workCtx, "task", win.Atespace, win.TaskName)
	if err != nil {
		c.metrics.recordError(ctx, "lock")
		return
	}
	defer unlockTask()

	stopped, ok = c.checkActorStoppedForWindow(workCtx, win)
	if !ok || !stopped {
		return
	}
	if _, err := c.store.CloseActiveWindow(workCtx, win.Atespace, win.ActorUID); err != nil && !errors.Is(err, store.ErrNotFound) {
		c.metrics.recordError(workCtx, "reconcile_close")
		slog.Warn("closing drifted active window failed", "atespace", win.Atespace, "actor_uid", win.ActorUID, "error", err)
	}
}

func (c *Controller) checkActorStoppedForWindow(ctx context.Context, win store.ActiveWindow) (stopped bool, decided bool) {
	actor, err := c.actors.GetActor(ctx, win.Atespace, win.TaskName)
	if status.Code(err) == codes.NotFound {
		return true, true
	}
	if err != nil {
		if ctx.Err() == nil {
			c.metrics.recordError(ctx, "reconcile_get_actor")
		}
		return false, false
	}
	if uid := actor.GetMetadata().GetUid(); uid != "" && uid != win.ActorUID {
		// Actor was deleted and recreated with a different UID.
		return true, true
	}
	return isActorStopped(actor.GetStatus().GetState()), true
}

func (c *Controller) reconcileRecentlyExhausted(ctx context.Context) {
	entries := c.snapshotRecentlyExhausted()
	if len(entries) == 0 {
		return
	}

	sem := make(chan struct{}, c.opts.MaxWorkers)
	var wg sync.WaitGroup
	for _, entry := range entries {
		select {
		case <-ctx.Done():
			wg.Wait()
			return
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(e exhaustedEntry) {
			defer wg.Done()
			defer func() { <-sem }()
			c.reconcileOneExhaustedEntry(ctx, e)
		}(entry)
	}
	wg.Wait()
}

func (c *Controller) reconcileOneExhaustedEntry(ctx context.Context, e exhaustedEntry) {
	actor, err := c.actors.GetActor(ctx, e.atespace, e.taskName)
	if status.Code(err) == codes.NotFound {
		c.deleteRecentlyExhausted(e.atespace, e.budgetName)
		return
	}
	if err != nil {
		if ctx.Err() == nil {
			c.metrics.recordError(ctx, "reconcile_get_actor")
		}
		return
	}
	if !isActorActive(actor.GetStatus().GetState()) {
		return
	}

	// Out-of-band wakeup detected: lock in strict budget -> task order and re-verify.
	workCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.WorkerTimeout)
	defer cancel()

	unlockBudget, err := c.locker.Lock(workCtx, "budget", e.atespace, e.budgetName)
	if err != nil {
		c.metrics.recordError(workCtx, "lock")
		return
	}
	defer unlockBudget()

	unlockTask, err := c.locker.Lock(workCtx, "task", e.atespace, e.taskName)
	if err != nil {
		c.metrics.recordError(workCtx, "lock")
		return
	}
	defer unlockTask()

	b, err := c.store.GetBudget(workCtx, e.atespace, e.budgetName)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			c.deleteRecentlyExhausted(e.atespace, e.budgetName)
		}
		return
	}
	if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED ||
		v1alpha1.EffectiveBudgetAction(b) != v1alpha1.BudgetActionSuspend ||
		(e.taskUID != "" && b.GetStatus().GetTargetUid() != e.taskUID) {
		c.deleteRecentlyExhausted(e.atespace, e.budgetName)
		return
	}

	actor, err = c.actors.GetActor(workCtx, e.atespace, e.taskName)
	if status.Code(err) == codes.NotFound {
		c.deleteRecentlyExhausted(e.atespace, e.budgetName)
		return
	}
	if err != nil || !isActorActive(actor.GetStatus().GetState()) {
		return
	}

	if err := c.holder.Hold(workCtx, e.atespace, e.taskName, HoldReasonBudget); err != nil {
		c.metrics.recordError(workCtx, "re_suspend")
		return
	}
	if err := c.suspendActorIdempotent(workCtx, e.atespace, e.taskName); err != nil {
		c.metrics.recordError(workCtx, "re_suspend")
		slog.Warn("re-suspending exhausted actor failed",
			"atespace", e.atespace, "budget", e.budgetName, "task", e.taskName, "error", err)
		return
	}
	actorUID := actor.GetMetadata().GetUid()
	if actorUID == "" {
		actorUID = e.actorUID
	}
	if actorUID != "" {
		_, _ = c.store.CloseActiveWindow(workCtx, e.atespace, actorUID)
	}

	c.metrics.recordReSuspend(workCtx, DimensionActiveDuration)
	emitBudgetReSuspended(workCtx, b, actorUID)
}

func exhaustedKey(atespace, budgetName string) string {
	return atespace + "/" + budgetName
}

func (c *Controller) recordRecentlyExhausted(e exhaustedEntry) {
	c.exhaustedMu.Lock()
	defer c.exhaustedMu.Unlock()

	now := c.now()
	c.pruneRecentlyExhaustedLocked(now)
	key := exhaustedKey(e.atespace, e.budgetName)
	if _, exists := c.recentlyExhausted[key]; !exists && len(c.recentlyExhausted) >= c.opts.RecentlyExhaustedCap {
		// Evict the oldest entry to enforce strict cap.
		var oldestKey string
		var oldestTime time.Time
		first := true
		for k, v := range c.recentlyExhausted {
			if first || v.exhaustedAt.Before(oldestTime) {
				oldestKey = k
				oldestTime = v.exhaustedAt
				first = false
			}
		}
		if oldestKey != "" {
			delete(c.recentlyExhausted, oldestKey)
		}
	}
	c.recentlyExhausted[key] = e
}

func (c *Controller) deleteRecentlyExhausted(atespace, budgetName string) {
	c.exhaustedMu.Lock()
	defer c.exhaustedMu.Unlock()
	delete(c.recentlyExhausted, exhaustedKey(atespace, budgetName))
}

func (c *Controller) snapshotRecentlyExhausted() []exhaustedEntry {
	c.exhaustedMu.Lock()
	defer c.exhaustedMu.Unlock()

	c.pruneRecentlyExhaustedLocked(c.now())
	out := make([]exhaustedEntry, 0, len(c.recentlyExhausted))
	for _, e := range c.recentlyExhausted {
		out = append(out, e)
	}
	return out
}

func (c *Controller) pruneRecentlyExhaustedLocked(now time.Time) {
	for k, e := range c.recentlyExhausted {
		if now.Sub(e.exhaustedAt) > c.opts.RecentlyExhaustedTTL {
			delete(c.recentlyExhausted, k)
		}
	}
}
