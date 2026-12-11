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

// Package budget implements cumulative usage ingestion, budget exhaustion
// enforcement, background AgentService event watching, and straggler
// re-suspension for AX Budgets.
package budget

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	// BackendAgentService identifies usage reported directly by an AX Agent
	// over ax.v1alpha1.AgentService (Path A).
	BackendAgentService = "agent_service"

	defaultSweepInterval       = 5 * time.Second
	defaultSuspendTimeout      = 15 * time.Second
	defaultWatchInitialBackoff = 250 * time.Millisecond
	defaultWatchMaxBackoff     = 10 * time.Second
)

// ActorClient is the minimal Substrate Control API surface needed by the
// budget controller to inspect and suspend task actors. Satisfied by
// *substrate.Client.
type ActorClient interface {
	GetActor(ctx context.Context, atespace, actorName string) (*ateapipb.Actor, error)
	SuspendActor(ctx context.Context, atespace, actorName string) error
}

// AgentEvents is the part of v1alpha1.AgentServiceClient that the controller
// uses: it follows the events of a session.
type AgentEvents interface {
	StreamEvents(ctx context.Context, in *v1alpha1.StreamEventsRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[v1alpha1.Event], error)
}

// AgentDialer returns the agent that runs in the task taskName of atespace,
// and a function that releases what the returned agent holds.
type AgentDialer func(ctx context.Context, atespace, taskName string) (AgentEvents, func(), error)

// Options configures a budget Controller.
type Options struct {
	// SweepInterval controls how often the background straggler sweep checks
	// for active tasks bound to EXHAUSTED budgets (default 5s).
	SweepInterval time.Duration
	// SuspendTimeout bounds each SuspendActor and task condition update call
	// (default 15s).
	SuspendTimeout time.Duration
	// AgentDialer dials a task's in-sandbox AgentService for StreamEvents.
	// When nil, EnsureWatchingTask is a no-op.
	AgentDialer AgentDialer
	// WatchInitialBackoff is the initial reconnect delay for AgentService
	// watchers after a stream error (default 250ms).
	WatchInitialBackoff time.Duration
	// WatchMaxBackoff caps the reconnect delay for AgentService watchers
	// (default 10s).
	WatchMaxBackoff time.Duration
}

// Controller enforces AX Budgets by ingesting agent usage into the store's
// monotonic ledger, suspending tasks when a bound budget exhausts, watching
// AgentService streams for Path A usage events, and periodically re-suspending
// stragglers.
type Controller struct {
	store   store.Store
	locker  lock.Locker
	actors  ActorClient
	opts    Options
	metrics *budgetMetrics

	stopCtx    context.Context
	stopCancel context.CancelFunc

	startOnce  sync.Once
	sweepWG    sync.WaitGroup
	inflightWG sync.WaitGroup

	watchMu  sync.Mutex
	closed   bool
	nextGen  uint64
	watchers map[watchKey]*taskWatcher
	watchWG  sync.WaitGroup
}

// NewController creates a new budget Controller.
func NewController(st store.Store, locker lock.Locker, actors ActorClient, opts ...Options) *Controller {
	if st == nil {
		panic("budget: NewController requires a non-nil Store")
	}
	var opt Options
	if len(opts) > 0 {
		opt = opts[0]
	}
	if opt.SweepInterval <= 0 {
		opt.SweepInterval = defaultSweepInterval
	}
	if opt.SuspendTimeout <= 0 {
		opt.SuspendTimeout = defaultSuspendTimeout
	}
	if opt.WatchInitialBackoff <= 0 {
		opt.WatchInitialBackoff = defaultWatchInitialBackoff
	}
	if opt.WatchMaxBackoff <= 0 {
		opt.WatchMaxBackoff = defaultWatchMaxBackoff
	}
	if opt.WatchMaxBackoff < opt.WatchInitialBackoff {
		opt.WatchMaxBackoff = opt.WatchInitialBackoff
	}
	if locker == nil {
		locker = lock.NewMemoryLocker()
	}

	stopCtx, stopCancel := context.WithCancel(context.Background())
	return &Controller{
		store:      st,
		locker:     locker,
		actors:     actors,
		opts:       opt,
		metrics:    newBudgetMetrics(),
		stopCtx:    stopCtx,
		stopCancel: stopCancel,
		watchers:   make(map[watchKey]*taskWatcher),
	}
}

func defaultAtespace(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

// RecordAgentUsage records cumulative tokens and tool_calls for an immutable
// inputID (epoch) from AgentService into the monotonic ledger. Affected
// budgets are locked in lexicographic order ONLY around UpsertTaskUsage and
// released BEFORE any SuspendActor call (preventing lock-order deadlocks with
// ResumeTask's outer task lock).
func (c *Controller) RecordAgentUsage(ctx context.Context, atespace, taskUID, inputID string, tokens, toolCalls int64) error {
	if taskUID == "" || inputID == "" {
		return nil
	}
	atespace = defaultAtespace(atespace)

	units := make(map[string]int64, 2)
	if tokens > 0 {
		units[v1alpha1.BudgetUnitTokens] = tokens
	}
	if toolCalls > 0 {
		units[v1alpha1.BudgetUnitToolCalls] = toolCalls
	}
	if len(units) == 0 {
		return nil
	}

	newlyExhausted, activeTasks, err := c.upsertAgentUsageLocked(ctx, atespace, taskUID, inputID, units)
	if err != nil {
		return err
	}
	if len(newlyExhausted) == 0 {
		return nil
	}

	// All budget locks are released before suspending actors or updating task conditions.
	if len(newlyExhausted) == 1 {
		b := newlyExhausted[0]
		c.EmitBudgetExhausted(ctx, atespace, b, len(activeTasks))
		c.SuspendTasksForBudget(ctx, atespace, b, activeTasks)
		return nil
	}

	// Multiple budgets exhausted in the same upsert: emit telemetry for each
	// budget and suspend each distinct active task once with the budget message
	// that binds it.
	taskToBudget := make(map[string]*v1alpha1.Budget, len(activeTasks))
	for _, b := range newlyExhausted {
		bName := b.GetMetadata().GetName()
		bTasks, listErr := c.store.ListActiveTaskNamesForBudget(ctx, atespace, bName)
		if listErr != nil {
			bTasks = activeTasks
		}
		c.EmitBudgetExhausted(ctx, atespace, b, len(bTasks))
		for _, tn := range bTasks {
			if _, exists := taskToBudget[tn]; !exists {
				taskToBudget[tn] = b
			}
		}
	}
	for _, tn := range activeTasks {
		b := taskToBudget[tn]
		if b == nil {
			b = newlyExhausted[0]
		}
		c.suspendOneTask(ctx, atespace, b, tn)
	}
	return nil
}

// upsertAgentUsageLocked acquires exclusive budget locks in lexicographic order
// around UpsertTaskUsage and always releases them before returning.
func (c *Controller) upsertAgentUsageLocked(ctx context.Context, atespace, taskUID, inputID string, units map[string]int64) ([]*v1alpha1.Budget, []string, error) {
	boundBudgets, err := c.store.ListBudgetsForTask(ctx, atespace, taskUID)
	if err != nil {
		c.metrics.recordEnforcementError(ctx, "upsert_usage")
		return nil, nil, fmt.Errorf("listing budgets for task %s: %w", taskUID, err)
	}

	if len(boundBudgets) > 0 {
		names := make([]string, 0, len(boundBudgets))
		for _, b := range boundBudgets {
			if n := b.GetMetadata().GetName(); n != "" {
				names = append(names, n)
			}
		}
		slices.Sort(names)
		names = slices.Compact(names)

		unlocks := make([]func(), 0, len(names))
		defer func() {
			for i := len(unlocks) - 1; i >= 0; i-- {
				unlocks[i]()
			}
		}()
		for _, name := range names {
			unlock, lockErr := c.locker.Lock(ctx, "budget", atespace, name)
			if lockErr != nil {
				c.metrics.recordEnforcementError(ctx, "lock")
				return nil, nil, fmt.Errorf("locking budget %s/%s: %w", atespace, name, lockErr)
			}
			unlocks = append(unlocks, unlock)
		}
	}

	newlyExhausted, activeTasks, err := c.store.UpsertTaskUsage(ctx, atespace, taskUID, BackendAgentService, inputID, units)
	if err != nil {
		c.metrics.recordEnforcementError(ctx, "upsert_usage")
		return nil, nil, fmt.Errorf("upserting usage for task %s: %w", taskUID, err)
	}
	return newlyExhausted, activeTasks, nil
}

// SuspendTasksForBudget idempotently suspends each task in taskNames (skipping
// actors that are already NotFound, SUSPENDED, SUSPENDING, CRASHED, or
// DELETING) and upserts ConditionBudgetSatisfied=False (ReasonBudgetExhausted) on
// each task. Callers MUST release all budget locks before calling this method.
func (c *Controller) SuspendTasksForBudget(ctx context.Context, atespace string, b *v1alpha1.Budget, taskNames []string) {
	if len(taskNames) == 0 {
		return
	}
	atespace = defaultAtespace(atespace)
	for _, taskName := range taskNames {
		if taskName == "" {
			continue
		}
		c.suspendOneTask(ctx, atespace, b, taskName)
	}
}

func (c *Controller) suspendOneTask(ctx context.Context, atespace string, b *v1alpha1.Budget, taskName string) {
	c.inflightWG.Add(1)
	defer c.inflightWG.Done()

	// Stop any active AgentService watcher for this task BEFORE suspending its
	// actor so a stream reconnect through atenet-router cannot auto-wake the
	// suspended actor. Non-blocking so calling from inside a watcher goroutine
	// never deadlocks.
	c.StopWatchingTaskByName(atespace, taskName)

	suspendCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), c.opts.SuspendTimeout)
	defer cancel()

	budgetName := b.GetMetadata().GetName()
	if c.actors != nil {
		actor, err := c.actors.GetActor(suspendCtx, atespace, taskName)
		switch {
		case status.Code(err) == codes.NotFound:
			// Actor already deleted; nothing to suspend.
		case err != nil:
			c.metrics.recordEnforcementError(suspendCtx, "suspend_actor")
			slog.WarnContext(suspendCtx, "failed to inspect actor before budget suspend",
				"atespace", atespace, "task", taskName, "budget", budgetName, "error", err)
		default:
			if shouldSuspendActorState(actor.GetStatus().GetState()) {
				if err := c.actors.SuspendActor(suspendCtx, atespace, taskName); err != nil && status.Code(err) != codes.NotFound {
					c.metrics.recordEnforcementError(suspendCtx, "suspend_actor")
					slog.WarnContext(suspendCtx, "failed to suspend actor for exhausted budget",
						"atespace", atespace, "task", taskName, "budget", budgetName, "error", err)
				}
			}
		}
	}

	msg := b.GetStatus().GetMessage()
	if msg == "" {
		msg = fmt.Sprintf("budget %q is exhausted", budgetName)
	}
	cond := &v1alpha1.Condition{
		Type:    v1alpha1.ConditionBudgetSatisfied,
		Status:  "False",
		Reason:  v1alpha1.ReasonBudgetExhausted,
		Message: msg,
	}
	if err := c.store.UpsertTaskCondition(suspendCtx, atespace, taskName, cond); err != nil && !errors.Is(err, store.ErrNotFound) {
		c.metrics.recordEnforcementError(suspendCtx, "upsert_condition")
		slog.WarnContext(suspendCtx, "failed to upsert BudgetSatisfied condition",
			"atespace", atespace, "task", taskName, "budget", budgetName, "error", err)
	}
}

func shouldSuspendActorState(st ateapipb.ActorState) bool {
	switch st {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED,
		ateapipb.ActorState_ACTOR_STATE_SUSPENDING,
		ateapipb.ActorState_ACTOR_STATE_CRASHED,
		ateapipb.ActorState_ACTOR_STATE_DELETING:
		return false
	default:
		return true
	}
}

// Start launches the lightweight periodic straggler sweep that re-suspends any
// active tasks still running under an EXHAUSTED budget. Calling Start multiple
// times is safe and starts only a single sweep loop.
func (c *Controller) Start(ctx context.Context) {
	c.startOnce.Do(func() {
		c.sweepWG.Add(1)
		go c.runSweepLoop(ctx)
	})
}

func (c *Controller) runSweepLoop(ctx context.Context) {
	defer c.sweepWG.Done()
	ticker := time.NewTicker(c.opts.SweepInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.stopCtx.Done():
			return
		case <-ticker.C:
			c.sweepOnce(ctx)
		}
	}
}

func (c *Controller) sweepOnce(ctx context.Context) {
	items, err := c.store.ListExhaustedBudgetsWithActiveTasks(ctx)
	if err != nil {
		if ctx.Err() == nil && c.stopCtx.Err() == nil {
			c.metrics.recordEnforcementError(ctx, "sweep")
			slog.WarnContext(ctx, "budget straggler sweep failed", "error", err)
		}
		return
	}
	for _, item := range items {
		if ctx.Err() != nil || c.stopCtx.Err() != nil {
			return
		}
		c.SuspendTasksForBudget(ctx, item.Atespace, item.Budget, item.TaskNames)
	}
}

// Shutdown stops the background straggler sweep and all AgentService watchers,
// and waits for in-flight actor suspends and goroutines to finish or ctx to
// expire.
func (c *Controller) Shutdown(ctx context.Context) error {
	c.watchMu.Lock()
	c.closed = true
	for k, w := range c.watchers {
		w.cancel()
		delete(c.watchers, k)
	}
	c.watchMu.Unlock()

	c.stopCancel()

	done := make(chan struct{})
	go func() {
		defer close(done)
		c.sweepWG.Wait()
		c.watchWG.Wait()
		c.inflightWG.Wait()
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
