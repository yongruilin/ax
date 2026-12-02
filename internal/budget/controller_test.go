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

package budget_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeClock struct {
	unixNano atomic.Int64
}

func newFakeClock(start time.Time) *fakeClock {
	c := &fakeClock{}
	c.unixNano.Store(start.UTC().UnixNano())
	return c
}

func (c *fakeClock) Now() time.Time {
	return time.Unix(0, c.unixNano.Load()).UTC()
}

func (c *fakeClock) Advance(d time.Duration) {
	c.unixNano.Add(int64(d))
}

type holdCall struct {
	op        string
	atespace  string
	actorName string
	reason    string
}

type recordingHolder struct {
	mu      sync.Mutex
	calls   []holdCall
	holdErr error
}

func (h *recordingHolder) Hold(_ context.Context, atespace, actorName, reason string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, holdCall{op: "hold", atespace: atespace, actorName: actorName, reason: reason})
	return h.holdErr
}

func (h *recordingHolder) Release(_ context.Context, atespace, actorName, reason string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.calls = append(h.calls, holdCall{op: "release", atespace: atespace, actorName: actorName, reason: reason})
	return nil
}

func (h *recordingHolder) Calls() []holdCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]holdCall, len(h.calls))
	copy(out, h.calls)
	return out
}

type fakeActorClient struct {
	mu           sync.Mutex
	actors       map[string]*ateapipb.Actor
	suspendCalls []string
	getCalls     []string
	suspendErr   error
	onSuspend    func(ctx context.Context, atespace, actorName string) error
}

func newFakeActorClient() *fakeActorClient {
	return &fakeActorClient{actors: make(map[string]*ateapipb.Actor)}
}

func (f *fakeActorClient) SetActor(atespace, name, uid string, st ateapipb.ActorState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actors[atespace+"/"+name] = &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: uid},
		Status:   &ateapipb.ActorStatus{State: st},
	}
}

func (f *fakeActorClient) DeleteActor(atespace, name string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.actors, atespace+"/"+name)
}

func (f *fakeActorClient) GetActor(_ context.Context, atespace, actorName string) (*ateapipb.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := atespace + "/" + actorName
	f.getCalls = append(f.getCalls, key)
	a, ok := f.actors[key]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "actor %s not found", key)
	}
	return a, nil
}

func (f *fakeActorClient) SuspendActor(ctx context.Context, atespace, actorName string) error {
	f.mu.Lock()
	onSuspend := f.onSuspend
	suspendErr := f.suspendErr
	key := atespace + "/" + actorName
	f.suspendCalls = append(f.suspendCalls, key)
	f.mu.Unlock()

	if onSuspend != nil {
		if err := onSuspend(ctx, atespace, actorName); err != nil {
			return err
		}
	}
	if suspendErr != nil {
		return suspendErr
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.actors[key]
	if !ok {
		return status.Errorf(codes.NotFound, "actor %s not found", key)
	}
	a.Status.State = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	return nil
}

func (f *fakeActorClient) SuspendCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.suspendCalls)
}

func (f *fakeActorClient) ActorState(atespace, name string) ateapipb.ActorState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.actors[atespace+"/"+name]; ok {
		return a.GetStatus().GetState()
	}
	return ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func captureLogs(t *testing.T) *syncBuffer {
	t.Helper()
	var buf syncBuffer
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return &buf
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestController_ExpiryLoopEnforcesExhaustionAndMetrics(t *testing.T) {
	ctx := t.Context()
	logs := captureLogs(t)
	clk := newFakeClock(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()
	holder := &recordingHolder{}

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	// Provision task + running actor + 10s budget.
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-1", Uid: "task-uid-1"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "sess-1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{Type: v1alpha1.ConditionWorkspaceReady, Status: "True", Reason: v1alpha1.ReasonSetupComplete}},
		},
	}
	if _, err := st.SaveTaskAndPinBudgets(ctx, task); err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "task-1", "actor-uid-1", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-1", Uid: "budget-uid-1"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "task-1"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(10 * time.Second)},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-uid-1", "task-1", "task-uid-1", "sess-1"); err != nil {
		t.Fatal(err)
	}

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:    20 * time.Millisecond,
		ReconcileInterval: time.Hour,
		Holder:            holder,
		MeterProvider:     mp,
		Clock:             clk.Now,
	})
	ctrl.Start(ctx)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	// Simulate 125ms SuspendActor RPC latency so pre-suspend liveUsage (11s)
	// differs from finalized post-suspend usage (11.125s): Budget.status.usage,
	// Budget WithinLimits message, Task WithinBudget message, and ax.budget.exhausted
	// MUST all agree on 11.125s.
	actors.onSuspend = func(context.Context, string, string) error {
		clk.Advance(125 * time.Millisecond)
		return nil
	}

	// Advance past 10s limit and wake expiry loop.
	clk.Advance(11 * time.Second)
	ctrl.TriggerExpiry()

	waitUntil(t, 2*time.Second, func() bool {
		b, err := st.GetBudget(ctx, "default", "b-1")
		return err == nil &&
			b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			strings.Contains(logs.String(), `"event":"ax.budget.exhausted"`)
	}, "budget b-1 to become EXHAUSTED and emit ax.budget.exhausted")

	gotBudget, err := st.GetBudget(ctx, "default", "b-1")
	if err != nil {
		t.Fatal(err)
	}
	if got := gotBudget.GetStatus().GetUsage().GetActiveDuration().AsDuration(); got != 11125*time.Millisecond {
		t.Fatalf("budget finalized usage = %v, want 11.125s", got)
	}
	var budgetCondMsg string
	for _, c := range gotBudget.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.BudgetConditionWithinLimits {
			budgetCondMsg = c.GetMessage()
		}
	}
	if !strings.Contains(budgetCondMsg, "11.125s") {
		t.Errorf("budget WithinLimits message = %q, want finalized 11.125s", budgetCondMsg)
	}

	// Verify actor was suspended and ActorHolder.Hold("ax/budget") was invoked.
	if got := actors.ActorState("default", "task-1"); got != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Errorf("actor state = %v, want SUSPENDED", got)
	}
	calls := holder.Calls()
	if len(calls) != 1 || calls[0].op != "hold" || calls[0].reason != budget.HoldReasonBudget {
		t.Errorf("unexpected holder calls: %+v", calls)
	}

	// Verify Task has both WorkspaceReady and WithinBudget=False(BudgetExhausted)
	// with the exact same finalized 11.125s message.
	gotTask, err := st.GetTask(ctx, "default", "task-1")
	if err != nil {
		t.Fatal(err)
	}
	var hasWS, hasWithin bool
	for _, c := range gotTask.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWorkspaceReady && c.GetStatus() == "True" {
			hasWS = true
		}
		if c.GetType() == v1alpha1.ConditionWithinBudget && c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExhausted {
			hasWithin = true
			if c.GetMessage() != budgetCondMsg {
				t.Errorf("task WithinBudget message = %q, want exact match with budget %q", c.GetMessage(), budgetCondMsg)
			}
		}
	}
	if !hasWS || !hasWithin {
		t.Errorf("expected WorkspaceReady=True and WithinBudget=False, got %+v", gotTask.GetStatus().GetConditions())
	}

	// Verify structured ax.budget.exhausted event carries exact finalized usage_ms=11125.
	if !strings.Contains(logs.String(), `"event":"ax.budget.exhausted"`) || !strings.Contains(logs.String(), `"usage_ms":11125`) {
		t.Errorf("expected ax.budget.exhausted event with usage_ms:11125 in logs, got:\n%s", logs.String())
	}

	// Verify metrics have low-cardinality labels ONLY (zero atespace/budget/task/actor IDs).
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	var gotExhaustionMetric bool
	forbiddenKeys := map[string]bool{
		"ate.atespace": true, "ax.budget.name": true, "ax.budget.uid": true,
		"ax.task.name": true, "ate.actor.uid": true, "atespace": true, "budget": true, "task": true, "actor": true,
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "ax.budget.exhaustions" {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok || len(sum.DataPoints) == 0 || sum.DataPoints[0].Value != 1 {
					t.Fatalf("unexpected ax.budget.exhaustions metric: %+v", m.Data)
				}
				gotExhaustionMetric = true
				for _, kv := range sum.DataPoints[0].Attributes.ToSlice() {
					if forbiddenKeys[string(kv.Key)] {
						t.Errorf("high-cardinality label %q leaked onto metric %s", kv.Key, m.Name)
					}
				}
			}
		}
	}
	if !gotExhaustionMetric {
		t.Errorf("ax.budget.exhaustions metric not recorded")
	}
}

func TestController_ReconcileClosesDriftedWindowAndReSuspendsOutOfBandWake(t *testing.T) {
	ctx := t.Context()
	logs := captureLogs(t)
	clk := newFakeClock(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()
	holder := &recordingHolder{}

	// 1. Task with an open window whose actor crashed out-of-band on Substrate.
	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "drifted-task", Uid: "uid-drift"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-drift", "drifted-task", "uid-drift", "s-drift"); err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "drifted-task", "actor-drift", ateapipb.ActorState_ACTOR_STATE_CRASHED)

	// 2. Task whose budget is exhausted via ExhaustBudgetLocked, then wakes out-of-band to RUNNING.
	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "woken-task", Uid: "uid-woken"},
	}); err != nil {
		t.Fatal(err)
	}
	bWoken, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-woken"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "woken-task"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(5 * time.Second)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "woken-task", "actor-woken", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-woken", "woken-task", "uid-woken", "s-woken"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(6 * time.Second)

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:    time.Hour,
		ReconcileInterval: 20 * time.Millisecond,
		Holder:            holder,
		Clock:             clk.Now,
	})

	// Exhaust b-woken (populates recentlyExhausted).
	if _, err := ctrl.ExhaustBudgetLocked(ctx, bWoken, "woken-task", "actor-woken", 6*time.Second); err != nil {
		t.Fatalf("ExhaustBudgetLocked: %v", err)
	}
	if actors.ActorState("default", "woken-task") != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("expected woken-task suspended after exhaustion")
	}

	// Simulate out-of-band wake directly on Substrate (pre-substrate#3066).
	actors.SetActor("default", "woken-task", "actor-woken", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	ctrl.Start(ctx)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	// Reconciler should:
	// (A) close actor-drift's open active window, and
	// (B) re-suspend woken-task and emit ax.budget.re_suspended_after_wake!
	waitUntil(t, 2*time.Second, func() bool {
		open, _ := st.ListOpenActiveWindows(ctx)
		return len(open) == 0 &&
			actors.ActorState("default", "woken-task") == ateapipb.ActorState_ACTOR_STATE_SUSPENDED &&
			strings.Contains(logs.String(), `"event":"ax.budget.re_suspended_after_wake"`)
	}, "reconciler to close drifted window, re-suspend woken actor, and emit event")

	if !strings.Contains(logs.String(), `"event":"ax.budget.re_suspended_after_wake"`) {
		t.Errorf("expected ax.budget.re_suspended_after_wake event in logs, got:\n%s", logs.String())
	}

	// EmitToppedUp removes budget from recentlyExhausted and emits ax.budget.topped_up.
	ctrl.EmitToppedUp(ctx, bWoken, 5*time.Second, 30*time.Second, 6*time.Second)
	var sawToppedUp bool
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(line), &m) == nil && m["event"] == "ax.budget.topped_up" {
			sawToppedUp = true
		}
	}
	if !sawToppedUp {
		t.Errorf("expected ax.budget.topped_up event in logs, got:\n%s", logs.String())
	}
}

func TestController_ShutdownDrainsInFlightSuspendWorker(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 15, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()

	inSuspend := make(chan struct{})
	releaseSuspend := make(chan struct{})
	var suspendDone atomic.Bool
	actors.onSuspend = func(ctx context.Context, _, _ string) error {
		close(inSuspend)
		<-releaseSuspend
		if ctx.Err() != nil {
			return ctx.Err()
		}
		suspendDone.Store(true)
		return nil
	}

	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "slow-task", Uid: "uid-slow"},
	}); err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "slow-task", "actor-slow", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-slow"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "slow-task"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(0)},
		},
	}); err != nil {
		t.Fatal(err)
	}

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:    time.Hour,
		ReconcileInterval: time.Hour,
		Clock:             clk.Now,
	})
	ctrl.Start(ctx)
	ctrl.TriggerExpiry()

	<-inSuspend

	shutdownDone := make(chan error, 1)
	go func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		shutdownDone <- ctrl.Shutdown(shutdownCtx)
	}()

	// Ensure Shutdown waits while SuspendActor is still running.
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned early while SuspendActor was in-flight: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	// Unblock SuspendActor; worker must finish with context.WithoutCancel and mark budget EXHAUSTED.
	close(releaseSuspend)
	if err := <-shutdownDone; err != nil {
		t.Fatalf("Shutdown error: %v", err)
	}
	if !suspendDone.Load() {
		t.Fatalf("in-flight SuspendActor did not complete cleanly during Shutdown")
	}
	got, err := st.GetBudget(ctx, "default", "b-slow")
	if err != nil || got.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("expected b-slow EXHAUSTED after graceful drain, got %+v, %v", got.GetStatus(), err)
	}
}

func TestController_SuspendActorIdempotentWhenAlreadyStopped(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()

	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "crashed-t", Uid: "uid-c"},
	}); err != nil {
		t.Fatal(err)
	}
	b, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-c"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "crashed-t"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(5 * time.Second)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// Simulate SuspendActor returning FailedPrecondition while GetActor shows CRASHED.
	actors.SetActor("default", "crashed-t", "actor-c", ateapipb.ActorState_ACTOR_STATE_CRASHED)
	actors.suspendErr = status.Error(codes.FailedPrecondition, "actor is crashed")

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors)
	ex, err := ctrl.ExhaustBudgetLocked(ctx, b, "crashed-t", "actor-c", 5*time.Second)
	if err != nil {
		t.Fatalf("ExhaustBudgetLocked on crashed actor failed: %v", err)
	}
	if ex.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("state = %v, want EXHAUSTED", ex.GetStatus().GetState())
	}

	// Also verify missing actor (NotFound) succeeds idempotently.
	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "gone-t", Uid: "uid-g"},
	}); err != nil {
		t.Fatal(err)
	}
	bg, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-g"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "gone-t"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(0)},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	actors.suspendErr = status.Error(codes.NotFound, "actor gone")
	exg, err := ctrl.ExhaustBudgetLocked(ctx, bg, "gone-t", "", 0)
	if err != nil || exg.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("ExhaustBudgetLocked on NotFound actor = %v, %v; want EXHAUSTED", exg, err)
	}
}

func TestController_RecentlyExhaustedCapAndCASConflict(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 16, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:       time.Hour,
		ReconcileInterval:    time.Hour,
		RecentlyExhaustedCap: 2,
		RecentlyExhaustedTTL: time.Minute,
		Clock:                clk.Now,
	})

	// Exhaust 3 budgets with Cap=2; oldest should evict cleanly without error.
	var staleCopy *v1alpha1.Budget
	for _, name := range []string{"t1", "t2", "t3"} {
		if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: name, Uid: "uid-" + name},
		}); err != nil {
			t.Fatal(err)
		}
		actors.SetActor("default", name, "actor-"+name, ateapipb.ActorState_ACTOR_STATE_RUNNING)
		b, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-" + name},
			Spec: &v1alpha1.BudgetSpec{
				Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: name}},
				Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(time.Second)},
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if name == "t1" {
			staleCopy = b
		}
		if _, err := ctrl.ExhaustBudgetLocked(ctx, b, name, "actor-"+name, 2*time.Second); err != nil {
			t.Fatalf("ExhaustBudgetLocked(%s): %v", name, err)
		}
		clk.Advance(time.Second)
	}

	// Attempting ExhaustBudgetLocked with a stale version fails with ErrVersionMismatch.
	if _, err := ctrl.ExhaustBudgetLocked(ctx, staleCopy, "t1", "actor-t1", 2*time.Second); !errors.Is(err, store.ErrVersionMismatch) {
		t.Fatalf("stale ExhaustBudgetLocked err = %v, want store.ErrVersionMismatch", err)
	}
}

func TestController_SoftWarningMultiThresholdAndEdgeTrigger(t *testing.T) {
	ctx := t.Context()
	logs := captureLogs(t)
	clk := newFakeClock(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()
	holder := &recordingHolder{}

	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = mp.Shutdown(context.Background()) })

	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-w", Uid: "uid-w"},
	}); err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "task-w", "actor-w", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-w", Uid: "b-uid-w"},
		Spec: &v1alpha1.BudgetSpec{
			Target:        &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "task-w"}},
			Limits:        &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(10 * time.Second)},
			WarnAtPercent: []int32{80, 50},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-w", "task-w", "uid-w", "sess-w"); err != nil {
		t.Fatal(err)
	}

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:    15 * time.Millisecond,
		ReconcileInterval: time.Hour,
		Holder:            holder,
		MeterProvider:     mp,
		Clock:             clk.Now,
	})
	ctrl.Start(ctx)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	// 1. Advance to 5.5s -> triggers 50% warning; actor keeps running, window stays open.
	clk.Advance(5500 * time.Millisecond)
	ctrl.TriggerExpiry()
	waitUntil(t, 2*time.Second, func() bool {
		b, err := st.GetBudget(ctx, "default", "b-w")
		return err == nil &&
			b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_WARNING &&
			strings.Contains(logs.String(), `"threshold_percent":50`)
	}, "50% warning transition and event")

	if actors.ActorState("default", "task-w") != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("actor should remain RUNNING on Warning")
	}
	bWarn, err := st.GetBudget(ctx, "default", "b-w")
	if err != nil {
		t.Fatal(err)
	}
	var gotWarnCond bool
	for _, c := range bWarn.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.BudgetConditionWithinLimits && c.GetStatus() == "True" && c.GetReason() == v1alpha1.BudgetReasonWarning {
			gotWarnCond = true
		}
	}
	if !gotWarnCond {
		t.Fatalf("expected WithinLimits=True/Warning condition, got %+v", bWarn.GetStatus().GetConditions())
	}

	// 2. Advance to 6.5s (still below 80%): edge-triggered -> NO second 50% warning event.
	clk.Advance(1 * time.Second)
	ctrl.TriggerExpiry()
	time.Sleep(50 * time.Millisecond)
	if count := strings.Count(logs.String(), `"event":"ax.budget.warning"`); count != 1 {
		t.Fatalf("expected exactly 1 warning event at 6.5s, got %d:\n%s", count, logs.String())
	}

	// 3. Advance to 8.5s -> triggers 80% warning.
	clk.Advance(2 * time.Second)
	ctrl.TriggerExpiry()
	waitUntil(t, 2*time.Second, func() bool {
		return strings.Contains(logs.String(), `"threshold_percent":80`)
	}, "80% warning event")
	if count := strings.Count(logs.String(), `"event":"ax.budget.warning"`); count != 2 {
		t.Fatalf("expected 2 warning events after 80%%, got %d", count)
	}

	// 4. Advance to 10.5s -> exhausts and suspends.
	clk.Advance(2 * time.Second)
	ctrl.TriggerExpiry()
	waitUntil(t, 2*time.Second, func() bool {
		b, err := st.GetBudget(ctx, "default", "b-w")
		return err == nil &&
			b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			strings.Contains(logs.String(), `"event":"ax.budget.exhausted"`)
	}, "exhaustion at 10.5s")
	if actors.ActorState("default", "task-w") != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor should be SUSPENDED after 100%% limit")
	}

	// Verify low-cardinality ax.budget.warnings metric recorded 2 warnings.
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatal(err)
	}
	var gotWarnMetric int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name == "ax.budget.warnings" {
				if sum, ok := m.Data.(metricdata.Sum[int64]); ok && len(sum.DataPoints) > 0 {
					gotWarnMetric = sum.DataPoints[0].Value
				}
			}
		}
	}
	if gotWarnMetric != 2 {
		t.Fatalf("ax.budget.warnings = %d, want 2", gotWarnMetric)
	}
}

func TestController_WarnOnlyExhaustionNonBlockingAndNoSpin(t *testing.T) {
	ctx := t.Context()
	logs := captureLogs(t)
	clk := newFakeClock(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	actors := newFakeActorClient()
	holder := &recordingHolder{}

	if _, err := st.SaveTaskAndPinBudgets(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "task-wo", Uid: "uid-wo"},
	}); err != nil {
		t.Fatal(err)
	}
	actors.SetActor("default", "task-wo", "actor-wo", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	if _, _, err := st.CreateBudgetAndPin(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "b-wo", Uid: "b-uid-wo"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "task-wo"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(5 * time.Second)},
			Action: v1alpha1.BudgetActionWarnOnly,
		},
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-wo", "task-wo", "uid-wo", "sess-wo"); err != nil {
		t.Fatal(err)
	}

	ctrl := budget.NewController(st, locker, usage.NewLocalCollector(st), actors, budget.Options{
		ExpiryInterval:    15 * time.Millisecond,
		ReconcileInterval: 20 * time.Millisecond,
		Holder:            holder,
		Clock:             clk.Now,
	})
	ctrl.Start(ctx)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	clk.Advance(6 * time.Second)
	ctrl.TriggerExpiry()
	waitUntil(t, 2*time.Second, func() bool {
		b, err := st.GetBudget(ctx, "default", "b-wo")
		return err == nil &&
			b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			strings.Contains(logs.String(), `"event":"ax.budget.exhausted"`)
	}, "WarnOnly budget to become EXHAUSTED")

	// Let several expiry + reconcile ticks pass to prove zero re-suspend and zero re-claim spin.
	clk.Advance(10 * time.Second)
	time.Sleep(80 * time.Millisecond)

	if actors.ActorState("default", "task-wo") != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Fatalf("WarnOnly actor must remain RUNNING, got %v", actors.ActorState("default", "task-wo"))
	}
	if actors.SuspendCount() != 0 {
		t.Fatalf("WarnOnly must never call SuspendActor, got %d calls", actors.SuspendCount())
	}
	if len(holder.Calls()) != 0 {
		t.Fatalf("WarnOnly must never call ActorHolder, got %+v", holder.Calls())
	}
	openWins, err := st.ListOpenActiveWindows(ctx)
	if err != nil || len(openWins) != 1 || openWins[0].NextTriggerAt != nil {
		t.Fatalf("WarnOnly must keep active window open with NextTriggerAt=nil, got %+v, %v", openWins, err)
	}
	gotTask, err := st.GetTask(ctx, "default", "task-wo")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range gotTask.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWithinBudget {
			t.Fatalf("WarnOnly must not set WithinBudget condition on task: %+v", c)
		}
	}
	if count := strings.Count(logs.String(), `"event":"ax.budget.exhausted"`); count != 1 {
		t.Fatalf("expected exactly 1 ax.budget.exhausted event (no spin), got %d", count)
	}
	if !strings.Contains(logs.String(), `"ax.budget.action":"WarnOnly"`) {
		t.Fatalf("expected ax.budget.action=WarnOnly in logs, got:\n%s", logs.String())
	}
}
