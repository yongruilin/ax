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
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/axattr"
	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric/noop"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// Compile-time check that *substrate.Client satisfies budget.ActorClient.
var _ budget.ActorClient = (*substrate.Client)(nil)

type fakeActorClient struct {
	mu           sync.Mutex
	actors       map[string]*ateapipb.Actor
	getErr       map[string]error
	suspendErr   map[string]error
	suspendCalls []string
	onSuspend    func(ctx context.Context, atespace, actorName string)
}

func newFakeActorClient() *fakeActorClient {
	return &fakeActorClient{
		actors:     make(map[string]*ateapipb.Actor),
		getErr:     make(map[string]error),
		suspendErr: make(map[string]error),
	}
}

func actorKey(atespace, name string) string {
	return atespace + "/" + name
}

func (f *fakeActorClient) setState(atespace, name string, st ateapipb.ActorState) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.actors[actorKey(atespace, name)] = &ateapipb.Actor{
		Metadata: &ateapipb.ResourceMetadata{Atespace: atespace, Name: name, Uid: "actor-uid-" + name},
		Status:   &ateapipb.ActorStatus{State: st},
	}
}

func (f *fakeActorClient) stateOf(atespace, name string) ateapipb.ActorState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if a, ok := f.actors[actorKey(atespace, name)]; ok {
		return a.GetStatus().GetState()
	}
	return ateapipb.ActorState_ACTOR_STATE_UNSPECIFIED
}

func (f *fakeActorClient) suspends() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.suspendCalls)
}

func (f *fakeActorClient) GetActor(_ context.Context, atespace, actorName string) (*ateapipb.Actor, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k := actorKey(atespace, actorName)
	if err := f.getErr[k]; err != nil {
		return nil, err
	}
	a, ok := f.actors[k]
	if !ok {
		return nil, status.Error(codes.NotFound, "actor not found")
	}
	return a, nil
}

func (f *fakeActorClient) SuspendActor(ctx context.Context, atespace, actorName string) error {
	f.mu.Lock()
	cb := f.onSuspend
	f.mu.Unlock()
	if cb != nil {
		cb(ctx, atespace, actorName)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	k := actorKey(atespace, actorName)
	f.suspendCalls = append(f.suspendCalls, k)
	if err := f.suspendErr[k]; err != nil {
		return err
	}
	if a, ok := f.actors[k]; ok {
		a.Status.State = ateapipb.ActorState_ACTOR_STATE_SUSPENDED
		return nil
	}
	return status.Error(codes.NotFound, "actor not found")
}

// trackingLocker wraps lock.Locker to verify lock order and ensure all budget
// locks are released before SuspendActor is called.
type trackingLocker struct {
	inner lock.Locker

	mu           sync.Mutex
	heldBudgets  map[string]int
	acquireOrder []string
}

func newTrackingLocker() *trackingLocker {
	return &trackingLocker{
		inner:       lock.NewMemoryLocker(),
		heldBudgets: make(map[string]int),
	}
}

func (l *trackingLocker) Lock(ctx context.Context, kind, atespace, name string) (func(), error) {
	unlock, err := l.inner.Lock(ctx, kind, atespace, name)
	if err != nil {
		return nil, err
	}
	if kind == "budget" {
		l.mu.Lock()
		l.heldBudgets[name]++
		l.acquireOrder = append(l.acquireOrder, name)
		l.mu.Unlock()
	}
	return func() {
		if kind == "budget" {
			l.mu.Lock()
			l.heldBudgets[name]--
			if l.heldBudgets[name] <= 0 {
				delete(l.heldBudgets, name)
			}
			l.mu.Unlock()
		}
		unlock()
	}, nil
}

func (l *trackingLocker) RLock(ctx context.Context, kind, atespace, name string) (func(), error) {
	return l.inner.RLock(ctx, kind, atespace, name)
}

func (l *trackingLocker) heldBudgetCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.heldBudgets)
}

func (l *trackingLocker) order() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.acquireOrder)
}

type fakeAgentService struct {
	v1alpha1.UnimplementedAgentServiceServer

	mu            sync.Mutex
	sinceSeqs     []int64
	streamHandler func(attempt int, req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error
	attempts      int
}

func (f *fakeAgentService) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	f.mu.Lock()
	f.attempts++
	attempt := f.attempts
	f.sinceSeqs = append(f.sinceSeqs, req.GetSinceSeq())
	handler := f.streamHandler
	f.mu.Unlock()
	if handler != nil {
		return handler(attempt, req, stream)
	}
	return nil
}

func (f *fakeAgentService) recordedSinceSeqs() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.sinceSeqs)
}

func startFakeAgentServer(t *testing.T, svc v1alpha1.AgentServiceServer) budget.AgentDialer {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(srv, svc)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(func() {
		srv.Stop()
		_ = lis.Close()
	})
	return func(ctx context.Context, _, _ string) (v1alpha1.AgentServiceClient, func(), error) {
		conn, err := grpc.NewClient(
			"passthrough:///bufnet",
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		if err != nil {
			return nil, nil, err
		}
		return v1alpha1.NewAgentServiceClient(conn), func() { _ = conn.Close() }, nil
	}
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool, desc string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", desc)
}

func TestRecordAgentUsage_GreatestMonotonicityAndReplay(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()
	ctrl := budget.NewController(st, nil, actors)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "b1", Atespace: "default"},
		Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
			v1alpha1.BudgetUnitTokens:    1000,
			v1alpha1.BudgetUnitToolCalls: 10,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default", Uid: "uid-1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindTaskBudgets(ctx, "default", "uid-1", "t1", []string{"b1"}); err != nil {
		t.Fatal(err)
	}
	actors.setState("default", "t1", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	// Ignored inputs (empty inputID, negative/zero values).
	if err := ctrl.RecordAgentUsage(ctx, "default", "uid-1", "", 5000, 100); err != nil {
		t.Fatal(err)
	}
	if err := ctrl.RecordAgentUsage(ctx, "default", "uid-1", "in-1", -10, 0); err != nil {
		t.Fatal(err)
	}

	// Cumulative updates within input in-1: 300 -> 120 (stale) -> 450.
	for _, tc := range []struct {
		inputID   string
		tokens    int64
		toolCalls int64
	}{
		{"in-1", 300, 2},
		{"in-1", 120, 1},
		{"in-1", 450, 4},
		{"in-2", 200, 3},
		{"in-2", 200, 3}, // exact replay
	} {
		if err := ctrl.RecordAgentUsage(ctx, "default", "uid-1", tc.inputID, tc.tokens, tc.toolCalls); err != nil {
			t.Fatalf("RecordAgentUsage(%+v): %v", tc, err)
		}
	}

	u, err := st.GetTaskUsage(ctx, "default", "uid-1")
	if err != nil {
		t.Fatal(err)
	}
	if u[v1alpha1.BudgetUnitTokens] != 650 || u[v1alpha1.BudgetUnitToolCalls] != 7 {
		t.Fatalf("GetTaskUsage = %v, want tokens=650 tool_calls=7", u)
	}
	b, err := st.GetBudget(ctx, "default", "b1")
	if err != nil {
		t.Fatal(err)
	}
	if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("budget state = %v, want ACTIVE", b.GetStatus().GetState())
	}
	if len(actors.suspends()) != 0 {
		t.Fatalf("unexpected suspends = %v", actors.suspends())
	}
}

func TestRecordAgentUsage_LockReleasedBeforeSuspendAndLexicographicOrder(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	locker := newTrackingLocker()
	actors := newFakeActorClient()

	var rlockErr error
	var heldDuringSuspend int
	actors.onSuspend = func(callCtx context.Context, atespace, _ string) {
		heldDuringSuspend = locker.heldBudgetCount()
		// Simulate ResumeTask attempting RLock("budget") concurrently. If
		// Lock("budget") were still held during SuspendActor, this would timeout.
		rCtx, cancel := context.WithTimeout(callCtx, 200*time.Millisecond)
		defer cancel()
		unlock, err := locker.RLock(rCtx, "budget", atespace, "b-alpha")
		if err != nil {
			rlockErr = err
			return
		}
		unlock()
	}

	ctrl := budget.NewController(st, locker, actors)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	for _, name := range []string{"b-zebra", "b-alpha", "b-middle"} {
		if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
			Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 500}},
		}); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default", Uid: "uid-1"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{
				Type:   v1alpha1.ConditionWorkspaceReady,
				Status: "True",
				Reason: v1alpha1.ReasonSetupComplete,
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindTaskBudgets(ctx, "default", "uid-1", "t1", []string{"b-zebra", "b-alpha", "b-middle"}); err != nil {
		t.Fatal(err)
	}
	actors.setState("default", "t1", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	if err := ctrl.RecordAgentUsage(ctx, "default", "uid-1", "in-1", 500, 0); err != nil {
		t.Fatalf("RecordAgentUsage: %v", err)
	}

	if got := locker.order(); !slices.Equal(got, []string{"b-alpha", "b-middle", "b-zebra"}) {
		t.Fatalf("budget lock acquisition order = %v, want lexicographic [b-alpha b-middle b-zebra]", got)
	}
	if heldDuringSuspend != 0 {
		t.Fatalf("held budget locks during SuspendActor = %d, want 0", heldDuringSuspend)
	}
	if rlockErr != nil {
		t.Fatalf("concurrent RLock(\"budget\") during SuspendActor failed (potential deadlock): %v", rlockErr)
	}
	if got := actors.suspends(); !slices.Equal(got, []string{"default/t1"}) {
		t.Fatalf("suspends = %v, want single suspend [default/t1]", got)
	}

	// Verify BudgetSatisfied=False was upserted without clobbering WorkspaceReady.
	task, err := st.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatal(err)
	}
	var hasWS, hasWithin bool
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWorkspaceReady && c.GetStatus() == "True" {
			hasWS = true
		}
		if c.GetType() == v1alpha1.ConditionBudgetSatisfied && c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExhausted {
			hasWithin = true
		}
	}
	if !hasWS || !hasWithin {
		t.Fatalf("task conditions = %+v, want WorkspaceReady=True and BudgetSatisfied=False", task.GetStatus().GetConditions())
	}
}

func TestSharedBudgetMultiTaskAndDeletedTaskRetention(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()
	ctrl := budget.NewController(st, nil, actors)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "pool", Atespace: "team-a", Uid: "b-uid-1"},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 1000}},
	}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ name, uid string }{{"t1", "uid-1"}, {"t2", "uid-2"}} {
		if err := st.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: tc.name, Atespace: "team-a", Uid: tc.uid},
		}); err != nil {
			t.Fatal(err)
		}
		if err := st.BindTaskBudgets(ctx, "team-a", tc.uid, tc.name, []string{"pool"}); err != nil {
			t.Fatal(err)
		}
		actors.setState("team-a", tc.name, ateapipb.ActorState_ACTOR_STATE_RUNNING)
	}

	// t1 spends 600 tokens, then is deleted.
	if err := ctrl.RecordAgentUsage(ctx, "team-a", "uid-1", "in-1", 600, 0); err != nil {
		t.Fatal(err)
	}
	if err := st.MarkTaskDeletedInBudgets(ctx, "team-a", "uid-1"); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteTask(ctx, "team-a", "t1"); err != nil {
		t.Fatal(err)
	}

	// t2 spends 400 tokens -> combined 600 + 400 = 1000 exhausts pool.
	if err := ctrl.RecordAgentUsage(ctx, "team-a", "uid-2", "in-2", 400, 0); err != nil {
		t.Fatal(err)
	}

	// Only active task t2 is suspended (deleted t1 is excluded).
	if got := actors.suspends(); !slices.Equal(got, []string{"team-a/t2"}) {
		t.Fatalf("suspends = %v, want [team-a/t2]", got)
	}
	b, err := st.GetBudget(ctx, "team-a", "pool")
	if err != nil {
		t.Fatal(err)
	}
	if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED || b.GetStatus().GetUsage()[v1alpha1.BudgetUnitTokens] != 1000 {
		t.Fatalf("budget after exhaustion = %+v, want EXHAUSTED with tokens=1000", b.GetStatus())
	}

	// UpdateBudget top-up flips EXHAUSTED -> ACTIVE without auto-resuming t2.
	toppedUp, toSuspend, err := st.UpdateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "pool", Atespace: "team-a"},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 2000}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if toppedUp.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE || len(toSuspend) != 0 {
		t.Fatalf("top-up = %+v, toSuspend=%v", toppedUp.GetStatus(), toSuspend)
	}
	if actors.stateOf("team-a", "t2") != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("t2 state = %v, want SUSPENDED (top-up must not auto-resume)", actors.stateOf("team-a", "t2"))
	}
}

func TestSuspendTasksForBudget_IdempotentAcrossActorStates(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()
	ctrl := budget.NewController(st, nil, actors)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	b := &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "b-tight", Atespace: "default"},
		Status: &v1alpha1.BudgetStatus{
			State:   v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED,
			Message: `budget "b-tight" exhausted: tokens usage 100 reached limit 100`,
		},
	}

	// Prepare tasks in Running, Suspended, Crashed, and Missing-actor states.
	for _, name := range []string{"t-run", "t-susp", "t-crash", "t-missing"} {
		if err := st.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default", Uid: "uid-" + name},
		}); err != nil {
			t.Fatal(err)
		}
	}
	actors.setState("default", "t-run", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	actors.setState("default", "t-susp", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
	actors.setState("default", "t-crash", ateapipb.ActorState_ACTOR_STATE_CRASHED)
	// t-missing deliberately absent on Substrate (NotFound).

	ctrl.SuspendTasksForBudget(ctx, "default", b, []string{"t-run", "t-susp", "t-crash", "t-missing"})

	// Only t-run should have SuspendActor invoked.
	if got := actors.suspends(); !slices.Equal(got, []string{"default/t-run"}) {
		t.Fatalf("suspends = %v, want [default/t-run]", got)
	}
	// All four tasks still get BudgetSatisfied=False persisted cleanly.
	for _, name := range []string{"t-run", "t-susp", "t-crash", "t-missing"} {
		task, err := st.GetTask(ctx, "default", name)
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, c := range task.GetStatus().GetConditions() {
			if c.GetType() == v1alpha1.ConditionBudgetSatisfied && c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExhausted {
				found = true
			}
		}
		if !found {
			t.Errorf("task %s missing BudgetSatisfied=False condition: %+v", name, task.GetStatus().GetConditions())
		}
	}
}

func TestEnsureWatchingTask_MidInputUsageCursorResumeAndFallback(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()

	var attempt2Done atomic.Bool
	fakeSvc := &fakeAgentService{
		streamHandler: func(attempt int, req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
			switch attempt {
			case 1:
				// Send non-usage event (seq 1) + UsageEvent using input+output fallback (seq 2),
				// then drop the stream with a transient error to test cursor resume.
				if err := stream.Send(&v1alpha1.Event{
					Seq:  1,
					Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "working"}},
				}); err != nil {
					return err
				}
				if err := stream.Send(&v1alpha1.Event{
					Seq: 2,
					Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{
						InputId:   "input-1",
						Usage:     &v1alpha1.Usage{InputTokens: 300, OutputTokens: 200}, // TotalTokens == 0 -> 500
						ToolCalls: 2,
					}},
				}); err != nil {
					return err
				}
				return status.Error(codes.Unavailable, "transient disconnect")
			case 2:
				// Reconnect after cursor 2: send a terminal SessionStateEvent with Usage and
				// empty InputId (seq 3 -> fallback "seq-3"), then a mid-input UsageEvent
				// (seq 4) that breaches tool_calls=3, causing auto-suspend and watcher
				// stop while still persisting cursor 4 via WithoutCancel.
				if err := stream.Send(&v1alpha1.Event{
					Seq: 3,
					Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
						State: v1alpha1.SessionState_SESSION_STATE_IDLE,
						Usage: &v1alpha1.Usage{TotalTokens: 150},
						// Empty InputId exercises seq-<N> fallback.
					}},
				}); err != nil {
					return err
				}
				if err := stream.Send(&v1alpha1.Event{
					Seq: 4,
					Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{
						InputId:   "input-1",
						Usage:     &v1alpha1.Usage{TotalTokens: 600},
						ToolCalls: 3,
					}},
				}); err != nil {
					return err
				}
				attempt2Done.Store(true)
				return nil
			default:
				return status.Error(codes.Canceled, "unexpected extra attempt")
			}
		},
	}

	var dialCount atomic.Int32
	baseDialer := startFakeAgentServer(t, fakeSvc)
	countingDialer := func(dCtx context.Context, atespace, taskName string) (v1alpha1.AgentServiceClient, func(), error) {
		dialCount.Add(1)
		return baseDialer(dCtx, atespace, taskName)
	}

	ctrl := budget.NewController(st, nil, actors, budget.Options{
		AgentDialer:         countingDialer,
		WatchInitialBackoff: 15 * time.Millisecond,
		WatchMaxBackoff:     50 * time.Millisecond,
	})
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "b-watch", Atespace: "default"},
		Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{
			v1alpha1.BudgetUnitTokens:    5000,
			v1alpha1.BudgetUnitToolCalls: 3,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-agent", Atespace: "default", Uid: "uid-agent"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "sess-agent"},
		Status: &v1alpha1.TaskStatus{
			Conditions: []*v1alpha1.Condition{{
				Type:   v1alpha1.ConditionWorkspaceReady,
				Status: "True",
				Reason: v1alpha1.ReasonSetupComplete,
			}},
		},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindTaskBudgets(ctx, "default", "uid-agent", "t-agent", []string{"b-watch"}); err != nil {
		t.Fatal(err)
	}
	actors.setState("default", "t-agent", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	// Pass an already-cancellable RPC context to verify watcher survives caller ctx cancel.
	rpcCtx, rpcCancel := context.WithCancel(ctx)
	ctrl.EnsureWatchingTask(rpcCtx, "default", "t-agent", "uid-agent", "sess-agent")
	// Duplicate call must be deduplicated to a single watcher goroutine.
	ctrl.EnsureWatchingTask(rpcCtx, "default", "t-agent", "uid-agent", "sess-agent")
	rpcCancel()

	waitFor(t, 5*time.Second, func() bool {
		cur, err := st.GetTaskAgentCursor(ctx, "default", "uid-agent")
		return err == nil && cur == 4 && attempt2Done.Load() &&
			actors.stateOf("default", "t-agent") == ateapipb.ActorState_ACTOR_STATE_SUSPENDED
	}, "watcher to reconnect from cursor 2, suspend on seq 4, and persist cursor 4")

	// Give multiple backoff intervals to prove the stopped watcher NEVER redials
	// the suspended actor (which would auto-wake it via atenet-router).
	time.Sleep(100 * time.Millisecond)
	if got := dialCount.Load(); got != 2 {
		t.Fatalf("AgentDialer called %d times, want exactly 2 (never redial suspended actor)", got)
	}

	// Verify reconnect resumed from cursor 2 (sinceSeqs = [0, 2]).
	if got := fakeSvc.recordedSinceSeqs(); !slices.Equal(got, []int64{0, 2}) {
		t.Fatalf("StreamEvents since_seq history = %v, want [0 2]", got)
	}

	// Usage should be: input-1 GREATEST(500, 600) + seq-3 (150) = 750 tokens, 3 tool_calls.
	u, err := st.GetTaskUsage(ctx, "default", "uid-agent")
	if err != nil {
		t.Fatal(err)
	}
	if u[v1alpha1.BudgetUnitTokens] != 750 || u[v1alpha1.BudgetUnitToolCalls] != 3 {
		t.Fatalf("GetTaskUsage = %v, want tokens=750 tool_calls=3", u)
	}

	// Budget exhausted on tool_calls=3, actor suspended, BudgetSatisfied=False set while preserving WorkspaceReady.
	b, err := st.GetBudget(ctx, "default", "b-watch")
	if err != nil {
		t.Fatal(err)
	}
	if b.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("budget state = %v, want EXHAUSTED", b.GetStatus().GetState())
	}
	if actors.stateOf("default", "t-agent") != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state = %v, want SUSPENDED", actors.stateOf("default", "t-agent"))
	}
	task, err := st.GetTask(ctx, "default", "t-agent")
	if err != nil {
		t.Fatal(err)
	}
	var hasWS, hasWithin bool
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWorkspaceReady && c.GetStatus() == "True" {
			hasWS = true
		}
		if c.GetType() == v1alpha1.ConditionBudgetSatisfied && c.GetStatus() == "False" && c.GetReason() == v1alpha1.ReasonBudgetExhausted {
			hasWithin = true
		}
	}
	if !hasWS || !hasWithin {
		t.Fatalf("task conditions = %+v, want WorkspaceReady=True and BudgetSatisfied=False", task.GetStatus().GetConditions())
	}
}

func TestWatcher_NeverDialsSuspendedActorAndWakesBackoffImmediately(t *testing.T) {
	ctx := t.Context()

	t.Run("suspended actor is never dialed on start or external suspend reconnect", func(t *testing.T) {
		st := memory.NewStore()
		actors := newFakeActorClient()
		actors.setState("default", "t-susp", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
		actors.setState("default", "t-ext", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		var suspDials, extDials atomic.Int32
		extFirstDone := make(chan struct{})
		extSvc := &fakeAgentService{
			streamHandler: func(attempt int, _ *v1alpha1.StreamEventsRequest, _ grpc.ServerStreamingServer[v1alpha1.Event]) error {
				// Simulate another replica suspending t-ext while its stream drops.
				actors.setState("default", "t-ext", ateapipb.ActorState_ACTOR_STATE_SUSPENDED)
				close(extFirstDone)
				return status.Error(codes.Unavailable, "actor suspended by another replica")
			},
		}
		baseDialer := startFakeAgentServer(t, extSvc)
		dialer := func(dCtx context.Context, atespace, taskName string) (v1alpha1.AgentServiceClient, func(), error) {
			switch taskName {
			case "t-susp":
				suspDials.Add(1)
			case "t-ext":
				extDials.Add(1)
			}
			return baseDialer(dCtx, atespace, taskName)
		}

		ctrl := budget.NewController(st, nil, actors, budget.Options{
			AgentDialer:         dialer,
			WatchInitialBackoff: 10 * time.Millisecond,
			WatchMaxBackoff:     30 * time.Millisecond,
		})
		t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

		ctrl.EnsureWatchingTask(ctx, "default", "t-susp", "uid-susp", "sess-susp")
		ctrl.EnsureWatchingTask(ctx, "default", "t-ext", "uid-ext", "sess-ext")

		select {
		case <-extFirstDone:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for t-ext initial stream")
		}
		// Allow several backoff intervals to prove neither watcher dials a suspended actor.
		time.Sleep(100 * time.Millisecond)

		if got := suspDials.Load(); got != 0 {
			t.Fatalf("AgentDialer called %d times for already-suspended actor, want 0", got)
		}
		if got := extDials.Load(); got != 1 {
			t.Fatalf("AgentDialer called %d times for externally-suspended actor, want 1 (never reconnect after suspend)", got)
		}
	})

	t.Run("EnsureWatchingTask immediately wakes watcher sleeping in NotFound backoff", func(t *testing.T) {
		st := memory.NewStore()
		actors := newFakeActorClient()
		actors.setState("default", "t-wake", ateapipb.ActorState_ACTOR_STATE_RUNNING)

		attempt1Hit := make(chan struct{})
		fakeSvc := &fakeAgentService{
			streamHandler: func(attempt int, _ *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
				if attempt == 1 {
					close(attempt1Hit)
					return status.Error(codes.NotFound, "session not created yet")
				}
				if err := stream.Send(&v1alpha1.Event{
					Seq: 1,
					Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{
						InputId:   "in-wake",
						Usage:     &v1alpha1.Usage{TotalTokens: 123},
						ToolCalls: 1,
					}},
				}); err != nil {
					return err
				}
				return stream.Send(&v1alpha1.Event{
					Seq:  2,
					Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_CLOSED}},
				})
			},
		}

		// Use a 10s initial backoff so the test would time out if wakeCh did not
		// wake the sleeping watcher immediately.
		ctrl := budget.NewController(st, nil, actors, budget.Options{
			AgentDialer:         startFakeAgentServer(t, fakeSvc),
			WatchInitialBackoff: 10 * time.Second,
			WatchMaxBackoff:     10 * time.Second,
		})
		t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

		ctrl.EnsureWatchingTask(ctx, "default", "t-wake", "uid-wake", "sess-wake")
		select {
		case <-attempt1Hit:
		case <-time.After(3 * time.Second):
			t.Fatal("timed out waiting for initial NotFound attempt")
		}
		// Give watcher a moment to enter the 10s backoff sleep, then wake it via EnsureWatchingTask.
		time.Sleep(25 * time.Millisecond)
		start := time.Now()
		ctrl.EnsureWatchingTask(ctx, "default", "t-wake", "uid-wake", "sess-wake")

		waitFor(t, 2*time.Second, func() bool {
			u, err := st.GetTaskUsage(ctx, "default", "uid-wake")
			return err == nil && u[v1alpha1.BudgetUnitTokens] == 123
		}, "watcher to wake from 10s backoff and record usage")

		if elapsed := time.Since(start); elapsed >= 2*time.Second {
			t.Fatalf("watcher took %v to wake from backoff, expected immediate wakeup", elapsed)
		}
	})
}

func TestStragglerSweepAndGracefulShutdown(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()

	// Block SuspendActor briefly to prove Shutdown drains in-flight suspends
	// using context.WithoutCancel even after caller ctx cancels.
	suspendStarted := make(chan struct{}, 1)
	releaseSuspend := make(chan struct{})
	var suspendCtxErr error
	actors.onSuspend = func(sCtx context.Context, _, _ string) {
		select {
		case suspendStarted <- struct{}{}:
		default:
		}
		<-releaseSuspend
		suspendCtxErr = sCtx.Err()
	}

	ctrl := budget.NewController(st, nil, actors, budget.Options{
		SweepInterval:  20 * time.Millisecond,
		SuspendTimeout: 2 * time.Second,
	})

	if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "b-sweep", Atespace: "default"},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 100}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t-straggler", Atespace: "default", Uid: "uid-straggler"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindTaskBudgets(ctx, "default", "uid-straggler", "t-straggler", []string{"b-sweep"}); err != nil {
		t.Fatal(err)
	}
	// Exhaust budget directly in store so actor remains RUNNING (simulating a straggler).
	if _, _, err := st.UpsertTaskUsage(ctx, "default", "uid-straggler", budget.BackendAgentService, "ep-1", map[string]int64{
		v1alpha1.BudgetUnitTokens: 100,
	}); err != nil {
		t.Fatal(err)
	}
	actors.setState("default", "t-straggler", ateapipb.ActorState_ACTOR_STATE_RUNNING)

	runCtx, runCancel := context.WithCancel(ctx)
	ctrl.Start(runCtx)

	select {
	case <-suspendStarted:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for straggler sweep to start SuspendActor")
	}

	// Cancel runCtx and initiate Shutdown while SuspendActor is in flight.
	runCancel()
	shutdownDone := make(chan error, 1)
	go func() {
		shutdownDone <- ctrl.Shutdown(context.Background())
	}()

	// Shutdown must wait until the in-flight suspend finishes.
	select {
	case err := <-shutdownDone:
		t.Fatalf("Shutdown returned early before in-flight suspend completed: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releaseSuspend)
	select {
	case err := <-shutdownDone:
		if err != nil {
			t.Fatalf("Shutdown error: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Shutdown to finish")
	}

	if suspendCtxErr != nil {
		t.Fatalf("in-flight SuspendActor context was canceled despite WithoutCancel: %v", suspendCtxErr)
	}
	if actors.stateOf("default", "t-straggler") != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("straggler actor state = %v, want SUSPENDED", actors.stateOf("default", "t-straggler"))
	}
}

func TestTelemetry_LowCardinalityMetricsAndEvents(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	mp := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	otel.SetMeterProvider(mp)
	t.Cleanup(func() {
		_ = mp.Shutdown(context.Background())
		otel.SetMeterProvider(noop.NewMeterProvider())
	})

	var logBuf bytes.Buffer
	origLogger := slog.Default()
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logBuf, &slog.HandlerOptions{Level: slog.LevelInfo})))
	t.Cleanup(func() { slog.SetDefault(origLogger) })

	ctx := t.Context()
	st := memory.NewStore()
	actors := newFakeActorClient()
	actors.setState("ns-metric", "t1", ateapipb.ActorState_ACTOR_STATE_RUNNING)
	actors.suspendErr["ns-metric/t1"] = errors.New("substrate down")

	ctrl := budget.NewController(st, nil, actors)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })

	if _, err := st.CreateBudget(ctx, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "b-metric", Atespace: "ns-metric", Uid: "b-uid-m"},
		Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{v1alpha1.BudgetUnitTokens: 100}},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "ns-metric", Uid: "uid-m1"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := st.BindTaskBudgets(ctx, "ns-metric", "uid-m1", "t1", []string{"b-metric"}); err != nil {
		t.Fatal(err)
	}

	if err := ctrl.RecordAgentUsage(ctx, "ns-metric", "uid-m1", "in-1", 100, 0); err != nil {
		t.Fatal(err)
	}
	ctrl.EmitUnmeteredTaskWarning(ctx, "ns-metric", "t1", "uid-m1", []string{"b-metric"})

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		t.Fatalf("Collect metrics: %v", err)
	}

	forbiddenLabels := map[string]bool{
		"atespace":                true,
		"budget":                  true,
		"task":                    true,
		"actor_uid":               true,
		string(axattr.Atespace):   true,
		string(axattr.BudgetName): true,
		string(axattr.BudgetUID):  true,
		string(axattr.TaskName):   true,
		string(axattr.TaskUID):    true,
		string(axattr.ActorUID):   true,
	}

	var gotExhaustions, gotErrors int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			sum, ok := m.Data.(metricdata.Sum[int64])
			if !ok {
				continue
			}
			for _, dp := range sum.DataPoints {
				for _, kv := range dp.Attributes.ToSlice() {
					if forbiddenLabels[string(kv.Key)] {
						t.Fatalf("high-cardinality label %q found on metric %q", kv.Key, m.Name)
					}
				}
				switch m.Name {
				case "ax.budget.exhaustions":
					if v, ok := dp.Attributes.Value("unit"); !ok || v.AsString() != v1alpha1.BudgetUnitTokens {
						t.Errorf("ax.budget.exhaustions attrs = %v, want unit=tokens", dp.Attributes.ToSlice())
					}
					gotExhaustions += dp.Value
				case "ax.budget.enforcement.errors":
					if v, ok := dp.Attributes.Value("stage"); !ok || v.AsString() != "suspend_actor" {
						t.Errorf("ax.budget.enforcement.errors attrs = %v, want stage=suspend_actor", dp.Attributes.ToSlice())
					}
					gotErrors += dp.Value
				}
			}
		}
	}
	if gotExhaustions != 1 {
		t.Fatalf("ax.budget.exhaustions = %d, want 1", gotExhaustions)
	}
	if gotErrors != 1 {
		t.Fatalf("ax.budget.enforcement.errors = %d, want 1", gotErrors)
	}

	// Verify both structured events were emitted via telemetry.Emit.
	var seenExhausted, seenUnmetered bool
	for _, line := range bytes.Split(bytes.TrimSpace(logBuf.Bytes()), []byte("\n")) {
		var rec map[string]any
		if err := json.Unmarshal(line, &rec); err != nil {
			continue
		}
		switch rec["event"] {
		case "ax.budget.exhausted":
			seenExhausted = true
			if rec[string(axattr.BudgetName)] != "b-metric" || rec[string(axattr.BudgetUnit)] != v1alpha1.BudgetUnitTokens {
				t.Errorf("ax.budget.exhausted event = %v", rec)
			}
		case "ax.budget.unmetered_task":
			seenUnmetered = true
			if rec[string(axattr.TaskName)] != "t1" || rec[string(axattr.TaskUID)] != "uid-m1" {
				t.Errorf("ax.budget.unmetered_task event = %v", rec)
			}
		}
	}
	if !seenExhausted || !seenUnmetered {
		t.Fatalf("events seen: exhausted=%v unmetered=%v; logs:\n%s", seenExhausted, seenUnmetered, logBuf.String())
	}
}
