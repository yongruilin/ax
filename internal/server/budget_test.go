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

package server_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/lock"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock(start time.Time) *fakeClock {
	return &fakeClock{now: start.UTC()}
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

type recordingHolder struct {
	mu        sync.Mutex
	holds     []string
	releases  []string
	events    []string
	holdErr   error
	relErr    error
	onRelease func()
}

func (h *recordingHolder) Hold(_ context.Context, atespace, actorName, reason string) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.holdErr != nil {
		return h.holdErr
	}
	entry := fmt.Sprintf("%s/%s:%s", atespace, actorName, reason)
	h.holds = append(h.holds, entry)
	h.events = append(h.events, "hold:"+entry)
	return nil
}

func (h *recordingHolder) Release(_ context.Context, atespace, actorName, reason string) error {
	h.mu.Lock()
	if h.relErr != nil {
		err := h.relErr
		h.mu.Unlock()
		return err
	}
	entry := fmt.Sprintf("%s/%s:%s", atespace, actorName, reason)
	h.releases = append(h.releases, entry)
	h.events = append(h.events, "release:"+entry)
	cb := h.onRelease
	h.mu.Unlock()
	if cb != nil {
		cb()
	}
	return nil
}

func (h *recordingHolder) holdCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.holds)
}

func (h *recordingHolder) releaseCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.releases)
}

func testTaskManifest(name string) *v1alpha1.Task {
	return &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "alpine"},
		},
	}
}

func testBudgetManifest(name, taskName string, limit time.Duration) *v1alpha1.Budget {
	return &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{
				Task: &v1alpha1.TaskTarget{Name: taskName},
			},
			Limits: &v1alpha1.BudgetLimits{
				ActiveDuration: durationpb.New(limit),
			},
		},
	}
}

func findCondition(conds []*v1alpha1.Condition, condType string) *v1alpha1.Condition {
	for _, c := range conds {
		if c.GetType() == condType {
			return c
		}
	}
	return nil
}

func startTestGRPC(t *testing.T, srv *server.Server) (v1alpha1.AXClient, v1alpha1.UsageServiceClient) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	httpSrv := &http.Server{Handler: srv.Handler()}
	httpSrv.Protocols = new(http.Protocols)
	httpSrv.Protocols.SetHTTP1(true)
	httpSrv.Protocols.SetUnencryptedHTTP2(true)
	go func() { _ = httpSrv.Serve(ln) }()
	t.Cleanup(func() { _ = httpSrv.Close() })

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return v1alpha1.NewAXClient(conn), v1alpha1.NewUsageServiceClient(conn)
}

func TestServer_BudgetCRUDAndValidation(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))
	axClient, _ := startTestGRPC(t, srv)

	// Validation rejects missing limits and negative durations.
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "bad-no-limits"},
			Spec: &v1alpha1.BudgetSpec{
				Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "t1"}},
				Limits: &v1alpha1.BudgetLimits{},
			},
		},
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateBudget(no limits) = %v, want InvalidArgument", err)
	}

	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("bad-neg", "t1", -5*time.Second),
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("CreateBudget(negative duration) = %v, want InvalidArgument", err)
	}

	// Session target is valid in schema but Unimplemented in v0.5 P0.
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "session-budget"},
			Spec: &v1alpha1.BudgetSpec{
				Target: &v1alpha1.BudgetTarget{Session: &v1alpha1.SessionTarget{Id: "sess-1"}},
				Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(10 * time.Second)},
			},
		},
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("CreateBudget(session target) = %v, want Unimplemented", err)
	}

	// Create clears client-supplied status and metadata.uid.
	in := testBudgetManifest("b1", "task-1", 10*time.Second)
	in.Metadata.Uid = "client-spoofed-uid"
	in.Status = &v1alpha1.BudgetStatus{State: v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED, Version: 99}
	created, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: in})
	if err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if created.GetMetadata().GetUid() == "" || created.GetMetadata().GetUid() == "client-spoofed-uid" {
		t.Fatalf("unexpected server-assigned uid: %q", created.GetMetadata().GetUid())
	}
	if created.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("state = %v, want ACTIVE", created.GetStatus().GetState())
	}
	if created.GetStatus().GetVersion() != 1 {
		t.Fatalf("version = %d, want 1", created.GetStatus().GetVersion())
	}

	// Duplicate budget name -> AlreadyExists.
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b1", "task-other", 10*time.Second),
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate CreateBudget = %v, want AlreadyExists", err)
	}

	// Conflicting target task -> AlreadyExists.
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b2", "task-1", 20*time.Second),
	}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("conflicting target CreateBudget = %v, want AlreadyExists", err)
	}

	// Create a second budget for another task and test ListBudgets pagination.
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b2", "task-2", 20*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget(b2): %v", err)
	}

	page1, err := axClient.ListBudgets(ctx, &v1alpha1.ListBudgetsRequest{Atespace: "default", PageSize: 1})
	if err != nil || len(page1.GetBudgets()) != 1 || page1.GetNextPageToken() == "" {
		t.Fatalf("ListBudgets page 1 = (%d items, next=%q, err=%v)", len(page1.GetBudgets()), page1.GetNextPageToken(), err)
	}
	page2, err := axClient.ListBudgets(ctx, &v1alpha1.ListBudgetsRequest{Atespace: "default", PageSize: 1, PageToken: page1.GetNextPageToken()})
	if err != nil || len(page2.GetBudgets()) != 1 || page2.GetNextPageToken() != "" {
		t.Fatalf("ListBudgets page 2 = (%d items, next=%q, err=%v)", len(page2.GetBudgets()), page2.GetNextPageToken(), err)
	}

	// Reject spec.target mutation on UpdateBudget.
	mutated := testBudgetManifest("b1", "task-other", 30*time.Second)
	if _, err := axClient.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: mutated}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("UpdateBudget(changed target) = %v, want InvalidArgument", err)
	}

	// CAS mismatch on expected_version -> Aborted.
	if _, err := axClient.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget:          testBudgetManifest("b1", "task-1", 30*time.Second),
		ExpectedVersion: 99,
	}); status.Code(err) != codes.Aborted {
		t.Fatalf("UpdateBudget(wrong version) = %v, want Aborted", err)
	}

	// Valid CAS update succeeds and bumps version.
	updated, err := axClient.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget:          testBudgetManifest("b1", "task-1", 30*time.Second),
		ExpectedVersion: 1,
	})
	if err != nil {
		t.Fatalf("UpdateBudget(valid CAS): %v", err)
	}
	if updated.GetStatus().GetVersion() != 2 || updated.GetSpec().GetLimits().GetActiveDuration().AsDuration() != 30*time.Second {
		t.Fatalf("updated = version %d limit %v, want version 2 limit 30s", updated.GetStatus().GetVersion(), updated.GetSpec().GetLimits().GetActiveDuration().AsDuration())
	}

	// DeleteBudget removes it; second delete returns NotFound.
	if _, err := axClient.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "b1"}); err != nil {
		t.Fatalf("DeleteBudget: %v", err)
	}
	if _, err := axClient.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "b1"}); status.Code(err) != codes.NotFound {
		t.Fatalf("second DeleteBudget = %v, want NotFound", err)
	}
}

func TestServer_BudgetPinningBothOrdersAndZeroLimit(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	// Order A: Task first -> CreateBudget pins immediately.
	taskA, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("task-a")})
	if err != nil {
		t.Fatalf("CreateTask(task-a): %v", err)
	}
	budgetA, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: testBudgetManifest("budget-a", "task-a", 10*time.Second)})
	if err != nil {
		t.Fatalf("CreateBudget(budget-a): %v", err)
	}
	if budgetA.GetStatus().GetTargetUid() != taskA.GetMetadata().GetUid() {
		t.Fatalf("budget-a target_uid = %q, want %q", budgetA.GetStatus().GetTargetUid(), taskA.GetMetadata().GetUid())
	}
	if cond := findCondition(budgetA.GetStatus().GetConditions(), v1alpha1.BudgetConditionBound); cond == nil || cond.GetStatus() != "True" {
		t.Fatalf("budget-a Bound condition = %v, want True", cond)
	}

	// Order B: Budget first (PendingTarget) -> CreateTask pins atomically.
	budgetB, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: testBudgetManifest("budget-b", "task-b", 0)})
	if err != nil {
		t.Fatalf("CreateBudget(budget-b): %v", err)
	}
	if budgetB.GetStatus().GetTargetUid() != "" {
		t.Fatalf("budget-b before task create should be unpinned, got %q", budgetB.GetStatus().GetTargetUid())
	}
	if cond := findCondition(budgetB.GetStatus().GetConditions(), v1alpha1.BudgetConditionBound); cond == nil || cond.GetReason() != v1alpha1.BudgetReasonPendingTarget {
		t.Fatalf("budget-b Bound condition = %v, want PendingTarget", cond)
	}

	taskB, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("task-b")})
	if err != nil {
		t.Fatalf("CreateTask(task-b): %v", err)
	}
	gotB, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "budget-b"})
	if err != nil {
		t.Fatalf("GetBudget(budget-b): %v", err)
	}
	if gotB.GetStatus().GetTargetUid() != taskB.GetMetadata().GetUid() {
		t.Fatalf("budget-b target_uid = %q, want %q", gotB.GetStatus().GetTargetUid(), taskB.GetMetadata().GetUid())
	}

	// Resuming task-b with a 0s budget must fail closed and exhaust the budget.
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "task-b"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeTask(task-b with 0s budget) = %v, want FailedPrecondition", err)
	}
	gotB, err = srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "budget-b"})
	if err != nil {
		t.Fatalf("GetBudget(budget-b after resume): %v", err)
	}
	if gotB.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("budget-b state = %v, want EXHAUSTED", gotB.GetStatus().GetState())
	}

	// Order A with 0s budget on an already-existing task exhausts immediately on CreateBudget.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("task-zero")}); err != nil {
		t.Fatalf("CreateTask(task-zero): %v", err)
	}
	budgetZero, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: testBudgetManifest("budget-zero", "task-zero", 0)})
	if err != nil {
		t.Fatalf("CreateBudget(budget-zero): %v", err)
	}
	if budgetZero.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("budget-zero state = %v, want EXHAUSTED", budgetZero.GetStatus().GetState())
	}
}

func TestServer_ActiveOnlyUsageAndLiveOverlay(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 7, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))
	axClient, usageClient := startTestGRPC(t, srv)

	// Budgeted task + unbudgeted task sharing a session.
	task1 := testTaskManifest("budgeted")
	task1.Spec.SessionId = "shared-sess"
	created1, err := axClient.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task1})
	if err != nil {
		t.Fatalf("CreateTask(budgeted): %v", err)
	}
	if _, err := axClient.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-live", "budgeted", 30*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}

	task2 := testTaskManifest("unbudgeted")
	task2.Spec.SessionId = "shared-sess"
	created2, err := axClient.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task2})
	if err != nil {
		t.Fatalf("CreateTask(unbudgeted): %v", err)
	}

	// Before resume: 0s usage, ActiveSince nil.
	uResp, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
		Key: &v1alpha1.UsageKey{Atespace: "default", ActorUid: created1.GetStatus().GetActorUid()},
	})
	if err != nil {
		t.Fatalf("GetUsage before resume: %v", err)
	}
	if uResp.GetUsage().GetEffectiveActive().AsDuration() != 0 || uResp.GetUsage().GetActiveSince() != nil {
		t.Fatalf("usage before resume = %v, want 0s inactive", uResp.GetUsage())
	}

	// Resume both tasks and advance 3s.
	if _, err := axClient.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "budgeted"}); err != nil {
		t.Fatalf("ResumeTask(budgeted): %v", err)
	}
	if _, err := axClient.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "unbudgeted"}); err != nil {
		t.Fatalf("ResumeTask(unbudgeted): %v", err)
	}
	clk.Advance(3 * time.Second)

	// GetBudget and ListBudgets overlay live usage (3s).
	bGot, err := axClient.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-live"})
	if err != nil {
		t.Fatalf("GetBudget: %v", err)
	}
	if got := bGot.GetStatus().GetUsage().GetActiveDuration().AsDuration(); got != 3*time.Second {
		t.Fatalf("GetBudget live usage = %v, want 3s", got)
	}
	listResp, err := axClient.ListBudgets(ctx, &v1alpha1.ListBudgetsRequest{Atespace: "default"})
	if err != nil || len(listResp.GetBudgets()) != 1 {
		t.Fatalf("ListBudgets = (%v, %v)", listResp, err)
	}
	if got := listResp.GetBudgets()[0].GetStatus().GetUsage().GetActiveDuration().AsDuration(); got != 3*time.Second {
		t.Fatalf("ListBudgets live usage = %v, want 3s", got)
	}

	// Unbudgeted task tracks 3s via UsageService directly; session tracks 6s (2 active actors).
	u2, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
		Key: &v1alpha1.UsageKey{Atespace: "default", ActorUid: created2.GetStatus().GetActorUid()},
	})
	if err != nil {
		t.Fatalf("GetUsage(unbudgeted): %v", err)
	}
	if u2.GetUsage().GetEffectiveActive().AsDuration() != 3*time.Second || u2.GetUsage().GetActiveSince() == nil {
		t.Fatalf("unbudgeted usage = %v, want 3s active", u2.GetUsage())
	}
	sessUsage, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
		Key: &v1alpha1.UsageKey{Atespace: "default", SessionId: "shared-sess"},
	})
	if err != nil {
		t.Fatalf("GetUsage(session): %v", err)
	}
	if sessUsage.GetUsage().GetEffectiveActive().AsDuration() != 6*time.Second || sessUsage.GetUsage().GetActiveActors() != 2 {
		t.Fatalf("session usage = %v, want 6s / 2 active actors", sessUsage.GetUsage())
	}

	// Suspend budgeted task and advance clock 10s: clock must freeze at 3s.
	if _, err := axClient.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: "default", Name: "budgeted"}); err != nil {
		t.Fatalf("SuspendTask(budgeted): %v", err)
	}
	clk.Advance(10 * time.Second)
	u1AfterSuspend, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
		Key: &v1alpha1.UsageKey{Atespace: "default", ActorUid: created1.GetStatus().GetActorUid()},
	})
	if err != nil {
		t.Fatalf("GetUsage after suspend: %v", err)
	}
	if u1AfterSuspend.GetUsage().GetEffectiveActive().AsDuration() != 3*time.Second || u1AfterSuspend.GetUsage().GetActiveSince() != nil {
		t.Fatalf("suspended task usage = %v, want frozen 3s inactive", u1AfterSuspend.GetUsage())
	}
}

func TestServer_AutoExhaustionFailClosedTopUpNoAutoResume(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 7, 10, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	sub := substratetest.NewServer(t)
	collector := usage.NewLocalCollector(st)
	holder := &recordingHolder{}
	ctrl := budget.NewController(st, locker, collector, sub.Client(), budget.Options{
		ExpiryInterval:    20 * time.Millisecond,
		ReconcileInterval: time.Hour,
		Holder:            holder,
		Clock:             clk.Now,
	})
	ctrl.Start(ctx)
	t.Cleanup(func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = ctrl.Shutdown(shutdownCtx)
	})

	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{
		Locker:           locker,
		UsageCollector:   collector,
		BudgetController: ctrl,
	})

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-auto")}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-auto", "t-auto", 10*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-auto"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}

	// Advance past 10s limit (11s) and wake expiry loop.
	clk.Advance(11 * time.Second)
	ctrl.TriggerExpiry()

	// Wait until budget transitions to EXHAUSTED and actor is suspended.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		b, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-auto"})
		if err == nil && b.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	bGot, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-auto"})
	if err != nil {
		t.Fatalf("GetBudget: %v", err)
	}
	if bGot.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("budget state = %v, want EXHAUSTED", bGot.GetStatus().GetState())
	}
	if holder.holdCount() < 1 {
		t.Fatalf("expected ActorHolder.Hold to be called on exhaustion")
	}

	taskGot, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-auto"})
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if taskGot.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("task state = %v, want SUSPENDED", taskGot.GetStatus().GetState())
	}
	wbCond := findCondition(taskGot.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget)
	if wbCond == nil || wbCond.GetStatus() != "False" || wbCond.GetReason() != v1alpha1.ReasonBudgetExhausted {
		t.Fatalf("WithinBudget condition = %v, want False/BudgetExhausted", wbCond)
	}

	// Fail-closed resume while exhausted names budget, usage, and limit.
	_, err = srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-auto"})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeTask while exhausted = %v, want FailedPrecondition", err)
	}
	if !strings.Contains(err.Error(), "b-auto") || !strings.Contains(err.Error(), "10s") {
		t.Fatalf("ResumeTask error = %q, want mention of budget name and limit", err.Error())
	}

	// Overshoot-safe top-up (10.5s <= 11s usage): stays EXHAUSTED.
	partial, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-auto", "t-auto", 10500*time.Millisecond),
	})
	if err != nil {
		t.Fatalf("UpdateBudget(partial): %v", err)
	}
	if partial.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("partial top-up state = %v, want EXHAUSTED", partial.GetStatus().GetState())
	}

	// Full top-up (30s > 11s usage): flips ACTIVE, clears WithinBudget,
	// does NOT auto-resume, does NOT call Holder.Release!
	releasesBeforeTopUp := holder.releaseCount()
	toppedUp, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-auto", "t-auto", 30*time.Second),
	})
	if err != nil {
		t.Fatalf("UpdateBudget(30s): %v", err)
	}
	if toppedUp.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("topped-up state = %v, want ACTIVE", toppedUp.GetStatus().GetState())
	}
	if holder.releaseCount() != releasesBeforeTopUp {
		t.Fatalf("top-up must NOT call ActorHolder.Release (got %d, want %d)", holder.releaseCount(), releasesBeforeTopUp)
	}
	taskAfterTopUp, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-auto"})
	if err != nil {
		t.Fatalf("GetTask after top-up: %v", err)
	}
	if taskAfterTopUp.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("task state after top-up = %v, want SUSPENDED (no auto-resume)", taskAfterTopUp.GetStatus().GetState())
	}
	if cond := findCondition(taskAfterTopUp.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget); cond != nil {
		t.Fatalf("expected WithinBudget condition cleared on top-up, got %v", cond)
	}

	// Explicit ResumeTask now releases hold and transitions task to RUNNING.
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-auto"})
	if err != nil {
		t.Fatalf("ResumeTask after top-up: %v", err)
	}
	if resumed.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("resumed task state = %v, want RUNNING", resumed.GetStatus().GetState())
	}
	if holder.releaseCount() != releasesBeforeTopUp+1 {
		t.Fatalf("expected ActorHolder.Release on ResumeTask (got %d, want %d)", holder.releaseCount(), releasesBeforeTopUp+1)
	}
}

func TestServer_TightenZeroExhaustAndCrashSafeDeleteBudgetUnbrick(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 7, 20, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	sub := substratetest.NewServer(t)
	collector := usage.NewLocalCollector(st)
	holder := &recordingHolder{}
	ctrl := budget.NewController(st, locker, collector, sub.Client(), budget.Options{
		Holder: holder,
		Clock:  clk.Now,
	})
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{
		Locker:           locker,
		UsageCollector:   collector,
		BudgetController: ctrl,
	})

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-tight")}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-tight", "t-tight", 30*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-tight"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	clk.Advance(4 * time.Second)

	// Tighten to 0s -> immediately exhausts and suspends the running task.
	tightened, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-tight", "t-tight", 0),
	})
	if err != nil {
		t.Fatalf("UpdateBudget(0s): %v", err)
	}
	if tightened.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("tightened state = %v, want EXHAUSTED", tightened.GetStatus().GetState())
	}
	taskGot, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-tight"})
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if taskGot.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("task state after 0s tighten = %v, want SUSPENDED", taskGot.GetStatus().GetState())
	}

	// Crash-safety: if Holder.Release fails, DeleteBudget fails and keeps the budget row.
	holder.mu.Lock()
	holder.relErr = errors.New("simulated hold release failure")
	holder.mu.Unlock()
	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "b-tight"}); status.Code(err) != codes.Internal {
		t.Fatalf("DeleteBudget(release failure) = %v, want Internal", err)
	}
	if _, err := st.GetBudget(ctx, "default", "b-tight"); err != nil {
		t.Fatalf("budget must still exist after failed Release: %v", err)
	}

	// Verify Holder.Release runs BEFORE store.DeleteBudget removes the row.
	var budgetExistedDuringRelease bool
	holder.mu.Lock()
	holder.relErr = nil
	holder.onRelease = func() {
		_, getErr := st.GetBudget(ctx, "default", "b-tight")
		budgetExistedDuringRelease = (getErr == nil)
	}
	holder.mu.Unlock()

	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "b-tight"}); err != nil {
		t.Fatalf("DeleteBudget: %v", err)
	}
	if !budgetExistedDuringRelease {
		t.Fatalf("expected budget row to still exist while Holder.Release ran (crash-safe unbrick order)")
	}
	taskAfterDelete, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-tight"})
	if err != nil {
		t.Fatalf("GetTask after DeleteBudget: %v", err)
	}
	if cond := findCondition(taskAfterDelete.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget); cond != nil {
		t.Fatalf("expected WithinBudget condition cleared on DeleteBudget, got %v", cond)
	}

	// Task is now unbricked and resumes cleanly.
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-tight"})
	if err != nil {
		t.Fatalf("ResumeTask after DeleteBudget: %v", err)
	}
	if resumed.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("resumed state = %v, want RUNNING", resumed.GetStatus().GetState())
	}
}

func TestServer_DeleteTaskFreezesBudgetAndIsolatesRecreatedTask(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 7, 30, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	task1, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-recreate")})
	if err != nil {
		t.Fatalf("CreateTask #1: %v", err)
	}
	uid1 := task1.GetMetadata().GetUid()
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-old", "t-recreate", 30*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget(b-old): %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-recreate"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	clk.Advance(4 * time.Second)

	// Delete task -> budget freezes INACTIVE with TargetDeleted and preserves uid1.
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: "default", Name: "t-recreate"}); err != nil {
		t.Fatalf("DeleteTask: %v", err)
	}
	clk.Advance(20 * time.Second)

	frozen, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-old"})
	if err != nil {
		t.Fatalf("GetBudget(b-old): %v", err)
	}
	if frozen.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		t.Fatalf("frozen state = %v, want INACTIVE", frozen.GetStatus().GetState())
	}
	if frozen.GetStatus().GetTargetUid() != uid1 {
		t.Fatalf("frozen target_uid = %q, want %q", frozen.GetStatus().GetTargetUid(), uid1)
	}
	if got := frozen.GetStatus().GetUsage().GetActiveDuration().AsDuration(); got != 4*time.Second {
		t.Fatalf("frozen usage = %v, want 4s", got)
	}
	if cond := findCondition(frozen.GetStatus().GetConditions(), v1alpha1.BudgetConditionBound); cond == nil || cond.GetReason() != v1alpha1.BudgetReasonTargetDeleted {
		t.Fatalf("frozen Bound condition = %v, want TargetDeleted", cond)
	}

	// INACTIVE budget cannot be updated.
	if _, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-old", "t-recreate", 60*time.Second),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("UpdateBudget(INACTIVE) = %v, want FailedPrecondition", err)
	}

	// Recreate task with the same name -> fresh UID; give actor a fresh UID too.
	task2, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-recreate")})
	if err != nil {
		t.Fatalf("CreateTask #2: %v", err)
	}
	uid2 := task2.GetMetadata().GetUid()
	if uid2 == uid1 {
		t.Fatalf("expected recreated task to get a fresh UID")
	}

	// Old budget stays INACTIVE and still points to uid1.
	oldAgain, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-old"})
	if err != nil {
		t.Fatalf("GetBudget(b-old after recreate): %v", err)
	}
	if oldAgain.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE || oldAgain.GetStatus().GetTargetUid() != uid1 {
		t.Fatalf("old budget mutated after recreate: state=%v uid=%q", oldAgain.GetStatus().GetState(), oldAgain.GetStatus().GetTargetUid())
	}

	// A new active budget can attach cleanly to the recreated task.
	newBudget, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-new", "t-recreate", 10*time.Second),
	})
	if err != nil {
		t.Fatalf("CreateBudget(b-new): %v", err)
	}
	if newBudget.GetStatus().GetTargetUid() != uid2 {
		t.Fatalf("b-new target_uid = %q, want %q", newBudget.GetStatus().GetTargetUid(), uid2)
	}
}

type failOpenWindowStore struct {
	store.Store
	failOpen bool
}

func (f *failOpenWindowStore) OpenActiveWindow(ctx context.Context, atespace, actorUID, taskName, taskUID, sessionID string) (*store.ActiveWindow, error) {
	if f.failOpen {
		return nil, errors.New("simulated open window failure")
	}
	return f.Store.OpenActiveWindow(ctx, atespace, actorUID, taskName, taskUID, sessionID)
}

func TestServer_ResumeRollsBackWhenOpenActiveWindowFails(t *testing.T) {
	ctx := t.Context()
	st := &failOpenWindowStore{Store: memory.NewStore(), failOpen: true}
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-rollback")}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-rollback"}); err == nil {
		t.Fatalf("expected ResumeTask to fail when OpenActiveWindow fails")
	}
	actor, ok := sub.Actor("default", "t-rollback")
	if !ok {
		t.Fatalf("expected actor to still exist")
	}
	if actor.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state after rollback = %v, want SUSPENDED", actor.GetStatus().GetState())
	}
}

func TestServer_CreateBudgetOpensWindowForAlreadyRunningTask(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 7, 40, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	// Create and resume task BEFORE creating any budget.
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-running")}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-running"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	// Close the active window artificially to verify CreateBudget re-opens it for RUNNING actors.
	actor, _ := sub.Actor("default", "t-running")
	if _, err := st.CloseActiveWindow(ctx, "default", actor.GetMetadata().GetUid()); err != nil {
		t.Fatalf("CloseActiveWindow: %v", err)
	}

	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-running", "t-running", 20*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	clk.Advance(5 * time.Second)

	got, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-running"})
	if err != nil {
		t.Fatalf("GetBudget: %v", err)
	}
	if got.GetStatus().GetUsage().GetActiveDuration().AsDuration() != 5*time.Second {
		t.Fatalf("live usage = %v, want 5s", got.GetStatus().GetUsage().GetActiveDuration().AsDuration())
	}
}

// lockOrderChecker wraps lock.Locker and checks that no goroutine ever acquires
// a "budget" lock while already holding a "task" lock.
type lockOrderChecker struct {
	lock.Locker
	mu        sync.Mutex
	heldTasks int
	violation string
}

func (c *lockOrderChecker) Lock(ctx context.Context, kind, atespace, name string) (func(), error) {
	if kind == "budget" {
		c.mu.Lock()
		if c.heldTasks > 0 && c.violation == "" {
			c.violation = fmt.Sprintf("acquired budget lock %s/%s while %d task lock(s) held", atespace, name, c.heldTasks)
		}
		c.mu.Unlock()
	}
	unlock, err := c.Locker.Lock(ctx, kind, atespace, name)
	if err != nil {
		return nil, err
	}
	if kind == "task" {
		c.mu.Lock()
		c.heldTasks++
		c.mu.Unlock()
		return func() {
			c.mu.Lock()
			c.heldTasks--
			c.mu.Unlock()
			unlock()
		}, nil
	}
	return unlock, nil
}

func TestServer_LockOrderAndConcurrency(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	checker := &lockOrderChecker{Locker: lock.NewMemoryLocker()}
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{Locker: checker})

	// Exercise sequential calls under strict lock-order assertion (single-task
	// heldTasks counter is exact when sequential).
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-ord")}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-ord", "t-ord", 20*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-ord"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	if _, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-ord", "t-ord", 40*time.Second),
	}); err != nil {
		t.Fatalf("UpdateBudget: %v", err)
	}
	if _, err := srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: "default", Name: "t-ord"}); err != nil {
		t.Fatalf("SuspendTask: %v", err)
	}
	if _, err := srv.DeleteBudget(ctx, &v1alpha1.DeleteBudgetRequest{Atespace: "default", Name: "b-ord"}); err != nil {
		t.Fatalf("DeleteBudget: %v", err)
	}
	if _, err := srv.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: "default", Name: "t-ord"}); err != nil {
		t.Fatalf("DeleteTask: %v", err)
	}
	if checker.violation != "" {
		t.Fatalf("lock order violation: %s", checker.violation)
	}

	// Concurrent stress test under -race (no deadlocks across Resume/Suspend/Update/Get).
	srvConc := server.NewServer(memory.NewStore(), newTestTaskManager(substratetest.NewServer(t)))
	if _, err := srvConc.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-conc")}); err != nil {
		t.Fatalf("CreateTask(t-conc): %v", err)
	}
	if _, err := srvConc.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-conc", "t-conc", 60*time.Second),
	}); err != nil {
		t.Fatalf("CreateBudget(b-conc): %v", err)
	}

	concCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for i := range 6 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			for j := range 5 {
				switch (idx + j) % 4 {
				case 0:
					_, _ = srvConc.ResumeTask(concCtx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-conc"})
				case 1:
					_, _ = srvConc.SuspendTask(concCtx, &v1alpha1.SuspendTaskRequest{Atespace: "default", Name: "t-conc"})
				case 2:
					_, _ = srvConc.UpdateBudget(concCtx, &v1alpha1.UpdateBudgetRequest{
						Budget: testBudgetManifest("b-conc", "t-conc", time.Duration(30+idx+j)*time.Second),
					})
				case 3:
					_, _ = srvConc.GetBudget(concCtx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-conc"})
				}
			}
		}(i)
	}
	wg.Wait()
}

type hookTaskLockLocker struct {
	lock.Locker
	onTaskLock func()
}

func (h *hookTaskLockLocker) Lock(ctx context.Context, kind, atespace, name string) (func(), error) {
	if kind == "task" && h.onTaskLock != nil {
		fn := h.onTaskLock
		h.onTaskLock = nil
		fn()
	}
	return h.Locker.Lock(ctx, kind, atespace, name)
}

func TestServer_CreateBudgetHandlesConcurrentDeleteTaskFreeze(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	locker := &hookTaskLockLocker{Locker: lock.NewMemoryLocker()}
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{Locker: locker})

	task, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-race")})
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// Simulate a concurrent DeleteTask freezing the newly-pinned budget to
	// INACTIVE between CreateBudgetAndPin and Lock("task"). Even with a 0s limit,
	// CreateBudget must return the fresh INACTIVE budget cleanly without error.
	locker.onTaskLock = func() {
		_, _ = st.FreezeTaskBudgetsOnDelete(ctx, "default", "t-race", task.GetMetadata().GetUid(), "")
	}

	got, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-race", "t-race", 0),
	})
	if err != nil {
		t.Fatalf("CreateBudget during concurrent DeleteTask freeze = %v, want nil", err)
	}
	if got.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_INACTIVE {
		t.Fatalf("returned budget state = %v, want INACTIVE", got.GetStatus().GetState())
	}
}

type unsupportedDimensionCollector struct {
	usage.Collector
}

func (u *unsupportedDimensionCollector) SupportsDimension(string) bool { return false }

func TestServer_UnsupportedDimensionFailsFastWithFailedPrecondition(t *testing.T) {
	ctx := t.Context()
	st := memory.NewStore()
	sub := substratetest.NewServer(t)
	col := &unsupportedDimensionCollector{Collector: usage.NewLocalCollector(st)}
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{UsageCollector: col})

	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{
		Budget: testBudgetManifest("b-unsupported", "t-1", 10*time.Second),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("CreateBudget(unsupported dimension) = %v, want FailedPrecondition", err)
	}
	if _, err := st.GetBudget(ctx, "default", "b-unsupported"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("failed CreateBudget must not persist row, got err=%v", err)
	}

	// Pre-seed a budget directly in store, then verify UpdateBudget also fails fast.
	if _, _, err := st.CreateBudgetAndPin(ctx, testBudgetManifest("b-existing", "t-1", 10*time.Second)); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{
		Budget: testBudgetManifest("b-existing", "t-1", 20*time.Second),
	}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("UpdateBudget(unsupported dimension) = %v, want FailedPrecondition", err)
	}
}

func TestServer_SoftWarningCreateTopUpResetAndSpecEdit(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 13, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	sub := substratetest.NewServer(t)
	collector := usage.NewLocalCollector(st)
	ctrl := budget.NewController(st, locker, collector, sub.Client(), budget.Options{Clock: clk.Now})
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{
		Locker:           locker,
		UsageCollector:   collector,
		BudgetController: ctrl,
	})

	// Create and run task for 6s before attaching a 10s budget with warnAtPercent: [50, 80].
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-warn-srv")}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-warn-srv"}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(6 * time.Second)

	bIn := testBudgetManifest("b-warn-srv", "t-warn-srv", 10*time.Second)
	bIn.Spec.WarnAtPercent = []int32{50, 80}
	created, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: bIn})
	if err != nil {
		t.Fatalf("CreateBudget: %v", err)
	}
	if created.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_WARNING {
		t.Fatalf("CreateBudget on 60%%-used task state = %v, want WARNING", created.GetStatus().GetState())
	}
	if cond := findCondition(created.GetStatus().GetConditions(), v1alpha1.BudgetConditionWithinLimits); cond == nil || cond.GetStatus() != "True" || cond.GetReason() != v1alpha1.BudgetReasonWarning {
		t.Fatalf("WithinLimits condition = %+v, want True/Warning", cond)
	}
	if wp, err := st.GetBudgetWarnedPercent(ctx, "default", "b-warn-srv"); err != nil || wp != 50 {
		t.Fatalf("warned_percent = (%d, %v), want 50", wp, err)
	}

	// Top-up to 30s (6s/30s = 20% < 50%): flips WARNING -> ACTIVE and resets warned_percent = 0.
	bTopUp := testBudgetManifest("b-warn-srv", "t-warn-srv", 30*time.Second)
	bTopUp.Spec.WarnAtPercent = []int32{50, 80}
	afterTopUp, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bTopUp})
	if err != nil {
		t.Fatalf("UpdateBudget(30s): %v", err)
	}
	if afterTopUp.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("state after top-up = %v, want ACTIVE", afterTopUp.GetStatus().GetState())
	}
	if wp, err := st.GetBudgetWarnedPercent(ctx, "default", "b-warn-srv"); err != nil || wp != 0 {
		t.Fatalf("warned_percent after top-up = (%d, %v), want 0", wp, err)
	}

	// Lower warnAtPercent to [20, 80] without changing limit (6s/30s = 20%): flips ACTIVE -> WARNING.
	bEdit := testBudgetManifest("b-warn-srv", "t-warn-srv", 30*time.Second)
	bEdit.Spec.WarnAtPercent = []int32{20, 80}
	afterEdit, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bEdit})
	if err != nil {
		t.Fatalf("UpdateBudget(warnAt=[20,80]): %v", err)
	}
	if afterEdit.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_WARNING {
		t.Fatalf("state after lowering threshold = %v, want WARNING", afterEdit.GetStatus().GetState())
	}

	// Remove warnAtPercent while in WARNING -> flips back to ACTIVE.
	bNoWarn := testBudgetManifest("b-warn-srv", "t-warn-srv", 30*time.Second)
	afterClear, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bNoWarn})
	if err != nil {
		t.Fatalf("UpdateBudget(clear warnAt): %v", err)
	}
	if afterClear.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("state after clearing warnAtPercent = %v, want ACTIVE", afterClear.GetStatus().GetState())
	}

	// Exhaust at 10s (advance 4.5s -> 10.5s total), then top up to 12s (87.5%) with [20, 80, 90]:
	// lands in WARNING with warned_percent=80 (re-arming 90%).
	clk.Advance(4500 * time.Millisecond)
	bExhaust := testBudgetManifest("b-warn-srv", "t-warn-srv", 10*time.Second)
	bExhaust.Spec.WarnAtPercent = []int32{20, 80, 90}
	ex, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bExhaust})
	if err != nil || ex.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("exhaust update = (%+v, %v), want EXHAUSTED", ex.GetStatus(), err)
	}
	bTop12 := testBudgetManifest("b-warn-srv", "t-warn-srv", 12*time.Second)
	bTop12.Spec.WarnAtPercent = []int32{20, 80, 90}
	top12, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bTop12})
	if err != nil {
		t.Fatalf("UpdateBudget(12s): %v", err)
	}
	if top12.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_WARNING {
		t.Fatalf("state after 10.5s/12s top-up = %v, want WARNING", top12.GetStatus().GetState())
	}
	if wp, err := st.GetBudgetWarnedPercent(ctx, "default", "b-warn-srv"); err != nil || wp != 80 {
		t.Fatalf("warned_percent after 10.5s/12s top-up = (%d, %v), want 80", wp, err)
	}
}

func TestServer_WarnOnlyNonBlockingResumeAndActionTransitions(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 14, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	sub := substratetest.NewServer(t)
	collector := usage.NewLocalCollector(st)
	holder := &recordingHolder{}
	ctrl := budget.NewController(st, locker, collector, sub.Client(), budget.Options{
		Holder: holder,
		Clock:  clk.Now,
	})
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{
		Locker:           locker,
		UsageCollector:   collector,
		BudgetController: ctrl,
	})

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-wo")}); err != nil {
		t.Fatal(err)
	}
	// 1. Create 0s WarnOnly budget -> exhausts immediately without blocking ResumeTask or calling Hold.
	bZeroWO := testBudgetManifest("b-wo", "t-wo", 0)
	bZeroWO.Spec.Action = v1alpha1.BudgetActionWarnOnly
	created, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: bZeroWO})
	if err != nil {
		t.Fatalf("CreateBudget(0s WarnOnly): %v", err)
	}
	if created.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("state = %v, want EXHAUSTED", created.GetStatus().GetState())
	}
	if holder.holdCount() != 0 {
		t.Fatalf("WarnOnly must not hold actor, got %d holds", holder.holdCount())
	}

	// ResumeTask MUST SUCCEED while WarnOnly budget is EXHAUSTED!
	resumed, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-wo"})
	if err != nil {
		t.Fatalf("ResumeTask with EXHAUSTED WarnOnly budget failed: %v", err)
	}
	if resumed.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("task state = %v, want RUNNING", resumed.GetStatus().GetState())
	}
	if cond := findCondition(resumed.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget); cond != nil {
		t.Fatalf("WarnOnly must not set WithinBudget on task: %+v", cond)
	}

	// Advance 5s and verify live usage ticks past 0s while EXHAUSTED.
	clk.Advance(5 * time.Second)
	gotLive, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-wo"})
	if err != nil || gotLive.GetStatus().GetUsage().GetActiveDuration().AsDuration() != 5*time.Second {
		t.Fatalf("GetBudget(WarnOnly running) = (%v, %v), want 5s", gotLive.GetStatus().GetUsage(), err)
	}

	// 2. Escalate WarnOnly -> Suspend on an already-EXHAUSTED budget (newLimit 4s <= 5s usage):
	// MUST immediately hold, suspend, close window, set WithinBudget=False, and block ResumeTask!
	bEscalate := testBudgetManifest("b-wo", "t-wo", 4*time.Second)
	bEscalate.Spec.Action = v1alpha1.BudgetActionSuspend
	escalated, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bEscalate})
	if err != nil {
		t.Fatalf("UpdateBudget(WarnOnly->Suspend): %v", err)
	}
	if escalated.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("escalated state = %v, want EXHAUSTED", escalated.GetStatus().GetState())
	}
	if holder.holdCount() != 1 {
		t.Fatalf("expected 1 Hold on WarnOnly->Suspend escalation, got %d", holder.holdCount())
	}
	taskAfterEsc, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-wo"})
	if err != nil {
		t.Fatal(err)
	}
	if taskAfterEsc.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("task state after WarnOnly->Suspend = %v, want SUSPENDED", taskAfterEsc.GetStatus().GetState())
	}
	if cond := findCondition(taskAfterEsc.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget); cond == nil || cond.GetStatus() != "False" {
		t.Fatalf("expected WithinBudget=False after escalation, got %+v", cond)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-wo"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("ResumeTask after WarnOnly->Suspend = %v, want FailedPrecondition", err)
	}

	// 3. De-escalate Suspend -> WarnOnly on an already-EXHAUSTED budget (newLimit 4s <= 5s usage):
	// Stays EXHAUSTED, releases hold, clears WithinBudget, does NOT auto-resume, explicit ResumeTask succeeds!
	releasesBefore := holder.releaseCount()
	bDeescalate := testBudgetManifest("b-wo", "t-wo", 4*time.Second)
	bDeescalate.Spec.Action = v1alpha1.BudgetActionWarnOnly
	deescalated, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bDeescalate})
	if err != nil {
		t.Fatalf("UpdateBudget(Suspend->WarnOnly): %v", err)
	}
	if deescalated.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("de-escalated state = %v, want EXHAUSTED", deescalated.GetStatus().GetState())
	}
	if holder.releaseCount() != releasesBefore+1 {
		t.Fatalf("expected Holder.Release on Suspend->WarnOnly (got %d, want %d)", holder.releaseCount(), releasesBefore+1)
	}
	taskAfterDeesc, err := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-wo"})
	if err != nil {
		t.Fatal(err)
	}
	if taskAfterDeesc.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_SUSPENDED {
		t.Fatalf("Suspend->WarnOnly must NOT auto-resume, got %v", taskAfterDeesc.GetStatus().GetState())
	}
	if cond := findCondition(taskAfterDeesc.GetStatus().GetConditions(), v1alpha1.ConditionWithinBudget); cond != nil {
		t.Fatalf("expected WithinBudget cleared on Suspend->WarnOnly, got %+v", cond)
	}
	resumedAgain, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-wo"})
	if err != nil || resumedAgain.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("ResumeTask after Suspend->WarnOnly = (%v, %v), want RUNNING", resumedAgain.GetStatus(), err)
	}

	// 4. Pass-2 WarnOnly trip during ResumeTask (ACTIVE budget where liveUsage >= limit when ResumeTask runs):
	// Marks EXHAUSTED non-blocking and lets ResumeTask succeed.
	// Pre-create unbound 0s WarnOnly budget -> Task create pins it (stays ACTIVE until ResumeTask or sweep).
	bPass2 := testBudgetManifest("b-wo-pass2", "t-wo-p2", 0)
	bPass2.Spec.Action = v1alpha1.BudgetActionWarnOnly
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: bPass2}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-wo-p2")}); err != nil {
		t.Fatal(err)
	}
	resP2, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-wo-p2"})
	if err != nil || resP2.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Fatalf("ResumeTask Pass-2 WarnOnly = (%v, %v), want RUNNING", resP2.GetStatus(), err)
	}
	bP2After, err := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-wo-pass2"})
	if err != nil || bP2After.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED {
		t.Fatalf("b-wo-pass2 after Pass-2 ResumeTask = (%v, %v), want EXHAUSTED", bP2After.GetStatus(), err)
	}
}

func TestServer_WarnOnlyToSuspendTransientErrorConvergesViaExpirySweep(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 2, 15, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	locker := lock.NewMemoryLocker()
	sub := substratetest.NewServer(t)
	collector := usage.NewLocalCollector(st)
	holder := &recordingHolder{}
	ctrl := budget.NewController(st, locker, collector, sub.Client(), budget.Options{
		ExpiryInterval:    15 * time.Millisecond,
		ReconcileInterval: time.Hour,
		Holder:            holder,
		Clock:             clk.Now,
	})
	srv := server.NewServer(st, newTestTaskManager(sub), server.Options{
		Locker:           locker,
		UsageCollector:   collector,
		BudgetController: ctrl,
	})

	if _, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: testTaskManifest("t-esc-retry")}); err != nil {
		t.Fatal(err)
	}
	bWO := testBudgetManifest("b-esc-retry", "t-esc-retry", 0)
	bWO.Spec.Action = v1alpha1.BudgetActionWarnOnly
	bWO.Spec.WarnAtPercent = []int32{50}
	if _, err := srv.CreateBudget(ctx, &v1alpha1.CreateBudgetRequest{Budget: bWO}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "t-esc-retry"}); err != nil {
		t.Fatal(err)
	}
	clk.Advance(5 * time.Second)

	// Inject a transient Hold failure during WarnOnly -> Suspend escalation.
	holder.mu.Lock()
	holder.holdErr = errors.New("transient hold error")
	holder.mu.Unlock()

	bSuspend := testBudgetManifest("b-esc-retry", "t-esc-retry", 4*time.Second)
	bSuspend.Spec.Action = v1alpha1.BudgetActionSuspend
	bSuspend.Spec.WarnAtPercent = []int32{50}
	if _, err := srv.UpdateBudget(ctx, &v1alpha1.UpdateBudgetRequest{Budget: bSuspend}); status.Code(err) != codes.Internal {
		t.Fatalf("UpdateBudget(transient Hold error) = %v, want Internal", err)
	}

	// Budget must remain ACTIVE (not stuck EXHAUSTED with next_threshold_ms=NULL)
	// with warned_percent=100, and ClaimDueBudgets must claim it immediately!
	mid, err := st.GetBudget(ctx, "default", "b-esc-retry")
	if err != nil || mid.GetStatus().GetState() != v1alpha1.BudgetState_BUDGET_STATE_ACTIVE {
		t.Fatalf("budget after transient escalation error = (%+v, %v), want ACTIVE", mid.GetStatus(), err)
	}
	if wp, err := st.GetBudgetWarnedPercent(ctx, "default", "b-esc-retry"); err != nil || wp != 100 {
		t.Fatalf("warned_percent after transient escalation error = (%d, %v), want 100", wp, err)
	}
	due, err := st.ClaimDueBudgets(ctx, 16, 10*time.Second)
	if err != nil || len(due) != 1 || due[0].BudgetName != "b-esc-retry" {
		t.Fatalf("ClaimDueBudgets after transient escalation error = (%+v, %v), want [b-esc-retry]", due, err)
	}
	if err := st.ReleaseDueBudgetClaim(ctx, "default", "b-esc-retry"); err != nil {
		t.Fatal(err)
	}

	// Clear transient error and start expiry loop: controller must converge
	// automatically to EXHAUSTED + SUSPENDED without requiring another UpdateBudget.
	holder.mu.Lock()
	holder.holdErr = nil
	holder.mu.Unlock()

	ctrl.Start(ctx)
	t.Cleanup(func() { _ = ctrl.Shutdown(context.Background()) })
	ctrl.TriggerExpiry()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bGot, bErr := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-esc-retry"})
		tGot, tErr := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-esc-retry"})
		if bErr == nil && tErr == nil &&
			bGot.GetStatus().GetState() == v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED &&
			tGot.GetStatus().GetState() == v1alpha1.TaskState_TASK_STATE_SUSPENDED {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	bFinal, _ := srv.GetBudget(ctx, &v1alpha1.GetBudgetRequest{Atespace: "default", Name: "b-esc-retry"})
	tFinal, _ := srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: "default", Name: "t-esc-retry"})
	t.Fatalf("timed out waiting for expiry convergence after transient escalation error: budget=%v task=%v", bFinal.GetStatus().GetState(), tFinal.GetStatus().GetState())
}
