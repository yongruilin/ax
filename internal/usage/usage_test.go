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

package usage_test

import (
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

func TestLocalCollector_UnbudgetedAndSessionUsage(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	col := usage.NewLocalCollector(st)
	if !col.SupportsDimension(usage.DimensionActiveDuration) {
		t.Fatalf("LocalCollector must support %q", usage.DimensionActiveDuration)
	}
	if col.SupportsDimension("cost_usd") {
		t.Fatalf("LocalCollector must not claim support for unconfigured dimension cost_usd")
	}

	// Unseen actor returns zero record with as_of.
	rec, err := col.GetUsage(ctx, &v1alpha1.UsageKey{ActorUid: "unseen"})
	if err != nil {
		t.Fatalf("GetUsage(unseen): %v", err)
	}
	if rec.GetEffectiveActive().AsDuration() != 0 || rec.GetAsOf() == nil || rec.GetKey().GetAtespace() != "default" {
		t.Fatalf("unexpected unseen record: %+v", rec)
	}

	// Open window for an unbudgeted task (no Budget exists at all).
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-1", "unbudgeted-t", "task-uid-1", "sess-1"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(5 * time.Second)

	rec, err = col.GetUsage(ctx, &v1alpha1.UsageKey{Atespace: "default", ActorUid: "actor-1"})
	if err != nil {
		t.Fatal(err)
	}
	if rec.GetEffectiveActive().AsDuration() != 5*time.Second || rec.GetActiveActors() != 1 || rec.GetActiveSince() == nil {
		t.Fatalf("unexpected open actor record: %+v", rec)
	}

	// Close window and open a second actor in the same session.
	if _, err := st.CloseActiveWindow(ctx, "default", "actor-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.OpenActiveWindow(ctx, "default", "actor-2", "unbudgeted-t2", "task-uid-2", "sess-1"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(3 * time.Second)

	batch, err := col.BatchGetUsage(ctx, []*v1alpha1.UsageKey{
		{Atespace: "default", ActorUid: "actor-1"},
		{Atespace: "default", SessionId: "sess-1"},
	})
	if err != nil {
		t.Fatalf("BatchGetUsage: %v", err)
	}
	if len(batch) != 2 {
		t.Fatalf("len(batch) = %d, want 2", len(batch))
	}
	if batch[0].GetEffectiveActive().AsDuration() != 5*time.Second || batch[0].GetActiveActors() != 0 {
		t.Errorf("batch[0] = %+v, want 5s inactive", batch[0])
	}
	if batch[1].GetAccumulatedActive().AsDuration() != 5*time.Second ||
		batch[1].GetEffectiveActive().AsDuration() != 8*time.Second ||
		batch[1].GetActiveActors() != 1 {
		t.Errorf("batch[1] = %+v, want 5s accum / 8s effective / 1 active", batch[1])
	}
}

func TestUsageServerAndRemoteCollector(t *testing.T) {
	ctx := t.Context()
	clk := newFakeClock(time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC))
	st := memory.NewStoreWithClock(clk.Now)
	if _, err := st.OpenActiveWindow(ctx, "team-a", "actor-9", "task-9", "uid-9", "sess-9"); err != nil {
		t.Fatal(err)
	}
	clk.Advance(7 * time.Second)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := grpc.NewServer()
	v1alpha1.RegisterUsageServiceServer(grpcSrv, usage.NewServer(usage.NewLocalCollector(st)))
	go func() { _ = grpcSrv.Serve(lis) }()
	t.Cleanup(grpcSrv.Stop)

	remote, err := usage.NewRemoteCollector(lis.Addr().String())
	if err != nil {
		t.Fatalf("NewRemoteCollector: %v", err)
	}
	t.Cleanup(func() { _ = remote.Close() })
	if !remote.SupportsDimension(usage.DimensionActiveDuration) || remote.SupportsDimension("cost_usd") {
		t.Fatalf("unexpected RemoteCollector.SupportsDimension results")
	}

	// Valid GetUsage over gRPC.
	got, err := remote.GetUsage(ctx, &v1alpha1.UsageKey{Atespace: "team-a", ActorUid: "actor-9"})
	if err != nil {
		t.Fatalf("remote.GetUsage: %v", err)
	}
	if got.GetEffectiveActive().AsDuration() != 7*time.Second || got.GetActiveActors() != 1 {
		t.Fatalf("remote.GetUsage = %+v, want 7s / 1 active", got)
	}

	// Valid BatchGetUsage over gRPC.
	recs, err := remote.BatchGetUsage(ctx, []*v1alpha1.UsageKey{
		{Atespace: "team-a", ActorUid: "actor-9"},
		{Atespace: "team-a", SessionId: "sess-9"},
	})
	if err != nil || len(recs) != 2 || recs[1].GetEffectiveActive().AsDuration() != 7*time.Second {
		t.Fatalf("remote.BatchGetUsage = %+v, %v", recs, err)
	}

	// Invalid request -> codes.InvalidArgument.
	_, err = remote.GetUsage(ctx, &v1alpha1.UsageKey{Atespace: "team-a"})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("GetUsage(empty key) code = %v, want InvalidArgument", status.Code(err))
	}
	_, err = remote.BatchGetUsage(ctx, nil)
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("BatchGetUsage(empty) code = %v, want InvalidArgument", status.Code(err))
	}
}
