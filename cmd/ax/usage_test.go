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

package main

import (
	"context"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/client"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestParseUsageArgs(t *testing.T) {
	tests := []struct {
		name       string
		args       []string
		wantKind   string
		wantTarget string
		wantHelp   bool
		wantErr    bool
	}{
		{name: "no args", args: nil, wantErr: true},
		{name: "help", args: []string{"--help"}, wantHelp: true},
		{name: "missing target", args: []string{"task"}, wantErr: true},
		{name: "unknown kind", args: []string{"budget", "b1"}, wantErr: true},
		{name: "task singular", args: []string{"task", "t1"}, wantKind: "task", wantTarget: "t1"},
		{name: "task plural", args: []string{"tasks", "t1"}, wantKind: "task", wantTarget: "t1"},
		{name: "session singular", args: []string{"session", "s1"}, wantKind: "session", wantTarget: "s1"},
		{name: "session plural", args: []string{"sessions", "s1"}, wantKind: "session", wantTarget: "s1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			kind, target, help, err := parseUsageArgs(tt.args)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseUsageArgs(%v) err = %v, wantErr=%v", tt.args, err, tt.wantErr)
			}
			if kind != tt.wantKind || target != tt.wantTarget || help != tt.wantHelp {
				t.Errorf("parseUsageArgs(%v) = (%q, %q, %v), want (%q, %q, %v)",
					tt.args, kind, target, help, tt.wantKind, tt.wantTarget, tt.wantHelp)
			}
		})
	}
}

func TestPrintTaskAndSessionUsage(t *testing.T) {
	now := time.Date(2026, 12, 2, 7, 0, 10, 0, time.UTC)
	since := now.Add(-3 * time.Second)

	var taskBuf strings.Builder
	printTaskUsage(&taskBuf,
		&v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default"},
			Status:   &v1alpha1.TaskStatus{ActorUid: "actor-1"},
		},
		&v1alpha1.UsageRecord{
			Key:               &v1alpha1.UsageKey{Atespace: "default", ActorUid: "actor-1"},
			AccumulatedActive: durationpb.New(2 * time.Second),
			EffectiveActive:   durationpb.New(5 * time.Second),
			ActiveSince:       timestamppb.New(since),
			AsOf:              timestamppb.New(now),
			ActiveActors:      1,
		},
	)
	for _, want := range []string{
		"Task:                t1",
		"Actor UID:           actor-1",
		"Active Now:          true",
		"Accumulated Active:  2s",
		"Effective Active:    5s",
		"Active Since:        2026-12-02T07:00:07Z",
	} {
		if !strings.Contains(taskBuf.String(), want) {
			t.Errorf("printTaskUsage() missing %q:\n%s", want, taskBuf.String())
		}
	}

	var sessBuf strings.Builder
	printSessionUsage(&sessBuf, "default", "sess-1", &v1alpha1.UsageRecord{
		Key:               &v1alpha1.UsageKey{Atespace: "default", SessionId: "sess-1"},
		AccumulatedActive: durationpb.New(4 * time.Second),
		EffectiveActive:   durationpb.New(4 * time.Second),
		AsOf:              timestamppb.New(now),
		ActiveActors:      0,
	})
	for _, want := range []string{
		"Session:             sess-1",
		"Active Now:          false",
		"Active Actors:       0",
		"Effective Active:    4s",
	} {
		if !strings.Contains(sessBuf.String(), want) {
			t.Errorf("printSessionUsage() missing %q:\n%s", want, sessBuf.String())
		}
	}
}

func TestRunUsageEndToEnd(t *testing.T) {
	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 2, 8, 0, 0, 0, time.UTC)
	nowFn := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		curTime = curTime.Add(d)
	}

	st := memory.NewStoreWithClock(nowFn)
	sub := substratetest.NewServer(t)
	srv := server.NewServer(st, newTestTaskManager(sub))

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcSrv := srv.GRPCServer()
	t.Cleanup(grpcSrv.Stop)
	go func() { _ = grpcSrv.Serve(lis) }()

	addr := lis.Addr().String()
	ctx := context.Background()

	// Create an UNBUDGETED task with explicit session ID.
	created, err := srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "unbudgeted-cli-task", Atespace: "default"},
			Spec: &v1alpha1.TaskSpec{
				Profile:   &v1alpha1.Profile{Image: "alpine"},
				SessionId: "sess-cli-1",
			},
		},
	})
	if err != nil {
		t.Fatalf("CreateTask: %v", err)
	}

	// Verify client.DialUsage directly.
	usageClient, conn, err := client.DialUsage(ctx, client.Options{ServerURL: "http://" + addr})
	if err != nil {
		t.Fatalf("client.DialUsage: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	directResp, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
		Key: &v1alpha1.UsageKey{Atespace: "default", ActorUid: created.GetStatus().GetActorUid()},
	})
	if err != nil {
		t.Fatalf("UsageService.GetUsage: %v", err)
	}
	if directResp.GetUsage().GetEffectiveActive().AsDuration() != 0 {
		t.Fatalf("initial usage = %v, want 0s", directResp.GetUsage().GetEffectiveActive().AsDuration())
	}

	// Resume task, advance clock 4s -> ax usage task & session show Active Now: true, Effective Active: 4s.
	if _, err := srv.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: "default", Name: "unbudgeted-cli-task"}); err != nil {
		t.Fatalf("ResumeTask: %v", err)
	}
	advance(4 * time.Second)

	taskUsageOut, err := captureStdout(t, func() error { return runUsage(addr, "default", []string{"task", "unbudgeted-cli-task"}) })
	if err != nil {
		t.Fatalf("runUsage task: %v", err)
	}
	for _, want := range []string{"Task:                unbudgeted-cli-task", "Active Now:          true", "Effective Active:    4s"} {
		if !strings.Contains(taskUsageOut, want) {
			t.Errorf("runUsage task missing %q:\n%s", want, taskUsageOut)
		}
	}

	sessUsageOut, err := captureStdout(t, func() error { return runUsage(addr, "default", []string{"session", "sess-cli-1"}) })
	if err != nil {
		t.Fatalf("runUsage session: %v", err)
	}
	for _, want := range []string{"Session:             sess-cli-1", "Active Now:          true", "Active Actors:       1", "Effective Active:    4s"} {
		if !strings.Contains(sessUsageOut, want) {
			t.Errorf("runUsage session missing %q:\n%s", want, sessUsageOut)
		}
	}

	// Suspend and advance 10s -> Active Now: false, Effective Active stays 4s.
	if _, err := srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: "default", Name: "unbudgeted-cli-task"}); err != nil {
		t.Fatalf("SuspendTask: %v", err)
	}
	advance(10 * time.Second)

	frozenOut, err := captureStdout(t, func() error { return runUsage(addr, "default", []string{"task", "unbudgeted-cli-task"}) })
	if err != nil {
		t.Fatalf("runUsage task after suspend: %v", err)
	}
	for _, want := range []string{"Active Now:          false", "Accumulated Active:  4s", "Effective Active:    4s"} {
		if !strings.Contains(frozenOut, want) {
			t.Errorf("runUsage task after suspend missing %q:\n%s", want, frozenOut)
		}
	}
}
