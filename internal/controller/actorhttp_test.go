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

package controller_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// fakeRunner serves the runner's push and workspace check endpoints.
type fakeRunner struct {
	pushCode  int    // reply to the setup push; 0 means 202
	busyPolls int32  // how many workspace checks answer 503 first
	result    int    // workspace check reply after busyPolls; 0 means 200
	reason    string // body of a failed workspace check
	pushes    atomic.Int32
	polls     atomic.Int32
	body      atomic.Value
	target    atomic.Value // ate-target-actor header of the setup push
}

func (f *fakeRunner) start(t *testing.T) string {
	t.Helper()
	mux := http.NewServeMux()
	mux.HandleFunc("POST "+v1alpha1.RunnerSetupPath, func(w http.ResponseWriter, r *http.Request) {
		f.pushes.Add(1)
		b, _ := io.ReadAll(r.Body)
		f.body.Store(string(b))
		f.target.Store(r.Header.Get("ate-target-actor"))
		if f.pushCode != 0 {
			http.Error(w, "busy with other work", f.pushCode)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("check") != "workspace" {
			t.Errorf("readyz polled without check=workspace")
		}
		if f.polls.Add(1) <= f.busyPolls {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if f.result != 0 && f.result != http.StatusOK {
			http.Error(w, f.reason, f.result)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv.URL
}

func newTestSetupRunner(routerURL string) *controller.HTTPSetupRunner {
	r := controller.NewHTTPSetupRunner(routerURL)
	r.AcceptTimeout = 2 * time.Second
	r.PollInterval = 10 * time.Millisecond
	return r
}

func setupWorkspace() *v1alpha1.Workspace {
	return &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "repo", Uid: "ws-uid"},
		Spec:     &v1alpha1.WorkspaceSpec{},
	}
}

func TestHTTPSetupRunner_PushesAndWaits(t *testing.T) {
	f := &fakeRunner{busyPolls: 2}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace()); err != nil {
		t.Fatalf("RunSetup: %v", err)
	}
	if got := f.pushes.Load(); got != 1 {
		t.Errorf("pushes = %d, want 1", got)
	}
	if got := f.polls.Load(); got != 3 {
		t.Errorf("workspace checks = %d, want 3", got)
	}
	if body, _ := f.body.Load().(string); !strings.Contains(body, "name: repo") {
		t.Errorf("pushed body %q does not carry the Workspace", body)
	}
	if got, _ := f.target.Load().(string); got != "default/setup-1" {
		t.Errorf("ate-target-actor = %q, want default/setup-1", got)
	}
}

func TestHTTPSetupRunner_SetupFailed(t *testing.T) {
	f := &fakeRunner{result: http.StatusInternalServerError, reason: "git clone failed"}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "git clone failed") {
		t.Fatalf("RunSetup error = %v, want the runner's reason", err)
	}
}

func TestHTTPSetupRunner_RejectedPushIsNotRetried(t *testing.T) {
	f := &fakeRunner{pushCode: http.StatusConflict}
	runner := newTestSetupRunner(f.start(t))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := runner.RunSetup(ctx, "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "409") {
		t.Fatalf("RunSetup error = %v, want the 409 rejection", err)
	}
	if got := f.pushes.Load(); got != 1 {
		t.Errorf("pushes = %d, want 1 (a 4xx is not retried)", got)
	}
	if got := f.polls.Load(); got != 0 {
		t.Errorf("workspace checks = %d, want 0 after a rejected push", got)
	}
}

func TestHTTPSetupRunner_NoRouter(t *testing.T) {
	start := time.Now()
	err := newTestSetupRunner("").RunSetup(context.Background(), "default", "setup-1", setupWorkspace())
	if err == nil || !strings.Contains(err.Error(), "router URL is not set") {
		t.Fatalf("RunSetup error = %v, want router URL is not set", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("RunSetup took %v; without a router URL it must fail at once", time.Since(start))
	}
}

func TestTaskManager_WaitCommandResultAndGetTaskOutput(t *testing.T) {
	var calls atomic.Int32
	var gotTarget atomic.Value
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+v1alpha1.RunnerOutputPath, func(w http.ResponseWriter, r *http.Request) {
		gotTarget.Store(r.Header.Get("ate-target-actor"))
		n := calls.Add(1)
		switch {
		case n == 1:
			http.Error(w, "runner starting", http.StatusServiceUnavailable)
		case n == 2:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"done":false,"exitCode":0,"output":""}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"done":true,"exitCode":1,"output":"AssertionError\n"}`))
		}
	})
	srv := httptest.NewServer(mux)
	defer srv.Close()

	tm := controller.NewTaskManager(nil)
	tm.RouterURL = srv.URL
	tm.CommandPollInterval = 10 * time.Millisecond

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	res, err := tm.WaitCommandResult(ctx, "team-a", "task-1")
	if err != nil {
		t.Fatalf("WaitCommandResult: %v", err)
	}
	if !res.Done || res.ExitCode != 1 || res.Output != "AssertionError\n" {
		t.Fatalf("WaitCommandResult = %+v, want done=true exitCode=1 output=AssertionError\\n", res)
	}
	if got := calls.Load(); got != 3 {
		t.Errorf("polls = %d, want 3 (503, done=false, done=true)", got)
	}
	if target, _ := gotTarget.Load().(string); target != "team-a/task-1" {
		t.Errorf("ate-target-actor = %q, want team-a/task-1", target)
	}

	single, err := tm.GetTaskOutput(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "team-a", Name: "task-1"},
	})
	if err != nil || !single.Done || single.ExitCode != 1 || single.Output != "AssertionError\n" {
		t.Fatalf("GetTaskOutput = %+v, %v; want done=true exitCode=1", single, err)
	}

	// No router fails immediately without sleeping.
	tmNoRouter := controller.NewTaskManager(nil)
	start := time.Now()
	if _, err := tmNoRouter.WaitCommandResult(ctx, "default", "task-1"); err == nil || !strings.Contains(err.Error(), "router URL is not set") {
		t.Fatalf("WaitCommandResult(no router) = %v, want router URL error", err)
	}
	if time.Since(start) > time.Second {
		t.Errorf("WaitCommandResult(no router) took %v, want immediate failure", time.Since(start))
	}
}
