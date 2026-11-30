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

package defaultagent

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/structpb"
)

func TestSandboxTaskName(t *testing.T) {
	for _, agent := range []string{
		"bug-fixer",
		"My_Weird.Agent!",
		"",
		"ax-ws-setup-hijack",
		strings.Repeat("a", 80),
	} {
		name := sandboxTaskName(agent)
		if len(name) == 0 || len(name) > 63 {
			t.Errorf("sandboxTaskName(%q) = %q (len %d), want 1..63", agent, name, len(name))
		}
		if strings.HasPrefix(name, apivalidation.SetupActorPrefix) {
			t.Errorf("sandboxTaskName(%q) = %q, must not start with %q", agent, name, apivalidation.SetupActorPrefix)
		}
		if name[0] == '-' || name[len(name)-1] == '-' {
			t.Errorf("sandboxTaskName(%q) = %q, must not start or end with '-'", agent, name)
		}
	}
	if a, b := sandboxTaskName("bot"), sandboxTaskName("bot"); a == b {
		t.Errorf("sandboxTaskName returned duplicate %q", a)
	}
}

func TestParseSandboxCommand(t *testing.T) {
	mustStruct := func(m map[string]any) *structpb.Struct {
		t.Helper()
		s, err := structpb.NewStruct(m)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}

	tests := []struct {
		name    string
		args    *structpb.Struct
		want    []string
		wantErr bool
	}{
		{
			name: "command array",
			args: mustStruct(map[string]any{"command": []any{"python3", "-m", "unittest"}}),
			want: []string{"python3", "-m", "unittest"},
		},
		{
			name: "command string",
			args: mustStruct(map[string]any{"command": "ls -la"}),
			want: []string{"sh", "-c", "ls -la"},
		},
		{
			name: "script string",
			args: mustStruct(map[string]any{"script": "echo hi && exit 0"}),
			want: []string{"sh", "-c", "echo hi && exit 0"},
		},
		{name: "nil args", args: nil, wantErr: true},
		{name: "empty args", args: mustStruct(map[string]any{}), wantErr: true},
		{name: "empty command list", args: mustStruct(map[string]any{"command": []any{}}), wantErr: true},
		{name: "non-string element", args: mustStruct(map[string]any{"command": []any{"echo", 42}}), wantErr: true},
		{name: "blank script", args: mustStruct(map[string]any{"script": "   "}), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseSandboxCommand(tt.args)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseSandboxCommand() error = %v, wantErr %v", err, tt.wantErr)
			}
			if !tt.wantErr && !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseSandboxCommand() = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakeTaskService struct {
	mu           sync.Mutex
	created      *v1alpha1.Task
	resumed      []string
	suspended    []string
	suspendCtxOK bool
	createErr    error
	resumeErr    error
}

func (f *fakeTaskService) CreateTask(_ context.Context, req *v1alpha1.CreateTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.createErr != nil {
		return nil, f.createErr
	}
	f.created = req.GetTask()
	return req.GetTask(), nil
}

func (f *fakeTaskService) ResumeTask(_ context.Context, req *v1alpha1.ResumeTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.resumeErr != nil {
		return nil, f.resumeErr
	}
	f.resumed = append(f.resumed, req.GetAtespace()+"/"+req.GetName())
	return &v1alpha1.Task{}, nil
}

func (f *fakeTaskService) SuspendTask(ctx context.Context, req *v1alpha1.SuspendTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.suspendCtxOK = ctx.Err() == nil
	f.suspended = append(f.suspended, req.GetAtespace()+"/"+req.GetName())
	return &v1alpha1.Task{}, nil
}

type fakeCommandWaiter struct {
	fn func(ctx context.Context, atespace, actor string) (controller.CommandResult, error)
}

func (f fakeCommandWaiter) WaitCommandResult(ctx context.Context, atespace, actor string) (controller.CommandResult, error) {
	return f.fn(ctx, atespace, actor)
}

func TestTaskSandboxRunner_CreateResumeWaitSuspend(t *testing.T) {
	tasks := &fakeTaskService{}
	var waitedActor string
	waiter := fakeCommandWaiter{fn: func(_ context.Context, atespace, actor string) (controller.CommandResult, error) {
		waitedActor = atespace + "/" + actor
		return controller.CommandResult{Done: true, ExitCode: 1, Output: "FAILED (failures=1)\n"}, nil
	}}

	runner := NewTaskSandboxRunner(tasks, waiter)
	res, err := runner.RunInSandbox(context.Background(), SandboxRequest{
		Atespace:  "team-a",
		Agent:     "bug-fixer",
		SessionID: "ix-root-1",
		Workspace: &v1alpha1.WorkspaceRef{Name: "calc-repo"},
		Gateway:   &v1alpha1.GatewayRef{Name: "gw-1"},
		Command:   []string{"python3", "-m", "unittest"},
	})
	if err != nil {
		t.Fatalf("RunInSandbox: %v", err)
	}
	if res.ExitCode != 1 || res.Output != "FAILED (failures=1)\n" || res.Task == "" {
		t.Fatalf("RunInSandbox = %+v", res)
	}
	if tasks.created == nil {
		t.Fatal("CreateTask was not called")
	}
	spec := tasks.created.GetSpec()
	if spec.GetProfile() != nil {
		t.Errorf("spec.profile = %v, want nil (inherit workspace snapshot)", spec.GetProfile())
	}
	if spec.GetWorkspace().GetName() != "calc-repo" || spec.GetGateway().GetName() != "gw-1" {
		t.Errorf("workspace/gateway = %v / %v", spec.GetWorkspace(), spec.GetGateway())
	}
	if spec.GetSessionId() != "ix-root-1" {
		t.Errorf("session_id = %q, want ix-root-1", spec.GetSessionId())
	}
	if len(spec.GetEnv()) != 0 {
		t.Errorf("spec.env = %v, want empty (zero LLM secrets)", spec.GetEnv())
	}
	if !reflect.DeepEqual(spec.GetCommands(), []string{"python3", "-m", "unittest"}) {
		t.Errorf("commands = %v", spec.GetCommands())
	}
	wantKey := "team-a/" + res.Task
	if waitedActor != wantKey || !reflect.DeepEqual(tasks.resumed, []string{wantKey}) || !reflect.DeepEqual(tasks.suspended, []string{wantKey}) {
		t.Errorf("lifecycle = resumed:%v waited:%q suspended:%v, want %q", tasks.resumed, waitedActor, tasks.suspended, wantKey)
	}
}

func TestTaskSandboxRunner_SuspendsEvenWhenCancelled(t *testing.T) {
	tasks := &fakeTaskService{}
	ctx, cancel := context.WithCancel(context.Background())
	waiter := fakeCommandWaiter{fn: func(wctx context.Context, _, _ string) (controller.CommandResult, error) {
		cancel()
		<-wctx.Done()
		return controller.CommandResult{}, wctx.Err()
	}}

	runner := NewTaskSandboxRunner(tasks, waiter)
	runner.commandTimeout = time.Second
	_, err := runner.RunInSandbox(ctx, SandboxRequest{
		Agent:     "bot",
		SessionID: "s1",
		Workspace: &v1alpha1.WorkspaceRef{Name: "ws"},
		Command:   []string{"sleep", "60"},
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("RunInSandbox error = %v, want Canceled", err)
	}
	if len(tasks.suspended) != 1 || !tasks.suspendCtxOK {
		t.Errorf("suspended = %v (ctxOK=%v), want 1 suspend with live context", tasks.suspended, tasks.suspendCtxOK)
	}
}
