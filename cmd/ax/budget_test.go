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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func TestPrintBudgetRowAndDescribeBudget(t *testing.T) {
	b := &v1alpha1.Budget{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindBudget,
		Metadata: &v1alpha1.ObjectMeta{
			Name:       "llm-demo-budget",
			Atespace:   "default",
			Uid:        "b-uid-1",
			CreateTime: timestamppb.New(time.Now().Add(-2 * time.Minute)),
		},
		Spec: &v1alpha1.BudgetSpec{
			Limits: map[string]int64{"tokens": 5000, "tool_calls": 3},
		},
		Status: &v1alpha1.BudgetStatus{
			State:   v1alpha1.BudgetState_BUDGET_STATE_EXHAUSTED,
			Message: `budget "llm-demo-budget" exhausted: tokens usage 5500 reached limit 5000`,
			Usage:   map[string]int64{"tokens": 5500, "tool_calls": 3},
			Conditions: []*v1alpha1.Condition{
				{Type: "MeteringHealthy", Status: "True", Reason: "Healthy", Message: "all backends healthy"},
			},
		},
	}

	var row strings.Builder
	printBudgetRow(&row, b)
	if want := "llm-demo-budget\tdefault\tExhausted\ttokens=5500/5000, tool_calls=3/3\t"; !strings.Contains(row.String(), want) {
		t.Errorf("printBudgetRow() = %q, want it to contain %q", row.String(), want)
	}

	var desc strings.Builder
	describeBudget(&desc, b)
	for _, want := range []string{
		"Name:         llm-demo-budget",
		"Atespace:     default",
		"UID:          b-uid-1",
		"State:        Exhausted",
		`Message:      budget "llm-demo-budget" exhausted`,
		"UNIT",
		"tokens",
		"5500",
		"5000",
		"EXHAUSTED",
		"tool_calls",
		"Conditions:",
		"MeteringHealthy",
	} {
		if !strings.Contains(desc.String(), want) {
			t.Errorf("describeBudget() misses %q:\n%s", want, desc.String())
		}
	}
}

func TestDescribeTaskWithBudgets(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "llm-agent", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Budgets: []*v1alpha1.BudgetRef{{Name: "team"}, {Name: "project"}}},
		Status: &v1alpha1.TaskStatus{Conditions: []*v1alpha1.Condition{
			{Type: v1alpha1.ConditionBudgetSatisfied, Status: "True", Reason: v1alpha1.ReasonWithinLimits},
			{Type: v1alpha1.ConditionMeteringActive, Status: "True", Reason: v1alpha1.ReasonAgentService},
		}},
	}
	var out strings.Builder
	describeTask(&out, task, &v1alpha1.TaskUsage{Usage: map[string]int64{"tokens": 2500, "tool_calls": 1}})
	got := out.String()
	for _, want := range []string{
		"Budgets:      team, project",
		"Usage:\n  UNIT        USAGE\n  tokens      2500\n  tool_calls  1\n",
		"BudgetSatisfied  True    WithinLimits",
		"MeteringActive   True    AgentService",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("describeTask() misses %q:\n%s", want, got)
		}
	}
	// The usage comes before the conditions.
	if strings.Index(got, "Usage:") > strings.Index(got, "Conditions:") {
		t.Errorf("describeTask() prints the conditions before the usage:\n%s", got)
	}

	out.Reset()
	describeTask(&out, task, &v1alpha1.TaskUsage{})
	if !strings.Contains(out.String(), "Usage:\n  <none recorded>\n") {
		t.Errorf("describeTask() of a task that used nothing:\n%s", out.String())
	}

	// A task without budgets has no usage to show.
	out.Reset()
	describeTask(&out, &v1alpha1.Task{Metadata: &v1alpha1.ObjectMeta{Name: "plain"}}, nil)
	if strings.Contains(out.String(), "Usage:") {
		t.Errorf("describeTask() of a task without budgets shows usage:\n%s", out.String())
	}
}

func TestSSHTaskNotRunningError(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "llm-agent", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Budgets: []*v1alpha1.BudgetRef{{Name: "llm-demo-budget"}}},
		Status: &v1alpha1.TaskStatus{
			State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
			Conditions: []*v1alpha1.Condition{{
				Type:    v1alpha1.ConditionBudgetSatisfied,
				Status:  "False",
				Reason:  v1alpha1.ReasonBudgetExhausted,
				Message: `budget "llm-demo-budget" exhausted: tokens usage 5500 reached limit 5000`,
			}},
		},
	}
	err := sshTaskNotRunningError("llm-agent", task)
	for _, want := range []string{
		`"Suspended" because a budget is exhausted`,
		"tokens usage 5500 reached limit 5000",
		"ax describe budget llm-demo-budget",
		"ax apply -f",
		"ax resume task llm-agent",
	} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("sshTaskNotRunningError() = %q, want it to contain %q", err.Error(), want)
		}
	}

	suspended := &v1alpha1.Task{Status: &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_SUSPENDED}}
	if got, want := sshTaskNotRunningError("t1", suspended).Error(), `task "t1" is in state "Suspended" (must be Running to ssh)`; got != want {
		t.Errorf("sshTaskNotRunningError() = %q, want %q", got, want)
	}
}

// fakeBudgetAX is an AX service with budgets, and with tasks that bind them.
type fakeBudgetAX struct {
	v1alpha1.UnimplementedAXServer
	mu      sync.Mutex
	budgets map[string]*v1alpha1.Budget
	tasks   map[string]*v1alpha1.Task
	usage   map[string]*v1alpha1.TaskUsage
}

func (f *fakeBudgetAX) CreateBudget(_ context.Context, req *v1alpha1.CreateBudgetRequest) (*v1alpha1.Budget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b := proto.Clone(req.GetBudget()).(*v1alpha1.Budget)
	name := b.GetMetadata().GetName()
	if _, exists := f.budgets[name]; exists {
		return nil, status.Errorf(codes.AlreadyExists, "budget %q already exists", name)
	}
	for unit, limit := range b.GetSpec().GetLimits() {
		if limit < 0 {
			return nil, status.Errorf(codes.InvalidArgument, "limit %s must be >= 0", unit)
		}
	}
	b.Metadata.CreateTime = timestamppb.Now()
	b.Status = &v1alpha1.BudgetStatus{State: v1alpha1.BudgetState_BUDGET_STATE_ACTIVE}
	f.budgets[name] = b
	return proto.Clone(b).(*v1alpha1.Budget), nil
}

func (f *fakeBudgetAX) GetBudget(_ context.Context, req *v1alpha1.GetBudgetRequest) (*v1alpha1.Budget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.budgets[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "budget %q not found", req.GetName())
	}
	return proto.Clone(b).(*v1alpha1.Budget), nil
}

func (f *fakeBudgetAX) ListBudgets(context.Context, *v1alpha1.ListBudgetsRequest) (*v1alpha1.ListBudgetsResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &v1alpha1.ListBudgetsResponse{}
	for _, b := range f.budgets {
		resp.Budgets = append(resp.Budgets, proto.Clone(b).(*v1alpha1.Budget))
	}
	return resp, nil
}

func (f *fakeBudgetAX) UpdateBudget(_ context.Context, req *v1alpha1.UpdateBudgetRequest) (*v1alpha1.Budget, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	existing, ok := f.budgets[req.GetBudget().GetMetadata().GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "budget %q not found", req.GetBudget().GetMetadata().GetName())
	}
	existing.Spec = proto.Clone(req.GetBudget().GetSpec()).(*v1alpha1.BudgetSpec)
	return proto.Clone(existing).(*v1alpha1.Budget), nil
}

func (f *fakeBudgetAX) DeleteBudget(_ context.Context, req *v1alpha1.DeleteBudgetRequest) (*emptypb.Empty, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.budgets[req.GetName()]; !ok {
		return nil, status.Errorf(codes.NotFound, "budget %q not found", req.GetName())
	}
	delete(f.budgets, req.GetName())
	return &emptypb.Empty{}, nil
}

func (f *fakeBudgetAX) GetTask(_ context.Context, req *v1alpha1.GetTaskRequest) (*v1alpha1.Task, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	task, ok := f.tasks[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %q not found", req.GetName())
	}
	return proto.Clone(task).(*v1alpha1.Task), nil
}

// ListTasks lists the tasks, or those that bind the Budget of the request.
func (f *fakeBudgetAX) ListTasks(_ context.Context, req *v1alpha1.ListTasksRequest) (*v1alpha1.ListTasksResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	resp := &v1alpha1.ListTasksResponse{}
	for _, task := range f.tasks {
		binds := req.GetBudget() == ""
		for _, ref := range task.GetSpec().GetBudgets() {
			binds = binds || ref.GetName() == req.GetBudget()
		}
		if binds {
			resp.Tasks = append(resp.Tasks, proto.Clone(task).(*v1alpha1.Task))
		}
	}
	return resp, nil
}

func (f *fakeBudgetAX) GetTaskUsage(_ context.Context, req *v1alpha1.GetTaskUsageRequest) (*v1alpha1.TaskUsage, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	usage, ok := f.usage[req.GetName()]
	if !ok {
		return nil, status.Errorf(codes.NotFound, "task %q not found", req.GetName())
	}
	return proto.Clone(usage).(*v1alpha1.TaskUsage), nil
}

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	output, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	prev := os.Stdout
	os.Stdout = output
	defer func() {
		os.Stdout = prev
		_ = output.Close()
	}()
	runErr := fn()
	data, readErr := os.ReadFile(output.Name())
	if readErr != nil {
		t.Fatal(readErr)
	}
	return string(data), runErr
}

func TestBudgetCommands(t *testing.T) {
	fake := &fakeBudgetAX{
		budgets: map[string]*v1alpha1.Budget{},
		tasks: map[string]*v1alpha1.Task{
			"llm-agent": {
				Metadata: &v1alpha1.ObjectMeta{Name: "llm-agent", Atespace: "default"},
				Spec:     &v1alpha1.TaskSpec{Budgets: []*v1alpha1.BudgetRef{{Name: "llm-demo-budget"}}},
			},
			"other": {Metadata: &v1alpha1.ObjectMeta{Name: "other", Atespace: "default"}},
		},
		usage: map[string]*v1alpha1.TaskUsage{
			"llm-agent": {Usage: map[string]int64{"tokens": 2500, "tool_calls": 1}},
		},
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	v1alpha1.RegisterAXServer(srv, fake)
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(lis) }()
	addr := lis.Addr().String()

	examples := filepath.Join("..", "..", "examples", "llm-budget")
	run := func(what string, fn func() error) string {
		t.Helper()
		out, err := captureStdout(t, fn)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		return out
	}
	apply := func(file string) string {
		t.Helper()
		return run("ax apply -f "+file, func() error {
			return runApply(addr, nil, []string{"-f", filepath.Join(examples, file)})
		})
	}

	// A Budget is created, and its limits raised, by applying its manifest.
	if got, want := apply("budget-tight.yaml"), "budget.ax.io/llm-demo-budget created\n"; got != want {
		t.Errorf("first apply printed %q, want %q", got, want)
	}
	if got, want := apply("budget-tight.yaml"), "budget.ax.io/llm-demo-budget unchanged\n"; got != want {
		t.Errorf("second apply printed %q, want %q", got, want)
	}

	out := run("ax get budgets", func() error { return runGet(addr, "default", []string{"budgets"}) })
	for _, want := range []string{"NAME", "ATESPACE", "STATE", "USAGE/LIMITS", "AGE", "llm-demo-budget", "Active", "tokens=0/5000, tool_calls=0/3"} {
		if !strings.Contains(out, want) {
			t.Errorf("ax get budgets misses %q:\n%s", want, out)
		}
	}

	out = run("ax get budget", func() error { return runGet(addr, "default", []string{"budget", "llm-demo-budget"}) })
	var got v1alpha1.Budget
	if err := yaml.Unmarshal([]byte(out), &got); err != nil || got.GetSpec().GetLimits()["tokens"] != 5000 {
		t.Errorf("ax get budget printed a Budget with limits %v (%v), want tokens: 5000:\n%s", got.GetSpec().GetLimits(), err, out)
	}

	if got, want := apply("budget-topup.yaml"), "budget.ax.io/llm-demo-budget configured\n"; got != want {
		t.Errorf("apply of the top-up printed %q, want %q", got, want)
	}
	out = run("ax describe budget", func() error { return runDescribe(addr, "default", []string{"budget", "llm-demo-budget"}) })
	for _, want := range []string{"Name:         llm-demo-budget", "State:        Active", "20000", "10"} {
		if !strings.Contains(out, want) {
			t.Errorf("ax describe budget misses %q:\n%s", want, out)
		}
	}

	// --budget lists the tasks that bind the Budget, in either flag form.
	for _, args := range [][]string{{"tasks", "--budget=llm-demo-budget"}, {"tasks", "--budget", "llm-demo-budget"}} {
		out = run("ax get tasks --budget", func() error { return runGet(addr, "default", args) })
		if !strings.Contains(out, "llm-agent") || strings.Contains(out, "other") {
			t.Errorf("ax get %v printed:\n%s\nwant task llm-agent only", args, out)
		}
	}
	out = run("ax get tasks", func() error { return runGet(addr, "default", []string{"tasks"}) })
	if !strings.Contains(out, "llm-agent") || !strings.Contains(out, "other") {
		t.Errorf("ax get tasks printed:\n%s\nwant both tasks", out)
	}

	// A task that binds budgets shows what it used.
	out = run("ax describe task", func() error { return runDescribe(addr, "default", []string{"task", "llm-agent"}) })
	for _, want := range []string{"Budgets:      llm-demo-budget", "Usage:", "tokens      2500", "tool_calls  1"} {
		if !strings.Contains(out, want) {
			t.Errorf("ax describe task misses %q:\n%s", want, out)
		}
	}
	out = run("ax describe task", func() error { return runDescribe(addr, "default", []string{"task", "other"}) })
	if strings.Contains(out, "Usage:") {
		t.Errorf("ax describe task of a task without budgets shows usage:\n%s", out)
	}

	if got, want := run("ax delete budget", func() error { return runDelete(addr, "default", []string{"budget", "llm-demo-budget"}) }), "budget.ax.io/llm-demo-budget deleted\n"; got != want {
		t.Errorf("ax delete budget printed %q, want %q", got, want)
	}
}

// TestExampleBudgetManifests checks that the manifests of the budget demo
// decode, and say what the demo relies on.
func TestExampleBudgetManifests(t *testing.T) {
	dir := filepath.Join("..", "..", "examples", "llm-budget")
	decode := func(file string, into any) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, file))
		if err != nil {
			t.Fatal(err)
		}
		if err := yaml.Unmarshal(data, into); err != nil {
			t.Fatalf("decoding %s: %v", file, err)
		}
	}
	for file, tokens := range map[string]int64{"budget-tight.yaml": 5000, "budget-topup.yaml": 20000} {
		var b v1alpha1.Budget
		decode(file, &b)
		if b.GetKind() != v1alpha1.KindBudget || b.GetMetadata().GetName() != "llm-demo-budget" || b.GetSpec().GetLimits()["tokens"] != tokens {
			t.Errorf("%s: kind %q, name %q, limits %v; want Budget llm-demo-budget with %d tokens", file, b.GetKind(), b.GetMetadata().GetName(), b.GetSpec().GetLimits(), tokens)
		}
	}
	for file, name := range map[string]string{"task-agent.yaml": "llm-agent", "task-unmetered.yaml": "unmetered"} {
		var task v1alpha1.Task
		decode(file, &task)
		if task.GetKind() != v1alpha1.KindTask || task.GetMetadata().GetName() != name {
			t.Errorf("%s: kind %q, name %q; want Task %s", file, task.GetKind(), task.GetMetadata().GetName(), name)
		}
		if got := task.GetSpec().GetBudgets(); len(got) != 1 || got[0].GetName() != "llm-demo-budget" {
			t.Errorf("%s: budgets %v, want llm-demo-budget", file, got)
		}
	}
}
