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
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

func TestPrintBudgetRow(t *testing.T) {
	var buf strings.Builder
	printBudgetRow(&buf, &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{
			Name:       "budget-demo",
			Atespace:   "default",
			CreateTime: timestamppb.New(time.Now().Add(-5 * time.Second)),
		},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "demo-task"}},
			Limits: &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(10 * time.Second)},
		},
		Status: &v1alpha1.BudgetStatus{
			State: v1alpha1.BudgetState_BUDGET_STATE_ACTIVE,
			Usage: &v1alpha1.BudgetUsage{ActiveDuration: durationpb.New(0)},
		},
	})
	got := buf.String()
	for _, want := range []string{"budget-demo", "default", "task/demo-task", "Suspend", "Active", "0s / 10s"} {
		if !strings.Contains(got, want) {
			t.Errorf("printBudgetRow() = %q, missing %q", got, want)
		}
	}
}

func TestDescribeBudget(t *testing.T) {
	b := &v1alpha1.Budget{
		Metadata: &v1alpha1.ObjectMeta{Name: "budget-demo", Atespace: "default", Uid: "b-uid-1"},
		Spec: &v1alpha1.BudgetSpec{
			Target:        &v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "demo-task"}},
			Limits:        &v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(10 * time.Second)},
			WarnAtPercent: []int32{80, 60},
			Action:        v1alpha1.BudgetActionWarnOnly,
		},
		Status: &v1alpha1.BudgetStatus{
			State:     v1alpha1.BudgetState_BUDGET_STATE_WARNING,
			TargetUid: "task-uid-1",
			Version:   3,
			Usage:     &v1alpha1.BudgetUsage{ActiveDuration: durationpb.New(6250 * time.Millisecond)},
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.BudgetConditionBound, Status: "True", Reason: v1alpha1.BudgetReasonBound, Message: "Bound to task"},
				{Type: v1alpha1.BudgetConditionWithinLimits, Status: "True", Reason: v1alpha1.BudgetReasonWarning, Message: "60% reached"},
			},
		},
	}

	var buf strings.Builder
	describeBudget(&buf, b)
	got := buf.String()
	for _, want := range []string{
		"Name:         budget-demo",
		"State:        Warning",
		"Action:       WarnOnly",
		"Warn At:      60%, 80%",
		"Target:       task/demo-task",
		"Target UID:   task-uid-1",
		"Active Duration: 10s",
		"6.25s / 10s",
		"Conditions:",
		"WithinLimits",
		"Warning",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("describeBudget() missing %q:\n%s", want, got)
		}
	}
}

func TestDescribeTaskShowsWithinBudgetCondition(t *testing.T) {
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "demo-task", Atespace: "default", Uid: "task-uid-1"},
		Status: &v1alpha1.TaskStatus{
			State:    v1alpha1.TaskState_TASK_STATE_SUSPENDED,
			Actor:    "demo-task",
			ActorUid: "actor-uid-1",
			Conditions: []*v1alpha1.Condition{
				{Type: v1alpha1.ConditionReady, Status: "False", Reason: v1alpha1.ReasonSuspended, Message: "Actor is suspended"},
				{Type: v1alpha1.ConditionWithinBudget, Status: "False", Reason: v1alpha1.ReasonBudgetExhausted, Message: `Budget "budget-demo" exhausted`},
			},
		},
	}

	var buf strings.Builder
	describeTask(&buf, task)
	got := buf.String()
	for _, want := range []string{"WithinBudget", "False", "BudgetExhausted", `Budget "budget-demo" exhausted`} {
		if !strings.Contains(got, want) {
			t.Errorf("describeTask() missing %q:\n%s", want, got)
		}
	}
}

func TestSSHNotRunningError_BudgetExhaustedHint(t *testing.T) {
	exhaustedTask := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "budget-demo-task"},
		Status: &v1alpha1.TaskStatus{
			State: v1alpha1.TaskState_TASK_STATE_SUSPENDED,
			Conditions: []*v1alpha1.Condition{
				{
					Type:    v1alpha1.ConditionWithinBudget,
					Status:  "False",
					Reason:  v1alpha1.ReasonBudgetExhausted,
					Message: `Budget "budget-demo" exhausted: active duration 10s reached limit 10s`,
				},
			},
		},
	}
	err := sshNotRunningError("budget-demo-task", exhaustedTask)
	for _, want := range []string{"budget is exhausted", "ax resume task budget-demo-task", "budget-demo"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("sshNotRunningError(exhausted) = %q, missing %q", err.Error(), want)
		}
	}

	normalTask := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "plain-task"},
		Status:   &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_SUSPENDED},
	}
	plainErr := sshNotRunningError("plain-task", normalTask)
	wantPlain := `task "plain-task" is in state "Suspended" (must be Running to ssh)`
	if plainErr.Error() != wantPlain {
		t.Errorf("sshNotRunningError(normal) = %q, want %q", plainErr.Error(), wantPlain)
	}
}

func captureStdout(t *testing.T, fn func() error) (string, error) {
	t.Helper()
	output, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = output
	defer func() {
		os.Stdout = stdout
		_ = output.Close()
	}()
	runErr := fn()
	data, readErr := os.ReadFile(output.Name())
	if readErr != nil {
		t.Fatal(readErr)
	}
	return string(data), runErr
}

func TestBudgetCLIEndToEnd(t *testing.T) {
	st := memory.NewStore()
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
	dir := t.TempDir()

	taskFile := filepath.Join(dir, "task.yaml")
	if err := os.WriteFile(taskFile, []byte(`apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: cli-demo-task
  atespace: default
spec:
  profile:
    image: alpine
`), 0o600); err != nil {
		t.Fatal(err)
	}
	budget10File := filepath.Join(dir, "budget-10s.yaml")
	if err := os.WriteFile(budget10File, []byte(`apiVersion: ax.io/v1alpha1
kind: Budget
metadata:
  name: cli-budget
  atespace: default
spec:
  target:
    task:
      name: cli-demo-task
  limits:
    activeDuration: "10s"
`), 0o600); err != nil {
		t.Fatal(err)
	}
	budget30File := filepath.Join(dir, "budget-30s.yaml")
	if err := os.WriteFile(budget30File, []byte(`apiVersion: ax.io/v1alpha1
kind: Budget
metadata:
  name: cli-budget
  atespace: default
spec:
  target:
    task:
      name: cli-demo-task
  limits:
    activeDuration: "30s"
`), 0o600); err != nil {
		t.Fatal(err)
	}

	// Apply task + budget.
	if out, err := captureStdout(t, func() error { return runApply(addr, nil, []string{"-f", taskFile}) }); err != nil || !strings.Contains(out, "task.ax.io/cli-demo-task created") {
		t.Fatalf("apply task = (%q, %v)", out, err)
	}
	if out, err := captureStdout(t, func() error { return runApply(addr, nil, []string{"-f", budget10File}) }); err != nil || !strings.Contains(out, "budget.ax.io/cli-budget created") {
		t.Fatalf("apply budget 10s = (%q, %v)", out, err)
	}
	// Re-apply identical budget -> unchanged.
	if out, err := captureStdout(t, func() error { return runApply(addr, nil, []string{"-f", budget10File}) }); err != nil || !strings.Contains(out, "budget.ax.io/cli-budget unchanged") {
		t.Fatalf("re-apply budget 10s = (%q, %v)", out, err)
	}
	// Apply updated budget -> configured.
	if out, err := captureStdout(t, func() error { return runApply(addr, nil, []string{"-f", budget30File}) }); err != nil || !strings.Contains(out, "budget.ax.io/cli-budget configured") {
		t.Fatalf("apply budget 30s = (%q, %v)", out, err)
	}

	// ax get budgets
	listOut, err := captureStdout(t, func() error { return runGet(addr, "default", []string{"budgets"}) })
	if err != nil {
		t.Fatalf("runGet budgets: %v", err)
	}
	for _, want := range []string{"NAME", "ACTION", "USED/LIMIT", "cli-budget", "task/cli-demo-task", "Suspend", "Active", "0s / 30s"} {
		if !strings.Contains(listOut, want) {
			t.Errorf("runGet budgets missing %q:\n%s", want, listOut)
		}
	}

	// ax get budget cli-budget (YAML)
	yamlOut, err := captureStdout(t, func() error { return runGet(addr, "default", []string{"budget", "cli-budget"}) })
	if err != nil {
		t.Fatalf("runGet budget: %v", err)
	}
	var parsed v1alpha1.Budget
	if err := yaml.Unmarshal([]byte(yamlOut), &parsed); err != nil {
		t.Fatalf("unmarshaling budget YAML: %v\n%s", err, yamlOut)
	}
	if parsed.GetMetadata().GetName() != "cli-budget" || parsed.GetSpec().GetLimits().GetActiveDuration().AsDuration() != 30*time.Second {
		t.Fatalf("unexpected YAML budget: %+v", &parsed)
	}

	// ax describe budget cli-budget
	descOut, err := captureStdout(t, func() error { return runDescribe(addr, "default", []string{"budget", "cli-budget"}) })
	if err != nil {
		t.Fatalf("runDescribe budget: %v", err)
	}
	for _, want := range []string{"Name:         cli-budget", "Target:       task/cli-demo-task", "0s / 30s", "Bound"} {
		if !strings.Contains(descOut, want) {
			t.Errorf("runDescribe budget missing %q:\n%s", want, descOut)
		}
	}

	// ax delete budget cli-budget
	delOut, err := captureStdout(t, func() error { return runDelete(addr, "default", []string{"budget", "cli-budget"}) })
	if err != nil || strings.TrimSpace(delOut) != "budget.ax.io/cli-budget deleted" {
		t.Fatalf("runDelete budget = (%q, %v)", delOut, err)
	}
}
