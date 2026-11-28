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

package memory_test

import (
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func TestListPagination(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()
	for _, name := range []string{"c", "a", "b"} {
		if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
			Metadata: &v1alpha1.ObjectMeta{Name: "ws-" + name, Atespace: "default"},
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveTask(ctx, &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: "task-" + name, Atespace: "default"},
		}); err != nil {
			t.Fatal(err)
		}
	}

	wsNames := func(items []*v1alpha1.Workspace) []string {
		var out []string
		for _, ws := range items {
			out = append(out, ws.GetMetadata().GetName())
		}
		return out
	}
	taskNames := func(items []*v1alpha1.Task) []string {
		var out []string
		for _, task := range items {
			out = append(out, task.GetMetadata().GetName())
		}
		return out
	}

	page, err := s.ListWorkspaces(ctx, "default", 1, 1)
	if err != nil || !slices.Equal(wsNames(page), []string{"ws-b"}) {
		t.Fatalf("ListWorkspaces(limit=1, offset=1) = %v, %v; want [ws-b]", wsNames(page), err)
	}

	// Negative offset clamps to 0 and limit <= 0 applies default page limit.
	allWS, err := s.ListWorkspaces(ctx, "default", 0, -5)
	if err != nil || !slices.Equal(wsNames(allWS), []string{"ws-a", "ws-b", "ws-c"}) {
		t.Fatalf("ListWorkspaces(limit=0, offset=-5) = %v, %v; want [ws-a ws-b ws-c]", wsNames(allWS), err)
	}
	allTasks, err := s.ListTasks(ctx, "default", store.TaskFilter{}, 0, -1)
	if err != nil || !slices.Equal(taskNames(allTasks), []string{"task-a", "task-b", "task-c"}) {
		t.Fatalf("ListTasks(limit=0, offset=-1) = %v, %v; want [task-a task-b task-c]", taskNames(allTasks), err)
	}

	empty, err := s.ListWorkspaces(ctx, "default", 10, 99)
	if err != nil || len(empty) != 0 {
		t.Fatalf("ListWorkspaces(offset=99) = %v, %v; want empty", wsNames(empty), err)
	}

	// Large limit + positive offset must not overflow int64 and panic.
	maxWS, err := s.ListWorkspaces(ctx, "default", math.MaxInt64, 1)
	if err != nil || !slices.Equal(wsNames(maxWS), []string{"ws-b", "ws-c"}) {
		t.Fatalf("ListWorkspaces(limit=MaxInt64, offset=1) = %v, %v; want [ws-b ws-c]", wsNames(maxWS), err)
	}
	maxTasks, err := s.ListTasks(ctx, "default", store.TaskFilter{}, math.MaxInt64, 1)
	if err != nil || !slices.Equal(taskNames(maxTasks), []string{"task-b", "task-c"}) {
		t.Fatalf("ListTasks(limit=MaxInt64, offset=1) = %v, %v; want [task-b task-c]", taskNames(maxTasks), err)
	}
}

func TestUpdateWorkspaceStatus(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.UpdateWorkspaceStatus(ctx, "default", "missing", &v1alpha1.WorkspaceStatus{Phase: v1alpha1.WorkspacePhaseReady}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("UpdateWorkspaceStatus(missing) = %v, want ErrNotFound", err)
	}

	if err := s.SaveWorkspace(ctx, &v1alpha1.Workspace{
		Metadata: &v1alpha1.ObjectMeta{Name: "ws-1", Atespace: "default"},
	}); err != nil {
		t.Fatal(err)
	}

	st := &v1alpha1.WorkspaceStatus{
		Phase:          v1alpha1.WorkspacePhaseFailed,
		LastSetupError: "clone failed",
	}
	if err := s.UpdateWorkspaceStatus(ctx, "default", "ws-1", st); err != nil {
		t.Fatalf("UpdateWorkspaceStatus: %v", err)
	}
	// Mutating caller's status after update must not mutate stored workspace.
	st.Phase = v1alpha1.WorkspacePhaseReady

	got, err := s.GetWorkspace(ctx, "default", "ws-1")
	if err != nil {
		t.Fatalf("GetWorkspace: %v", err)
	}
	if got.GetStatus().GetPhase() != v1alpha1.WorkspacePhaseFailed || got.GetStatus().GetLastSetupError() != "clone failed" {
		t.Fatalf("stored workspace status = %+v, want Failed / clone failed", got.GetStatus())
	}
}

func TestDeleteModel(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.SaveModel(ctx, &v1alpha1.Model{Metadata: &v1alpha1.ObjectMeta{Name: "m", Atespace: "default"}}); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteModel(ctx, "default", "m"); err != nil {
		t.Fatalf("DeleteModel: %v", err)
	}
	if err := s.DeleteModel(ctx, "default", "m"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("DeleteModel(missing) = %v, want ErrNotFound", err)
	}
}

func TestSaveAndUpdateTask(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if err := s.UpdateTaskStatus(ctx, "default", "missing", &v1alpha1.TaskStatus{}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("UpdateTaskStatus(missing) = %v, want ErrNotFound", err)
	}

	// SaveTask preserves TASK_STATE_UNSPECIFIED rather than coercing to QUEUED.
	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default"},
	}); err != nil {
		t.Fatalf("SaveTask: %v", err)
	}
	got, err := s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_UNSPECIFIED {
		t.Fatalf("stored state = %v, want UNSPECIFIED", got.GetStatus().GetState())
	}

	st := &v1alpha1.TaskStatus{State: v1alpha1.TaskState_TASK_STATE_QUEUED}
	if err := s.UpdateTaskStatus(ctx, "default", "t1", st); err != nil {
		t.Fatalf("UpdateTaskStatus: %v", err)
	}
	// Mutating caller's status after update must not mutate stored task.
	st.State = v1alpha1.TaskState_TASK_STATE_QUEUED

	got, err = s.GetTask(ctx, "default", "t1")
	if err != nil {
		t.Fatalf("GetTask after update: %v", err)
	}
	if got.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_QUEUED {
		t.Fatalf("stored state after update = %v, want QUEUED", got.GetStatus().GetState())
	}
}

func TestListTasks_PrePaginationFilters(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	tasks := []*v1alpha1.Task{
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "t1", Atespace: "default", Labels: map[string]string{"env": "prod", "tier": "a"}},
			Spec:     &v1alpha1.TaskSpec{Agent: "ag-1", ParentTask: "root", SessionId: "sess-1"},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "t2", Atespace: "default", Labels: map[string]string{"env": "dev"}},
			Spec:     &v1alpha1.TaskSpec{Agent: "ag-2", ParentTask: "other", SessionId: "sess-2"},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "t3", Atespace: "default", Labels: map[string]string{"env": "prod", "tier": "b"}},
			Spec:     &v1alpha1.TaskSpec{Agent: "ag-1", ParentTask: "root", SessionId: "sess-1"},
		},
		{
			Metadata: &v1alpha1.ObjectMeta{Name: "t4", Atespace: "default", Labels: map[string]string{"env": "prod", "tier": "a"}},
			Spec:     &v1alpha1.TaskSpec{Agent: "ag-1", ParentTask: "root", SessionId: "sess-1"},
		},
	}
	for _, tk := range tasks {
		if err := s.SaveTask(ctx, tk); err != nil {
			t.Fatal(err)
		}
	}

	names := func(items []*v1alpha1.Task) []string {
		out := make([]string, 0, len(items))
		for _, item := range items {
			out = append(out, item.GetMetadata().GetName())
		}
		return out
	}

	// Pre-pagination filtering: limit=1, offset=1 over Agent="ag-1" + Labels{"env":"prod"}
	// matches [t1, t3, t4] before pagination, so offset=1 limit=1 MUST yield [t3].
	got, err := s.ListTasks(ctx, "default", store.TaskFilter{
		Agent:      "ag-1",
		ParentTask: "root",
		SessionID:  "sess-1",
		Labels:     map[string]string{"env": "prod"},
	}, 1, 1)
	if err != nil || !slices.Equal(names(got), []string{"t3"}) {
		t.Fatalf("filtered page = %v, %v; want [t3]", names(got), err)
	}

	gotMultiLabel, err := s.ListTasks(ctx, "default", store.TaskFilter{
		Labels: map[string]string{"env": "prod", "tier": "a"},
	}, 10, 0)
	if err != nil || !slices.Equal(names(gotMultiLabel), []string{"t1", "t4"}) {
		t.Fatalf("multi-label filter = %v, %v; want [t1 t4]", names(gotMultiLabel), err)
	}
}

func TestAgentCRUD(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if _, err := s.GetAgent(ctx, "default", "missing"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAgent(missing) = %v, want ErrNotFound", err)
	}
	if err := s.UpdateAgentStatus(ctx, "default", "missing", &v1alpha1.AgentStatus{}); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("UpdateAgentStatus(missing) = %v, want ErrNotFound", err)
	}

	for _, name := range []string{"ag-b", "ag-a"} {
		if err := s.SaveAgent(ctx, &v1alpha1.Agent{
			Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: "default"},
			Spec:     &v1alpha1.AgentSpec{Gateway: &v1alpha1.GatewayRef{Name: "gw"}},
		}); err != nil {
			t.Fatal(err)
		}
	}

	st := &v1alpha1.AgentStatus{TotalTasks: 3, OrchestratorActor: "ax-agent-1234"}
	if err := s.UpdateAgentStatus(ctx, "default", "ag-a", st); err != nil {
		t.Fatal(err)
	}
	st.TotalTasks = 99 // must not mutate stored copy

	got, err := s.GetAgent(ctx, "default", "ag-a")
	if err != nil {
		t.Fatal(err)
	}
	if got.GetStatus().GetTotalTasks() != 3 || got.GetStatus().GetOrchestratorActor() != "ax-agent-1234" {
		t.Fatalf("unexpected agent status: %+v", got.GetStatus())
	}

	page, err := s.ListAgents(ctx, "default", 1, 1)
	if err != nil || len(page) != 1 || page[0].GetMetadata().GetName() != "ag-b" {
		t.Fatalf("ListAgents(limit=1, offset=1) = %v, %v; want [ag-b]", page, err)
	}

	if err := s.DeleteAgent(ctx, "default", "ag-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetAgent(ctx, "default", "ag-a"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetAgent(deleted) = %v, want ErrNotFound", err)
	}
}

func TestTaskForkTags(t *testing.T) {
	ctx := t.Context()
	s := memory.NewStore()

	if _, err := s.GetTaskForkTag(ctx, "default", "child"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetTaskForkTag(missing) = %v, want ErrNotFound", err)
	}
	if err := s.SaveTaskForkTag(ctx, "default", "child", "ax-fork-0123456789abcdef"); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTaskForkTag(ctx, "default", "child")
	if err != nil || got != "ax-fork-0123456789abcdef" {
		t.Fatalf("GetTaskForkTag = %q, %v; want ax-fork-0123456789abcdef", got, err)
	}
	if err := s.DeleteTaskForkTag(ctx, "default", "child"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetTaskForkTag(ctx, "default", "child"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetTaskForkTag(after delete) = %v, want ErrNotFound", err)
	}

	// DeleteTask must also clean up any leftover task_fork_tags entry.
	if err := s.SaveTask(ctx, &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "child-with-tag", Atespace: "default"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveTaskForkTag(ctx, "default", "child-with-tag", "ax-fork-fedcba9876543210"); err != nil {
		t.Fatal(err)
	}
	if err := s.DeleteTask(ctx, "default", "child-with-tag"); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetTaskForkTag(ctx, "default", "child-with-tag"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("GetTaskForkTag(after DeleteTask) = %v, want ErrNotFound", err)
	}
}
