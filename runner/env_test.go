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

package runner_test

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/ax/runner"
	"gopkg.in/yaml.v3"
)

func TestRun_ExportsSessionIDEnvAndFile(t *testing.T) {
	h := newHarness(t)
	h.cfg.RunDir = filepath.Join(t.TempDir(), "run")
	h.task.Spec.SessionId = "sess-v05-direct"
	h.task.Spec.Env = []*v1alpha1.EnvVar{
		// Task spec.env must not override authoritative AX_SESSION_ID in either
		// the child command env or the runner process / ax ssh env (#791).
		{Name: runner.SessionIDEnv, Value: "spoofed"},
	}
	h.task.Spec.Commands = []string{"sh", "-c", `printf '%s|%s' "$AX_SESSION_ID" "$(cat "$AX_SESSION_FILE")" > "$AX_OUTPUT_FILE"`}

	if exit := h.runUntilCommandExits(t); exit.Err != nil {
		t.Fatalf("unexpected exit: %+v", exit)
	}
	out, err := os.ReadFile(filepath.Join(h.wsPath, ".ax", "output"))
	if err != nil {
		t.Fatalf("reading output: %v", err)
	}
	if got := strings.TrimSpace(string(out)); got != "sess-v05-direct|sess-v05-direct" {
		t.Fatalf("AX_SESSION_ID|AX_SESSION_FILE = %q, want %q", got, "sess-v05-direct|sess-v05-direct")
	}
	// Verify runner process env (inherited by ax ssh guest sessions) is not spoofed.
	if got := os.Getenv(runner.SessionIDEnv); got != "sess-v05-direct" {
		t.Fatalf("runner process os.Getenv(%s) = %q, want %q", runner.SessionIDEnv, got, "sess-v05-direct")
	}
}

// TestRun_AwaitPushAcceptsForkedChildOnRestoredSnapshot simulates a forked
// actor waking from a snapshot of its parent task: the runner already accepted
// the parent push, and then receives a push for the forked child task
// (spec.parent_task == parent.metadata.name). The runner must stop the parent
// command, accept the child (202), run the child's command on the snapshotted
// workspace with the child's AX_SESSION_ID, and still reject unrelated tasks
// with 409.
func TestRun_AwaitPushAcceptsForkedChildOnRestoredSnapshot(t *testing.T) {
	h := newHarness(t)
	h.cfg.AwaitPush = true
	h.cfg.Task = nil
	h.cfg.Workspace = nil
	h.cfg.RunDir = filepath.Join(t.TempDir(), "run")
	drop := false
	h.cfg.DropPrivileges = &drop
	exits := make(chan runner.CommandExit, 4)
	h.cfg.OnCommandExit = func(e runner.CommandExit) { exits <- e }
	h.start(t)
	waitHealthy(t, h.cfg.Port)

	base := fmt.Sprintf("http://127.0.0.1:%d", h.cfg.Port)
	postTask := func(task *v1alpha1.Task) int {
		t.Helper()
		b, err := yaml.Marshal(task)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := http.Post(base+v1alpha1.RunnerTaskPath, "application/yaml", strings.NewReader(string(b)))
		if err != nil {
			t.Fatalf("POST task: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	waitWorkspaceCheck := func() {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			resp, err := http.Get(base + "/readyz?check=workspace")
			if err == nil {
				resp.Body.Close()
				if resp.StatusCode == http.StatusOK {
					return
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		t.Fatal("timed out waiting for /readyz?check=workspace == 200")
	}

	parentOut := filepath.Join(h.wsPath, "parent-artifact.txt")
	childOut := filepath.Join(h.wsPath, "child-result.txt")

	parent := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "coder", Uid: "uid-coder"},
		Spec: &v1alpha1.TaskSpec{
			Workspace: &v1alpha1.WorkspaceRef{Name: "ws", Path: h.wsPath},
			SessionId: "sess-parent",
			Commands:  []string{"sh", "-c", fmt.Sprintf("echo from-parent > %q && exec sleep 30", parentOut)},
		},
	}
	if code := postTask(parent); code != http.StatusAccepted {
		t.Fatalf("parent push status = %d, want 202", code)
	}
	waitWorkspaceCheck()
	// Wait briefly for parent artifact to be written before fork push.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(parentOut); err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Unrelated task MUST still be rejected with 409.
	unrelated := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "stranger", Uid: "uid-stranger"},
		Spec:     &v1alpha1.TaskSpec{Commands: []string{"true"}},
	}
	if code := postTask(unrelated); code != http.StatusConflict {
		t.Fatalf("unrelated task push status = %d, want 409", code)
	}

	// Forked child task MUST be accepted (202), stop parent, and run on the same workspace.
	child := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Atespace: "default", Name: "verifier", Uid: "uid-verifier"},
		Spec: &v1alpha1.TaskSpec{
			Workspace:  &v1alpha1.WorkspaceRef{Name: "ws", Path: h.wsPath},
			ParentTask: "coder",
			SessionId:  "sess-child",
			Commands:   []string{"sh", "-c", fmt.Sprintf("printf '%%s|%%s' \"$(cat %q)\" \"$AX_SESSION_ID\" > %q", parentOut, childOut)},
		},
	}
	if code := postTask(child); code != http.StatusAccepted {
		t.Fatalf("forked child push status = %d, want 202", code)
	}
	waitWorkspaceCheck()

	// Wait for child command to write childOut.
	deadline = time.Now().Add(5 * time.Second)
	var got string
	for time.Now().Before(deadline) {
		if b, err := os.ReadFile(childOut); err == nil && len(b) > 0 {
			got = strings.TrimSpace(string(b))
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if got != "from-parent|sess-child" {
		t.Fatalf("forked child output = %q, want %q", got, "from-parent|sess-child")
	}

	// Verify parent was stopped before child ran and child exited cleanly.
	select {
	case parentExit := <-exits:
		if parentExit.Err == nil {
			t.Fatalf("expected parent sleep command to be terminated on fork push, got exit 0")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for parent command exit")
	}
	select {
	case childExit := <-exits:
		if childExit.Err != nil || childExit.ExitCode != 0 {
			t.Fatalf("child command exit = %+v, want clean exit 0", childExit)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for child command exit")
	}
}
