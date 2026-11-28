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
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/ax/runner"
)

func TestRun_ExportsSessionIDEnvAndFile(t *testing.T) {
	h := newHarness(t)
	h.cfg.RunDir = filepath.Join(t.TempDir(), "run")
	h.task.Spec.SessionId = "sess-v05-direct"
	h.task.Spec.Env = []*v1alpha1.EnvVar{
		// Task spec.env must not override authoritative AX_SESSION_ID.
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
}
