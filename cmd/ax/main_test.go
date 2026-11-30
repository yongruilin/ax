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
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

func TestApplyAtespace(t *testing.T) {
	// Exercise flag parsing and dispatch as well as the resource RPCs.
	binary := filepath.Join(t.TempDir(), "ax")
	if output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("building CLI: %v\n%s", err, output)
	}
	for _, kind := range []string{"Task", "Workspace", "Gateway", "Model"} {
		for _, tc := range []struct {
			name             string
			manifestAtespace string
			flags            []string
			wantAtespace     string
			wantErr          string
		}{
			{name: "default", wantAtespace: "default"},
			{name: "flag only", flags: []string{"-a", "team-a"}, wantAtespace: "team-a"},
			{name: "manifest only", manifestAtespace: "team-a", wantAtespace: "team-a"},
			{name: "matching", manifestAtespace: "team-a", flags: []string{"--atespace", "team-a"}, wantAtespace: "team-a"},
			{name: "conflicting", manifestAtespace: "team-a", flags: []string{"--atespace=team-b"}, wantErr: `metadata.atespace "team-a" does not match --atespace "team-b"`},
			{name: "explicit default", manifestAtespace: "team-a", flags: []string{"-a", "default"}, wantErr: `metadata.atespace "team-a" does not match --atespace "default"`},
		} {
			t.Run(kind+"/"+tc.name, func(t *testing.T) {
				s := memory.NewStore()
				listener, err := net.Listen("tcp", "127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				srv := server.NewServer(s, newTestTaskManager(substratetest.NewServer(t))).GRPCServer()
				t.Cleanup(srv.Stop)
				go func() { _ = srv.Serve(listener) }()

				path := filepath.Join(t.TempDir(), "resource.yaml")
				manifest := fmt.Sprintf("apiVersion: ax.io/v1alpha1\nkind: %s\nmetadata:\n  name: example\n", kind)
				if tc.manifestAtespace != "" {
					manifest += fmt.Sprintf("  atespace: %q\n", tc.manifestAtespace)
				}
				if kind == "Task" {
					manifest += "spec:\n  profile:\n    image: alpine\n"
				} else {
					manifest += "spec: {}\n"
				}
				if err := os.WriteFile(path, []byte(manifest), 0600); err != nil {
					t.Fatal(err)
				}
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				args := append([]string{"--server", listener.Addr().String(), "apply", "-f", path}, tc.flags...)
				output, err := exec.CommandContext(ctx, binary, args...).CombinedOutput()
				if tc.wantErr != "" {
					var exitErr *exec.ExitError
					if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || !strings.Contains(string(output), tc.wantErr) {
						t.Fatalf("expected exit 1 with %q, got %v\n%s", tc.wantErr, err, output)
					}
				} else {
					wantOutput := strings.ToLower(kind) + ".ax.io/example created\n"
					if err != nil || string(output) != wantOutput {
						t.Fatalf("expected %q, got %v\n%s", wantOutput, err, output)
					}
					// Tasks are immutable; other resources remain unchanged on reapply.
					output, err = exec.CommandContext(ctx, binary, args...).CombinedOutput()
					if kind == "Task" {
						var exitErr *exec.ExitError
						wantErr := fmt.Sprintf("code = FailedPrecondition desc = task %s/example already exists and is immutable", tc.wantAtespace)
						if !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || !strings.Contains(string(output), wantErr) {
							t.Fatalf("expected exit 1 with %q on reapply, got %v\n%s", wantErr, err, output)
						}
					} else {
						wantOutput = strings.ToLower(kind) + ".ax.io/example unchanged\n"
						if err != nil || string(output) != wantOutput {
							t.Fatalf("expected %q on reapply, got %v\n%s", wantOutput, err, output)
						}
					}
				}

				for _, atespace := range []string{"default", "team-a", "team-b"} {
					var meta *v1alpha1.ObjectMeta
					var getErr error
					switch kind {
					case "Task":
						resource, err := s.GetTask(ctx, atespace, "example")
						meta, getErr = resource.GetMetadata(), err
					case "Workspace":
						resource, err := s.GetWorkspace(ctx, atespace, "example")
						meta, getErr = resource.GetMetadata(), err
					case "Gateway":
						resource, err := s.GetGateway(ctx, atespace, "example")
						meta, getErr = resource.GetMetadata(), err
					case "Model":
						resource, err := s.GetModel(ctx, atespace, "example")
						meta, getErr = resource.GetMetadata(), err
					}
					if atespace == tc.wantAtespace {
						if getErr != nil || meta.GetAtespace() != atespace {
							t.Errorf("expected resource in %q, got metadata %v, error %v", atespace, meta, getErr)
						}
					} else if !errors.Is(getErr, store.ErrNotFound) {
						t.Errorf("expected no resource in %q, got metadata %v, error %v", atespace, meta, getErr)
					}
				}
			})
		}
	}
}

func TestRunApplyEmptyDocuments(t *testing.T) {
	const first = "apiVersion: ax.io/v1alpha1\nkind: Workspace\nmetadata:\n  name: first\nspec: {}\n"
	second := strings.Replace(first, "name: first", "name: second", 1)
	for _, tc := range []struct {
		name      string
		manifest  string
		wantNames []string
		wantErr   string
	}{
		{name: "empty file"},
		{name: "empty documents only", manifest: "---\n# empty\n---\n"},
		{name: "leading empty document", manifest: "---\n---\n" + first, wantNames: []string{"first"}},
		{name: "trailing separator", manifest: first + "---\n", wantNames: []string{"first"}},
		{name: "middle empty documents", manifest: first + "---\n# empty\n---\n---\n" + second, wantNames: []string{"first", "second"}},
		{name: "missing kind", manifest: first + "---\n---\n{}\n---\n" + second, wantNames: []string{"first"}, wantErr: "applying document 3: missing kind"},
		{name: "explicit null", manifest: "null\n", wantErr: "applying document 1: missing kind"},
		{name: "tagged null", manifest: "!!null\n", wantErr: "applying document 1: missing kind"},
		{name: "tagged quoted null", manifest: "!!null \"\"\n", wantErr: "applying document 1: missing kind"},
		{name: "empty string", manifest: "\"\"\n", wantErr: "applying document 1: reading kind"},
		{name: "invalid YAML", manifest: first + "---\n[\n", wantNames: []string{"first"}, wantErr: "decoding document 2:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := memory.NewStore()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			srv := server.NewServer(s, newTestTaskManager(substratetest.NewServer(t))).GRPCServer()
			t.Cleanup(srv.Stop)
			go func() { _ = srv.Serve(listener) }()

			path := filepath.Join(t.TempDir(), "manifest.yaml")
			if err := os.WriteFile(path, []byte(tc.manifest), 0600); err != nil {
				t.Fatal(err)
			}
			// runApply writes to os.Stdout, so these subtests must remain sequential.
			output, err := os.CreateTemp(t.TempDir(), "stdout")
			if err != nil {
				t.Fatal(err)
			}
			stdout := os.Stdout
			os.Stdout = output
			t.Cleanup(func() {
				os.Stdout = stdout
				_ = output.Close()
			})

			runErr := runApply(listener.Addr().String(), nil, []string{"-f", path})
			if tc.wantErr == "" {
				if runErr != nil {
					t.Fatal(runErr)
				}
			} else if runErr == nil || !strings.Contains(runErr.Error(), tc.wantErr) {
				t.Fatalf("expected error containing %q, got %v", tc.wantErr, runErr)
			}
			var wantOutput strings.Builder
			for _, name := range tc.wantNames {
				if _, err := s.GetWorkspace(context.Background(), "default", name); err != nil {
					t.Fatalf("expected workspace %q to be created: %v", name, err)
				}
				wantOutput.WriteString("workspace.ax.io/" + name + " created\n")
			}
			data, err := os.ReadFile(output.Name())
			if err != nil {
				t.Fatal(err)
			}
			if string(data) != wantOutput.String() {
				t.Fatalf("expected output %q, got %q", wantOutput.String(), data)
			}
		})
	}
}

func TestRunGetResourceAliases(t *testing.T) {
	const atespace = "test-space"
	s := memory.NewStore()
	for _, name := range []string{"target", "other"} {
		meta := &v1alpha1.ObjectMeta{Name: name, Atespace: atespace}
		if err := s.SaveTask(context.Background(), &v1alpha1.Task{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveWorkspace(context.Background(), &v1alpha1.Workspace{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveGateway(context.Background(), &v1alpha1.Gateway{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveModel(context.Background(), &v1alpha1.Model{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewServer(s, newTestTaskManager(substratetest.NewServer(t))).GRPCServer()
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(listener) }()

	for _, resource := range []string{"task", "workspace", "gateway", "model"} {
		for _, alias := range []string{resource, resource + "s"} {
			for _, tc := range []struct {
				name         string
				resourceName string
			}{
				{name: "list"},
				{name: "get", resourceName: "target"},
				{name: "missing", resourceName: "missing"},
			} {
				t.Run(alias+"/"+tc.name, func(t *testing.T) {
					// runGet writes to os.Stdout, so these subtests must remain sequential.
					output, err := os.CreateTemp(t.TempDir(), "stdout")
					if err != nil {
						t.Fatal(err)
					}
					stdout := os.Stdout
					os.Stdout = output
					t.Cleanup(func() {
						os.Stdout = stdout
						_ = output.Close()
					})

					args := []string{alias}
					if tc.resourceName != "" {
						args = append(args, tc.resourceName)
					}
					runErr := runGet(listener.Addr().String(), atespace, args)
					data, err := os.ReadFile(output.Name())
					if err != nil {
						t.Fatal(err)
					}
					if tc.name == "missing" {
						if status.Code(runErr) != codes.NotFound {
							t.Fatalf("expected NotFound, got %v; output: %s", runErr, data)
						}
						if len(data) != 0 {
							t.Fatalf("unexpected output for missing resource: %s", data)
						}
						return
					}
					if runErr != nil {
						t.Fatal(runErr)
					}
					if tc.name == "get" {
						var got struct {
							Metadata struct {
								Name     string `yaml:"name"`
								Atespace string `yaml:"atespace"`
							} `yaml:"metadata"`
						}
						if err := yaml.Unmarshal(data, &got); err != nil {
							t.Fatalf("expected resource YAML, got %q: %v", data, err)
						}
						if got.Metadata.Name != tc.resourceName || got.Metadata.Atespace != atespace {
							t.Fatalf("unexpected resource metadata: %+v", got.Metadata)
						}
						return
					}
					rows := strings.Split(strings.TrimSpace(string(data)), "\n")
					if len(rows) != 3 {
						t.Fatalf("expected header and two resources, got %q", data)
					}
					seen := make(map[string]bool)
					for _, row := range rows[1:] {
						fields := strings.Fields(row)
						if len(fields) < 2 || fields[1] != atespace {
							t.Fatalf("unexpected resource row: %q", row)
						}
						seen[fields[0]] = true
					}
					if !seen["target"] || !seen["other"] {
						t.Fatalf("expected both resources, got %q", data)
					}
				})
			}
		}
	}
}

// TestRunGetListsEveryPage checks that `ax get <kind>` follows the next page
// token instead of stopping after the first page.
func TestRunGetListsEveryPage(t *testing.T) {
	// One resource more than a page of the default size.
	const atespace, count = "test-space", 51
	s := memory.NewStore()
	for i := range count {
		meta := &v1alpha1.ObjectMeta{Name: fmt.Sprintf("r%02d", i), Atespace: atespace}
		if err := s.SaveTask(context.Background(), &v1alpha1.Task{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveWorkspace(context.Background(), &v1alpha1.Workspace{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveGateway(context.Background(), &v1alpha1.Gateway{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveModel(context.Background(), &v1alpha1.Model{Metadata: meta}); err != nil {
			t.Fatal(err)
		}
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewServer(s, newTestTaskManager(substratetest.NewServer(t))).GRPCServer()
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(listener) }()

	for _, resource := range []string{"tasks", "workspaces", "gateways", "models"} {
		t.Run(resource, func(t *testing.T) {
			// runGet writes to os.Stdout, so these subtests must remain sequential.
			output, err := os.CreateTemp(t.TempDir(), "stdout")
			if err != nil {
				t.Fatal(err)
			}
			stdout := os.Stdout
			os.Stdout = output
			t.Cleanup(func() {
				os.Stdout = stdout
				_ = output.Close()
			})

			if err := runGet(listener.Addr().String(), atespace, []string{resource}); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(output.Name())
			if err != nil {
				t.Fatal(err)
			}
			if rows := strings.Split(strings.TrimSpace(string(data)), "\n"); len(rows) != count+1 {
				t.Fatalf("expected header and %d resources, got %d rows", count, len(rows))
			}
		})
	}
}

// newTestTaskManager returns a TaskManager that runs tasks on sub.
func newTestTaskManager(sub *substratetest.Server) *controller.TaskManager {
	return controller.NewTaskManager(sub.Client())
}

func TestRunDeleteTask(t *testing.T) {
	s := memory.NewStore()
	meta := &v1alpha1.ObjectMeta{Name: "task-to-delete", Atespace: "default"}
	if err := s.SaveTask(context.Background(), &v1alpha1.Task{Metadata: meta}); err != nil {
		t.Fatal(err)
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deleted := make(chan struct{})
	sub := substratetest.NewServer(t)
	sub.SetOnDeleteActor(func() {
		time.Sleep(100 * time.Millisecond)
		close(deleted)
	})
	srv := server.NewServer(s, newTestTaskManager(sub)).GRPCServer()
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(listener) }()

	output, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = output
	t.Cleanup(func() {
		os.Stdout = stdout
		_ = output.Close()
	})

	runErr := runDelete(listener.Addr().String(), "default", []string{"task", "task-to-delete"})
	if runErr != nil {
		t.Fatalf("runDelete failed: %v", runErr)
	}

	// Verify actor deletion finished before runDelete returned
	select {
	case <-deleted:
	default:
		t.Fatal("expected actor deletion to complete before runDelete returned")
	}

	data, err := os.ReadFile(output.Name())
	if err != nil {
		t.Fatal(err)
	}
	wantOutput := "task.ax.io/task-to-delete deleted\n"
	if string(data) != wantOutput {
		t.Fatalf("expected output %q, got %q", wantOutput, string(data))
	}

	// Verify task is deleted from store
	_, err = s.GetTask(context.Background(), "default", "task-to-delete")
	if !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected task to be NotFound after deletion, got %v", err)
	}
}

func TestParseGlobalArgs(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want globalArgs
	}{
		{
			name: "flags before and after the command",
			args: []string{"-a", "team", "get", "tasks", "--namespace=ax"},
			want: globalArgs{cmd: "get", args: []string{"tasks"}, atespace: "team", atespaceExplicit: true, namespace: "ax"},
		},
		{
			name: "omitted atespace is not explicit",
			args: []string{"apply", "-f", "resource.yaml"},
			want: globalArgs{cmd: "apply", args: []string{"-f", "resource.yaml"}, atespace: "default", namespace: "ax-system"},
		},
		{
			name: "explicit default atespace",
			args: []string{"apply", "-a", "default"},
			want: globalArgs{cmd: "apply", atespace: "default", atespaceExplicit: true, namespace: "ax-system"},
		},
		{
			name: "long atespace flag",
			args: []string{"apply", "--atespace", "team"},
			want: globalArgs{cmd: "apply", atespace: "team", atespaceExplicit: true, namespace: "ax-system"},
		},
		{
			name: "atespace with equals",
			args: []string{"apply", "--atespace=team"},
			want: globalArgs{cmd: "apply", atespace: "team", atespaceExplicit: true, namespace: "ax-system"},
		},
		{
			name: "explicit default with equals",
			args: []string{"apply", "--atespace=default"},
			want: globalArgs{cmd: "apply", atespace: "default", atespaceExplicit: true, namespace: "ax-system"},
		},
		{
			name: "last atespace flag wins",
			args: []string{"-a", "team", "apply", "--atespace=default"},
			want: globalArgs{cmd: "apply", atespace: "default", atespaceExplicit: true, namespace: "ax-system"},
		},
		{
			name: "flags after -- belong to the remote command",
			args: []string{"ssh", "task123", "--", "cmd", "-n", "foo", "-a", "file", "--atespace", "remote", "--atespace=remote"},
			want: globalArgs{
				cmd:       "ssh",
				args:      []string{"task123", "--", "cmd", "-n", "foo", "-a", "file", "--atespace", "remote", "--atespace=remote"},
				atespace:  "default",
				namespace: "ax-system",
			},
		},
		{
			name: "global flags before -- still apply",
			args: []string{"ssh", "-a", "team", "task123", "--", "cmd", "--context=x", "--atespace=remote"},
			want: globalArgs{
				cmd:              "ssh",
				args:             []string{"task123", "--", "cmd", "--context=x", "--atespace=remote"},
				atespace:         "team",
				atespaceExplicit: true,
				namespace:        "ax-system",
			},
		},
		{
			name: "trace flag",
			args: []string{"--trace", "get", "tasks"},
			want: globalArgs{cmd: "get", args: []string{"tasks"}, atespace: "default", namespace: "ax-system", trace: true},
		},
		{
			name: "trace after -- belongs to the remote command",
			args: []string{"ssh", "task123", "--", "app", "--trace"},
			want: globalArgs{cmd: "ssh", args: []string{"task123", "--", "app", "--trace"}, atespace: "default", namespace: "ax-system"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := parseGlobalArgs(tt.args); !reflect.DeepEqual(got, tt.want) {
				t.Errorf("parseGlobalArgs(%q) = %+v, want %+v", tt.args, got, tt.want)
			}
		})
	}
}

func TestParseSSHArgs(t *testing.T) {
	tests := []struct {
		name        string
		args        []string
		wantTask    string
		wantCommand []string
		wantHelp    bool
		wantErr     bool
	}{
		{name: "long help", args: []string{"--help"}, wantHelp: true},
		{name: "short help", args: []string{"-h"}, wantHelp: true},
		{name: "no args", args: nil, wantErr: true},
		{name: "no task before --", args: []string{"--", "ls"}, wantErr: true},
		{name: "unknown flag", args: []string{"--verbose", "task123"}, wantErr: true},
		{name: "default shell", args: []string{"task123"}, wantTask: "task123", wantCommand: []string{"/bin/sh"}},
		{
			name:        "command after --",
			args:        []string{"task123", "--", "ls", "-la", "/workspace"},
			wantTask:    "task123",
			wantCommand: []string{"ls", "-la", "/workspace"},
		},
		{
			name:        "command without --",
			args:        []string{"task123", "python3", "main.py"},
			wantTask:    "task123",
			wantCommand: []string{"python3", "main.py"},
		},
		{
			name:        "later -- is kept with leading --",
			args:        []string{"task123", "--", "git", "log", "--", "file"},
			wantTask:    "task123",
			wantCommand: []string{"git", "log", "--", "file"},
		},
		{
			name:        "later -- is kept without leading --",
			args:        []string{"task123", "git", "log", "--", "file"},
			wantTask:    "task123",
			wantCommand: []string{"git", "log", "--", "file"},
		},
		{
			name:        "help after the task name goes to the remote command",
			args:        []string{"task123", "--", "git", "--help"},
			wantTask:    "task123",
			wantCommand: []string{"git", "--help"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			task, command, help, err := parseSSHArgs(tt.args)
			if (err != nil) != tt.wantErr {
				t.Fatalf("parseSSHArgs(%q) error = %v, wantErr %v", tt.args, err, tt.wantErr)
			}
			if task != tt.wantTask || help != tt.wantHelp || !reflect.DeepEqual(command, tt.wantCommand) {
				t.Errorf("parseSSHArgs(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tt.args, task, command, help, tt.wantTask, tt.wantCommand, tt.wantHelp)
			}
		})
	}
}

func TestParseGlobalArgsNamespacePrecedence(t *testing.T) {
	tests := []struct {
		name string
		env  string
		args []string
		want string
	}{
		{
			name: "defaults to ax-system",
			args: []string{"ssh", "task123"},
			want: "ax-system",
		},
		{
			name: "falls back to AX_SYSTEM_NAMESPACE when -n omitted",
			env:  "env-ax-system",
			args: []string{"ssh", "task123"},
			want: "env-ax-system",
		},
		{
			name: "explicit -n overrides AX_SYSTEM_NAMESPACE",
			env:  "env-ax-system",
			args: []string{"-n", "flag-ax-system", "ssh", "task123"},
			want: "flag-ax-system",
		},
		{
			name: "explicit default --namespace=ax-system overrides AX_SYSTEM_NAMESPACE",
			env:  "env-ax-system",
			args: []string{"--namespace=ax-system", "ssh", "task123"},
			want: "ax-system",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AX_SYSTEM_NAMESPACE", tt.env)
			if got := parseGlobalArgs(tt.args).namespace; got != tt.want {
				t.Errorf("parseGlobalArgs(%q).namespace with env=%q = %q, want %q", tt.args, tt.env, got, tt.want)
			}
		})
	}
}

func TestRunDescribeShowsLiveActorUID(t *testing.T) {
	sub := substratetest.NewServer(t)
	srv := server.NewServer(memory.NewStore(), newTestTaskManager(sub))
	if _, err := srv.CreateTask(t.Context(), &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "identity"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine"}},
	}}); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := srv.GRPCServer()
	t.Cleanup(grpcServer.Stop)
	go func() { _ = grpcServer.Serve(listener) }()
	for _, uid := range []string{"uid-original", "uid-recreated", ""} {
		t.Run("uid="+uid, func(t *testing.T) {
			actor, _ := sub.Actor("default", "identity")
			actor.Metadata.Uid = uid
			sub.SetActor(actor)
			output, err := os.CreateTemp(t.TempDir(), "stdout")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = output.Close() })
			stdout := os.Stdout
			os.Stdout = output
			defer func() { os.Stdout = stdout }()
			if err := runDescribe(listener.Addr().String(), "default", []string{"task", "identity"}); err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(output.Name())
			if err != nil {
				t.Fatal(err)
			}
			want := uid
			if want == "" {
				want = "<none>"
			}
			if !strings.Contains(string(data), "Actor UID:    "+want+"\n") {
				t.Errorf("describe output has no Actor UID %q:\n%s", want, data)
			}
		})
	}
}

func TestParseGetArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    getArgs
		wantErr string
	}{
		{name: "tasks list", args: []string{"tasks"}, want: getArgs{resource: "tasks"}},
		{name: "task singular list", args: []string{"task"}, want: getArgs{resource: "task"}},
		{name: "task get by name", args: []string{"task", "t1"}, want: getArgs{resource: "task", name: "t1"}},
		{name: "tasks session space", args: []string{"tasks", "--session", "ix-123"}, want: getArgs{resource: "tasks", sessionID: "ix-123"}},
		{name: "tasks session equals", args: []string{"tasks", "--session=ix-123"}, want: getArgs{resource: "tasks", sessionID: "ix-123"}},
		{name: "session before resource", args: []string{"--session", "ix-123", "tasks"}, want: getArgs{resource: "tasks", sessionID: "ix-123"}},
		{name: "singular task with session", args: []string{"task", "--session=ix-123"}, want: getArgs{resource: "task", sessionID: "ix-123"}},
		{name: "help alone", args: []string{"-h"}, want: getArgs{help: true}},
		{name: "tasks short help", args: []string{"tasks", "-h"}, want: getArgs{help: true}},
		{name: "tasks long help", args: []string{"tasks", "--help"}, want: getArgs{help: true}},
		{name: "missing resource", args: nil, wantErr: "specify resource to get"},
		{name: "unknown resource", args: []string{"widgets"}, wantErr: `unknown resource "widgets"`},
		{name: "unknown flag", args: []string{"tasks", "--bogus"}, wantErr: "flag provided but not defined"},
		{name: "session missing value", args: []string{"tasks", "--session"}, wantErr: "flag needs an argument"},
		{name: "session empty value", args: []string{"tasks", "--session="}, wantErr: "--session requires a non-empty value"},
		{name: "session on workspaces", args: []string{"workspaces", "--session", "ix-1"}, wantErr: "--session is only supported for tasks"},
		{name: "session with specific task", args: []string{"task", "t1", "--session", "ix-1"}, wantErr: "--session cannot be used with a specific task name"},
		{name: "too many positional args", args: []string{"task", "t1", "t2"}, wantErr: "too many arguments"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseGetArgs(tt.args)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("parseGetArgs(%q) error = %v, want containing %q", tt.args, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseGetArgs(%q) unexpected error: %v", tt.args, err)
			}
			if got != tt.want {
				t.Errorf("parseGetArgs(%q) = %+v, want %+v", tt.args, got, tt.want)
			}
		})
	}
}

func TestGetTasksHelpOffline(t *testing.T) {
	binary := filepath.Join(t.TempDir(), "ax")
	if output, err := exec.Command("go", "build", "-o", binary, ".").CombinedOutput(); err != nil {
		t.Fatalf("building CLI: %v\n%s", err, output)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	cmd := exec.CommandContext(ctx, binary, "get", "tasks", "-h")
	// Clear server and kubeconfig so any attempt to contact a cluster fails.
	cmd.Env = append(os.Environ(),
		"AX_SERVER=",
		"KUBECONTEXT=",
		"KUBECONFIG="+filepath.Join(t.TempDir(), "nonexistent-kubeconfig"),
	)
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("ax get tasks -h failed: %v\n%s", err, output)
	}
	if !strings.Contains(string(output), "--session") {
		t.Errorf("ax get tasks -h output missing --session:\n%s", output)
	}
}

func TestRunGetTasksBySession(t *testing.T) {
	const atespace = "default"
	s := memory.NewStore()
	seed := func(name, sessionID string) {
		t.Helper()
		if err := s.SaveTask(context.Background(), &v1alpha1.Task{
			Metadata: &v1alpha1.ObjectMeta{Name: name, Atespace: atespace},
			Spec:     &v1alpha1.TaskSpec{SessionId: sessionID},
		}); err != nil {
			t.Fatal(err)
		}
	}
	seed("t-alpha-1", "sess-alpha")
	seed("t-alpha-2", "sess-alpha")
	seed("t-beta-1", "sess-beta")
	for i := range 51 {
		seed(fmt.Sprintf("t-paged-%02d", i), "sess-paged")
	}

	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := server.NewServer(s, newTestTaskManager(substratetest.NewServer(t))).GRPCServer()
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(listener) }()

	runAndCapture := func(t *testing.T, args []string) []string {
		t.Helper()
		output, err := os.CreateTemp(t.TempDir(), "stdout")
		if err != nil {
			t.Fatal(err)
		}
		stdout := os.Stdout
		os.Stdout = output
		t.Cleanup(func() {
			os.Stdout = stdout
			_ = output.Close()
		})
		if err := runGet(listener.Addr().String(), atespace, args); err != nil {
			t.Fatalf("runGet(%q) failed: %v", args, err)
		}
		data, err := os.ReadFile(output.Name())
		if err != nil {
			t.Fatal(err)
		}
		rows := strings.Split(strings.TrimSpace(string(data)), "\n")
		var names []string
		for _, row := range rows[1:] {
			names = append(names, strings.Fields(row)[0])
		}
		return names
	}

	t.Run("space flag", func(t *testing.T) {
		got := runAndCapture(t, []string{"tasks", "--session", "sess-alpha"})
		if len(got) != 2 {
			t.Fatalf("got tasks %v, want 2 tasks for sess-alpha", got)
		}
		seen := map[string]bool{got[0]: true, got[1]: true}
		if !seen["t-alpha-1"] || !seen["t-alpha-2"] {
			t.Errorf("got tasks %v, want t-alpha-1 and t-alpha-2", got)
		}
	})

	t.Run("equals flag", func(t *testing.T) {
		got := runAndCapture(t, []string{"tasks", "--session=sess-beta"})
		if !reflect.DeepEqual(got, []string{"t-beta-1"}) {
			t.Errorf("got tasks %v, want [t-beta-1]", got)
		}
	})

	t.Run("no match", func(t *testing.T) {
		got := runAndCapture(t, []string{"tasks", "--session=sess-none"})
		if len(got) != 0 {
			t.Errorf("got tasks %v, want none", got)
		}
	})

	t.Run("paginated session", func(t *testing.T) {
		got := runAndCapture(t, []string{"tasks", "--session=sess-paged"})
		if len(got) != 51 {
			t.Fatalf("got %d tasks for sess-paged, want 51", len(got))
		}
	})
}

type slowWorkspaceAXServer struct {
	v1alpha1.UnimplementedAXServer
	workspaceDelay time.Duration
	agentCreated   atomic.Bool
}

func (s *slowWorkspaceAXServer) GetWorkspace(ctx context.Context, _ *v1alpha1.GetWorkspaceRequest) (*v1alpha1.Workspace, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (s *slowWorkspaceAXServer) CreateWorkspace(ctx context.Context, req *v1alpha1.CreateWorkspaceRequest) (*v1alpha1.Workspace, error) {
	select {
	case <-time.After(s.workspaceDelay):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return req.GetWorkspace(), nil
}

func (s *slowWorkspaceAXServer) GetAgent(ctx context.Context, _ *v1alpha1.GetAgentRequest) (*v1alpha1.Agent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.NotFound, "not found")
}

func (s *slowWorkspaceAXServer) CreateAgent(ctx context.Context, req *v1alpha1.CreateAgentRequest) (*v1alpha1.Agent, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s.agentCreated.Store(true)
	return req.GetAgent(), nil
}

// TestRunApplyPerDocumentTimeout verifies that a slow Workspace pre-warm in
// document 1 (which exceeds applyDocTimeout) does not expire the context used
// to apply document 2 (Agent).
func TestRunApplyPerDocumentTimeout(t *testing.T) {
	prevTimeout := applyDocTimeout
	applyDocTimeout = 80 * time.Millisecond
	t.Cleanup(func() { applyDocTimeout = prevTimeout })

	fake := &slowWorkspaceAXServer{workspaceDelay: 180 * time.Millisecond}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	v1alpha1.RegisterAXServer(grpcServer, fake)
	t.Cleanup(grpcServer.Stop)
	go func() { _ = grpcServer.Serve(listener) }()

	manifest := `apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: calc-repo
  atespace: default
spec: {}
---
apiVersion: ax.io/v1alpha1
kind: Agent
metadata:
  name: bug-fixer
  atespace: default
spec:
  workspace:
    name: calc-repo
  model:
    provider: google
    model: gemini-3.8-flash
`
	path := filepath.Join(t.TempDir(), "agent.yaml")
	if err := os.WriteFile(path, []byte(manifest), 0600); err != nil {
		t.Fatal(err)
	}

	output, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	stdout := os.Stdout
	os.Stdout = output
	t.Cleanup(func() {
		os.Stdout = stdout
		_ = output.Close()
	})

	if err := runApply(listener.Addr().String(), nil, []string{"-f", path}); err != nil {
		t.Fatalf("runApply() failed after slow workspace pre-warm: %v", err)
	}
	if !fake.agentCreated.Load() {
		t.Fatal("expected CreateAgent to be called for document 2")
	}
	data, err := os.ReadFile(output.Name())
	if err != nil {
		t.Fatal(err)
	}
	want := "workspace.ax.io/calc-repo created\nagent.ax.io/bug-fixer created\n"
	if string(data) != want {
		t.Errorf("runApply() output = %q, want %q", string(data), want)
	}
}
