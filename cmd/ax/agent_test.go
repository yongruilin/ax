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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestParseAgentArgs(t *testing.T) {
	tests := []struct {
		name    string
		args    []string
		want    agentSendFlags
		wantErr string
	}{
		{
			name: "session and permission mode",
			args: []string{"send", "--session", "11111111-1111-4111-8111-111111111111", "--permission-mode", "bypass", "summarize the repo"},
			want: agentSendFlags{sessionID: "11111111-1111-4111-8111-111111111111", permissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS, prompt: "summarize the repo"},
		},
		{
			name: "budgets and a prompt of several words",
			args: []string{"send", "--budget", "team", "--budget=project", "refactor", "auth", "module"},
			want: agentSendFlags{budgets: []string{"team", "project"}, prompt: "refactor auth module"},
		},
		{
			name: "task, with a flag after the prompt",
			args: []string{"send", "hello", "--task", "agent-1"},
			want: agentSendFlags{taskName: "agent-1", prompt: "hello"},
		},
		{
			name: "prompt after double dash",
			args: []string{"send", "--session", "abc", "--", "--flag-like-prompt"},
			want: agentSendFlags{sessionID: "abc", prompt: "--flag-like-prompt"},
		},
		{name: "top-level help", args: []string{"--help"}, want: agentSendFlags{help: true}},
		{name: "send help", args: []string{"send", "-h"}, want: agentSendFlags{help: true}},
		{name: "missing subcommand", wantErr: "specify agent subcommand"},
		{name: "unknown subcommand", args: []string{"watch"}, wantErr: "unknown agent subcommand"},
		{name: "missing prompt", args: []string{"send", "--session", "abc"}, wantErr: "prompt is required"},
		{name: "invalid permission mode", args: []string{"send", "--permission-mode", "yolo", "hi"}, wantErr: "invalid --permission-mode"},
		{name: "task and session", args: []string{"send", "--task", "agent-1", "--session", "abc", "hi"}, wantErr: "--task cannot be used with"},
		{name: "task and budget", args: []string{"send", "--task", "agent-1", "--budget", "team", "hi"}, wantErr: "--task cannot be used with"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseAgentArgs(tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("parseAgentArgs(%q) err = %v, want one containing %q", tc.args, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseAgentArgs(%q): %v", tc.args, err)
			}
			if got.help != tc.want.help || got.sessionID != tc.want.sessionID || got.taskName != tc.want.taskName ||
				!slices.Equal(got.budgets, tc.want.budgets) || got.permissionMode != tc.want.permissionMode || got.prompt != tc.want.prompt {
				t.Errorf("parseAgentArgs(%q) = %+v, want %+v", tc.args, got, tc.want)
			}
		})
	}
}

// fakeSessions is an AgentService whose agent answers each input with
// "answer to <input>". Its events are a second apart.
type fakeSessions struct {
	v1alpha1.UnimplementedAgentServiceServer

	// synchronous makes Send return after the agent processed the input, as
	// the agent inside ax-server does, rather than when it accepted it.
	synchronous bool
	// sendErr fails every Send.
	sendErr error
	// streamErr ends every stream of events after the input's tool call, as
	// when the session's task is suspended.
	streamErr error

	mu      sync.Mutex
	clock   time.Time
	events  map[string][]*v1alpha1.Event
	created []*v1alpha1.CreateSessionRequest
}

func newFakeSessions() *fakeSessions {
	return &fakeSessions{clock: time.Unix(1_800_000_000, 0), events: map[string][]*v1alpha1.Event{}}
}

// publish adds an event to the session's events. f.mu must be held.
func (f *fakeSessions) publish(id string, ev *v1alpha1.Event) *timestamppb.Timestamp {
	f.clock = f.clock.Add(time.Second)
	ev.Seq, ev.Time = int64(len(f.events[id])+1), timestamppb.New(f.clock)
	f.events[id] = append(f.events[id], ev)
	return ev.Time
}

func (f *fakeSessions) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, req)
	id := req.GetSessionId()
	if id == "" {
		id = "generated-session"
	}
	if _, ok := f.events[id]; ok {
		return nil, status.Errorf(codes.AlreadyExists, "session %q already exists", id)
	}
	f.events[id] = nil
	return &v1alpha1.Session{Id: id, State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (f *fakeSessions) Send(_ context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sendErr != nil {
		return nil, f.sendErr
	}
	id := req.GetSessionId()
	if _, ok := f.events[id]; !ok {
		return nil, status.Errorf(codes.NotFound, "session %q not found", id)
	}
	text := req.GetInput().GetText()
	f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_RUNNING}}})
	accepted := f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_Input{Input: &v1alpha1.InputEvent{Text: text}}})
	f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{Tool: "Read", Text: "README.md"}}})
	usage := &v1alpha1.Usage{InputTokens: 2000, OutputTokens: 500, CachedTokens: 800, TotalTokens: 2500}
	f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{InputId: text, Usage: usage, ToolCalls: 1}}})
	f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "answer to " + text}}})
	ended := f.publish(id, &v1alpha1.Event{Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_IDLE, Usage: usage, InputId: text}}})
	if f.synchronous {
		return &v1alpha1.Session{Id: id, State: v1alpha1.SessionState_SESSION_STATE_IDLE, UpdateTime: ended}, nil
	}
	return &v1alpha1.Session{Id: id, State: v1alpha1.SessionState_SESSION_STATE_RUNNING, UpdateTime: accepted}, nil
}

func (f *fakeSessions) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	f.mu.Lock()
	events := slices.Clone(f.events[req.GetSessionId()])
	f.mu.Unlock()
	last := len(events) - 1
	for i, ev := range events {
		if ev.GetSeq() <= req.GetSinceSeq() {
			continue
		}
		// The last input's stream breaks before its output.
		if f.streamErr != nil && i >= last-1 {
			return f.streamErr
		}
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	<-stream.Context().Done()
	return nil
}

// dialFakeSessions serves svc and returns a client of it.
func dialFakeSessions(t *testing.T, svc *fakeSessions) v1alpha1.AgentServiceClient {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(srv, svc)
	t.Cleanup(srv.Stop)
	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return v1alpha1.NewAgentServiceClient(conn)
}

// agentSend runs `ax agent send` against svc and returns what it printed.
func agentSend(t *testing.T, ax v1alpha1.AXClient, svc *fakeSessions, flags agentSendFlags) (stdout, stderr string, err error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	var out, errOut strings.Builder
	err = runAgentSend(ctx, ax, dialFakeSessions(t, svc), "default", flags, &out, &errOut)
	return out.String(), errOut.String(), err
}

func TestRunAgentSend_CreatesSession(t *testing.T) {
	svc := newFakeSessions()
	stdout, stderr, err := agentSend(t, nil, svc, agentSendFlags{budgets: []string{"team"}, prompt: "summarize"})
	if err != nil {
		t.Fatalf("runAgentSend: %v", err)
	}
	if len(svc.created) != 1 || len(svc.created[0].GetBudgets()) != 1 || svc.created[0].GetBudgets()[0].GetName() != "team" {
		t.Errorf("CreateSession requests = %v, want one with budget team", svc.created)
	}
	if stderr != "[session] generated-session\n" {
		t.Errorf("stderr = %q, want the session's ID", stderr)
	}
	want := "[tool_use] Read: README.md\n" +
		"[usage] tokens=2500 tool_calls=1 (input=2000 output=500 cached=800)\n" +
		"answer to summarize\n"
	if stdout != want {
		t.Errorf("stdout = %q, want %q", stdout, want)
	}
}

func TestRunAgentSend_PrintsOnlyTheInputItSent(t *testing.T) {
	for _, synchronous := range []bool{false, true} {
		svc := newFakeSessions()
		svc.synchronous = synchronous
		flags := agentSendFlags{sessionID: "s1", prompt: "first"}
		// The session does not exist, so the command creates it by its ID.
		if _, stderr, err := agentSend(t, nil, svc, flags); err != nil || stderr != "[session] s1\n" {
			t.Fatalf("synchronous=%v: first input: stderr %q, err %v", synchronous, stderr, err)
		}
		flags.prompt = "second"
		stdout, stderr, err := agentSend(t, nil, svc, flags)
		if err != nil {
			t.Fatalf("synchronous=%v: second input: %v", synchronous, err)
		}
		if !strings.Contains(stdout, "answer to second") || strings.Contains(stdout, "first") {
			t.Errorf("synchronous=%v: stdout of the second input = %q, want only its own answer", synchronous, stdout)
		}
		if strings.Count(stdout, "[tool_use]") != 1 || strings.Count(stdout, "[usage]") != 1 {
			t.Errorf("synchronous=%v: stdout of the second input = %q, want one tool call and one usage line", synchronous, stdout)
		}
		if stderr != "" || len(svc.created) != 1 {
			t.Errorf("synchronous=%v: second input: stderr %q, %d sessions created; want an existing session reused", synchronous, stderr, len(svc.created))
		}
	}
}

// taskSessionAX is an AX service with one task.
type taskSessionAX struct {
	v1alpha1.AXClient
	task *v1alpha1.Task
}

func (a taskSessionAX) GetTask(_ context.Context, req *v1alpha1.GetTaskRequest, _ ...grpc.CallOption) (*v1alpha1.Task, error) {
	if req.GetName() != a.task.GetMetadata().GetName() {
		return nil, status.Errorf(codes.NotFound, "task %q not found", req.GetName())
	}
	return a.task, nil
}

func TestRunAgentSend_SessionOfTask(t *testing.T) {
	svc := newFakeSessions()
	ax := taskSessionAX{task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-1"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "task-session"},
	}}
	// The fake creates a session under the ID that the request names, which
	// for a task is the task's session ID.
	flags := agentSendFlags{taskName: "agent-1", prompt: "hello"}
	svc.events["task-session"] = nil
	stdout, stderr, err := agentSend(t, ax, svc, flags)
	if err != nil {
		t.Fatalf("runAgentSend: %v", err)
	}
	if !strings.Contains(stdout, "answer to hello") || stderr != "" || len(svc.created) != 0 {
		t.Errorf("stdout %q, stderr %q, %d sessions created; want the task's session used", stdout, stderr, len(svc.created))
	}

	if _, _, err := agentSend(t, ax, svc, agentSendFlags{taskName: "missing", prompt: "hello"}); status.Code(err) != codes.NotFound {
		t.Errorf("runAgentSend with a task that does not exist = %v, want NotFound", err)
	}
}

func TestRunAgentSend_CreatesSessionInTask(t *testing.T) {
	svc := newFakeSessions()
	ax := taskSessionAX{task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-1"},
		Spec:     &v1alpha1.TaskSpec{SessionId: "task-session"},
	}}
	// The task has no session yet. The fake names the new session after the
	// request, which a real server does after the task.
	_, _, err := agentSend(t, ax, svc, agentSendFlags{taskName: "agent-1", prompt: "hello"})
	if len(svc.created) != 1 || svc.created[0].GetTaskName() != "agent-1" || svc.created[0].GetSessionId() != "" {
		t.Fatalf("CreateSession requests = %v (err %v), want one that names the task", svc.created, err)
	}
}

func TestRunAgentSend_SendFails(t *testing.T) {
	svc := newFakeSessions()
	svc.events["s1"] = nil
	svc.sendErr = status.Error(codes.FailedPrecondition, `cannot send an input to task "session-s1": budget "team" is exhausted`)
	_, _, err := agentSend(t, nil, svc, agentSendFlags{sessionID: "s1", prompt: "more"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `budget "team" is exhausted`) {
		t.Fatalf("runAgentSend = %v, want the FailedPrecondition of Send", err)
	}
	if len(svc.created) != 0 {
		t.Errorf("%d sessions created, want none", len(svc.created))
	}
}

func TestRunAgentSend_StreamEndsWhenTaskIsSuspended(t *testing.T) {
	svc := newFakeSessions()
	svc.events["s1"] = nil
	svc.streamErr = status.Error(codes.FailedPrecondition, `cannot continue the session in task "session-s1": budget "team" is exhausted`)
	stdout, _, err := agentSend(t, nil, svc, agentSendFlags{sessionID: "s1", prompt: "refactor"})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "following the input") || !strings.Contains(err.Error(), `budget "team" is exhausted`) {
		t.Fatalf("runAgentSend = %v, want the error that ended the stream", err)
	}
	if !strings.Contains(stdout, "[usage] tokens=2500 tool_calls=1") || strings.Contains(stdout, "answer to") {
		t.Errorf("stdout = %q, want the usage before the stream ended and no answer", stdout)
	}
}
