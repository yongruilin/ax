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

package uniharness

import (
	"context"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type fakeRunner struct {
	block   chan struct{}
	started chan struct{}
}

func (fakeRunner) Name() string            { return "fake" }
func (fakeRunner) Binary() (string, error) { return "/bin/true", nil }
func (fakeRunner) Close()                  {}
func (f fakeRunner) Run(ctx context.Context, req RunRequest, emit func(EmitEvent)) (RunResult, error) {
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	if req.Compact {
		return RunResult{
			NativeSessionID: req.NativeSessionID,
			Usage:           &v1alpha1.Usage{InputTokens: 10, OutputTokens: 2, TotalTokens: 12},
		}, nil
	}
	emit(EmitEvent{NativeID: "n1"})
	if f.block != nil {
		// One model turn finishes before the agent blocks.
		emit(EmitEvent{Usage: &v1alpha1.Usage{InputTokens: 40, OutputTokens: 2}})
		select {
		case <-f.block:
		case <-ctx.Done():
			return RunResult{}, ctx.Err()
		}
	}
	emit(EmitEvent{
		Event: &v1alpha1.Event{Type: &v1alpha1.Event_ToolUse{ToolUse: &v1alpha1.ToolUseEvent{Tool: "Read", Text: "main.go"}}},
		Usage: &v1alpha1.Usage{
			InputTokens:  2000,
			OutputTokens: 500,
			CachedTokens: 800,
			TotalTokens:  2500,
		},
	})
	emit(EmitEvent{Event: &v1alpha1.Event{Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "echo: " + req.Prompt}}}})
	return RunResult{
		NativeSessionID: "n1",
		Text:            "echo: " + req.Prompt,
		Usage: &v1alpha1.Usage{
			InputTokens:  2000,
			OutputTokens: 500,
			CachedTokens: 800,
			TotalTokens:  2500,
		},
	}, nil
}

func startTestServer(t *testing.T, cfg Config) (*Server, v1alpha1.AgentServiceClient, healthpb.HealthClient) {
	t.Helper()
	if cfg.WorkDir == "" {
		cfg.WorkDir = t.TempDir()
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_ = s.GRPCServer().Serve(lis)
	}()
	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		s.GRPCServer().Stop()
		lis.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		conn.Close()
		s.Shutdown()
		s.GRPCServer().Stop()
		lis.Close()
	})
	return s, v1alpha1.NewAgentServiceClient(conn), healthpb.NewHealthClient(conn)
}

func recvUntil(t *testing.T, stream grpc.ServerStreamingClient[v1alpha1.Event], stop func(*v1alpha1.Event) bool) []*v1alpha1.Event {
	t.Helper()
	var out []*v1alpha1.Event
	for {
		ev, err := stream.Recv()
		if err != nil {
			t.Fatalf("stream.Recv after %d events: %v", len(out), err)
		}
		out = append(out, ev)
		if stop(ev) {
			return out
		}
	}
}

func TestAgentServiceLifecycleAndUsage(t *testing.T) {
	_, client, hc := startTestServer(t, Config{Runner: fakeRunner{}, AllowBypass: true})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	// Health check.
	for _, svc := range []string{"", v1alpha1.AgentService_ServiceDesc.ServiceName} {
		resp, err := hc.Check(ctx, &healthpb.HealthCheckRequest{Service: svc})
		if err != nil || resp.GetStatus() != healthpb.HealthCheckResponse_SERVING {
			t.Fatalf("health(%q) = %v, %v", svc, resp, err)
		}
	}

	const sid = "11111111-1111-4111-8111-111111111111"
	// Send before CreateSession returns NotFound.
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sid,
		Input:     &v1alpha1.InputEvent{Text: "hello"},
	}); status.Code(err) != codes.NotFound {
		t.Fatalf("Send before CreateSession = %v, want NotFound", err)
	}

	created, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: sid})
	if err != nil {
		t.Fatal(err)
	}
	if created.GetId() != sid || created.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("unexpected created session: %v", created)
	}
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: sid}); status.Code(err) != codes.AlreadyExists {
		t.Fatalf("duplicate CreateSession = %v, want AlreadyExists", err)
	}
	if _, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: "22222222-2222-4222-8222-222222222222"}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("second distinct CreateSession = %v, want FailedPrecondition", err)
	}

	sess, err := client.Send(ctx, &v1alpha1.SendRequest{
		SessionId:      sid,
		Input:          &v1alpha1.InputEvent{Text: "hello"},
		PermissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS,
	})
	if err != nil {
		t.Fatal(err)
	}
	if sess.GetId() != sid || sess.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		t.Fatalf("unexpected session: %v", sess)
	}

	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid})
	if err != nil {
		t.Fatal(err)
	}
	evs := recvUntil(t, stream, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})
	// The event that ends the input carries its usage.
	var toolUses int
	var usageEvs []*v1alpha1.UsageEvent
	for _, ev := range evs {
		if ev.GetToolUse() != nil {
			toolUses++
		}
		if u := ev.GetUsage(); u != nil {
			usageEvs = append(usageEvs, u)
		}
	}
	if toolUses != 1 {
		t.Fatalf("got %d tool use events, want 1: %v", toolUses, evs)
	}
	ended := evs[len(evs)-1].GetState()
	if u := ended.GetUsage(); u.GetTotalTokens() != 2500 || u.GetCachedTokens() != 800 {
		t.Fatalf("usage of the input = %v, want 2500 total and 800 cached tokens", u)
	}
	// The tool call and the tokens of its model turn are one usage event,
	// which names the input as the event that ends it does.
	if len(usageEvs) != 1 || usageEvs[0].GetToolCalls() != 1 || usageEvs[0].GetUsage().GetTotalTokens() != 2500 {
		t.Fatalf("usage events = %v, want one with 1 tool call and 2500 total tokens", usageEvs)
	}
	if id := usageEvs[0].GetInputId(); !isUUID(id) || id != ended.GetInputId() {
		t.Fatalf("input IDs: usage event %q, end of input %q; want the same UUID", id, ended.GetInputId())
	}

	// CompactSession succeeds and emits usage.
	comp, err := client.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: sid})
	if err != nil || comp.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE || comp.GetUsage().GetTotalTokens() != 12 {
		t.Fatalf("compaction = %v, %v", comp, err)
	}
	recvUntil(t, stream, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})

	// Resume from since_seq.
	lastSeq := evs[len(evs)-1].GetSeq()
	resumed, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid, SinceSeq: lastSeq})
	if err != nil {
		t.Fatal(err)
	}
	tail := recvUntil(t, resumed, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})
	if len(tail) == 0 || tail[0].GetSeq() != lastSeq+1 {
		t.Fatalf("tail = %v, want seq starting at %d", tail, lastSeq+1)
	}

	// DeleteSession closes live stream with SESSION_STATE_CLOSED then EOF.
	if _, err := client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: sid}); err != nil {
		t.Fatal(err)
	}
	closed := recvUntil(t, stream, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED
	})
	if len(closed) == 0 {
		t.Fatal("expected SESSION_STATE_CLOSED")
	}
	if _, err := stream.Recv(); err != io.EOF {
		t.Fatalf("after SESSION_STATE_CLOSED recv = %v, want EOF", err)
	}
	if _, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: sid}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetSession after delete = %v, want NotFound", err)
	}
}

func TestCancelAndValidation(t *testing.T) {
	fr := fakeRunner{started: make(chan struct{}, 1), block: make(chan struct{})}
	defer close(fr.block)
	_, client, _ := startTestServer(t, Config{Runner: fr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{})
	if err != nil {
		t.Fatal(err)
	}

	// Bypass disabled -> InvalidArgument; ASK -> Unimplemented.
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{
		SessionId:      sess.GetId(),
		Input:          &v1alpha1.InputEvent{Text: "hi"},
		PermissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS,
	}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("bypass disabled = %v, want InvalidArgument", err)
	}
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{
		SessionId:      sess.GetId(),
		Input:          &v1alpha1.InputEvent{Text: "hi"},
		PermissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_ASK,
	}); status.Code(err) != codes.Unimplemented {
		t.Fatalf("ask mode = %v, want Unimplemented", err)
	}

	if _, err := client.Send(ctx, &v1alpha1.SendRequest{SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "work"}}); err != nil {
		t.Fatal(err)
	}
	<-fr.started
	if _, err := client.Send(ctx, &v1alpha1.SendRequest{SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "busy"}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("busy send = %v, want FailedPrecondition", err)
	}
	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sess.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Cancel(ctx, &v1alpha1.CancelRequest{SessionId: sess.GetId()}); err != nil {
		t.Fatal(err)
	}
	evs := recvUntil(t, stream, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})
	last := evs[len(evs)-1].GetState()
	if last == nil || last.GetError() != "canceled" {
		t.Fatalf("expected idle state with canceled error, got %v", evs)
	}
	// A canceled input reports what it used before it was canceled.
	if got := last.GetUsage().GetTotalTokens(); got != 42 {
		t.Fatalf("usage of the canceled input = %d total tokens, want 42", got)
	}
}

func TestClaudeMultiTurnUsageAndPersistence(t *testing.T) {
	script := filepath.Join(t.TempDir(), "fake-claude.sh")
	body := `#!/bin/sh
while IFS= read -r _line; do
  printf '%s\n' '{"type":"system","subtype":"init","session_id":"claude-m1"}'
  printf '%s\n' '{"type":"assistant","session_id":"claude-m1","message":{"id":"msg_1","content":[{"type":"tool_use","id":"call_1","name":"Grep","input":{"pattern":"foo"}}],"usage":{"input_tokens":700,"cache_read_input_tokens":400,"cache_creation_input_tokens":100,"output_tokens":300}}}'
  printf '%s\n' '{"type":"user","session_id":"claude-m1","message":{"content":[{"type":"tool_result","tool_use_id":"call_1","content":"hit"}]}}'
  printf '%s\n' '{"type":"assistant","session_id":"claude-m1","message":{"id":"msg_2","content":[{"type":"tool_use","id":"call_2","name":"Edit","input":{"file_path":"a.go"}}],"usage":{"input_tokens":700,"cache_read_input_tokens":400,"cache_creation_input_tokens":100,"output_tokens":300}}}'
  printf '%s\n' '{"type":"user","session_id":"claude-m1","message":{"content":[{"type":"tool_result","tool_use_id":"call_2","is_error":true,"content":"fail"}]}}'
  printf '%s\n' '{"type":"result","subtype":"success","is_error":false,"result":"Refactored","session_id":"claude-m1","usage":{"input_tokens":1400,"cache_read_input_tokens":800,"cache_creation_input_tokens":200,"output_tokens":600}}'
done
`
	if err := os.WriteFile(script, []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}

	workDir := t.TempDir()
	stateDir := filepath.Join(t.TempDir(), "state")
	const sid = "33333333-3333-4333-8333-333333333333"

	s1, c1, _ := startTestServer(t, Config{
		Runner:      &Claude{Path: script},
		WorkDir:     workDir,
		StateDir:    stateDir,
		AllowBypass: true,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := c1.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: sid}); err != nil {
		t.Fatal(err)
	}
	if _, err := c1.Send(ctx, &v1alpha1.SendRequest{
		SessionId:      sid,
		Input:          &v1alpha1.InputEvent{Text: "refactor"},
		PermissionMode: v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS,
	}); err != nil {
		t.Fatal(err)
	}
	st1, err := c1.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid})
	if err != nil {
		t.Fatal(err)
	}
	evs := recvUntil(t, st1, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})
	var toolResults []*v1alpha1.ToolResultEvent
	var usageEvs []*v1alpha1.UsageEvent
	for _, ev := range evs {
		if tr := ev.GetToolResult(); tr != nil {
			toolResults = append(toolResults, tr)
		}
		if u := ev.GetUsage(); u != nil {
			usageEvs = append(usageEvs, u)
		}
	}
	if len(toolResults) != 2 || toolResults[0].GetCallId() != "call_1" || toolResults[0].GetTool() != "Grep" || toolResults[0].GetIsError() ||
		toolResults[1].GetCallId() != "call_2" || toolResults[1].GetTool() != "Edit" || !toolResults[1].GetIsError() {
		t.Fatalf("toolResults = %v", toolResults)
	}
	// Both model turns used 1200 input tokens, 400 of them cached, and 300
	// output tokens; the usage of the input counts the cached tokens in.
	want := &v1alpha1.Usage{InputTokens: 2400, OutputTokens: 600, CachedTokens: 800, TotalTokens: 3000}
	if got := evs[len(evs)-1].GetState().GetUsage(); !proto.Equal(got, want) {
		t.Fatalf("usage of the input = %v, want %v", got, want)
	}
	// Each model turn publishes the input's total so far, with its tool call.
	if len(usageEvs) != 2 {
		t.Fatalf("got %d usage events (%v), want 2", len(usageEvs), usageEvs)
	}
	if u := usageEvs[0]; u.GetToolCalls() != 1 || u.GetUsage().GetTotalTokens() != 1500 || u.GetUsage().GetCachedTokens() != 400 {
		t.Fatalf("usage after turn 1 = %v, want 1 tool call, 1500 total and 400 cached tokens", u)
	}
	if u := usageEvs[1]; u.GetToolCalls() != 2 || !proto.Equal(u.GetUsage(), want) {
		t.Fatalf("usage after turn 2 = %v, want 2 tool calls and %v", u, want)
	}
	lastSeq := evs[len(evs)-1].GetSeq()
	s1.Shutdown()

	// Restart from the same StateDir and verify replay + monotonic seq continuity.
	_, c2, _ := startTestServer(t, Config{
		Runner:      &Claude{Path: script},
		WorkDir:     workDir,
		StateDir:    stateDir,
		AllowBypass: true,
	})
	st2, err := c2.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid})
	if err != nil {
		t.Fatal(err)
	}
	replayed := recvUntil(t, st2, func(ev *v1alpha1.Event) bool {
		return ev.GetSeq() == lastSeq
	})
	if len(replayed) != len(evs) {
		t.Fatalf("replayed %d events, want %d", len(replayed), len(evs))
	}

	if _, err := c2.Send(ctx, &v1alpha1.SendRequest{
		SessionId: sid,
		Input:     &v1alpha1.InputEvent{Text: "second"},
	}); err != nil {
		t.Fatal(err)
	}
	nextEvs := recvUntil(t, st2, func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	})
	if nextEvs[0].GetSeq() != lastSeq+1 {
		t.Fatalf("resumed seq = %d, want %d", nextEvs[0].GetSeq(), lastSeq+1)
	}
}

func TestCodexParser(t *testing.T) {
	p := &codexParser{}
	lines := strings.TrimSpace(`
{"type":"thread.started","thread_id":"thr-1"}
{"type":"item.completed","item":{"id":"item_0","type":"reasoning","text":"thinking"}}
{"type":"item.started","item":{"id":"item_1","type":"command_execution","command":"ls"}}
{"type":"item.completed","item":{"id":"item_1","type":"command_execution","command":"ls","exit_code":2,"status":"failed"}}
{"type":"item.completed","item":{"id":"item_2","type":"agent_message","text":"All good."}}
{"type":"turn.completed","usage":{"input_tokens":100,"cached_input_tokens":20,"output_tokens":7}}
`)
	var toolUses int
	var lastResult *v1alpha1.ToolResultEvent
	for _, l := range strings.Split(lines, "\n") {
		for _, ev := range p.parseLine([]byte(l)) {
			if ev.Event.GetToolUse() != nil {
				toolUses++
			}
			if tr := ev.Event.GetToolResult(); tr != nil {
				lastResult = tr
			}
		}
	}
	res := p.result()
	if toolUses != 1 || res.NativeSessionID != "thr-1" || res.Text != "All good." || res.Usage.GetTotalTokens() != 107 || res.Usage.GetCachedTokens() != 20 {
		t.Fatalf("codex parse = toolUses:%d res:%+v", toolUses, res)
	}
	if lastResult == nil || lastResult.GetCallId() != "item_1" || lastResult.GetTool() != "shell" || !lastResult.GetIsError() {
		t.Fatalf("codex tool result = %v", lastResult)
	}
}

// stallingRunner is an agent that never finishes the requests that stall
// selects, and answers the others at once.
type stallingRunner struct {
	stall func(RunRequest) bool
	// stalled receives when the agent is stuck in a request.
	stalled chan struct{}
}

func (stallingRunner) Name() string            { return "stalling" }
func (stallingRunner) Binary() (string, error) { return "/bin/true", nil }
func (stallingRunner) Close()                  {}
func (r stallingRunner) Run(ctx context.Context, req RunRequest, _ func(EmitEvent)) (RunResult, error) {
	if r.stall != nil && r.stall(req) {
		r.stalled <- struct{}{}
		<-ctx.Done()
		return RunResult{}, ctx.Err()
	}
	return RunResult{NativeSessionID: "n1", Text: "echo: " + req.Prompt}, nil
}

// TestRestoreEndsWhatWasInterrupted verifies that a server whose state says
// that an input or a compaction is in progress, as it does when the process
// was killed or its sandbox was suspended and resumed, ends it with an error
// and takes the next input.
func TestRestoreEndsWhatWasInterrupted(t *testing.T) {
	const sid = "44444444-4444-4444-8444-444444444444"
	idle := func(ev *v1alpha1.Event) bool {
		return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE
	}
	for _, compaction := range []bool{false, true} {
		name := "input"
		if compaction {
			name = "compaction"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			stateDir := filepath.Join(t.TempDir(), "state")
			runner := stallingRunner{
				stall:   func(req RunRequest) bool { return req.Compact || req.Prompt == "stall" },
				stalled: make(chan struct{}, 1),
			}
			_, c1, _ := startTestServer(t, Config{Runner: runner, StateDir: stateDir})
			if _, err := c1.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: sid}); err != nil {
				t.Fatal(err)
			}
			st1, err := c1.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid})
			if err != nil {
				t.Fatal(err)
			}
			if compaction {
				// The agent has a conversation to compact after an input.
				if _, err := c1.Send(ctx, &v1alpha1.SendRequest{SessionId: sid, Input: &v1alpha1.InputEvent{Text: "first"}}); err != nil {
					t.Fatal(err)
				}
				recvUntil(t, st1, idle)
				// CompactSession returns when the compaction ends, which
				// this one does not.
				go func() { _, _ = c1.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: sid}) }()
			} else if _, err := c1.Send(ctx, &v1alpha1.SendRequest{SessionId: sid, Input: &v1alpha1.InputEvent{Text: "stall"}}); err != nil {
				t.Fatal(err)
			}
			select {
			case <-runner.stalled:
			case <-ctx.Done():
				t.Fatal("the agent did not start")
			}
			started := recvUntil(t, st1, func(ev *v1alpha1.Event) bool {
				return ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING
			})
			lastSeq := started[len(started)-1].GetSeq()
			if !compaction {
				// The event of the input follows the one that starts it.
				lastSeq++
			}

			// What is left of a process that ends without notice is its
			// state directory as it is now.
			restored := filepath.Join(t.TempDir(), "state")
			if err := os.CopyFS(restored, os.DirFS(stateDir)); err != nil {
				t.Fatal(err)
			}
			_, c2, _ := startTestServer(t, Config{Runner: stallingRunner{}, StateDir: restored})

			sess, err := c2.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: sid})
			if err != nil || sess.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
				t.Fatalf("GetSession after the restart = %v, %v; want an idle session", sess, err)
			}
			st2, err := c2.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: sid, SinceSeq: lastSeq})
			if err != nil {
				t.Fatal(err)
			}
			// The first event after those of the first server ends what it
			// was processing.
			ended := recvUntil(t, st2, func(*v1alpha1.Event) bool { return true })[0]
			if !idle(ended) || ended.GetSeq() != lastSeq+1 || ended.GetState().GetError() != interruptedError || ended.GetState().GetCompaction() != compaction {
				t.Fatalf("first event after the restart = %v, want seq %d: idle with error %q and compaction=%v", ended, lastSeq+1, interruptedError, compaction)
			}

			// The session takes the next input, whose events follow.
			if _, err := c2.Send(ctx, &v1alpha1.SendRequest{SessionId: sid, Input: &v1alpha1.InputEvent{Text: "next"}}); err != nil {
				t.Fatalf("Send after the restart: %v", err)
			}
			next := recvUntil(t, st2, idle)
			var answer string
			for _, ev := range next {
				answer += ev.GetOutput().GetText()
			}
			if first, last := next[0].GetState(), next[len(next)-1].GetState(); first.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING || last.GetError() != "" || answer != "echo: next" {
				t.Fatalf("events of the next input = %v, want it to start, answer %q and end without an error", next, "echo: next")
			}
		})
	}
}
