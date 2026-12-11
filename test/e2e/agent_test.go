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

package e2e_test

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestE2E_AgentSessionInTask verifies that an AgentService session of the E2E
// ax-server, which has a default agent image, runs its agent in a task:
// CreateSession starts the task, the agent in it answers inputs, a suspended
// session is resumed by its next input and still has its conversation, a
// suspend in the middle of an input ends the stream of the session's events
// and the input, and DeleteSession deletes the task. The agent is
// ax-uniharness with the stand-in for Claude Code of
// test/e2e/Dockerfile.uniharness.e2e.
func TestE2E_AgentSessionInTask(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	ns := defaultAtespace

	sess, err := env.AgentClient.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Atespace: ns})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	task := "session-" + sess.GetId()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, err := env.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Atespace: ns, SessionId: sess.GetId()})
		if err != nil && status.Code(err) != codes.NotFound {
			t.Logf("deleting session %s: %v", sess.GetId(), err)
		}
	})

	// 1. The session's agent runs in a task named after the session.
	got := env.getTask(t, ns, task)
	assertState(t, got, v1alpha1.TaskState_TASK_STATE_RUNNING)
	if got.GetSpec().GetSessionId() != sess.GetId() {
		t.Fatalf("task %s: spec.sessionId = %q, want %q", task, got.GetSpec().GetSessionId(), sess.GetId())
	}

	// 2. The agent in the task answers an input, and reports what it used.
	first := sendInput(ctx, t, ns, sess.GetId(), 0, "hello")
	assertContains(t, "the answer to input 1", first.answer, `Input 1: you said "hello".`)
	if first.usage.GetTotalTokens() != 1200 {
		t.Errorf("usage of input 1 = %v, want 1200 total tokens", first.usage)
	}

	// 3. A suspended session stays suspended until its next input: reading
	// it does not wake the task.
	env.mustRunAX(t, ns, "suspend", "task", task)
	if _, err := env.AgentClient.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: ns, SessionId: sess.GetId()}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("GetSession of a suspended session = %v, want FailedPrecondition", err)
	}
	env.getActor(t, ns, task, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	// 4. The next input resumes the task. The agent kept the session in the
	// task's workspace: the events go on after those of input 1, and it is
	// input 2.
	second := sendInput(ctx, t, ns, sess.GetId(), first.seq, "again")
	assertContains(t, "the answer to input 2", second.answer, `Input 2: you said "again".`)
	assertState(t, env.getTask(t, ns, task), v1alpha1.TaskState_TASK_STATE_RUNNING)

	// 5. Suspending the task while the agent processes an input ends the
	// stream of the session's events. The input is one that does not end by
	// itself.
	if _, err := env.AgentClient.Send(ctx, &v1alpha1.SendRequest{Atespace: ns, SessionId: sess.GetId(), Input: &v1alpha1.InputEvent{Text: "run forever"}}); err != nil {
		t.Fatalf("Send: %v", err)
	}
	stream, err := env.AgentClient.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{Atespace: ns, SessionId: sess.GetId(), SinceSeq: second.seq})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	seq := second.seq
	// The agent is at work once it uses a tool.
	for atWork := false; !atWork; {
		ev, err := stream.Recv()
		if err != nil {
			t.Fatalf("StreamEvents of input 3: %v", err)
		}
		seq, atWork = ev.GetSeq(), ev.GetToolUse() != nil
	}
	env.mustRunAX(t, ns, "suspend", "task", task)
	for err == nil {
		var ev *v1alpha1.Event
		if ev, err = stream.Recv(); err == nil {
			seq = ev.GetSeq()
		}
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("the stream of a session whose task was suspended ended with %v, want FailedPrecondition", err)
	}
	env.getActor(t, ns, task, ateapipb.ActorState_ACTOR_STATE_SUSPENDED)

	// 6. The next input resumes the task. The agent first ends the input
	// that the suspend interrupted, with an error, and then answers.
	fourth := sendInput(ctx, t, ns, sess.GetId(), seq, "after")
	if n := len(fourth.earlier); n == 0 || fourth.earlier[n-1].GetState().GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE || fourth.earlier[n-1].GetState().GetError() == "" {
		t.Errorf("events before those of input 4 = %v, want them to end input 3 with an error", fourth.earlier)
	}
	assertContains(t, "the answer to input 4", fourth.answer, `Input 4: you said "after".`)

	// 7. Deleting the session deletes its task.
	if _, err := env.AgentClient.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Atespace: ns, SessionId: sess.GetId()}); err != nil {
		t.Fatalf("DeleteSession: %v", err)
	}
	if _, err := env.AXClient.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: ns, Name: task}); status.Code(err) != codes.NotFound {
		t.Fatalf("GetTask(%s) after DeleteSession = %v, want NotFound", task, err)
	}
}

// followedInput is what sendInput saw of an input.
type followedInput struct {
	// earlier are the events before the input's own: the rest of an earlier
	// input that was not followed to its end.
	earlier []*v1alpha1.Event
	// seq is the seq of the input's last event.
	seq int64
	// answer is the agent's output.
	answer string
	// usage is what the input used.
	usage *v1alpha1.Usage
}

// sendInput sends text to the session and follows the session's events after
// sinceSeq until the input ends: until the session is idle again after the
// event that starts the input.
func sendInput(ctx context.Context, t *testing.T, atespace, sessionID string, sinceSeq int64, text string) followedInput {
	t.Helper()
	if _, err := env.AgentClient.Send(ctx, &v1alpha1.SendRequest{
		Atespace:  atespace,
		SessionId: sessionID,
		Input:     &v1alpha1.InputEvent{Text: text},
	}); err != nil {
		t.Fatalf("Send(%q): %v", text, err)
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := env.AgentClient.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{Atespace: atespace, SessionId: sessionID, SinceSeq: sinceSeq})
	if err != nil {
		t.Fatalf("StreamEvents: %v", err)
	}
	var (
		in      = followedInput{seq: sinceSeq}
		answer  strings.Builder
		started bool
	)
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			t.Fatalf("the events of session %s ended before input %q did", sessionID, text)
		}
		if err != nil {
			t.Fatalf("StreamEvents after input %q: %v", text, err)
		}
		if ev.GetSeq() != in.seq+1 {
			t.Fatalf("event seq = %d, want %d", ev.GetSeq(), in.seq+1)
		}
		in.seq = ev.GetSeq()
		st := ev.GetState()
		switch {
		case st.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING:
			started = true
		case !started:
			in.earlier = append(in.earlier, ev)
		case st.GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE:
			if st.GetError() != "" {
				t.Fatalf("input %q failed: %s", text, st.GetError())
			}
			in.answer, in.usage = answer.String(), st.GetUsage()
			return in
		default:
			answer.WriteString(ev.GetOutput().GetText())
		}
	}
}
