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

package server_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/ax/internal/budget"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/server"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	testAgentImage = "registry.example/agent@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testSessionID  = "5f0c9d4e-8a3b-4c1d-9e2f-0123456789ab"
)

// fakeAgents stands in for atenet-router and the agents of the tasks behind
// it. It answers for the task that a request names in ate-target-actor, and
// fails the test when that task's actor is not running: the real router would
// have resumed it.
type fakeAgents struct {
	v1alpha1.UnimplementedAgentServiceServer
	t   *testing.T
	sub *substratetest.Server

	mu sync.Mutex
	// sessions is the session of each task's agent, by <atespace>/<task>.
	sessions map[string]string
	// calls lists the requests that reached an agent, as "<RPC> <atespace>/<task>".
	calls []string
	// notServing is how many more requests fail as they do before a task's
	// command, the agent, listens.
	notServing int
	// streamBreaks, when set, keeps a stream of events open after its events
	// and ends it with the error that it receives, as the connection to an
	// agent breaks.
	streamBreaks chan error
	// tokensPerInput, when set, makes every input use that many tokens and
	// one tool call, which the agent reports in the events of its session.
	tokensPerInput int64
	// events are the events of each task's session, by <atespace>/<task>.
	events map[string][]*v1alpha1.Event
}

// enter records a request and returns the task it is for.
func (f *fakeAgents) enter(ctx context.Context, rpc string) (string, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	target := strings.Join(md.Get("ate-target-actor"), ",")
	atespace, name, ok := strings.Cut(target, "/")
	if !ok {
		f.t.Errorf("%s: ate-target-actor = %q, want <atespace>/<task>", rpc, target)
		return "", status.Error(codes.InvalidArgument, "no target actor")
	}
	if actor, ok := f.sub.Actor(atespace, name); !ok || actor.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		f.t.Errorf("%s reached task %s, whose actor is not running", rpc, target)
		return "", status.Error(codes.Internal, "the actor is not running")
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.notServing > 0 {
		f.notServing--
		return "", status.Error(codes.Unavailable, "the task's agent is not serving")
	}
	f.calls = append(f.calls, rpc+" "+target)
	return target, nil
}

// session checks that the agent of target has the session.
func (f *fakeAgents) session(target, id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sessions[target] != id {
		return status.Errorf(codes.NotFound, "session %q not found", id)
	}
	return nil
}

func (f *fakeAgents) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	target, err := f.enter(ctx, "CreateSession")
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.sessions[target] != "" {
		return nil, status.Error(codes.AlreadyExists, "the agent has a session")
	}
	f.sessions[target] = req.GetSessionId()
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (f *fakeAgents) Send(ctx context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	target, err := f.enter(ctx, "Send")
	if err != nil {
		return nil, err
	}
	if err := f.session(target, req.GetSessionId()); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.tokensPerInput > 0 {
		log := f.events[target]
		inputID := fmt.Sprintf("input-%d", len(log)/2+1)
		usage := &v1alpha1.Usage{TotalTokens: f.tokensPerInput}
		log = append(log,
			&v1alpha1.Event{Seq: int64(len(log) + 1), Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{InputId: inputID, Usage: usage, ToolCalls: 1}}},
			&v1alpha1.Event{Seq: int64(len(log) + 2), Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_IDLE, Usage: usage, InputId: inputID}}},
		)
		f.events[target] = log
	}
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_RUNNING}, nil
}

func (f *fakeAgents) GetSession(ctx context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	target, err := f.enter(ctx, "GetSession")
	if err != nil {
		return nil, err
	}
	if err := f.session(target, req.GetSessionId()); err != nil {
		return nil, err
	}
	return &v1alpha1.Session{Id: req.GetSessionId(), Atespace: req.GetAtespace(), State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

// StreamEvents sends the session's two events after since_seq and ends,
// unless streamBreaks says how it ends. With tokensPerInput it follows the
// session's events until the stream is canceled or breaks, as an agent does.
func (f *fakeAgents) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	target, err := f.enter(stream.Context(), "StreamEvents")
	if err != nil {
		return err
	}
	if err := f.session(target, req.GetSessionId()); err != nil {
		return err
	}
	f.mu.Lock()
	follow, breaks := f.tokensPerInput > 0, f.streamBreaks
	f.mu.Unlock()
	for sent := req.GetSinceSeq(); follow; {
		f.mu.Lock()
		log := f.events[target]
		f.mu.Unlock()
		for ; sent < int64(len(log)); sent++ {
			if err := stream.Send(log[sent]); err != nil {
				return err
			}
		}
		select {
		case err := <-breaks:
			return err
		case <-stream.Context().Done():
			return status.FromContextError(stream.Context().Err()).Err()
		case <-time.After(5 * time.Millisecond):
		}
	}
	for seq := req.GetSinceSeq() + 1; seq <= req.GetSinceSeq()+2; seq++ {
		ev := &v1alpha1.Event{Seq: seq, Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "from " + target}}}
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	if breaks == nil {
		return nil
	}
	select {
	case err := <-breaks:
		return err
	case <-stream.Context().Done():
		return status.FromContextError(stream.Context().Err()).Err()
	}
}

func (f *fakeAgents) Cancel(ctx context.Context, req *v1alpha1.CancelRequest) (*emptypb.Empty, error) {
	if _, err := f.enter(ctx, "Cancel"); err != nil {
		return nil, err
	}
	return nil, status.Error(codes.FailedPrecondition, "session is not processing an input")
}

func (f *fakeAgents) CompactSession(ctx context.Context, req *v1alpha1.CompactSessionRequest) (*v1alpha1.CompactionResponse, error) {
	if _, err := f.enter(ctx, "CompactSession"); err != nil {
		return nil, err
	}
	return &v1alpha1.CompactionResponse{State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (f *fakeAgents) DeleteSession(ctx context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	target, err := f.enter(ctx, "DeleteSession")
	if err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.sessions, target)
	return &emptypb.Empty{}, nil
}

// take returns the requests that reached an agent since the last take.
func (f *fakeAgents) take() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

// inProcessAgent stands in for the agent that runs inside ax-server. It has
// no sessions.
type inProcessAgent struct {
	v1alpha1.UnimplementedAgentServiceServer
	created []string
}

func (a *inProcessAgent) CreateSession(_ context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	a.created = append(a.created, req.GetSessionId())
	return &v1alpha1.Session{Id: req.GetSessionId(), State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (a *inProcessAgent) GetSession(_ context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	return nil, status.Errorf(codes.NotFound, "session %q not found", req.GetSessionId())
}

// agentFixture is an AgentService on a server whose tasks run on a fake
// Substrate, with fake agents behind a fake router.
type agentFixture struct {
	sub       *substratetest.Server
	srv       *server.Server
	budgets   *budget.Controller
	agents    *fakeAgents
	inProcess *inProcessAgent
	// client calls the AgentService over gRPC.
	client v1alpha1.AgentServiceClient
}

func newAgentFixture(t *testing.T, opts server.AgentServiceOptions) *agentFixture {
	t.Helper()
	f := &agentFixture{sub: substratetest.NewServer(t), inProcess: &inProcessAgent{}}

	f.agents = &fakeAgents{t: t, sub: f.sub, sessions: map[string]string{}, events: map[string][]*v1alpha1.Event{}}
	router := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(router, f.agents)
	actors, err := controller.DialActors("http://" + serveGRPC(t, router))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = actors.Close() })
	opts.Agents = v1alpha1.NewAgentServiceClient(actors)

	// The runner of every task accepts the task and reports it started.
	runner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	t.Cleanup(runner.Close)
	tm := newTestTaskManager(f.sub)
	tm.RouterURL = runner.URL
	st := memory.NewStore()
	f.budgets = budget.NewController(st, nil, f.sub.Client(), budget.Options{
		AgentDialer:         server.TaskAgentDialer(opts.Agents),
		WatchInitialBackoff: 5 * time.Millisecond,
		WatchMaxBackoff:     20 * time.Millisecond,
	})
	t.Cleanup(func() { _ = f.budgets.Shutdown(context.Background()) })
	f.srv = server.NewServer(st, tm, server.Options{BudgetController: f.budgets})

	opts.InProcess = f.inProcess
	v1alpha1.RegisterAgentServiceServer(f.srv.GRPCServer(), server.NewAgentService(f.srv, opts))
	conn, err := grpc.NewClient(serveGRPC(t, f.srv.GRPCServer()), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	f.client = v1alpha1.NewAgentServiceClient(conn)
	return f
}

// serveGRPC serves srv on a loopback port until the test ends and returns its
// address.
func serveGRPC(t *testing.T, srv *grpc.Server) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// actorState returns the state of the actor of the session's task, and false
// when the task has no actor.
func (f *agentFixture) actorState(sessionID string) (ateapipb.ActorState, bool) {
	actor, ok := f.sub.Actor("default", server.SessionTaskPrefix+sessionID)
	return actor.GetStatus().GetState(), ok
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestAgentService_CreateSessionRunsAgentInTask(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	ctx := testContext(t)

	sess, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if sess.GetId() == "" || sess.GetAtespace() != "default" || sess.GetState() != v1alpha1.SessionState_SESSION_STATE_IDLE {
		t.Fatalf("CreateSession = %v, want an idle session with a generated ID in atespace default", sess)
	}

	taskName := server.SessionTaskPrefix + sess.GetId()
	task, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: taskName})
	if err != nil {
		t.Fatalf("GetTask(%s): %v", taskName, err)
	}
	spec := task.GetSpec()
	if spec.GetProfile().GetImage() != testAgentImage || !slices.Equal(spec.GetCommands(), []string{server.AgentCommand}) || spec.GetSessionId() != sess.GetId() {
		t.Errorf("task spec = %v, want image %s, command %s and session ID %s", spec, testAgentImage, server.AgentCommand, sess.GetId())
	}
	if task.GetStatus().GetState() != v1alpha1.TaskState_TASK_STATE_RUNNING {
		t.Errorf("task state = %v, want RUNNING", task.GetStatus().GetState())
	}
	// The agent is asked for the session until it answers, then creates it.
	want := []string{"GetSession default/" + taskName, "CreateSession default/" + taskName}
	if got := f.agents.take(); !slices.Equal(got, want) {
		t.Errorf("requests to the agent = %v, want %v", got, want)
	}
	if len(f.inProcess.created) != 0 {
		t.Errorf("the in-process agent created sessions %v, want none", f.inProcess.created)
	}

	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: sess.GetId()}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateSession with the ID of a session = %v, want AlreadyExists", err)
	}
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: "not-a-uuid"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("CreateSession with an ID that is no UUID = %v, want InvalidArgument", err)
	}
}

func TestAgentService_SessionIDIsCanonical(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	ctx := testContext(t)

	// A task's name is lowercase, so the ID is too, whatever the client sends.
	upper := strings.ToUpper(testSessionID)
	sess, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: upper})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if sess.GetId() != testSessionID {
		t.Fatalf("session ID = %q, want %q", sess.GetId(), testSessionID)
	}
	if got, err := f.client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: upper}); err != nil || got.GetId() != testSessionID {
		t.Fatalf("GetSession(%s) = %v, %v; want session %s", upper, got, err, testSessionID)
	}
}

func TestAgentService_WaitsForAgentToServe(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	f.agents.notServing = 2

	if _, err := f.client.CreateSession(testContext(t), &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("CreateSession with an agent that takes a moment to serve: %v", err)
	}
}

func TestAgentService_CreateSessionFailureLeavesNoTask(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage, AgentStartTimeout: 300 * time.Millisecond})
	f.agents.notServing = 1 << 30
	ctx := testContext(t)

	_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("CreateSession with an agent that never serves = %v, want Unavailable", err)
	}
	if _, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: server.SessionTaskPrefix + testSessionID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetTask of the session's task = %v, want NotFound", err)
	}
	if _, ok := f.actorState(testSessionID); ok {
		t.Error("the session's task still has an actor")
	}
}

func TestAgentService_OnlySendResumesSuspendedSession(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	ctx := testContext(t)
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	taskName := server.SessionTaskPrefix + testSessionID
	if _, err := f.srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Name: taskName}); err != nil {
		t.Fatalf("SuspendTask: %v", err)
	}
	f.agents.take()

	// Nothing but an input resumes the task. fakeAgents fails the test if a
	// request reaches the suspended task.
	if _, err := f.client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("GetSession of a suspended session = %v, want FailedPrecondition", err)
	}
	if _, err := f.client.Cancel(ctx, &v1alpha1.CancelRequest{SessionId: testSessionID}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Cancel of a suspended session = %v, want FailedPrecondition", err)
	}
	if _, err := f.client.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("CompactSession of a suspended session = %v, want FailedPrecondition", err)
	}
	stream, err := f.client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: testSessionID})
	if err == nil {
		_, err = stream.Recv()
	}
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("StreamEvents of a suspended session = %v, want FailedPrecondition", err)
	}
	if state, _ := f.actorState(testSessionID); state != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("actor state = %v, want SUSPENDED", state)
	}

	// The agent takes a moment to serve again after the resume.
	f.agents.notServing = 2
	sess, err := f.client.Send(ctx, &v1alpha1.SendRequest{SessionId: testSessionID, Input: &v1alpha1.InputEvent{Text: "hello"}})
	if err != nil {
		t.Fatalf("Send to a suspended session: %v", err)
	}
	if sess.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING {
		t.Errorf("Send = %v, want a running session", sess)
	}
	if state, _ := f.actorState(testSessionID); state != ateapipb.ActorState_ACTOR_STATE_RUNNING {
		t.Errorf("actor state after Send = %v, want RUNNING", state)
	}
	want := []string{"GetSession default/" + taskName, "Send default/" + taskName}
	if got := f.agents.take(); !slices.Equal(got, want) {
		t.Errorf("requests to the agent = %v, want %v", got, want)
	}

	// A running session's requests go straight to its agent.
	if _, err := f.client.Send(ctx, &v1alpha1.SendRequest{SessionId: testSessionID, Input: &v1alpha1.InputEvent{Text: "again"}}); err != nil {
		t.Fatalf("Send to a running session: %v", err)
	}
	if _, err := f.client.CompactSession(ctx, &v1alpha1.CompactSessionRequest{SessionId: testSessionID}); err != nil {
		t.Errorf("CompactSession of a running session: %v", err)
	}
	// The agent's own errors pass through.
	if _, err := f.client.Cancel(ctx, &v1alpha1.CancelRequest{SessionId: testSessionID}); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Cancel = %v, want the agent's FailedPrecondition", err)
	}
	want = []string{"Send default/" + taskName, "CompactSession default/" + taskName, "Cancel default/" + taskName}
	if got := f.agents.take(); !slices.Equal(got, want) {
		t.Errorf("requests to the agent = %v, want %v", got, want)
	}
}

func TestAgentService_StreamEvents(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	ctx := testContext(t)
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}

	stream, err := f.client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: testSessionID, SinceSeq: 7})
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("StreamEvents: %v", err)
		}
		if want := "from default/" + server.SessionTaskPrefix + testSessionID; ev.GetOutput().GetText() != want {
			t.Errorf("event = %v, want output %q", ev, want)
		}
		seqs = append(seqs, ev.GetSeq())
	}
	if !slices.Equal(seqs, []int64{8, 9}) {
		t.Errorf("StreamEvents delivered events %v, want 8 and 9", seqs)
	}
}

func TestAgentService_StreamEventsEndsWhenTaskStops(t *testing.T) {
	// How the stream of an agent ends when its sandbox stops.
	broken := status.Error(codes.Internal, "stream terminated by RST_STREAM with error code: INTERNAL_ERROR")
	for _, tt := range []struct {
		name    string
		suspend bool
		want    codes.Code
	}{
		{name: "the task is suspended", suspend: true, want: codes.FailedPrecondition},
		// The agent's own failure passes through while its task runs.
		{name: "the task runs", want: codes.Internal},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
			ctx := testContext(t)
			if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			f.agents.streamBreaks = make(chan error, 1)
			stream, err := f.client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: testSessionID})
			if err != nil {
				t.Fatal(err)
			}
			for range 2 {
				if _, err := stream.Recv(); err != nil {
					t.Fatalf("StreamEvents: %v", err)
				}
			}

			taskName := server.SessionTaskPrefix + testSessionID
			if tt.suspend {
				if _, err := f.srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Name: taskName}); err != nil {
					t.Fatalf("SuspendTask: %v", err)
				}
			}
			f.agents.streamBreaks <- broken
			_, err = stream.Recv()
			if status.Code(err) != tt.want {
				t.Fatalf("StreamEvents ended with %v, want %v", err, tt.want)
			}
			if tt.suspend && !strings.Contains(err.Error(), "send it an input to resume it") {
				t.Errorf("StreamEvents ended with %v, want it to say how to resume the session", err)
			}
		})
	}
}

func TestAgentService_DeleteSessionDeletesTask(t *testing.T) {
	for _, tt := range []struct {
		name    string
		suspend bool
		// want is what reaches the agent: a suspended task is not resumed to
		// close its session.
		want []string
	}{
		{name: "running", want: []string{"DeleteSession default/" + server.SessionTaskPrefix + testSessionID}},
		{name: "suspended", suspend: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
			ctx := testContext(t)
			if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			taskName := server.SessionTaskPrefix + testSessionID
			if tt.suspend {
				if _, err := f.srv.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Name: taskName}); err != nil {
					t.Fatalf("SuspendTask: %v", err)
				}
			}
			f.agents.take()

			if _, err := f.client.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{SessionId: testSessionID}); err != nil {
				t.Fatalf("DeleteSession: %v", err)
			}
			if got := f.agents.take(); !slices.Equal(got, tt.want) {
				t.Errorf("requests to the agent = %v, want %v", got, tt.want)
			}
			if _, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: taskName}); status.Code(err) != codes.NotFound {
				t.Errorf("GetTask of the session's task = %v, want NotFound", err)
			}
			if _, ok := f.actorState(testSessionID); ok {
				t.Error("the session's task still has an actor")
			}
			// The session is gone: the in-process agent answers for it now.
			if _, err := f.client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.NotFound {
				t.Errorf("GetSession of the deleted session = %v, want NotFound", err)
			}
		})
	}
}

func TestAgentService_SessionTaskBindsGateway(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage, Gateway: "model"})
	ctx := testContext(t)
	taskName := server.SessionTaskPrefix + testSessionID

	// The Gateway has to exist in the session's atespace.
	_, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), `gateway "model" not found`) {
		t.Fatalf("CreateSession without the Gateway = %v, want FailedPrecondition naming the gateway", err)
	}
	if _, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: taskName}); status.Code(err) != codes.NotFound {
		t.Errorf("GetTask of the session's task = %v, want NotFound", err)
	}

	if _, err := f.srv.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{Gateway: &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "model"},
		Spec: &v1alpha1.GatewaySpec{Egress: []*ateapipb.EgressRule{{Https: &ateapipb.HttpsRule{
			Hostnames: []string{"api.example.com"},
		}}}},
	}}); err != nil {
		t.Fatalf("CreateGateway: %v", err)
	}
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	task, err := f.srv.GetTask(ctx, &v1alpha1.GetTaskRequest{Name: taskName})
	if err != nil {
		t.Fatalf("GetTask: %v", err)
	}
	if got := task.GetSpec().GetGateway().GetName(); got != "model" {
		t.Errorf("the task binds gateway %q, want model", got)
	}
	if _, ok := f.sub.EgressPolicy("default", taskName); !ok {
		t.Error("the task's actor has no egress policy")
	}
}

func TestAgentService_WithoutImageSessionsAreInProcess(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{})
	ctx := testContext(t)

	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if !slices.Equal(f.inProcess.created, []string{testSessionID}) {
		t.Errorf("the in-process agent created sessions %v, want %s", f.inProcess.created, testSessionID)
	}
	tasks, err := f.srv.ListTasks(ctx, &v1alpha1.ListTasksRequest{})
	if err != nil || len(tasks.GetTasks()) != 0 {
		t.Errorf("ListTasks = %v, %v; want no tasks", tasks.GetTasks(), err)
	}
	if got := f.agents.take(); len(got) != 0 {
		t.Errorf("requests to agents in tasks = %v, want none", got)
	}
}

func TestAgentService_TaskOfAnotherSessionIsNotTheSessions(t *testing.T) {
	f := newAgentFixture(t, server.AgentServiceOptions{Image: testAgentImage})
	ctx := testContext(t)

	// Someone created a task under the name a session's task would have.
	if _, err := f.srv.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: server.SessionTaskPrefix + testSessionID},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "alpine"}},
	}}); err != nil {
		t.Fatalf("CreateTask: %v", err)
	}
	if _, err := f.client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.NotFound {
		t.Errorf("GetSession = %v, want the in-process agent's NotFound", err)
	}
	if _, err := f.client.CreateSession(ctx, &v1alpha1.CreateSessionRequest{SessionId: testSessionID}); status.Code(err) != codes.AlreadyExists {
		t.Errorf("CreateSession = %v, want AlreadyExists", err)
	}
	if got := f.agents.take(); len(got) != 0 {
		t.Errorf("requests to agents in tasks = %v, want none", got)
	}
}
