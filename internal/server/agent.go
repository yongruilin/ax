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

package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	// SessionTaskPrefix starts the name of the task that runs the agent of a
	// session. The session's ID follows it.
	SessionTaskPrefix = "session-"

	// AgentCommand is the command of a session's task: the program in the
	// agent image that serves AgentService at v1alpha1.AgentServiceAddr.
	AgentCommand = "/usr/local/bin/ax-uniharness"

	defaultAgentStartTimeout = 30 * time.Second
	agentStartPollInterval   = 200 * time.Millisecond
	// closeSessionTimeout bounds how long DeleteSession waits for the agent
	// to close the session before it deletes the session's task.
	closeSessionTimeout = 5 * time.Second
)

// AgentServiceOptions configures an AgentService.
type AgentServiceOptions struct {
	// Image is the image of the tasks that run the agents of new sessions. It
	// must be pinned by digest and have AgentCommand. When it is empty, new
	// sessions are InProcess's.
	Image string
	// Gateway names the Gateway that those tasks bind, in the atespace of
	// their session. Without one a task has no external network access, and
	// its agent cannot reach a model.
	Gateway string
	// Agents calls the agent of a task. The call goes to the task that
	// controller.WithActor names in its context.
	Agents v1alpha1.AgentServiceClient
	// InProcess serves the sessions that have no task.
	InProcess v1alpha1.AgentServiceServer
	// AgentStartTimeout is how long to wait for the agent of a task that was
	// resumed to serve. Defaults to 30 seconds.
	AgentStartTimeout time.Duration
}

// AgentService implements v1alpha1.AgentServiceServer by running the agent of
// each session in a task of its own.
//
// CreateSession creates the task, named SessionTaskPrefix followed by the
// session's ID, from AgentServiceOptions.Image and Gateway, and resumes it.
// The task's command serves AgentService inside the sandbox and keeps the
// conversation in the task's workspace, and the requests for the session are
// forwarded to it. A session's task can be suspended like any other. Send
// resumes it; the other requests fail with FAILED_PRECONDITION until then,
// because only an input is worth running the agent for. DeleteSession deletes
// the task.
//
// CreateSession can instead run the session in a task that exists and binds
// budgets (CreateSessionRequest.task_name), or bind budgets to the session's
// new task (CreateSessionRequest.budgets). The agent's usage then counts
// against the task's budgets: the budget controller follows the session's
// events, and an exhausted Budget fails Send with FAILED_PRECONDITION.
//
// A session that has no task is served by AgentServiceOptions.InProcess.
type AgentService struct {
	v1alpha1.UnimplementedAgentServiceServer
	server *Server
	opts   AgentServiceOptions
}

// NewAgentService returns an AgentService whose sessions run in tasks of s.
func NewAgentService(s *Server, opts AgentServiceOptions) *AgentService {
	if opts.InProcess == nil {
		opts.InProcess = v1alpha1.UnimplementedAgentServiceServer{}
	}
	if opts.AgentStartTimeout <= 0 {
		opts.AgentStartTimeout = defaultAgentStartTimeout
	}
	return &AgentService{server: s, opts: opts}
}

// sessionTask is the task that runs the agent of a session.
type sessionTask struct {
	atespace string
	// name is the task's name, and the name of its actor.
	name string
	// uid is the task's metadata.uid, which its usage is recorded under.
	uid string
	// sessionID is the session's ID in its canonical form, which is how the
	// agent knows the session.
	sessionID string
	// owned says that CreateSession created the task for the session, so
	// that DeleteSession deletes it. A task that CreateSessionRequest.task_name
	// named stays when its session is deleted.
	owned bool
	// budgeted says that the task binds budgets.
	budgeted bool
}

// sessionTaskOf returns task as the task of its spec.sessionId.
func sessionTaskOf(task *v1alpha1.Task, owned bool) sessionTask {
	return sessionTask{
		atespace:  atespaceOrDefault(task.GetMetadata().GetAtespace()),
		name:      task.GetMetadata().GetName(),
		uid:       task.GetMetadata().GetUid(),
		sessionID: task.GetSpec().GetSessionId(),
		owned:     owned,
		budgeted:  len(task.GetSpec().GetBudgets()) > 0,
	}
}

// find returns the task of the session, and false when the session has none.
func (a *AgentService) find(ctx context.Context, atespace, sessionID string) (sessionTask, bool, error) {
	id, err := uuid.Parse(sessionID)
	if err != nil {
		return sessionTask{}, false, nil
	}
	ns := atespaceOrDefault(atespace)
	// The task that CreateSession created for the session. A task that
	// someone else created under the name is not the session's.
	task, err := a.server.getStoredTask(ctx, ns, SessionTaskPrefix+id.String())
	if err == nil && task.GetSpec().GetSessionId() == id.String() {
		return sessionTaskOf(task, true), true, nil
	}
	if err != nil && !errors.Is(err, store.ErrNotFound) {
		return sessionTask{}, false, status.Errorf(codes.Internal, "getting the task of session %q: %v", id, err)
	}
	// The task that CreateSessionRequest.task_name named. Tasks may share a
	// spec.sessionId without running an agent, so only a task in which a
	// session was created counts.
	task, err = a.server.store.FindTaskBySessionID(ctx, ns, id.String())
	if errors.Is(err, store.ErrNotFound) {
		return sessionTask{}, false, nil
	}
	if err != nil {
		return sessionTask{}, false, status.Errorf(codes.Internal, "finding the task of session %q: %v", id, err)
	}
	if !conditionTrue(task, v1alpha1.ConditionMeteringActive) {
		return sessionTask{}, false, nil
	}
	return sessionTaskOf(task, false), true, nil
}

// actorState returns the state of the task's actor.
func (a *AgentService) actorState(ctx context.Context, t sessionTask) (ateapipb.ActorState, error) {
	actor, err := a.server.substrate.GetActor(ctx, t.atespace, t.name)
	if status.Code(err) == codes.NotFound {
		return 0, status.Errorf(codes.FailedPrecondition, "task %q of session %q has no actor on Substrate; delete the session", t.name, t.sessionID)
	}
	if err != nil {
		return 0, substrateError(err, "reading the actor of task "+t.name)
	}
	return actor.GetStatus().GetState(), nil
}

// running returns a context for calls to the agent of t. It fails with
// FAILED_PRECONDITION when the task is not running: a request through
// atenet-router would make Substrate resume the actor, without the task that
// only ResumeTask gives its runner.
func (a *AgentService) running(ctx context.Context, t sessionTask) (context.Context, error) {
	state, err := a.actorState(ctx, t)
	if err != nil {
		return nil, err
	}
	switch state {
	case ateapipb.ActorState_ACTOR_STATE_RUNNING:
		return controller.WithActor(ctx, t.atespace, t.name), nil
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		return nil, status.Errorf(codes.FailedPrecondition, "session %q is suspended with its task %q; send it an input to resume it", t.sessionID, t.name)
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "task %q of session %q is not running (%s)",
			t.name, t.sessionID, strings.ToLower(strings.TrimPrefix(state.String(), "ACTOR_STATE_")))
	}
}

// resume resumes the task of t unless it is running, waits for its agent to
// serve, and returns a context for calls to the agent.
func (a *AgentService) resume(ctx context.Context, t sessionTask) (context.Context, error) {
	state, err := a.actorState(ctx, t)
	if err != nil {
		return nil, err
	}
	agentCtx := controller.WithActor(ctx, t.atespace, t.name)
	if state == ateapipb.ActorState_ACTOR_STATE_RUNNING {
		return agentCtx, nil
	}
	task, err := a.server.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: t.atespace, Name: t.name})
	if err != nil {
		return nil, err
	}
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() == v1alpha1.ConditionWorkspaceReady && c.GetReason() == v1alpha1.WorkspaceReasonSetupFailed {
			return nil, status.Errorf(codes.FailedPrecondition, "starting the agent of session %q in task %q: %s", t.sessionID, t.name, c.GetMessage())
		}
	}
	// The task's command, the agent, starts after the resume returns.
	err = a.waitForAgent(agentCtx, t)
	if code := status.Code(err); code != codes.OK && code != codes.NotFound {
		return nil, err
	}
	return agentCtx, nil
}

// waitForAgent waits until the agent of t answers. It returns nil when the
// agent has the session, a NOT_FOUND error when it does not, and another error
// when the agent did not answer in time.
func (a *AgentService) waitForAgent(agentCtx context.Context, t sessionTask) error {
	ctx, cancel := context.WithTimeout(agentCtx, a.opts.AgentStartTimeout)
	defer cancel()
	for {
		_, err := a.opts.Agents.GetSession(ctx, &v1alpha1.GetSessionRequest{Atespace: t.atespace, SessionId: t.sessionID})
		// The runner answers UNAVAILABLE until the agent listens.
		if status.Code(err) != codes.Unavailable && ctx.Err() == nil {
			return err
		}
		select {
		case <-ctx.Done():
			if agentCtx.Err() != nil {
				return status.FromContextError(agentCtx.Err()).Err()
			}
			return status.Errorf(codes.Unavailable, "the agent of session %q in task %q did not serve within %s: %v", t.sessionID, t.name, a.opts.AgentStartTimeout, err)
		case <-time.After(agentStartPollInterval):
		}
	}
}

// CreateSession implements v1alpha1.AgentServiceServer.
func (a *AgentService) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	if errs := apivalidation.ValidateCreateSessionRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	if req.GetTaskName() != "" {
		return a.createSessionInTask(ctx, req)
	}
	if a.opts.Image == "" {
		if len(req.GetBudgets()) > 0 {
			return nil, status.Error(codes.FailedPrecondition, "budgets: a session with budgets runs in a task, and ax-server has no default agent image; name a task that runs an agent in task_name")
		}
		return a.opts.InProcess.CreateSession(ctx, req)
	}
	id := uuid.New()
	if req.GetSessionId() != "" {
		var err error
		if id, err = uuid.Parse(req.GetSessionId()); err != nil {
			return nil, status.Errorf(codes.InvalidArgument, "session_id: must be a UUID, got %q", req.GetSessionId())
		}
	}
	t := sessionTask{atespace: atespaceOrDefault(req.GetAtespace()), name: SessionTaskPrefix + id.String(), sessionID: id.String()}

	if _, err := a.server.getStoredTask(ctx, t.atespace, t.name); err == nil {
		return nil, status.Errorf(codes.AlreadyExists, "session %q already exists", t.sessionID)
	} else if !errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.Internal, "getting the task of session %q: %v", t.sessionID, err)
	}
	spec := &v1alpha1.TaskSpec{
		SessionId: t.sessionID,
		Profile:   &v1alpha1.Profile{Image: a.opts.Image},
		Commands:  []string{AgentCommand},
		Budgets:   req.GetBudgets(),
	}
	if a.opts.Gateway != "" {
		spec.Gateway = &v1alpha1.GatewayRef{Name: a.opts.Gateway}
	}
	created, err := a.server.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: &v1alpha1.Task{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindTask,
		Metadata:   &v1alpha1.ObjectMeta{Name: t.name, Atespace: t.atespace},
		Spec:       spec,
	}})
	if err != nil {
		return nil, err
	}

	t = sessionTaskOf(created, true)
	sess, err := a.startSession(ctx, t)
	if err != nil {
		// A task without a session would only be in the way of a retry.
		a.deleteTask(context.WithoutCancel(ctx), t)
		return nil, err
	}
	return sess, nil
}

// startSession resumes the task of t unless it is running and creates the
// session in its agent. When the task binds budgets, the agent's usage counts
// against them from then on.
func (a *AgentService) startSession(ctx context.Context, t sessionTask) (*v1alpha1.Session, error) {
	// ResumeTask reports a task with budgets and no session as unmetered, so
	// the session is recorded first.
	if err := a.setMetered(ctx, t); err != nil {
		return nil, err
	}
	agentCtx, err := a.resume(ctx, t)
	if err != nil {
		return nil, err
	}
	sess, err := a.opts.Agents.CreateSession(agentCtx, &v1alpha1.CreateSessionRequest{Atespace: t.atespace, SessionId: t.sessionID})
	if err != nil {
		return nil, err
	}
	a.watch(ctx, t)
	return sess, nil
}

// deleteTask deletes the task of t after a failed CreateSession.
func (a *AgentService) deleteTask(ctx context.Context, t sessionTask) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if _, err := a.server.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: t.atespace, Name: t.name}); err != nil {
		slog.Warn("could not delete the task of a session that failed to start", "atespace", t.atespace, "task", t.name, "error", err)
	}
}

// Send implements v1alpha1.AgentServiceServer. It resumes the session's task
// when the task is not running, unless a Budget of the task is exhausted.
func (a *AgentService) Send(ctx context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.Send(ctx, req)
	}
	if err := a.checkBudgets(ctx, "send an input to", t); err != nil {
		return nil, err
	}
	agentCtx, err := a.resume(ctx, t)
	if err != nil {
		return nil, err
	}
	a.watch(ctx, t)
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	return a.opts.Agents.Send(agentCtx, req)
}

// GetSession implements v1alpha1.AgentServiceServer.
func (a *AgentService) GetSession(ctx context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.GetSession(ctx, req)
	}
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return nil, err
	}
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	return a.opts.Agents.GetSession(agentCtx, req)
}

// StreamEvents implements v1alpha1.AgentServiceServer. The stream of a
// session in a task ends with FAILED_PRECONDITION when the task stops
// running, for example because it is suspended or a Budget of it is
// exhausted.
func (a *AgentService) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	ctx := stream.Context()
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return err
	}
	if !ok {
		return a.opts.InProcess.StreamEvents(req, stream)
	}
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return err
	}
	a.watch(ctx, t)
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	events, err := a.opts.Agents.StreamEvents(agentCtx, req)
	if err != nil {
		return err
	}
	for {
		ev, err := events.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return a.streamEnded(ctx, t, err)
		}
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
}

// streamEnded returns the error that ends a stream of the events of t, whose
// agent ended the stream with err. A task that stops running takes the
// streams of its agent with it. The error then says that the task is not
// running, as it does for a new stream, rather than how the connection to the
// agent broke. When an exhausted Budget is what suspended the task, the error
// names the Budget.
func (a *AgentService) streamEnded(ctx context.Context, t sessionTask, err error) error {
	if ctx.Err() != nil {
		// The caller ended the stream.
		return err
	}
	_, stopped := a.running(ctx, t)
	if status.Code(stopped) != codes.FailedPrecondition {
		return err
	}
	if exhausted := a.checkBudgets(ctx, "continue the session in", t); exhausted != nil {
		return exhausted
	}
	return stopped
}

// Cancel implements v1alpha1.AgentServiceServer.
func (a *AgentService) Cancel(ctx context.Context, req *v1alpha1.CancelRequest) (*emptypb.Empty, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.Cancel(ctx, req)
	}
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return nil, err
	}
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	return a.opts.Agents.Cancel(agentCtx, req)
}

// AnswerPermission implements v1alpha1.AgentServiceServer.
func (a *AgentService) AnswerPermission(ctx context.Context, req *v1alpha1.AnswerPermissionRequest) (*emptypb.Empty, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.AnswerPermission(ctx, req)
	}
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return nil, err
	}
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	return a.opts.Agents.AnswerPermission(agentCtx, req)
}

// CompactSession implements v1alpha1.AgentServiceServer.
func (a *AgentService) CompactSession(ctx context.Context, req *v1alpha1.CompactSessionRequest) (*v1alpha1.CompactionResponse, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.CompactSession(ctx, req)
	}
	// A compaction uses tokens, as an input does.
	if err := a.checkBudgets(ctx, "compact the session in", t); err != nil {
		return nil, err
	}
	agentCtx, err := a.running(ctx, t)
	if err != nil {
		return nil, err
	}
	a.watch(ctx, t)
	req.Atespace, req.SessionId = t.atespace, t.sessionID
	return a.opts.Agents.CompactSession(agentCtx, req)
}

// DeleteSession implements v1alpha1.AgentServiceServer. It deletes the task
// that CreateSession created for the session, and with it the conversation.
// A task that CreateSessionRequest.task_name named stays: its agent closes
// the session, which needs the task to be running.
func (a *AgentService) DeleteSession(ctx context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	t, ok, err := a.find(ctx, req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if !ok {
		return a.opts.InProcess.DeleteSession(ctx, req)
	}
	if !t.owned {
		return a.deleteSessionInTask(ctx, t)
	}
	// A running agent closes the session first, which ends the streams of
	// its events with SESSION_STATE_CLOSED. A task that is not running is
	// not resumed for that.
	if agentCtx, err := a.running(ctx, t); err == nil {
		a.closeSession(agentCtx, t)
	}
	if _, err := a.server.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: t.atespace, Name: t.name}); err != nil && status.Code(err) != codes.NotFound {
		return nil, err
	}
	return &emptypb.Empty{}, nil
}

// closeSession asks the agent of t to close its session. The session's task
// is deleted whether or not the agent does, so a failure is only logged.
func (a *AgentService) closeSession(agentCtx context.Context, t sessionTask) {
	agentCtx, cancel := context.WithTimeout(agentCtx, closeSessionTimeout)
	defer cancel()
	_, err := a.opts.Agents.DeleteSession(agentCtx, &v1alpha1.DeleteSessionRequest{Atespace: t.atespace, SessionId: t.sessionID})
	if err != nil && status.Code(err) != codes.NotFound {
		slog.Warn("the agent did not close its session; deleting its task", "atespace", t.atespace, "task", t.name, "error", err)
	}
}
