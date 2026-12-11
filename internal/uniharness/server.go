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

// Package uniharness serves ax.v1alpha1.AgentService for a coding agent CLI:
// each input of a session is one run of Claude Code or Codex, whose output is
// published as the session's events.
//
// A Server hosts one session, the one of the Task it runs in. With a state
// directory it keeps the session and its events on disk, so that the session
// continues when the Task is suspended and resumed.
//
// The package is adapted from https://github.com/rakyll/uniharness.
package uniharness

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const (
	defaultAtespace = v1alpha1.DefaultAtespace
	maxInputBytes   = 1 << 20
	maxBodyBytes    = 2 << 20
	defaultEvents   = 10000
)

// Config configures a Server.
type Config struct {
	// Runner runs the agent CLI.
	Runner Runner
	// WorkDir is the directory the agent works in.
	WorkDir string
	// StateDir, when set, is where the session (state.json) and its events
	// (events.jsonl) are kept across restarts.
	StateDir string
	// AllowBypass accepts inputs sent with PERMISSION_MODE_BYPASS.
	AllowBypass bool
	// RunTimeout bounds one input or compaction. Defaults to 30 minutes.
	RunTimeout time.Duration
	// MaxEvents is how many of the session's latest events StreamEvents can
	// replay. Defaults to 10000.
	MaxEvents int
	Logger    *slog.Logger
}

// Server implements v1alpha1.AgentServiceServer for one session.
type Server struct {
	v1alpha1.UnimplementedAgentServiceServer

	cfg  Config
	log  *slog.Logger
	grpc *grpc.Server

	baseCtx context.Context
	stop    context.CancelFunc
	wg      sync.WaitGroup

	mu       sync.Mutex
	sess     *sessionState
	shutDown bool
}

type sessionState struct {
	mu       sync.Mutex
	pb       *v1alpha1.Session
	nativeID string
	lastPerm v1alpha1.PermissionMode
	events   []*v1alpha1.Event
	nextSeq  int64
	closed   bool
	changed  chan struct{}
	cancel   context.CancelFunc
	evFile   *os.File
}

type persistedState struct {
	Session  json.RawMessage `json:"session"`
	NativeID string          `json:"native_session_id,omitempty"`
}

// New returns a Server for cfg. It restores the session kept in cfg.StateDir,
// if there is one.
func New(cfg Config, grpcOpts ...grpc.ServerOption) (*Server, error) {
	if cfg.Runner == nil {
		return nil, errors.New("runner is required")
	}
	abs, err := filepath.Abs(cfg.WorkDir)
	if err != nil {
		return nil, err
	}
	wd, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return nil, fmt.Errorf("workdir %q: %w", cfg.WorkDir, err)
	}
	if fi, err := os.Stat(wd); err != nil || !fi.IsDir() {
		return nil, fmt.Errorf("workdir %q is not a directory", cfg.WorkDir)
	}
	cfg.WorkDir = wd
	if cfg.RunTimeout <= 0 {
		cfg.RunTimeout = 30 * time.Minute
	}
	if cfg.MaxEvents <= 0 {
		cfg.MaxEvents = defaultEvents
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}

	ctx, stop := context.WithCancel(context.Background())
	s := &Server{
		cfg:     cfg,
		log:     cfg.Logger,
		baseCtx: ctx,
		stop:    stop,
	}
	if cfg.StateDir != "" {
		if err := os.MkdirAll(cfg.StateDir, 0o700); err != nil {
			stop()
			return nil, fmt.Errorf("state dir: %w", err)
		}
		if err := s.restore(); err != nil {
			s.log.Warn("skipping unreadable persisted session", "dir", cfg.StateDir, "err", err)
		}
	}

	opts := []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxBodyBytes),
		grpc.ChainUnaryInterceptor(s.unaryInterceptor),
		grpc.ChainStreamInterceptor(s.streamInterceptor),
	}
	opts = append(opts, grpcOpts...)
	s.grpc = grpc.NewServer(opts...)
	v1alpha1.RegisterAgentServiceServer(s.grpc, s)

	hs := health.NewServer()
	hs.SetServingStatus("", healthpb.HealthCheckResponse_SERVING)
	hs.SetServingStatus(v1alpha1.AgentService_ServiceDesc.ServiceName, healthpb.HealthCheckResponse_SERVING)
	healthpb.RegisterHealthServer(s.grpc, hs)

	return s, nil
}

// GRPCServer returns the underlying gRPC server.
func (s *Server) GRPCServer() *grpc.Server { return s.grpc }

// WorkDir returns the resolved working directory.
func (s *Server) WorkDir() string { return s.cfg.WorkDir }

// Shutdown cancels any active run, closes the harness process, and wakes live
// StreamEvents subscribers so gRPC GracefulStop returns promptly.
func (s *Server) Shutdown() {
	s.mu.Lock()
	if s.shutDown {
		s.mu.Unlock()
		return
	}
	s.shutDown = true
	sess := s.sess
	s.mu.Unlock()

	if sess != nil {
		sess.mu.Lock()
		if sess.cancel != nil {
			sess.cancel()
		}
		sess.mu.Unlock()
	}
	s.stop()
	s.wg.Wait()
	s.cfg.Runner.Close()

	if sess != nil {
		sess.mu.Lock()
		if sess.evFile != nil {
			_ = sess.evFile.Close()
			sess.evFile = nil
		}
		close(sess.changed)
		sess.changed = make(chan struct{})
		sess.mu.Unlock()
	}
}

// ---- AgentService RPCs ------------------------------------------------------

func (s *Server) CreateSession(ctx context.Context, req *v1alpha1.CreateSessionRequest) (*v1alpha1.Session, error) {
	atespace, err := normalizeAtespace(req.GetAtespace())
	if err != nil {
		return nil, err
	}
	id := req.GetSessionId()
	if id == "" {
		id = uuid.NewString()
	} else if !isUUID(id) {
		return nil, status.Error(codes.InvalidArgument, "session_id must be a UUID")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.shutDown {
		return nil, status.Error(codes.Unavailable, "server shutting down")
	}
	if s.sess != nil {
		if s.sess.pb.GetId() == id {
			return nil, status.Errorf(codes.AlreadyExists, "session %q already exists", id)
		}
		return nil, status.Errorf(codes.FailedPrecondition, "container already hosts session %q", s.sess.pb.GetId())
	}

	now := timestamppb.Now()
	sess := &sessionState{
		pb: &v1alpha1.Session{
			Id:         id,
			Atespace:   atespace,
			State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
			CreateTime: now,
			UpdateTime: now,
		},
		lastPerm: v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS,
		changed:  make(chan struct{}),
	}
	if s.cfg.StateDir != "" {
		f, err := os.OpenFile(filepath.Join(s.cfg.StateDir, "events.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "opening events log: %v", err)
		}
		sess.evFile = f
	}
	s.saveLocked(sess)
	s.sess = sess
	return proto.Clone(sess.pb).(*v1alpha1.Session), nil
}

func (s *Server) Send(ctx context.Context, req *v1alpha1.SendRequest) (*v1alpha1.Session, error) {
	atespace, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	if req.GetInput() == nil {
		return nil, status.Error(codes.InvalidArgument, "input is required")
	}
	text := req.GetInput().GetText()
	if err := validateInputText(text); err != nil {
		return nil, err
	}
	perm := req.GetPermissionMode()
	if err := s.validatePermissionMode(perm); err != nil {
		return nil, err
	}
	// TODO: Forward permission requests to the client, so that an input
	// without a permission mode is processed with PERMISSION_MODE_ASK as the
	// API says. Until then such an input gets PERMISSION_MODE_ACCEPT_EDITS.
	if perm == v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		perm = v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS
	}
	if _, err := s.cfg.Runner.Binary(); err != nil {
		return nil, status.Errorf(codes.FailedPrecondition, "agent %q is not installed: %v", s.cfg.Runner.Name(), err)
	}

	s.mu.Lock()
	if s.shutDown {
		s.mu.Unlock()
		return nil, status.Error(codes.Unavailable, "server shutting down")
	}
	sess := s.sess
	s.mu.Unlock()
	if sess == nil || sess.pb.GetId() != id {
		return nil, status.Errorf(codes.NotFound, "session %q not found", id)
	}

	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "session is closed")
	}
	if sess.pb.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		sess.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "session is busy with another input")
	}
	sess.lastPerm = perm
	s.startRunLocked(sess, text, perm, false, nil)
	snap := proto.Clone(sess.pb).(*v1alpha1.Session)
	snap.Atespace = atespace
	sess.mu.Unlock()
	return snap, nil
}

func (s *Server) GetSession(ctx context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	atespace, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	sess, err := s.lookupSession(id)
	if err != nil {
		return nil, err
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	snap := proto.Clone(sess.pb).(*v1alpha1.Session)
	snap.Atespace = atespace
	return snap, nil
}

func (s *Server) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	_, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return err
	}
	since := req.GetSinceSeq()
	if since < 0 {
		return status.Error(codes.InvalidArgument, "since_seq must be a non-negative integer")
	}
	sess, err := s.lookupSession(id)
	if err != nil {
		return err
	}

	ctx := stream.Context()
	for {
		sess.mu.Lock()
		var pending []*v1alpha1.Event
		for _, ev := range sess.events {
			if ev.GetSeq() > since {
				pending = append(pending, proto.Clone(ev).(*v1alpha1.Event))
			}
		}
		closed := sess.closed
		changed := sess.changed
		sess.mu.Unlock()

		for _, ev := range pending {
			if err := stream.Send(ev); err != nil {
				return err
			}
			since = ev.GetSeq()
			if ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED {
				return nil
			}
		}
		if closed {
			return nil
		}
		select {
		case <-ctx.Done():
			return status.FromContextError(ctx.Err()).Err()
		case <-s.baseCtx.Done():
			return status.Error(codes.Unavailable, "server shutting down")
		case <-changed:
		}
	}
}

func (s *Server) Cancel(ctx context.Context, req *v1alpha1.CancelRequest) (*emptypb.Empty, error) {
	_, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	sess, err := s.lookupSession(id)
	if err != nil {
		return nil, err
	}
	sess.mu.Lock()
	defer sess.mu.Unlock()
	if sess.pb.GetState() != v1alpha1.SessionState_SESSION_STATE_RUNNING || sess.cancel == nil {
		return nil, status.Error(codes.FailedPrecondition, "session is not processing an input")
	}
	sess.cancel()
	return &emptypb.Empty{}, nil
}

func (s *Server) CompactSession(ctx context.Context, req *v1alpha1.CompactSessionRequest) (*v1alpha1.CompactionResponse, error) {
	_, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	sess, err := s.lookupSession(id)
	if err != nil {
		return nil, err
	}

	doneCh := make(chan *v1alpha1.CompactionResponse, 1)
	sess.mu.Lock()
	if sess.closed {
		sess.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "session is closed")
	}
	if sess.pb.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		sess.mu.Unlock()
		return nil, status.Error(codes.FailedPrecondition, "session is busy with another input")
	}
	if sess.nativeID == "" {
		sess.mu.Unlock()
		return nil, status.Error(codes.InvalidArgument, "the session's agent has no conversation to compact")
	}
	perm := sess.lastPerm
	if perm == v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED {
		perm = v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS
	}
	s.startRunLocked(sess, "", perm, true, doneCh)
	sess.mu.Unlock()

	select {
	case resp := <-doneCh:
		return resp, nil
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	}
}

func (s *Server) AnswerPermission(context.Context, *v1alpha1.AnswerPermissionRequest) (*emptypb.Empty, error) {
	return nil, status.Error(codes.Unimplemented, "AnswerPermission is not supported: the agent runs without asking for permission")
}

func (s *Server) DeleteSession(ctx context.Context, req *v1alpha1.DeleteSessionRequest) (*emptypb.Empty, error) {
	_, id, err := validateSessionRef(req.GetAtespace(), req.GetSessionId())
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	sess := s.sess
	if sess == nil || sess.pb.GetId() != id {
		s.mu.Unlock()
		return nil, status.Error(codes.NotFound, "session not found")
	}
	s.sess = nil
	s.mu.Unlock()

	sess.mu.Lock()
	if sess.cancel != nil {
		sess.cancel()
	}
	if !sess.closed {
		sess.pb.State = v1alpha1.SessionState_SESSION_STATE_CLOSED
		s.publishLocked(sess, &v1alpha1.Event{
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{State: v1alpha1.SessionState_SESSION_STATE_CLOSED}},
		})
		sess.closed = true
	}
	if sess.evFile != nil {
		_ = sess.evFile.Close()
		sess.evFile = nil
	}
	sess.mu.Unlock()

	s.cfg.Runner.Close()
	if s.cfg.StateDir != "" {
		_ = os.Remove(filepath.Join(s.cfg.StateDir, "state.json"))
		_ = os.Remove(filepath.Join(s.cfg.StateDir, "events.jsonl"))
	}
	return &emptypb.Empty{}, nil
}

// ---- execution & usage accounting -------------------------------------------

func (s *Server) startRunLocked(sess *sessionState, text string, perm v1alpha1.PermissionMode, compact bool, compactDone chan<- *v1alpha1.CompactionResponse) {
	startedAt := time.Now().UTC()
	runCtx, cancel := context.WithTimeout(s.baseCtx, s.cfg.RunTimeout)

	sess.cancel = cancel
	sess.pb.State = v1alpha1.SessionState_SESSION_STATE_RUNNING
	s.publishLocked(sess, &v1alpha1.Event{
		Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
			State:      v1alpha1.SessionState_SESSION_STATE_RUNNING,
			Compaction: compact,
		}},
	})
	if !compact {
		s.publishLocked(sess, &v1alpha1.Event{
			Type: &v1alpha1.Event_Input{Input: &v1alpha1.InputEvent{Text: text}},
		})
	}
	s.saveLocked(sess)

	req := RunRequest{
		Prompt:          text,
		WorkDir:         s.cfg.WorkDir,
		PermissionMode:  perm,
		NativeSessionID: sess.nativeID,
		Compact:         compact,
	}

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		s.executeRun(runCtx, sess, req, startedAt, compactDone)
	}()
}

func (s *Server) executeRun(
	ctx context.Context,
	sess *sessionState,
	req RunRequest,
	startedAt time.Time,
	compactDone chan<- *v1alpha1.CompactionResponse,
) {
	// used is what the input has used so far. The agent reports it per model
	// turn, so an input that is canceled or fails still reports the tokens
	// it used.
	var used tokenCounts
	var toolCalls int64
	sawText := false
	// inputID names the input in the usage events below. Whoever adds up the
	// usage of a session counts each input once, by its latest total.
	inputID := uuid.NewString()
	publishUsage := func() {
		s.publishLocked(sess, &v1alpha1.Event{
			Type: &v1alpha1.Event_Usage{Usage: &v1alpha1.UsageEvent{
				InputId:   inputID,
				Usage:     used.usage(),
				ToolCalls: toolCalls,
			}},
		})
	}

	emit := func(ev EmitEvent) {
		sess.mu.Lock()
		defer sess.mu.Unlock()
		if sess.closed {
			return
		}
		if ev.NativeID != "" && ev.NativeID != sess.nativeID {
			sess.nativeID = ev.NativeID
			s.saveLocked(sess)
		}
		if ev.Event != nil {
			if ev.Event.GetOutput().GetText() != "" {
				sawText = true
			}
			s.publishLocked(sess, ev.Event)
		}
		// Publish the input's usage as it grows, so that a budget can stop
		// the input before it ends. A tool call and the tokens of its model
		// turn go into one event.
		before := used
		used.add(ev.Usage, ev.Cumulative)
		toolUse := ev.Event.GetToolUse() != nil
		if toolUse {
			toolCalls++
		}
		if toolUse || used != before {
			publishUsage()
		}
	}

	out, err := s.cfg.Runner.Run(ctx, req, emit)

	sess.mu.Lock()
	defer sess.mu.Unlock()
	if out.NativeSessionID != "" {
		sess.nativeID = out.NativeSessionID
	}
	before := used
	used.add(out.Usage, true)
	finalUsage := used.usage()
	finishedAt := time.Now().UTC()

	var errMsg string
	switch {
	case errors.Is(ctx.Err(), context.Canceled):
		errMsg = "canceled"
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		errMsg = "timed out"
	case err != nil:
		errMsg = err.Error()
		s.log.Warn("agent failed", "session", sess.pb.GetId(), "err", err)
	case out.IsError:
		errMsg = firstNonEmpty(out.Text, "agent reported an error")
	default:
		if !req.Compact && !sawText && out.Text != "" && !sess.closed {
			s.publishLocked(sess, &v1alpha1.Event{
				Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: out.Text}},
			})
		}
	}

	finalState := v1alpha1.SessionState_SESSION_STATE_CLOSED
	if !sess.closed {
		finalState = v1alpha1.SessionState_SESSION_STATE_IDLE
		if used != before {
			publishUsage()
		}
		sess.pb.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		s.publishLocked(sess, &v1alpha1.Event{
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
				State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
				Compaction: req.Compact,
				Error:      errMsg,
				Usage:      finalUsage,
				InputId:    inputID,
			}},
		})
		s.saveLocked(sess)
	}
	sess.cancel = nil

	if compactDone != nil {
		compactDone <- &v1alpha1.CompactionResponse{
			State:      finalState,
			Usage:      finalUsage,
			Error:      errMsg,
			StartTime:  timestamppb.New(startedAt),
			FinishTime: timestamppb.New(finishedAt),
		}
	}
}

func (s *Server) publishLocked(sess *sessionState, ev *v1alpha1.Event) {
	if sess.closed {
		return
	}
	now := timestamppb.Now()
	sess.nextSeq++
	ev.Seq = sess.nextSeq
	ev.Time = now
	sess.pb.UpdateTime = now
	sess.events = append(sess.events, ev)
	if over := len(sess.events) - s.cfg.MaxEvents; over > 0 {
		sess.events = append(sess.events[:0:0], sess.events[over:]...)
	}
	if sess.evFile != nil {
		if b, err := protojson.Marshal(ev); err == nil {
			if _, err := sess.evFile.Write(append(b, '\n')); err != nil {
				s.log.Warn("could not persist event", "session", sess.pb.GetId(), "err", err)
			}
		}
	}
	close(sess.changed)
	sess.changed = make(chan struct{})
}

func (s *Server) saveLocked(sess *sessionState) {
	if s.cfg.StateDir == "" || sess.closed {
		return
	}
	sb, err := protojson.Marshal(sess.pb)
	if err != nil {
		return
	}
	data, err := json.MarshalIndent(persistedState{Session: sb, NativeID: sess.nativeID}, "", "  ")
	if err != nil {
		return
	}
	p := filepath.Join(s.cfg.StateDir, "state.json")
	tmp := p + ".tmp"
	if err := os.WriteFile(tmp, append(data, '\n'), 0o600); err != nil {
		s.log.Warn("could not persist session state", "err", err)
		return
	}
	if err := os.Rename(tmp, p); err != nil {
		_ = os.Remove(tmp)
		s.log.Warn("could not replace session state", "err", err)
	}
}

func (s *Server) restore() error {
	b, err := os.ReadFile(filepath.Join(s.cfg.StateDir, "state.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var st persistedState
	if err := json.Unmarshal(b, &st); err != nil {
		return err
	}
	pb := &v1alpha1.Session{}
	if err := protojson.Unmarshal(st.Session, pb); err != nil {
		return err
	}
	if pb.GetId() == "" {
		return errors.New("empty session id in state.json")
	}
	sess := &sessionState{
		pb:       pb,
		nativeID: st.NativeID,
		lastPerm: v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS,
		changed:  make(chan struct{}),
	}
	if f, err := os.Open(filepath.Join(s.cfg.StateDir, "events.jsonl")); err == nil {
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 0, 64<<10), 32<<20)
		for sc.Scan() {
			ev := &v1alpha1.Event{}
			if protojson.Unmarshal(sc.Bytes(), ev) != nil {
				continue
			}
			if ev.GetSeq() > sess.nextSeq {
				sess.nextSeq = ev.GetSeq()
			}
			sess.events = append(sess.events, ev)
			if len(sess.events) > s.cfg.MaxEvents {
				sess.events = sess.events[len(sess.events)-s.cfg.MaxEvents:]
			}
		}
		_ = f.Close()
	}
	evFile, err := os.OpenFile(filepath.Join(s.cfg.StateDir, "events.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	sess.evFile = evFile
	// An input or a compaction that was in progress when the process ended,
	// as when the session's task was suspended, does not continue. It ends
	// here with an error, so that the session's events show its end and the
	// session takes the next input.
	if sess.pb.GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
		sess.pb.State = v1alpha1.SessionState_SESSION_STATE_IDLE
		s.publishLocked(sess, &v1alpha1.Event{
			Type: &v1alpha1.Event_State{State: &v1alpha1.SessionStateEvent{
				State:      v1alpha1.SessionState_SESSION_STATE_IDLE,
				Compaction: lastStateEvent(sess.events).GetCompaction(),
				Error:      interruptedError,
			}},
		})
		s.saveLocked(sess)
	}
	s.sess = sess
	return nil
}

// interruptedError is the error of an input or a compaction that the end of
// the process interrupted.
const interruptedError = "interrupted: the agent was restarted"

// lastStateEvent returns the last change of the session's state in events,
// or nil if there is none.
func lastStateEvent(events []*v1alpha1.Event) *v1alpha1.SessionStateEvent {
	for i := len(events) - 1; i >= 0; i-- {
		if st := events[i].GetState(); st != nil {
			return st
		}
	}
	return nil
}

// ---- validation, usage math, interceptors -----------------------------------

func (s *Server) lookupSession(id string) (*sessionState, error) {
	s.mu.Lock()
	sess := s.sess
	s.mu.Unlock()
	if sess == nil || sess.pb.GetId() != id {
		return nil, status.Error(codes.NotFound, "session not found")
	}
	return sess, nil
}

func (s *Server) validatePermissionMode(m v1alpha1.PermissionMode) error {
	switch m {
	case v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED,
		v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS:
		return nil
	case v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS:
		if !s.cfg.AllowBypass {
			return status.Error(codes.InvalidArgument, `permission_mode "bypass" is disabled on this server`)
		}
		return nil
	case v1alpha1.PermissionMode_PERMISSION_MODE_ASK:
		return status.Error(codes.Unimplemented, "permission_mode ASK is not supported: use ACCEPT_EDITS or BYPASS")
	default:
		return status.Errorf(codes.InvalidArgument, "invalid permission_mode %v", m)
	}
}

func validateSessionRef(atespace, id string) (string, string, error) {
	ns, err := normalizeAtespace(atespace)
	if err != nil {
		return "", "", err
	}
	if id == "" {
		return "", "", status.Error(codes.InvalidArgument, "session_id is required")
	}
	if !isUUID(id) {
		return "", "", status.Error(codes.InvalidArgument, "session_id must be a UUID")
	}
	return ns, id, nil
}

func normalizeAtespace(atespace string) (string, error) {
	if atespace == "" {
		return defaultAtespace, nil
	}
	if strings.TrimSpace(atespace) != atespace || strings.ContainsAny(atespace, "/\\ \t\r\n\x00") {
		return "", status.Errorf(codes.InvalidArgument, "invalid atespace %q", atespace)
	}
	return atespace, nil
}

func validateInputText(text string) error {
	if strings.TrimSpace(text) == "" {
		return status.Error(codes.InvalidArgument, "input is required")
	}
	if len(text) > maxInputBytes {
		return status.Error(codes.InvalidArgument, "input too large")
	}
	if strings.ContainsRune(text, 0) {
		return status.Error(codes.InvalidArgument, "input contains NUL byte")
	}
	return nil
}

// isUUID reports whether s is a UUID in its usual form of 36 characters.
func isUUID(s string) bool {
	return len(s) == 36 && uuid.Validate(s) == nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

func (s *Server) unaryInterceptor(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
	start := time.Now()
	defer func() {
		if v := recover(); v != nil {
			s.log.Error("panic in rpc", "method", info.FullMethod, "panic", v)
			err = status.Error(codes.Internal, "internal server error")
		}
		s.log.Info("grpc", "method", info.FullMethod, "code", status.Code(err).String(), "dur", time.Since(start).Round(time.Millisecond))
	}()
	return handler(ctx, req)
}

func (s *Server) streamInterceptor(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
	start := time.Now()
	defer func() {
		if v := recover(); v != nil {
			s.log.Error("panic in stream rpc", "method", info.FullMethod, "panic", v)
			err = status.Error(codes.Internal, "internal server error")
		}
		s.log.Info("grpc", "method", info.FullMethod, "code", status.Code(err).String(), "dur", time.Since(start).Round(time.Millisecond))
	}()
	return handler(srv, ss)
}
