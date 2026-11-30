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

// Package defaultagent is the built-in agent: it serves InteractionsService
// by running interactions on a Gemini model through the Gemini Interactions
// API.
//
// Interactions are persisted in a store.Store (memory by default, PostgreSQL
// in ax-server), supporting previous_interaction_id history replay and restart
// durability. When an Agent binds a Workspace and a SandboxRunner is
// configured, the agent offers a built-in server-side run_in_sandbox tool that
// executes commands inside isolated AX Tasks. A function_call to a client tool
// stops the interaction with status requires_action, and the client answers in
// a new interaction.
package defaultagent

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"github.com/google/uuid"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

const (
	defaultMaxToolTurns      = 6
	maxInteractionChainDepth = 128
	persistTimeout           = 10 * time.Second
)

// Server implements v1alpha1.InteractionsServiceServer.
type Server struct {
	v1alpha1.UnimplementedInteractionsServiceServer

	agents       AgentResolver
	gemini       *geminiClient
	store        store.Store
	sandbox      SandboxRunner
	maxToolTurns int
	now          func() time.Time

	mu     sync.Mutex
	active map[interactionKey]*interaction
}

type interactionKey struct{ atespace, agent, id string }

type interaction struct {
	mu        sync.Mutex
	sessionID string
	inputs    []*v1alpha1.Step
	cancel    context.CancelFunc
	// ix is guarded by mu and holds only the steps produced by this
	// interaction; persisted copies prepend inputs.
	ix *v1alpha1.Interaction
}

// Option configures a Server.
type Option func(*Server)

// WithBaseURL sets the Gemini API endpoint. The default is DefaultBaseURL.
func WithBaseURL(url string) Option {
	return func(s *Server) { s.gemini.baseURL = url }
}

// WithHTTPClient sets the HTTP client for the Gemini API. The default is
// http.DefaultClient.
func WithHTTPClient(c *http.Client) Option {
	return func(s *Server) { s.gemini.http = c }
}

// WithStore sets the store used to persist interactions. The default is an
// in-memory store.
func WithStore(st store.Store) Option {
	return func(s *Server) {
		if st != nil {
			s.store = st
		}
	}
}

// WithSandboxRunner configures the runner backing the built-in run_in_sandbox
// tool when an Agent sets spec.workspace.
func WithSandboxRunner(r SandboxRunner) Option {
	return func(s *Server) { s.sandbox = r }
}

// NewServer returns a Server that runs the interactions of the agents that
// agents resolves.
func NewServer(agents AgentResolver, opts ...Option) *Server {
	s := &Server{
		agents:       agents,
		gemini:       &geminiClient{baseURL: DefaultBaseURL, http: http.DefaultClient},
		store:        memory.NewStore(),
		maxToolTurns: defaultMaxToolTurns,
		now:          time.Now,
		active:       map[interactionKey]*interaction{},
	}
	for _, opt := range opts {
		opt(s)
	}
	return s
}

func atespaceOrDefault(atespace string) string {
	if atespace == "" {
		return v1alpha1.DefaultAtespace
	}
	return atespace
}

func invalid(errs field.ErrorList) error {
	if len(errs) == 0 {
		return nil
	}
	return status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
}

var createOp = operation.Operation{Type: operation.Create}

// CreateInteraction implements v1alpha1.InteractionsServiceServer.
func (s *Server) CreateInteraction(ctx context.Context, req *v1alpha1.CreateInteractionRequest) (*v1alpha1.Interaction, error) {
	if err := invalid(apivalidation.Validate_CreateInteractionRequest(ctx, createOp, nil, req, nil)); err != nil {
		return nil, err
	}
	e, runCtx, agent, greq, err := s.start(ctx, req, req.GetBackground())
	if err != nil {
		return nil, err
	}
	if req.GetBackground() {
		initial := s.snapshot(e, false)
		go s.run(runCtx, e, agent, greq)
		return initial, nil
	}
	s.run(runCtx, e, agent, greq)
	return s.snapshot(e, false), nil
}

// StreamInteraction implements v1alpha1.InteractionsServiceServer. Steps are
// sent once the interaction stops, all in the interaction_completed event.
func (s *Server) StreamInteraction(sreq *v1alpha1.StreamInteractionRequest, stream grpc.ServerStreamingServer[v1alpha1.InteractionEvent]) error {
	ctx := stream.Context()
	if err := invalid(apivalidation.Validate_StreamInteractionRequest(ctx, createOp, nil, sreq, nil)); err != nil {
		return err
	}
	e, runCtx, agent, greq, err := s.start(ctx, sreq.GetRequest(), false)
	if err != nil {
		return err
	}
	var seq int
	send := func(ev *v1alpha1.InteractionEvent) error {
		seq++
		ev.EventId = strconv.Itoa(seq)
		return stream.Send(ev)
	}
	if err := send(&v1alpha1.InteractionEvent{EventType: &v1alpha1.InteractionEvent_InteractionCreated{InteractionCreated: &v1alpha1.InteractionCreatedEvent{Interaction: s.snapshot(e, false)}}}); err != nil {
		s.cancelAndRelease(e)
		return err
	}
	s.run(runCtx, e, agent, greq)
	ix := s.snapshot(e, false)
	if ix.GetStatus() == v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED {
		return send(&v1alpha1.InteractionEvent{EventType: &v1alpha1.InteractionEvent_Error{Error: &v1alpha1.ErrorEvent{Error: ix.GetError()}}})
	}
	return send(&v1alpha1.InteractionEvent{EventType: &v1alpha1.InteractionEvent_InteractionCompleted{InteractionCompleted: &v1alpha1.InteractionCompletedEvent{Interaction: ix}}})
}

// GetInteraction implements v1alpha1.InteractionsServiceServer.
func (s *Server) GetInteraction(ctx context.Context, req *v1alpha1.GetInteractionRequest) (*v1alpha1.Interaction, error) {
	if err := invalid(apivalidation.Validate_GetInteractionRequest(ctx, createOp, nil, req, nil)); err != nil {
		return nil, err
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	ix, err := s.loadInteraction(ctx, atespace, req.GetAgent(), req.GetId())
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "interaction %q of agent %q not found", req.GetId(), req.GetAgent())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting interaction %q: %v", req.GetId(), err)
	}
	return ix, nil
}

// CancelInteraction implements v1alpha1.InteractionsServiceServer.
func (s *Server) CancelInteraction(ctx context.Context, req *v1alpha1.CancelInteractionRequest) (*v1alpha1.Interaction, error) {
	if err := invalid(apivalidation.Validate_CancelInteractionRequest(ctx, createOp, nil, req, nil)); err != nil {
		return nil, err
	}
	atespace := atespaceOrDefault(req.GetAtespace())
	key := interactionKey{atespace, req.GetAgent(), req.GetId()}

	s.mu.Lock()
	e, ok := s.active[key]
	s.mu.Unlock()
	if ok {
		e.mu.Lock()
		switch st := e.ix.GetStatus(); st {
		case v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS, v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION:
			now := timestamppb.New(s.now())
			stored := s.storedCopyLocked(e)
			stored.Status = v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED
			stored.UpdateTime = now
			if err := s.persist(stored, e.sessionID); err != nil {
				e.mu.Unlock()
				return nil, status.Errorf(codes.Internal, "saving cancelled interaction: %v", err)
			}
			e.ix.Status = v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED
			e.ix.UpdateTime = now
			e.mu.Unlock()
			e.cancel()
			return stored, nil
		default:
			e.mu.Unlock()
			return nil, status.Errorf(codes.FailedPrecondition, "interaction %q is %s; only in-progress interactions and interactions that require action can be cancelled", req.GetId(), enumString(st.Descriptor(), st.Number()))
		}
	}

	ix, err := s.store.GetInteraction(ctx, atespace, req.GetAgent(), req.GetId())
	if errors.Is(err, store.ErrNotFound) {
		return nil, status.Errorf(codes.NotFound, "interaction %q of agent %q not found", req.GetId(), req.GetAgent())
	}
	if err != nil {
		return nil, status.Errorf(codes.Internal, "getting interaction %q: %v", req.GetId(), err)
	}
	switch st := ix.GetStatus(); st {
	case v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS, v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION:
		ix.Status = v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED
		ix.UpdateTime = timestamppb.New(s.now())
		if err := s.store.SaveInteraction(ctx, "", ix); err != nil {
			return nil, status.Errorf(codes.Internal, "saving cancelled interaction: %v", err)
		}
		return ix, nil
	default:
		return nil, status.Errorf(codes.FailedPrecondition, "interaction %q is %s; only in-progress interactions and interactions that require action can be cancelled", req.GetId(), enumString(st.Descriptor(), st.Number()))
	}
}

func (s *Server) loadInteraction(ctx context.Context, atespace, agent, id string) (*v1alpha1.Interaction, error) {
	s.mu.Lock()
	e, ok := s.active[interactionKey{atespace, agent, id}]
	s.mu.Unlock()
	if ok {
		return s.snapshot(e, true), nil
	}
	return s.store.GetInteraction(ctx, atespace, agent, id)
}

// loadChain walks previous_interaction_id backwards from prevID, returning the
// chain oldest-first [root, ..., prev].
func (s *Server) loadChain(ctx context.Context, atespace, agent, prevID string) ([]*v1alpha1.Interaction, error) {
	seen := map[string]struct{}{}
	var rev []*v1alpha1.Interaction
	for curID := prevID; curID != ""; {
		if _, dup := seen[curID]; dup {
			return nil, status.Errorf(codes.FailedPrecondition, "interaction chain cycle detected at %q", curID)
		}
		if len(rev) >= maxInteractionChainDepth {
			return nil, status.Errorf(codes.FailedPrecondition, "interaction chain exceeds maximum depth of %d", maxInteractionChainDepth)
		}
		seen[curID] = struct{}{}
		ix, err := s.loadInteraction(ctx, atespace, agent, curID)
		if errors.Is(err, store.ErrNotFound) {
			if curID == prevID {
				return nil, status.Errorf(codes.NotFound, "previous interaction %q of agent %q not found", prevID, agent)
			}
			return nil, status.Errorf(codes.FailedPrecondition, "ancestor interaction %q of agent %q not found", curID, agent)
		}
		if err != nil {
			return nil, status.Errorf(codes.Internal, "getting interaction %q: %v", curID, err)
		}
		if curID == prevID {
			switch st := ix.GetStatus(); st {
			case v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS,
				v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED,
				v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED:
				return nil, status.Errorf(codes.FailedPrecondition, "previous interaction %q is %s and cannot be continued", prevID, enumString(st.Descriptor(), st.Number()))
			}
		}
		rev = append(rev, ix)
		curID = ix.GetPreviousInteractionId()
	}
	slices.Reverse(rev)
	return rev, nil
}

// start resolves the agent of req, loads any previous_interaction_id history,
// and records a new in-progress interaction. It returns the context to run the
// interaction in, which CancelInteraction cancels; unless background is set,
// it is also cancelled with ctx.
func (s *Server) start(ctx context.Context, req *v1alpha1.CreateInteractionRequest, background bool) (*interaction, context.Context, *Agent, *geminiRequest, error) {
	atespace := atespaceOrDefault(req.GetAtespace())
	agent, err := s.agents.ResolveAgent(ctx, atespace, req.GetAgent())
	if err != nil {
		return nil, nil, nil, nil, err
	}

	tools := make([]*v1alpha1.Tool, 0, len(req.GetTools())+1)
	canRunSandbox := agent.Workspace != nil && s.sandbox != nil
	for _, t := range req.GetTools() {
		if canRunSandbox && t.GetFunction().GetName() == RunInSandboxToolName {
			return nil, nil, nil, nil, status.Errorf(codes.InvalidArgument, "tool name %q is reserved for the built-in sandbox tool", RunInSandboxToolName)
		}
		tools = append(tools, proto.CloneOf(t))
	}
	if canRunSandbox {
		tools = append(tools, runInSandboxTool())
	}

	id := uuid.NewString()
	sessionID := id
	reqInputs := cloneSteps(req.GetInputs())
	var modelInputs []*v1alpha1.Step
	prevID := req.GetPreviousInteractionId()
	if prevID != "" {
		chain, err := s.loadChain(ctx, atespace, req.GetAgent(), prevID)
		if err != nil {
			return nil, nil, nil, nil, err
		}
		sessionID = chain[0].GetId()
		for _, prior := range chain {
			modelInputs = append(modelInputs, cloneSteps(prior.GetSteps())...)
		}
	}
	modelInputs = append(modelInputs, cloneSteps(reqInputs)...)

	greq := &geminiRequest{
		apiKey:            agent.APIKey,
		model:             agent.Model,
		systemInstruction: joinInstructions(agent.SystemInstruction, req.GetSystemInstruction()),
		inputs:            modelInputs,
		tools:             tools,
		generationConfig:  maps.Clone(agent.GenerationConfig),
		continuationToken: req.GetContinuationToken(),
	}
	if req.GetModel() != "" {
		greq.model = req.GetModel()
	}
	if gc := req.GetGenerationConfig(); gc != nil {
		obj, err := encode(gc)
		if err != nil {
			return nil, nil, nil, nil, status.Errorf(codes.InvalidArgument, "generation_config: %v", err)
		}
		if greq.generationConfig == nil {
			greq.generationConfig = map[string]any{}
		}
		maps.Copy(greq.generationConfig, obj)
	}

	parent := ctx
	if background {
		parent = context.WithoutCancel(ctx)
	}
	runCtx, cancel := context.WithCancel(parent)
	now := timestamppb.New(s.now())
	e := &interaction{
		sessionID: sessionID,
		inputs:    reqInputs,
		cancel:    cancel,
		ix: &v1alpha1.Interaction{
			Id:                    id,
			Atespace:              atespace,
			Agent:                 req.GetAgent(),
			Model:                 greq.model,
			Status:                v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS,
			PreviousInteractionId: prevID,
			CreateTime:            now,
			UpdateTime:            now,
		},
	}

	stored := s.storedCopyLocked(e)
	if err := s.store.SaveInteraction(ctx, e.sessionID, stored); err != nil {
		cancel()
		return nil, nil, nil, nil, status.Errorf(codes.Internal, "saving interaction: %v", err)
	}

	s.mu.Lock()
	s.active[interactionKey{atespace, e.ix.Agent, e.ix.Id}] = e
	s.mu.Unlock()
	return e, runCtx, agent, greq, nil
}

// run executes the interaction loop on Gemini (handling server-side
// run_in_sandbox calls) and persists the final state, unless cancelled.
func (s *Server) run(ctx context.Context, e *interaction, agent *Agent, greq *geminiRequest) {
	defer func() {
		e.cancel()
		s.removeActive(e)
	}()

	canRunSandbox := agent.Workspace != nil && s.sandbox != nil
	var produced []*v1alpha1.Step

	for turn := 0; turn < s.maxToolTurns; turn++ {
		res, err := s.gemini.create(ctx, greq)
		if ctx.Err() != nil {
			s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED, produced, "", nil)
			return
		}
		if err != nil {
			s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED, produced, "", &v1alpha1.InteractionError{
				Code:    codes.Unavailable.String(),
				Message: err.Error(),
			})
			return
		}

		produced = append(produced, res.steps...)
		greq.inputs = append(greq.inputs, cloneSteps(res.steps)...)
		greq.continuationToken = ""

		if res.status != v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION || !canRunSandbox {
			s.finalize(e, res.status, produced, res.continuationToken, res.err)
			return
		}

		var sandboxCalls []*v1alpha1.FunctionCallStep
		var hasClientCalls bool
		for _, step := range res.steps {
			fc := step.GetFunctionCall()
			if fc == nil {
				continue
			}
			if fc.GetName() == RunInSandboxToolName {
				sandboxCalls = append(sandboxCalls, fc)
			} else {
				hasClientCalls = true
			}
		}

		if len(sandboxCalls) == 0 {
			s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION, produced, res.continuationToken, res.err)
			return
		}
		if turn == s.maxToolTurns-1 && !hasClientCalls {
			s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED, produced, "", &v1alpha1.InteractionError{
				Code:    "MAX_TOOL_TURNS",
				Message: fmt.Sprintf("exceeded maximum tool turns (%d)", s.maxToolTurns),
			})
			return
		}

		for _, fc := range sandboxCalls {
			if ctx.Err() != nil {
				s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED, produced, "", nil)
				return
			}
			fr, cancelled := s.executeSandboxCall(ctx, e, agent, fc)
			if cancelled {
				s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED, produced, "", nil)
				return
			}
			produced = append(produced, fr)
			greq.inputs = append(greq.inputs, proto.CloneOf(fr))
		}

		if hasClientCalls {
			s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION, produced, res.continuationToken, res.err)
			return
		}

		if !s.checkpointProgress(e, produced) {
			return
		}
	}

	s.finalize(e, v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED, produced, "", &v1alpha1.InteractionError{
		Code:    "MAX_TOOL_TURNS",
		Message: fmt.Sprintf("exceeded maximum tool turns (%d)", s.maxToolTurns),
	})
}

func (s *Server) executeSandboxCall(ctx context.Context, e *interaction, agent *Agent, fc *v1alpha1.FunctionCallStep) (*v1alpha1.Step, bool) {
	cmd, err := parseSandboxCommand(fc.GetArguments())
	if err != nil {
		return sandboxFunctionResult(fc.GetId(), fc.GetName(), "", -1, err.Error(), true), false
	}
	res, err := s.sandbox.RunInSandbox(ctx, SandboxRequest{
		Atespace:  e.ix.Atespace,
		Agent:     e.ix.Agent,
		SessionID: e.sessionID,
		Workspace: agent.Workspace,
		Gateway:   agent.Gateway,
		Command:   cmd,
	})
	if ctx.Err() != nil {
		return nil, true
	}
	exitCode := res.ExitCode
	output := res.Output
	isErr := err != nil || exitCode != 0
	if err != nil {
		if output != "" {
			output += "\n"
		}
		output += err.Error()
		if exitCode == 0 {
			exitCode = -1
		}
	}
	return sandboxFunctionResult(fc.GetId(), fc.GetName(), res.Task, exitCode, output, isErr), false
}

func sandboxFunctionResult(callID, name, taskName string, exitCode int, output string, isError bool) *v1alpha1.Step {
	val, _ := structpb.NewValue(map[string]any{
		"task":     strings.ToValidUTF8(taskName, "\uFFFD"),
		"exitCode": exitCode,
		"output":   strings.ToValidUTF8(output, "\uFFFD"),
	})
	return &v1alpha1.Step{
		Type: &v1alpha1.Step_FunctionResult{
			FunctionResult: &v1alpha1.FunctionResultStep{
				CallId:  callID,
				Name:    name,
				Result:  val,
				IsError: isError,
			},
		},
	}
}

// checkpointProgress records intermediate produced steps on e and persists to
// the store. It returns false if e was cancelled in the meantime.
func (s *Server) checkpointProgress(e *interaction, produced []*v1alpha1.Step) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ix.Status != v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS {
		return false
	}
	e.ix.Steps = cloneSteps(produced)
	e.ix.UpdateTime = timestamppb.New(s.now())
	if err := s.persist(s.storedCopyLocked(e), e.sessionID); err != nil {
		slog.Warn("persisting intermediate interaction state failed", "atespace", e.ix.Atespace, "agent", e.ix.Agent, "id", e.ix.Id, "error", err)
	}
	return true
}

// finalize transitions e out of IN_PROGRESS and persists it to the store. If e
// was already cancelled concurrently, finalize does nothing.
func (s *Server) finalize(e *interaction, st v1alpha1.InteractionStatus, produced []*v1alpha1.Step, continuationToken string, ierr *v1alpha1.InteractionError) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.ix.Status != v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS {
		return
	}
	e.ix.Status = st
	e.ix.Steps = cloneSteps(produced)
	e.ix.ContinuationToken = continuationToken
	e.ix.Error = ierr
	e.ix.UpdateTime = timestamppb.New(s.now())
	if err := s.persist(s.storedCopyLocked(e), e.sessionID); err != nil {
		slog.Error("persisting final interaction state failed", "atespace", e.ix.Atespace, "agent", e.ix.Agent, "id", e.ix.Id, "error", err)
	}
}

func (s *Server) cancelAndRelease(e *interaction) {
	e.mu.Lock()
	if e.ix.Status == v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS {
		e.ix.Status = v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED
		e.ix.UpdateTime = timestamppb.New(s.now())
		if err := s.persist(s.storedCopyLocked(e), e.sessionID); err != nil {
			slog.Warn("persisting cancelled interaction failed", "atespace", e.ix.Atespace, "agent", e.ix.Agent, "id", e.ix.Id, "error", err)
		}
	}
	e.mu.Unlock()
	e.cancel()
	s.removeActive(e)
}

func (s *Server) removeActive(e *interaction) {
	key := interactionKey{e.ix.Atespace, e.ix.Agent, e.ix.Id}
	s.mu.Lock()
	if s.active[key] == e {
		delete(s.active, key)
	}
	s.mu.Unlock()
}

func (s *Server) persist(ix *v1alpha1.Interaction, sessionID string) error {
	ctx, cancel := context.WithTimeout(context.Background(), persistTimeout)
	defer cancel()
	return s.store.SaveInteraction(ctx, sessionID, ix)
}

// storedCopyLocked clones e.ix with e.inputs prepended to Steps. Caller must
// hold e.mu (or own e exclusively before publishing it).
func (s *Server) storedCopyLocked(e *interaction) *v1alpha1.Interaction {
	ix := proto.CloneOf(e.ix)
	ix.Steps = append(cloneSteps(e.inputs), ix.Steps...)
	return ix
}

// snapshot returns a copy of the interaction, its steps preceded by its
// inputs if withInputs is set.
func (s *Server) snapshot(e *interaction, withInputs bool) *v1alpha1.Interaction {
	e.mu.Lock()
	defer e.mu.Unlock()
	if withInputs {
		return s.storedCopyLocked(e)
	}
	return proto.CloneOf(e.ix)
}

func cloneSteps(steps []*v1alpha1.Step) []*v1alpha1.Step {
	out := make([]*v1alpha1.Step, 0, len(steps))
	for _, s := range steps {
		out = append(out, proto.CloneOf(s))
	}
	return out
}
