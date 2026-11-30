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

package defaultagent

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/ax/internal/store/memory"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
)

// fakeGemini is the Gemini Interactions API, as an http.RoundTripper.
type fakeGemini struct {
	t       *testing.T
	respond func(body map[string]any) (int, string)
	// block, if set, holds requests until it is closed or the request is
	// cancelled.
	block chan struct{}

	mu     sync.Mutex
	bodies []map[string]any
	keys   []string
}

func (f *fakeGemini) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method != http.MethodPost || r.URL.String() != "https://gemini.test/v1beta/interactions" {
		f.t.Errorf("request = %s %s, want POST https://gemini.test/v1beta/interactions", r.Method, r.URL)
	}
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		f.t.Errorf("decoding request: %v", err)
	}
	f.mu.Lock()
	f.bodies = append(f.bodies, body)
	f.keys = append(f.keys, r.Header.Get("x-goog-api-key"))
	f.mu.Unlock()
	if f.block != nil {
		select {
		case <-f.block:
		case <-r.Context().Done():
			return nil, r.Context().Err()
		}
	}
	code, resp := f.respond(body)
	rec := httptest.NewRecorder()
	rec.WriteHeader(code)
	_, _ = rec.WriteString(resp)
	return rec.Result(), nil
}

func (f *fakeGemini) requests() []map[string]any {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.bodies
}

type staticResolver map[string]*Agent

func (r staticResolver) ResolveAgent(_ context.Context, atespace, name string) (*Agent, error) {
	if a, ok := r[atespace+"/"+name]; ok {
		return a, nil
	}
	return nil, status.Errorf(codes.NotFound, "agent %q not found", name)
}

func newTestServer(t *testing.T, respond func(map[string]any) (int, string)) (*Server, *fakeGemini) {
	t.Helper()
	g := &fakeGemini{t: t, respond: respond}
	agents := staticResolver{"default/bot": {
		Model:             "gemini-test",
		APIKey:            "key-1",
		SystemInstruction: "Review code.",
		GenerationConfig:  map[string]any{"max_output_tokens": 100.0, "temperature": 0.2},
	}}
	return NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g})), g
}

func reply(code int, body string) func(map[string]any) (int, string) {
	return func(map[string]any) (int, string) { return code, body }
}

func userText(s string) *v1alpha1.Step {
	return &v1alpha1.Step{Type: &v1alpha1.Step_UserInput{UserInput: &v1alpha1.UserInputStep{
		Content: []*v1alpha1.Content{{Type: &v1alpha1.Content_Text{Text: &v1alpha1.TextContent{Text: s}}}},
	}}}
}

func mustJSON(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

const completedReply = `{
  "id": "upstream-1",
  "status": "completed",
  "steps": [
    {"type": "thought", "signature": "sig", "summary": [{"type": "text", "text": "Thinking."}]},
    {"type": "google_search_call", "id": "gs1", "arguments": {"queries": ["x"]}},
    {"type": "model_output", "content": [{"type": "text", "text": "Hello.", "annotations": [
      {"type": "url_citation", "start_index": 0, "end_index": 6, "url": "https://example.com", "title": "Example"}
    ]}]}
  ]
}`

func TestCreateInteraction_Completed(t *testing.T) {
	s, g := newTestServer(t, reply(http.StatusOK, completedReply))
	params, err := structpb.NewStruct(map[string]any{"type": "object"})
	if err != nil {
		t.Fatal(err)
	}
	req := &v1alpha1.CreateInteractionRequest{
		Agent:             "bot",
		Inputs:            []*v1alpha1.Step{userText("Hi.")},
		Model:             "gemini-other",
		SystemInstruction: "Be brief.",
		Tools: []*v1alpha1.Tool{{Type: &v1alpha1.Tool_Function{Function: &v1alpha1.FunctionDeclaration{
			Name: "lookup", Description: "Looks up.", Parameters: params,
		}}}},
		GenerationConfig: &v1alpha1.GenerationConfig{
			Temperature:   0.7,
			ThinkingLevel: v1alpha1.ThinkingLevel_THINKING_LEVEL_HIGH,
		},
	}
	ix, err := s.CreateInteraction(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}

	wantBody := mustJSON(t, `{
	  "model": "gemini-other",
	  "store": false,
	  "system_instruction": "Review code.\n\nBe brief.",
	  "input": [{"type": "user_input", "content": [{"type": "text", "text": "Hi."}]}],
	  "tools": [{"type": "function", "name": "lookup", "description": "Looks up.", "parameters": {"type": "object"}}],
	  "generation_config": {"max_output_tokens": 100, "temperature": 0.7, "thinking_level": "high"}
	}`)
	if got := g.requests(); len(got) != 1 || !reflect.DeepEqual(got[0], wantBody) {
		t.Errorf("Gemini request = %v, want %v", got, wantBody)
	}
	if g.keys[0] != "key-1" {
		t.Errorf("x-goog-api-key = %q, want key-1", g.keys[0])
	}

	if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED || ix.GetModel() != "gemini-other" || ix.GetAtespace() != "default" || ix.GetId() == "" {
		t.Errorf("interaction = %v", ix)
	}
	wantSteps := []*v1alpha1.Step{
		{Type: &v1alpha1.Step_Thought{Thought: &v1alpha1.ThoughtStep{
			Signature: "sig",
			Summary:   []*v1alpha1.Content{{Type: &v1alpha1.Content_Text{Text: &v1alpha1.TextContent{Text: "Thinking."}}}},
		}}},
		{Type: &v1alpha1.Step_ModelOutput{ModelOutput: &v1alpha1.ModelOutputStep{
			Content: []*v1alpha1.Content{{Type: &v1alpha1.Content_Text{Text: &v1alpha1.TextContent{
				Text: "Hello.",
				Annotations: []*v1alpha1.Annotation{{
					StartIndex: 0, EndIndex: 6,
					Type: &v1alpha1.Annotation_UrlCitation{UrlCitation: &v1alpha1.UrlCitation{Url: "https://example.com", Title: "Example"}},
				}},
			}}}},
		}}},
	}
	assertSteps(t, ix.GetSteps(), wantSteps)

	got, err := s.GetInteraction(context.Background(), &v1alpha1.GetInteractionRequest{Agent: "bot", Id: ix.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	assertSteps(t, got.GetSteps(), append([]*v1alpha1.Step{userText("Hi.")}, wantSteps...))
}

func assertSteps(t *testing.T, got, want []*v1alpha1.Step) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d steps %v, want %d %v", len(got), got, len(want), want)
	}
	for i := range got {
		if !proto.Equal(got[i], want[i]) {
			t.Errorf("step %d = %v, want %v", i, got[i], want[i])
		}
	}
}

func TestCreateInteraction_RequiresActionThenCancel(t *testing.T) {
	s, _ := newTestServer(t, reply(http.StatusOK, `{"id": "u", "status": "requires_action", "steps": [
	  {"type": "function_call", "id": "c1", "name": "lookup", "arguments": {"q": "x"}}
	]}`))
	ix, err := s.CreateInteraction(context.Background(), &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("Look up x.")}})
	if err != nil {
		t.Fatal(err)
	}
	if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION {
		t.Fatalf("status = %v, want REQUIRES_ACTION", ix.GetStatus())
	}
	call := ix.GetSteps()[0].GetFunctionCall()
	if call.GetId() != "c1" || call.GetName() != "lookup" || call.GetArguments().GetFields()["q"].GetStringValue() != "x" {
		t.Errorf("function call = %v", call)
	}

	cancelReq := &v1alpha1.CancelInteractionRequest{Agent: "bot", Id: ix.GetId()}
	got, err := s.CancelInteraction(context.Background(), cancelReq)
	if err != nil {
		t.Fatal(err)
	}
	if got.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED {
		t.Errorf("status = %v, want CANCELLED", got.GetStatus())
	}
	if _, err := s.CancelInteraction(context.Background(), cancelReq); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("second cancel: error = %v, want FailedPrecondition", err)
	}
}

func TestCreateInteraction_GeminiError(t *testing.T) {
	s, _ := newTestServer(t, reply(http.StatusTooManyRequests, `{"error": {"code": 429, "message": "Quota exceeded.", "status": "RESOURCE_EXHAUSTED"}}`))
	ix, err := s.CreateInteraction(context.Background(), &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("Hi.")}})
	if err != nil {
		t.Fatal(err)
	}
	want := &v1alpha1.InteractionError{Code: "RESOURCE_EXHAUSTED", Message: "Quota exceeded."}
	if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED || !proto.Equal(ix.GetError(), want) {
		t.Errorf("interaction = %v, want FAILED with %v", ix, want)
	}
}

func waitForStatus(t *testing.T, s *Server, id string, want v1alpha1.InteractionStatus) *v1alpha1.Interaction {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ix, err := s.GetInteraction(context.Background(), &v1alpha1.GetInteractionRequest{Agent: "bot", Id: id})
		if err != nil {
			t.Fatal(err)
		}
		if ix.GetStatus() == want {
			return ix
		}
		if time.Now().After(deadline) {
			t.Fatalf("status = %v, want %v", ix.GetStatus(), want)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestCreateInteraction_Background(t *testing.T) {
	s, g := newTestServer(t, reply(http.StatusOK, completedReply))
	g.block = make(chan struct{})
	ctx, cancel := context.WithCancel(context.Background())
	ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("Hi.")}, Background: true})
	if err != nil {
		t.Fatal(err)
	}
	// The interaction outlives the request.
	cancel()
	if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS || len(ix.GetSteps()) != 0 {
		t.Errorf("interaction = %v, want in progress with no steps", ix)
	}
	for len(g.requests()) == 0 {
		time.Sleep(10 * time.Millisecond)
	}
	if _, ok := g.requests()[0]["background"]; ok {
		t.Error("background was sent to Gemini")
	}
	close(g.block)
	got := waitForStatus(t, s, ix.GetId(), v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED)
	if len(got.GetSteps()) != 3 {
		t.Errorf("got %d steps, want the input and 2 steps", len(got.GetSteps()))
	}
}

func TestCancelInteraction_Background(t *testing.T) {
	s, g := newTestServer(t, reply(http.StatusOK, completedReply))
	g.block = make(chan struct{})
	defer close(g.block)
	ix, err := s.CreateInteraction(context.Background(), &v1alpha1.CreateInteractionRequest{Agent: "bot", Background: true})
	if err != nil {
		t.Fatal(err)
	}
	got, err := s.CancelInteraction(context.Background(), &v1alpha1.CancelInteractionRequest{Agent: "bot", Id: ix.GetId()})
	if err != nil {
		t.Fatal(err)
	}
	if got.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED {
		t.Errorf("status = %v, want CANCELLED", got.GetStatus())
	}
	// The cancelled Gemini request does not overwrite the status.
	time.Sleep(50 * time.Millisecond)
	waitForStatus(t, s, ix.GetId(), v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED)
}

type fakeStream struct {
	grpc.ServerStream
	ctx    context.Context
	events []*v1alpha1.InteractionEvent
}

func (f *fakeStream) Context() context.Context { return f.ctx }

func (f *fakeStream) Send(ev *v1alpha1.InteractionEvent) error {
	f.events = append(f.events, ev)
	return nil
}

func eventType(ev *v1alpha1.InteractionEvent) string {
	return string(ev.ProtoReflect().WhichOneof(ev.ProtoReflect().Descriptor().Oneofs().ByName("event_type")).Name())
}

func TestStreamInteraction(t *testing.T) {
	tests := []struct {
		name      string
		code      int
		body      string
		wantTypes []string
	}{
		{
			name:      "completed",
			code:      http.StatusOK,
			body:      completedReply,
			wantTypes: []string{"interaction_created", "interaction_completed"},
		},
		{
			name:      "failed",
			code:      http.StatusInternalServerError,
			body:      `{"error": {"code": 500, "message": "Boom.", "status": "INTERNAL"}}`,
			wantTypes: []string{"interaction_created", "error"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s, _ := newTestServer(t, reply(tt.code, tt.body))
			stream := &fakeStream{ctx: context.Background()}
			req := &v1alpha1.StreamInteractionRequest{Request: &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("Hi.")}}}
			if err := s.StreamInteraction(req, stream); err != nil {
				t.Fatal(err)
			}
			var gotTypes []string
			for i, ev := range stream.events {
				gotTypes = append(gotTypes, eventType(ev))
				if want := string(rune('1' + i)); ev.GetEventId() != want {
					t.Errorf("event %d: id = %q, want %q", i, ev.GetEventId(), want)
				}
			}
			if !reflect.DeepEqual(gotTypes, tt.wantTypes) {
				t.Errorf("events = %v, want %v", gotTypes, tt.wantTypes)
			}
			if tt.name == "completed" {
				if got := stream.events[1].GetInteractionCompleted().GetInteraction(); len(got.GetSteps()) != 2 {
					t.Errorf("interaction_completed has %d steps, want 2", len(got.GetSteps()))
				}
			}
		})
	}
}

func TestRequestErrors(t *testing.T) {
	s, _ := newTestServer(t, reply(http.StatusOK, completedReply))
	ctx := context.Background()
	tests := []struct {
		name string
		call func() error
		want codes.Code
	}{
		{"create without agent", func() error {
			_, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{})
			return err
		}, codes.InvalidArgument},
		{"create for unknown agent", func() error {
			_, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "nobody"})
			return err
		}, codes.NotFound},
		{"create in another atespace", func() error {
			_, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Atespace: "other", Agent: "bot"})
			return err
		}, codes.NotFound},
		{"stream without request", func() error {
			return s.StreamInteraction(&v1alpha1.StreamInteractionRequest{}, &fakeStream{ctx: ctx})
		}, codes.InvalidArgument},
		{"get without id", func() error {
			_, err := s.GetInteraction(ctx, &v1alpha1.GetInteractionRequest{Agent: "bot"})
			return err
		}, codes.InvalidArgument},
		{"get unknown", func() error {
			_, err := s.GetInteraction(ctx, &v1alpha1.GetInteractionRequest{Agent: "bot", Id: "nope"})
			return err
		}, codes.NotFound},
		{"cancel unknown", func() error {
			_, err := s.CancelInteraction(ctx, &v1alpha1.CancelInteractionRequest{Agent: "bot", Id: "nope"})
			return err
		}, codes.NotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := status.Code(tt.call()); got != tt.want {
				t.Errorf("code = %v, want %v", got, tt.want)
			}
		})
	}
}

type fakeSandbox struct {
	mu   sync.Mutex
	reqs []SandboxRequest
	fn   func(ctx context.Context, req SandboxRequest) (SandboxResult, error)
}

func (f *fakeSandbox) RunInSandbox(ctx context.Context, req SandboxRequest) (SandboxResult, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, req)
	f.mu.Unlock()
	return f.fn(ctx, req)
}

func (f *fakeSandbox) calls() []SandboxRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]SandboxRequest, len(f.reqs))
	copy(out, f.reqs)
	return out
}

func TestInteractions_PersistenceAndChainingAcrossRestart(t *testing.T) {
	st := memory.NewStore()
	agents := staticResolver{"default/bot": {
		Model:  "gemini-test",
		APIKey: "key-1",
	}}
	ctx := context.Background()

	// Server 1: Turn 1 pauses on a client tool call (requires_action).
	g1 := &fakeGemini{t: t, respond: reply(http.StatusOK, `{
	  "id": "u1",
	  "status": "requires_action",
	  "steps": [{"type": "function_call", "id": "call-approve", "name": "approve_patch", "arguments": {"diff": "+return a + b"}}]
	}`)}
	s1 := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g1}), WithStore(st))

	ix1, err := s1.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
		Agent:  "bot",
		Inputs: []*v1alpha1.Step{userText("Fix calc.py")},
	})
	if err != nil {
		t.Fatalf("Turn 1: %v", err)
	}
	if ix1.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION {
		t.Fatalf("Turn 1 status = %v, want REQUIRES_ACTION", ix1.GetStatus())
	}

	// Simulate ax-server restart: brand-new Server backed by the same Store.
	g2 := &fakeGemini{t: t, respond: reply(http.StatusOK, `{
	  "id": "u2",
	  "status": "completed",
	  "steps": [{"type": "model_output", "content": [{"type": "text", "text": "All fixed."}]}]
	}`)}
	s2 := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g2}), WithStore(st))

	got1, err := s2.GetInteraction(ctx, &v1alpha1.GetInteractionRequest{Agent: "bot", Id: ix1.GetId()})
	if err != nil {
		t.Fatalf("GetInteraction after restart: %v", err)
	}
	if len(got1.GetSteps()) != 2 {
		t.Fatalf("GetInteraction after restart steps = %d, want 2 (input + function_call)", len(got1.GetSteps()))
	}

	approveRes, _ := structpb.NewValue(map[string]any{"approved": true})
	ix2, err := s2.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
		Agent:                 "bot",
		PreviousInteractionId: ix1.GetId(),
		Inputs: []*v1alpha1.Step{{Type: &v1alpha1.Step_FunctionResult{FunctionResult: &v1alpha1.FunctionResultStep{
			CallId: "call-approve",
			Name:   "approve_patch",
			Result: approveRes,
		}}}},
	})
	if err != nil {
		t.Fatalf("Turn 2: %v", err)
	}
	if ix2.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED || ix2.GetPreviousInteractionId() != ix1.GetId() {
		t.Fatalf("Turn 2 = %+v", ix2)
	}
	if len(ix2.GetSteps()) != 1 {
		t.Fatalf("Turn 2 returned %d steps, want 1 produced step", len(ix2.GetSteps()))
	}

	// Verify Gemini Turn 2 received the full replayed history: [user_input, function_call, function_result].
	reqs := g2.requests()
	if len(reqs) != 1 {
		t.Fatalf("Turn 2 Gemini calls = %d, want 1", len(reqs))
	}
	inputs, _ := reqs[0]["input"].([]any)
	if len(inputs) != 3 {
		t.Fatalf("Turn 2 Gemini input len = %d (%v), want 3", len(inputs), inputs)
	}
	wantTypes := []string{"user_input", "function_call", "function_result"}
	for i, want := range wantTypes {
		step, _ := inputs[i].(map[string]any)
		if step["type"] != want {
			t.Errorf("input[%d].type = %v, want %q", i, step["type"], want)
		}
	}

	// CancelInteraction on a persisted REQUIRES_ACTION interaction also survives restart.
	s3 := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g2}), WithStore(st))
	cancelled, err := s3.CancelInteraction(ctx, &v1alpha1.CancelInteractionRequest{Agent: "bot", Id: ix1.GetId()})
	if err != nil {
		t.Fatalf("CancelInteraction after restart: %v", err)
	}
	if cancelled.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED {
		t.Fatalf("cancelled status = %v, want CANCELLED", cancelled.GetStatus())
	}
}

func TestInteractions_PreviousInteractionErrors(t *testing.T) {
	st := memory.NewStore()
	agents := staticResolver{
		"default/bot":   {Model: "gemini-test", APIKey: "k"},
		"default/other": {Model: "gemini-test", APIKey: "k"},
	}
	ctx := context.Background()

	// Seed a failed, cancelled, in-progress, and cyclic interaction.
	for _, ix := range []*v1alpha1.Interaction{
		{Id: "failed-ix", Atespace: "default", Agent: "bot", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED},
		{Id: "cancelled-ix", Atespace: "default", Agent: "bot", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED},
		{Id: "running-ix", Atespace: "default", Agent: "bot", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_IN_PROGRESS},
		{Id: "other-agent-ix", Atespace: "default", Agent: "other", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED},
		{Id: "cyc-a", Atespace: "default", Agent: "bot", PreviousInteractionId: "cyc-b", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED},
		{Id: "cyc-b", Atespace: "default", Agent: "bot", PreviousInteractionId: "cyc-a", Status: v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED},
	} {
		if err := st.SaveInteraction(ctx, ix.Id, ix); err != nil {
			t.Fatal(err)
		}
	}
	// Seed a chain deeper than maxInteractionChainDepth.
	prev := ""
	for i := range maxInteractionChainDepth + 2 {
		id := fmt.Sprintf("deep-%d", i)
		if err := st.SaveInteraction(ctx, "deep-0", &v1alpha1.Interaction{
			Id:                    id,
			Atespace:              "default",
			Agent:                 "bot",
			PreviousInteractionId: prev,
			Status:                v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED,
		}); err != nil {
			t.Fatal(err)
		}
		prev = id
	}

	g := &fakeGemini{t: t, respond: reply(http.StatusOK, completedReply)}
	s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithStore(st))

	tests := []struct {
		name   string
		prevID string
		want   codes.Code
	}{
		{"missing", "does-not-exist", codes.NotFound},
		{"other agent", "other-agent-ix", codes.NotFound},
		{"failed prev", "failed-ix", codes.FailedPrecondition},
		{"cancelled prev", "cancelled-ix", codes.FailedPrecondition},
		{"in_progress prev", "running-ix", codes.FailedPrecondition},
		{"cycle", "cyc-a", codes.FailedPrecondition},
		{"too deep", prev, codes.FailedPrecondition},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
				Agent:                 "bot",
				PreviousInteractionId: tt.prevID,
			})
			if got := status.Code(err); got != tt.want {
				t.Errorf("CreateInteraction(prev=%q) code = %v (%v), want %v", tt.prevID, got, err, tt.want)
			}
		})
	}
}

func TestInteractions_RunInSandboxLoopAndSessionID(t *testing.T) {
	st := memory.NewStore()
	agents := staticResolver{"default/bug-fixer": {
		Model:     "gemini-test",
		APIKey:    "secret-api-key",
		Workspace: &v1alpha1.WorkspaceRef{Name: "calc-repo"},
	}}
	ctx := context.Background()

	var taskSeq atomic.Int32
	sb := &fakeSandbox{fn: func(_ context.Context, req SandboxRequest) (SandboxResult, error) {
		n := taskSeq.Add(1)
		taskName := fmt.Sprintf("bug-fixer-000%d", n)
		if n == 1 {
			return SandboxResult{Task: taskName, ExitCode: 1, Output: "AssertionError: -1 != 5"}, nil
		}
		return SandboxResult{Task: taskName, ExitCode: 0, Output: "OK"}, nil
	}}

	var turn1Call atomic.Int32
	g1 := &fakeGemini{t: t, respond: func(body map[string]any) (int, string) {
		// Built-in run_in_sandbox must be injected alongside client tool approve_patch.
		tools, _ := body["tools"].([]any)
		var toolNames []string
		for _, item := range tools {
			m, _ := item.(map[string]any)
			toolNames = append(toolNames, fmt.Sprint(m["name"]))
		}
		if !reflect.DeepEqual(toolNames, []string{"approve_patch", RunInSandboxToolName}) {
			t.Errorf("tools sent to Gemini = %v, want [approve_patch run_in_sandbox]", toolNames)
		}
		if turn1Call.Add(1) == 1 {
			return http.StatusOK, `{"id":"g1","status":"requires_action","steps":[
			  {"type":"function_call","id":"sb-1","name":"run_in_sandbox","arguments":{"command":["python3","-m","unittest"]}}
			]}`
		}
		return http.StatusOK, `{"id":"g2","status":"requires_action","steps":[
		  {"type":"function_call","id":"c-approve","name":"approve_patch","arguments":{"summary":"fix add"}}
		]}`
	}}

	clientTools := []*v1alpha1.Tool{{Type: &v1alpha1.Tool_Function{Function: &v1alpha1.FunctionDeclaration{
		Name:        "approve_patch",
		Description: "Ask human approval",
	}}}}

	s1 := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g1}), WithStore(st), WithSandboxRunner(sb))
	ix1, err := s1.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
		Agent:  "bug-fixer",
		Inputs: []*v1alpha1.Step{userText("Run tests and propose a fix.")},
		Tools:  clientTools,
	})
	if err != nil {
		t.Fatalf("Turn 1: %v", err)
	}
	if ix1.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION {
		t.Fatalf("Turn 1 status = %v, want REQUIRES_ACTION", ix1.GetStatus())
	}
	// Produced steps: [function_call(run_in_sandbox), function_result(run_in_sandbox), function_call(approve_patch)].
	if len(ix1.GetSteps()) != 3 {
		t.Fatalf("Turn 1 steps = %d, want 3: %v", len(ix1.GetSteps()), ix1.GetSteps())
	}
	fr1 := ix1.GetSteps()[1].GetFunctionResult()
	if !fr1.GetIsError() || fr1.GetCallId() != "sb-1" {
		t.Fatalf("Turn 1 sandbox function_result = %+v, want is_error=true call_id=sb-1", fr1)
	}
	fr1Map := fr1.GetResult().GetStructValue().AsMap()
	if fr1Map["task"] != "bug-fixer-0001" || fr1Map["exitCode"] != 1.0 || fr1Map["output"] != "AssertionError: -1 != 5" {
		t.Errorf("Turn 1 sandbox result = %v", fr1Map)
	}

	// Simulate server restart and continue Turn 2 with previous_interaction_id = ix1.Id.
	var turn2Call atomic.Int32
	g2 := &fakeGemini{t: t, respond: func(body map[string]any) (int, string) {
		if turn2Call.Add(1) == 1 {
			return http.StatusOK, `{"id":"g3","status":"requires_action","steps":[
			  {"type":"function_call","id":"sb-2","name":"run_in_sandbox","arguments":{"script":"apply_fix && python3 -m unittest"}}
			]}`
		}
		return http.StatusOK, `{"id":"g4","status":"completed","steps":[
		  {"type":"model_output","content":[{"type":"text","text":"Tests pass!"}]}
		]}`
	}}
	s2 := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g2}), WithStore(st), WithSandboxRunner(sb))

	approveVal, _ := structpb.NewValue(map[string]any{"approved": true})
	ix2, err := s2.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
		Agent:                 "bug-fixer",
		PreviousInteractionId: ix1.GetId(),
		Inputs: []*v1alpha1.Step{{Type: &v1alpha1.Step_FunctionResult{FunctionResult: &v1alpha1.FunctionResultStep{
			CallId: "c-approve",
			Name:   "approve_patch",
			Result: approveVal,
		}}}},
		Tools: clientTools,
	})
	if err != nil {
		t.Fatalf("Turn 2: %v", err)
	}
	if ix2.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED {
		t.Fatalf("Turn 2 status = %v, want COMPLETED", ix2.GetStatus())
	}
	if len(ix2.GetSteps()) != 3 {
		t.Fatalf("Turn 2 steps = %d, want 3 (fc_sb2, fr_sb2, model_output)", len(ix2.GetSteps()))
	}
	if fr2 := ix2.GetSteps()[1].GetFunctionResult(); fr2.GetIsError() {
		t.Errorf("Turn 2 sandbox function_result IsError = true, want false")
	}

	// Both sandbox tasks share the root interaction's ID as SessionID.
	sbCalls := sb.calls()
	if len(sbCalls) != 2 {
		t.Fatalf("sandbox calls = %d, want 2", len(sbCalls))
	}
	if sbCalls[0].SessionID != ix1.GetId() || sbCalls[1].SessionID != ix1.GetId() {
		t.Errorf("sandbox sessionIDs = (%q, %q), want both %q", sbCalls[0].SessionID, sbCalls[1].SessionID, ix1.GetId())
	}
	if !reflect.DeepEqual(sbCalls[1].Command, []string{"sh", "-c", "apply_fix && python3 -m unittest"}) {
		t.Errorf("Turn 2 sandbox command = %v", sbCalls[1].Command)
	}
}

func TestInteractions_RunInSandboxEdgeCases(t *testing.T) {
	agents := staticResolver{"default/bot": {
		Model:     "gemini-test",
		APIKey:    "k",
		Workspace: &v1alpha1.WorkspaceRef{Name: "ws"},
	}}
	ctx := context.Background()

	t.Run("client tool collision rejected", func(t *testing.T) {
		sb := &fakeSandbox{fn: func(context.Context, SandboxRequest) (SandboxResult, error) {
			return SandboxResult{}, nil
		}}
		g := &fakeGemini{t: t, respond: reply(http.StatusOK, completedReply)}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		_, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{
			Agent: "bot",
			Tools: []*v1alpha1.Tool{{Type: &v1alpha1.Tool_Function{Function: &v1alpha1.FunctionDeclaration{Name: RunInSandboxToolName}}}},
		})
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got %v, want InvalidArgument", err)
		}
	})

	t.Run("max tool turns fails cleanly", func(t *testing.T) {
		sb := &fakeSandbox{fn: func(context.Context, SandboxRequest) (SandboxResult, error) {
			return SandboxResult{Task: "t", ExitCode: 0, Output: "ok"}, nil
		}}
		g := &fakeGemini{t: t, respond: reply(http.StatusOK, `{"id":"g","status":"requires_action","steps":[
		  {"type":"function_call","id":"c1","name":"run_in_sandbox","arguments":{"command":["true"]}}
		]}`)}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("loop")}})
		if err != nil {
			t.Fatal(err)
		}
		if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED || ix.GetError().GetCode() != "MAX_TOOL_TURNS" {
			t.Fatalf("got status=%v err=%v, want FAILED MAX_TOOL_TURNS", ix.GetStatus(), ix.GetError())
		}
		if len(sb.calls()) != defaultMaxToolTurns-1 {
			t.Errorf("sandbox calls = %d, want %d", len(sb.calls()), defaultMaxToolTurns-1)
		}
	})

	t.Run("mixed sandbox and client tool calls stop with requires_action", func(t *testing.T) {
		sb := &fakeSandbox{fn: func(context.Context, SandboxRequest) (SandboxResult, error) {
			return SandboxResult{Task: "t-mix", ExitCode: 0, Output: "done"}, nil
		}}
		g := &fakeGemini{t: t, respond: reply(http.StatusOK, `{"id":"g","status":"requires_action","steps":[
		  {"type":"function_call","id":"s1","name":"run_in_sandbox","arguments":{"command":["echo","hi"]}},
		  {"type":"function_call","id":"c1","name":"approve","arguments":{}}
		]}`)}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("both")}})
		if err != nil {
			t.Fatal(err)
		}
		if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION {
			t.Fatalf("status = %v, want REQUIRES_ACTION", ix.GetStatus())
		}
		if len(sb.calls()) != 1 || len(ix.GetSteps()) != 3 {
			t.Fatalf("sandbox calls=%d steps=%d, want 1 and 3", len(sb.calls()), len(ix.GetSteps()))
		}
	})

	t.Run("sandbox runner error reported as function_result error", func(t *testing.T) {
		sb := &fakeSandbox{fn: func(context.Context, SandboxRequest) (SandboxResult, error) {
			return SandboxResult{Task: "t-err"}, errors.New("cluster quota exceeded")
		}}
		var calls atomic.Int32
		g := &fakeGemini{t: t, respond: func(map[string]any) (int, string) {
			if calls.Add(1) == 1 {
				return http.StatusOK, `{"id":"g","status":"requires_action","steps":[
				  {"type":"function_call","id":"s1","name":"run_in_sandbox","arguments":{"command":["echo","hi"]}}
				]}`
			}
			return http.StatusOK, `{"id":"g2","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"Handled error."}]}]}`
		}}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("try")}})
		if err != nil {
			t.Fatal(err)
		}
		if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED {
			t.Fatalf("status = %v, want COMPLETED", ix.GetStatus())
		}
		fr := ix.GetSteps()[1].GetFunctionResult()
		if !fr.GetIsError() || !strings.Contains(fr.GetResult().GetStructValue().AsMap()["output"].(string), "cluster quota exceeded") {
			t.Fatalf("function_result = %+v, want error with quota message", fr)
		}
	})

	t.Run("cancel during sandbox execution", func(t *testing.T) {
		started := make(chan struct{})
		sb := &fakeSandbox{fn: func(sctx context.Context, _ SandboxRequest) (SandboxResult, error) {
			close(started)
			<-sctx.Done()
			return SandboxResult{Task: "t-cancel"}, sctx.Err()
		}}
		g := &fakeGemini{t: t, respond: reply(http.StatusOK, `{"id":"g","status":"requires_action","steps":[
		  {"type":"function_call","id":"s1","name":"run_in_sandbox","arguments":{"command":["sleep","60"]}}
		]}`)}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Background: true})
		if err != nil {
			t.Fatal(err)
		}
		<-started
		if _, err := s.CancelInteraction(ctx, &v1alpha1.CancelInteractionRequest{Agent: "bot", Id: ix.GetId()}); err != nil {
			t.Fatalf("CancelInteraction: %v", err)
		}
		waitForStatus(t, s, ix.GetId(), v1alpha1.InteractionStatus_INTERACTION_STATUS_CANCELLED)
	})

	t.Run("invalid UTF-8 sandbox output sanitized", func(t *testing.T) {
		sb := &fakeSandbox{fn: func(context.Context, SandboxRequest) (SandboxResult, error) {
			return SandboxResult{Task: "t-bin", ExitCode: 0, Output: "ok \xff\xfe mid \xe2\x82"}, nil
		}}
		var calls atomic.Int32
		g := &fakeGemini{t: t, respond: func(map[string]any) (int, string) {
			if calls.Add(1) == 1 {
				return http.StatusOK, `{"id":"g1","status":"requires_action","steps":[
				  {"type":"function_call","id":"s1","name":"run_in_sandbox","arguments":{"command":["cat","bin"]}}
				]}`
			}
			return http.StatusOK, `{"id":"g2","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"Done."}]}]}`
		}}
		s := NewServer(agents, WithBaseURL("https://gemini.test"), WithHTTPClient(&http.Client{Transport: g}), WithSandboxRunner(sb))
		ix, err := s.CreateInteraction(ctx, &v1alpha1.CreateInteractionRequest{Agent: "bot", Inputs: []*v1alpha1.Step{userText("cat bin")}})
		if err != nil {
			t.Fatal(err)
		}
		if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED {
			t.Fatalf("status = %v, want COMPLETED", ix.GetStatus())
		}
		fr := ix.GetSteps()[1].GetFunctionResult()
		if fr.GetResult() == nil {
			t.Fatal("function_result.result is nil; invalid UTF-8 was not sanitized")
		}
		m := fr.GetResult().GetStructValue().AsMap()
		if m["task"] != "t-bin" || m["exitCode"] != 0.0 || m["output"] != "ok \uFFFD mid \uFFFD" {
			t.Fatalf("sanitized result = %#v, want task=t-bin exitCode=0 output=%q", m, "ok \uFFFD mid \uFFFD")
		}
	})
}

func TestInteractions_PlainHTTPBaseURL(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1beta/interactions" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"local-1","status":"completed","steps":[{"type":"model_output","content":[{"type":"text","text":"from http mock"}]}]}`))
	}))
	defer srv.Close()

	s := NewServer(staticResolver{"default/bot": {Model: "m", APIKey: "k"}}, WithBaseURL(srv.URL))
	ix, err := s.CreateInteraction(context.Background(), &v1alpha1.CreateInteractionRequest{
		Agent:  "bot",
		Inputs: []*v1alpha1.Step{userText("hello")},
	})
	if err != nil {
		t.Fatalf("CreateInteraction over http://: %v", err)
	}
	if ix.GetStatus() != v1alpha1.InteractionStatus_INTERACTION_STATUS_COMPLETED {
		t.Fatalf("status = %v, want COMPLETED", ix.GetStatus())
	}
}
