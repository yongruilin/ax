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

// Command agent-sandbox interacts with a Workspace-bound AX Agent over
// InteractionsService/StreamInteraction, demonstrating server-side
// run_in_sandbox execution, native REQUIRES_ACTION human approval via the
// approve_patch client tool, and server-side multi-turn history via
// previous_interaction_id.
//
// Interactive mode (Turn 1 -> stdin approval prompt -> Turn 2):
//
//	go run ./examples/agent-sandbox
//
// Scripted two-turn mode (for restart-durability demos and automation):
//
//	go run ./examples/agent-sandbox --turn1-only --json-out /tmp/turn1.json
//	go run ./examples/agent-sandbox --previous-id <ix1> --call-id <call1> --approve --json-out /tmp/turn2.json
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/structpb"
)

const (
	approvePatchToolName = "approve_patch"
	runInSandboxToolName = "run_in_sandbox"
	maxInteractiveTurns  = 5
)

type interactionSummary struct {
	InteractionID         string                 `json:"interaction_id"`
	PreviousInteractionID string                 `json:"previous_interaction_id,omitempty"`
	Status                string                 `json:"status"`
	Error                 string                 `json:"error,omitempty"`
	SandboxResults        []sandboxResultSummary `json:"sandbox_results,omitempty"`
	PendingCalls          []pendingCallSummary   `json:"pending_calls,omitempty"`
	ModelText             string                 `json:"model_text,omitempty"`
}

type sandboxResultSummary struct {
	CallID   string `json:"call_id"`
	Task     string `json:"task"`
	ExitCode int    `json:"exit_code"`
	Output   string `json:"output"`
	IsError  bool   `json:"is_error"`
}

type pendingCallSummary struct {
	ID        string         `json:"id"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments,omitempty"`
}

func main() {
	var (
		serverURL  = flag.String("server", "", "ax-server address (falls back to $AX_SERVER, then kube context tunnel)")
		kubeCtx    = flag.String("context", "", "kubeconfig context (default: current context)")
		namespace  = flag.String("namespace", "", "Kubernetes namespace where AX is installed (default: $AX_SYSTEM_NAMESPACE or ax-system)")
		atespace   = flag.String("atespace", "default", "atespace of the Agent")
		agent      = flag.String("agent", "bug-fixer", "name of the Agent")
		prompt     = flag.String("prompt", "Reproduce the test failure in calc.py, ask for approval via approve_patch, then apply the fix and verify.", "initial prompt for Turn 1")
		turn1Only  = flag.Bool("turn1-only", false, "stop after Turn 1 without prompting for approval or sending Turn 2")
		previousID = flag.String("previous-id", "", "prior interaction ID to continue")
		callID     = flag.String("call-id", "", "client tool call ID (for approve_patch) when continuing via --previous-id")
		approve    = flag.Bool("approve", true, "approval decision for approve_patch when continuing via --previous-id (use --approve=false to reject)")
		jsonOut    = flag.String("json-out", "", "optional path to write a JSON summary of the final interaction")
	)
	flag.Parse()
	log.SetFlags(0)

	if *turn1Only && *previousID != "" {
		log.Fatal("--turn1-only and --previous-id cannot be used together")
	}
	if *callID != "" && *previousID == "" {
		log.Fatal("--call-id requires --previous-id")
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	_, conn, err := client.Dial(ctx, client.Options{
		ServerURL: *serverURL,
		Context:   *kubeCtx,
		Namespace: *namespace,
		FromEnv:   true,
	})
	if err != nil {
		log.Fatalf("connecting to ax-server: %v", err)
	}
	defer conn.Close()

	interactions := v1alpha1.NewInteractionsServiceClient(conn)
	tools := []*v1alpha1.Tool{approvePatchTool()}

	var req *v1alpha1.CreateInteractionRequest
	if *previousID != "" {
		var inputs []*v1alpha1.Step
		if *callID != "" {
			inputs = []*v1alpha1.Step{approvalResultStep(*callID, approvePatchToolName, *approve)}
		} else {
			inputs = []*v1alpha1.Step{userTextStep(*prompt)}
		}
		req = &v1alpha1.CreateInteractionRequest{
			Atespace:              *atespace,
			Agent:                 *agent,
			PreviousInteractionId: *previousID,
			Inputs:                inputs,
			Tools:                 tools,
		}
	} else {
		req = &v1alpha1.CreateInteractionRequest{
			Atespace: *atespace,
			Agent:    *agent,
			Inputs:   []*v1alpha1.Step{userTextStep(*prompt)},
			Tools:    tools,
		}
	}

	summary, err := streamAndPrint(ctx, interactions, req)
	if err != nil {
		if writeErr := writeSummary(*jsonOut, summary); writeErr != nil {
			log.Printf("warning: writing json summary: %v", writeErr)
		}
		log.Fatalf("interaction failed: %v", err)
	}

	// Interactive mode: prompt on stdin for each pending client tool call and
	// continue the conversation using server-side previous_interaction_id.
	if !*turn1Only && *previousID == "" {
		reader := bufio.NewReader(os.Stdin)
		for turn := 0; turn < maxInteractiveTurns &&
			summary.Status == v1alpha1.InteractionStatus_INTERACTION_STATUS_REQUIRES_ACTION.String() &&
			len(summary.PendingCalls) > 0; turn++ {
			var results []*v1alpha1.Step
			for _, call := range summary.PendingCalls {
				approved, promptErr := promptApproval(reader, call)
				if promptErr != nil {
					log.Fatalf("reading approval: %v", promptErr)
				}
				results = append(results, approvalResultStep(call.ID, call.Name, approved))
			}
			fmt.Println()
			nextReq := &v1alpha1.CreateInteractionRequest{
				Atespace:              *atespace,
				Agent:                 *agent,
				PreviousInteractionId: summary.InteractionID,
				Inputs:                results,
				Tools:                 tools,
			}
			summary, err = streamAndPrint(ctx, interactions, nextReq)
			if err != nil {
				if writeErr := writeSummary(*jsonOut, summary); writeErr != nil {
					log.Printf("warning: writing json summary: %v", writeErr)
				}
				log.Fatalf("continuation interaction failed: %v", err)
			}
		}
	}

	if err := writeSummary(*jsonOut, summary); err != nil {
		log.Fatalf("writing json summary: %v", err)
	}
}

func streamAndPrint(ctx context.Context, client v1alpha1.InteractionsServiceClient, req *v1alpha1.CreateInteractionRequest) (*interactionSummary, error) {
	stream, err := client.StreamInteraction(ctx, &v1alpha1.StreamInteractionRequest{Request: req})
	if err != nil {
		return nil, err
	}

	summary := &interactionSummary{
		PreviousInteractionID: req.GetPreviousInteractionId(),
	}

	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return summary, errors.New("stream ended before interaction_completed")
		}
		if err != nil {
			return summary, err
		}

		switch e := ev.GetEventType().(type) {
		case *v1alpha1.InteractionEvent_InteractionCreated:
			ix := e.InteractionCreated.GetInteraction()
			summary.InteractionID = ix.GetId()
			summary.Status = ix.GetStatus().String()
		case *v1alpha1.InteractionEvent_InteractionCompleted:
			ix := e.InteractionCompleted.GetInteraction()
			summary = summarizeAndPrint(ix)
			if ix.GetStatus() == v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED {
				if ierr := ix.GetError(); ierr != nil {
					return summary, fmt.Errorf("%s: %s", ierr.GetCode(), ierr.GetMessage())
				}
				return summary, fmt.Errorf("interaction %s failed", ix.GetId())
			}
			return summary, nil
		case *v1alpha1.InteractionEvent_Error:
			ierr := e.Error.GetError()
			summary.Status = v1alpha1.InteractionStatus_INTERACTION_STATUS_FAILED.String()
			summary.Error = fmt.Sprintf("%s: %s", ierr.GetCode(), ierr.GetMessage())
			return summary, errors.New(summary.Error)
		}
	}
}

func summarizeAndPrint(ix *v1alpha1.Interaction) *interactionSummary {
	summary := &interactionSummary{
		InteractionID:         ix.GetId(),
		PreviousInteractionID: ix.GetPreviousInteractionId(),
		Status:                ix.GetStatus().String(),
	}
	if ierr := ix.GetError(); ierr != nil {
		summary.Error = fmt.Sprintf("%s: %s", ierr.GetCode(), ierr.GetMessage())
	}

	answered := map[string]bool{}
	for _, step := range ix.GetSteps() {
		if fr := step.GetFunctionResult(); fr != nil && fr.GetCallId() != "" {
			answered[fr.GetCallId()] = true
		}
	}

	var modelParts []string
	for _, step := range ix.GetSteps() {
		switch st := step.GetType().(type) {
		case *v1alpha1.Step_Thought:
			var parts []string
			for _, ct := range st.Thought.GetSummary() {
				if t := ct.GetText().GetText(); t != "" {
					parts = append(parts, t)
				}
			}
			if len(parts) > 0 {
				fmt.Printf("[thought] %s\n", strings.Join(parts, ""))
			}
		case *v1alpha1.Step_FunctionCall:
			fc := st.FunctionCall
			argsMap := fc.GetArguments().AsMap()
			argsJSON := compactJSON(argsMap)
			if fc.GetName() == runInSandboxToolName {
				fmt.Printf("[sandbox call] id=%s args=%s\n", fc.GetId(), argsJSON)
			} else {
				fmt.Printf("[REQUIRES_ACTION] %s(id=%s, args=%s)\n", fc.GetName(), fc.GetId(), argsJSON)
				if !answered[fc.GetId()] {
					summary.PendingCalls = append(summary.PendingCalls, pendingCallSummary{
						ID:        fc.GetId(),
						Name:      fc.GetName(),
						Arguments: argsMap,
					})
				}
			}
		case *v1alpha1.Step_FunctionResult:
			fr := st.FunctionResult
			if fr.GetName() == runInSandboxToolName {
				m := fr.GetResult().GetStructValue().AsMap()
				taskName, _ := m["task"].(string)
				exitCode := intFromAny(m["exitCode"])
				output, _ := m["output"].(string)
				summary.SandboxResults = append(summary.SandboxResults, sandboxResultSummary{
					CallID:   fr.GetCallId(),
					Task:     taskName,
					ExitCode: exitCode,
					Output:   output,
					IsError:  fr.GetIsError(),
				})
				fmt.Printf("[sandbox result] task=%s exit=%d is_error=%v\n", taskName, exitCode, fr.GetIsError())
				if trimmed := strings.TrimRight(output, "\n"); trimmed != "" {
					for _, line := range strings.Split(trimmed, "\n") {
						fmt.Printf("  %s\n", line)
					}
				}
			} else {
				fmt.Printf("[tool result] %s(call_id=%s) is_error=%v result=%s\n",
					fr.GetName(), fr.GetCallId(), fr.GetIsError(), compactJSON(fr.GetResult().AsInterface()))
			}
		case *v1alpha1.Step_ModelOutput:
			var parts []string
			for _, ct := range st.ModelOutput.GetContent() {
				if t := ct.GetText().GetText(); t != "" {
					parts = append(parts, t)
				}
			}
			text := strings.Join(parts, "")
			if text != "" {
				modelParts = append(modelParts, text)
				fmt.Printf("[model] %s\n", text)
			}
		}
	}
	summary.ModelText = strings.Join(modelParts, "\n")

	fmt.Printf("Interaction ID: %s (status: %s)\n", ix.GetId(), ix.GetStatus())
	if prev := ix.GetPreviousInteractionId(); prev != "" {
		fmt.Printf("Previous Interaction ID: %s\n", prev)
	}
	return summary
}

func promptApproval(r *bufio.Reader, call pendingCallSummary) (bool, error) {
	if s, ok := call.Arguments["summary"].(string); ok && s != "" {
		fmt.Printf("\nProposed action (%s): %s\n", call.Name, s)
	}
	fmt.Printf("Approve %s (call_id=%s)? [y/N]: ", call.Name, call.ID)
	line, err := r.ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	ans := strings.ToLower(strings.TrimSpace(line))
	return ans == "y" || ans == "yes", nil
}

func approvePatchTool() *v1alpha1.Tool {
	params, err := structpb.NewStruct(map[string]any{
		"type": "object",
		"properties": map[string]any{
			"summary": map[string]any{
				"type":        "string",
				"description": "Concise summary of the proposed patch to approve.",
			},
		},
		"required": []any{"summary"},
	})
	if err != nil {
		panic(fmt.Sprintf("invalid approve_patch schema: %v", err))
	}
	return &v1alpha1.Tool{
		Type: &v1alpha1.Tool_Function{
			Function: &v1alpha1.FunctionDeclaration{
				Name:        approvePatchToolName,
				Description: "Ask the human to approve applying a proposed patch and verifying it in a fresh isolated sandbox.",
				Parameters:  params,
			},
		},
	}
}

func userTextStep(msg string) *v1alpha1.Step {
	return &v1alpha1.Step{
		Type: &v1alpha1.Step_UserInput{
			UserInput: &v1alpha1.UserInputStep{
				Content: []*v1alpha1.Content{
					{Type: &v1alpha1.Content_Text{Text: &v1alpha1.TextContent{Text: msg}}},
				},
			},
		},
	}
}

func approvalResultStep(callID, name string, approved bool) *v1alpha1.Step {
	val, err := structpb.NewValue(map[string]any{"approved": approved})
	if err != nil {
		panic(fmt.Sprintf("invalid approval result: %v", err))
	}
	return &v1alpha1.Step{
		Type: &v1alpha1.Step_FunctionResult{
			FunctionResult: &v1alpha1.FunctionResultStep{
				CallId: callID,
				Name:   name,
				Result: val,
			},
		},
	}
}

func writeSummary(path string, summary *interactionSummary) error {
	if path == "" || summary == nil {
		return nil
	}
	data, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0600)
}

func compactJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		return fmt.Sprintf("%v", v)
	}
	return string(b)
}

func intFromAny(v any) int {
	switch n := v.(type) {
	case float64:
		return int(n)
	case int:
		return n
	case int64:
		return int(n)
	default:
		return 0
	}
}
