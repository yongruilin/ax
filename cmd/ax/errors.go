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
	"errors"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type grpcStatusError interface {
	GRPCStatus() *status.Status
}

// formatCLIError turns gRPC status errors into concise, self-diagnosing CLI
// messages with a category, the server's detail, and a concrete Next: command.
// Non-gRPC errors are returned unchanged.
func formatCLIError(err error) string {
	if err == nil {
		return ""
	}
	var gs grpcStatusError
	if !errors.As(err, &gs) {
		return err.Error()
	}
	st := gs.GRPCStatus()
	if st == nil || st.Code() == codes.OK {
		return err.Error()
	}

	desc := st.Message()
	if desc == "" {
		desc = st.Code().String()
	}

	ctxNote := ""
	if raw := err.Error(); strings.HasPrefix(raw, "applying document ") {
		if idx := strings.Index(raw, ": "); idx > 0 {
			ctxNote = " (" + raw[:idx] + ")"
		}
	}

	switch st.Code() {
	case codes.PermissionDenied:
		lower := strings.ToLower(desc)
		switch {
		case strings.Contains(lower, "workspace"):
			return fmt.Sprintf("Policy denied%s: %s\nNext: omit spec.workspace to inherit the Agent's workspace, or check the configured workspace with 'ax describe agent <name>'.", ctxNote, desc)
		case strings.Contains(lower, "parent"):
			return fmt.Sprintf("Policy denied%s: %s\nNext: check the parent task's Agent with 'ax describe task <parent>' and use the same Agent.", ctxNote, desc)
		case strings.Contains(lower, "gateway") || strings.Contains(lower, "ceiling") || strings.Contains(lower, "egress"):
			return fmt.Sprintf("Policy denied%s: %s\nNext: inspect the Agent gateway ceiling with 'ax describe agent <name>', or pass --gateway=agent (or omit --gateway for zero egress).", ctxNote, desc)
		default:
			return fmt.Sprintf("Policy denied%s: %s\nNext: inspect the governing Agent policy with 'ax describe agent <name>'.", ctxNote, desc)
		}

	case codes.ResourceExhausted:
		return fmt.Sprintf("Limit reached%s: %s\nNext: inspect active/total tasks with 'ax describe agent <name>' or 'ax get tasks --agent <name> --tree', then suspend or delete finished tasks.", ctxNote, desc)

	case codes.FailedPrecondition:
		lower := strings.ToLower(desc)
		switch {
		case strings.Contains(lower, "budget") || strings.Contains(lower, "deadline"):
			return fmt.Sprintf("Budget exceeded%s: %s\nNext: inspect budget status with 'ax describe task <name>' or 'ax describe agent <name>'; create a new Task or Agent with a fresh budget.", ctxNote, desc)
		case strings.Contains(lower, "already exists and is immutable"):
			return fmt.Sprintf("Precondition failed%s: %s\nNext: delete the existing resource first ('ax delete <kind> <name>') or choose a new metadata.name.", ctxNote, desc)
		default:
			return fmt.Sprintf("Precondition failed%s: %s\nNext: check referenced resources with 'ax get agents', 'ax get workspaces', or 'ax get gateways'.", ctxNote, desc)
		}

	case codes.InvalidArgument:
		return fmt.Sprintf("Invalid input%s: %s\nNext: check your manifest or flags (run 'ax <command> --help' for examples).", ctxNote, desc)

	case codes.NotFound:
		return fmt.Sprintf("Not found%s: %s", ctxNote, desc)

	case codes.AlreadyExists:
		return fmt.Sprintf("Already exists%s: %s", ctxNote, desc)

	case codes.Unavailable:
		return fmt.Sprintf("Server unavailable%s: %s\nNext: check cluster and tunnel health with 'ax ctx' or 'ax tunnel list'.", ctxNote, desc)

	default:
		return fmt.Sprintf("%s%s: %s", st.Code(), ctxNote, desc)
	}
}
