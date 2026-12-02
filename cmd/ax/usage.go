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
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

const usageCmdHelp = `Usage:
  ax usage task <name>      Show active-duration usage telemetry for a task's actor
  ax usage session <id>     Show aggregated active-duration usage telemetry for a session`

func parseUsageArgs(args []string) (kind, target string, help bool, err error) {
	if len(args) == 0 {
		return "", "", false, fmt.Errorf("usage: ax usage <task|session> <name|id>")
	}
	if args[0] == "-h" || args[0] == "--help" {
		return "", "", true, nil
	}
	if len(args) < 2 {
		return "", "", false, fmt.Errorf("usage: ax usage <task|session> <name|id>")
	}
	switch strings.ToLower(args[0]) {
	case "task", "tasks":
		return "task", args[1], false, nil
	case "session", "sessions":
		return "session", args[1], false, nil
	default:
		return "", "", false, fmt.Errorf("unknown usage target %q (expected task or session)", args[0])
	}
}

func runUsage(serverURL, atespace string, args []string) error {
	kind, target, _, err := parseUsageArgs(args)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	switch kind {
	case "task":
		axClient, axConn, err := getAXClient(serverURL)
		if err != nil {
			return err
		}
		defer axConn.Close()

		task, err := axClient.GetTask(ctx, &v1alpha1.GetTaskRequest{
			Atespace: atespace,
			Name:     target,
		})
		if err != nil {
			return fmt.Errorf("getting task %q: %w", target, err)
		}
		actorUID := task.GetStatus().GetActorUid()
		if actorUID == "" {
			return fmt.Errorf("task %q has no actor UID assigned", target)
		}
		taskAtespace := task.GetMetadata().GetAtespace()
		if taskAtespace == "" {
			taskAtespace = atespace
		}

		usageClient, usageConn, err := getUsageClient(serverURL)
		if err != nil {
			return err
		}
		defer usageConn.Close()

		resp, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
			Key: &v1alpha1.UsageKey{
				Atespace: taskAtespace,
				ActorUid: actorUID,
			},
		})
		if err != nil {
			return fmt.Errorf("getting usage for task %q: %w", target, err)
		}
		printTaskUsage(os.Stdout, task, resp.GetUsage())
		return nil

	case "session":
		usageClient, usageConn, err := getUsageClient(serverURL)
		if err != nil {
			return err
		}
		defer usageConn.Close()

		resp, err := usageClient.GetUsage(ctx, &v1alpha1.GetUsageRequest{
			Key: &v1alpha1.UsageKey{
				Atespace:  atespace,
				SessionId: target,
			},
		})
		if err != nil {
			return fmt.Errorf("getting usage for session %q: %w", target, err)
		}
		printSessionUsage(os.Stdout, atespace, target, resp.GetUsage())
		return nil

	default:
		return fmt.Errorf("unknown usage target %q", kind)
	}
}

func printTaskUsage(out io.Writer, task *v1alpha1.Task, rec *v1alpha1.UsageRecord) {
	atespace := task.GetMetadata().GetAtespace()
	if atespace == "" {
		atespace = rec.GetKey().GetAtespace()
	}
	actorUID := task.GetStatus().GetActorUid()
	if actorUID == "" {
		actorUID = rec.GetKey().GetActorUid()
	}
	activeNow := rec.GetActiveSince() != nil

	fmt.Fprintf(out, "Task:                %s\n", task.GetMetadata().GetName())
	fmt.Fprintf(out, "Atespace:            %s\n", atespace)
	fmt.Fprintf(out, "Actor UID:           %s\n", actorUID)
	fmt.Fprintf(out, "Active Now:          %t\n", activeNow)
	fmt.Fprintf(out, "Accumulated Active:  %s\n", formatDurationPB(rec.GetAccumulatedActive(), "0s"))
	fmt.Fprintf(out, "Effective Active:    %s\n", formatDurationPB(rec.GetEffectiveActive(), "0s"))
	if activeSince := rec.GetActiveSince(); activeSince != nil {
		fmt.Fprintf(out, "Active Since:        %s\n", activeSince.AsTime().UTC().Format(time.RFC3339))
	}
	if asOf := rec.GetAsOf(); asOf != nil {
		fmt.Fprintf(out, "As Of:               %s\n", asOf.AsTime().UTC().Format(time.RFC3339))
	}
}

func printSessionUsage(out io.Writer, atespace, sessionID string, rec *v1alpha1.UsageRecord) {
	if ns := rec.GetKey().GetAtespace(); ns != "" {
		atespace = ns
	}
	activeNow := rec.GetActiveSince() != nil || rec.GetActiveActors() > 0

	fmt.Fprintf(out, "Session:             %s\n", sessionID)
	fmt.Fprintf(out, "Atespace:            %s\n", atespace)
	fmt.Fprintf(out, "Active Now:          %t\n", activeNow)
	fmt.Fprintf(out, "Active Actors:       %d\n", rec.GetActiveActors())
	fmt.Fprintf(out, "Accumulated Active:  %s\n", formatDurationPB(rec.GetAccumulatedActive(), "0s"))
	fmt.Fprintf(out, "Effective Active:    %s\n", formatDurationPB(rec.GetEffectiveActive(), "0s"))
	if activeSince := rec.GetActiveSince(); activeSince != nil {
		fmt.Fprintf(out, "Active Since:        %s\n", activeSince.AsTime().UTC().Format(time.RFC3339))
	}
	if asOf := rec.GetAsOf(); asOf != nil {
		fmt.Fprintf(out, "As Of:               %s\n", asOf.AsTime().UTC().Format(time.RFC3339))
	}
}
