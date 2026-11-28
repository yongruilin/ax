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

// Command sdk-orchestrator demonstrates an external orchestrator (such as
// Temporal, ADK, or a custom workflow service) driving an SRE-provisioned AX
// Agent over gRPC using github.com/google/ax/client.
//
// Usage:
//
//	ax apply -f examples/agent-platform.yaml
//	go run ./examples/sdk-orchestrator --agent code-review
package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"
)

func main() {
	var (
		serverURL   = flag.String("server", "", "AX server address (defaults to kube context or $AX_SERVER)")
		kubeContext = flag.String("context", "", "Kubernetes context")
		atespace    = flag.String("atespace", v1alpha1.DefaultAtespace, "AX atespace")
		agentName   = flag.String("agent", "code-review", "Existing Agent envelope to drive")
		sessionID   = flag.String("session", fmt.Sprintf("orch-%d", time.Now().Unix()), "Correlation session ID")
		keepTasks   = flag.Bool("keep", false, "Keep created tasks instead of cleaning up on exit")
	)
	flag.Parse()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	ax, conn, err := client.Dial(ctx, client.Options{
		ServerURL: *serverURL,
		Context:   *kubeContext,
		FromEnv:   true,
	})
	if err != nil {
		log.Fatalf("dialing ax-server: %v", err)
	}
	defer conn.Close()

	// 1. Inspect the SRE-provisioned Agent envelope.
	ag, err := ax.GetAgent(ctx, &v1alpha1.GetAgentRequest{Atespace: *atespace, Name: *agentName})
	if err != nil {
		log.Fatalf("getting agent %q (apply examples/agent-platform.yaml first): %v", *agentName, err)
	}
	ceilingGW := ag.GetSpec().GetGateway().GetName()
	fmt.Printf("Connected to Agent %s/%s (workspace=%q, ceilingGateway=%q, maxConcurrent=%d, maxTasks=%d)\n",
		*atespace, *agentName,
		ag.GetSpec().GetWorkspace().GetName(),
		ceilingGW,
		ag.GetSpec().GetBudget().GetMaxConcurrentTasks(),
		ag.GetSpec().GetBudget().GetMaxTasks(),
	)

	// 2. Spawn 2 parallel worker tasks under the Agent's ceiling gateway.
	workers := []string{"sdk-worker-1", "sdk-worker-2"}
	for _, name := range workers {
		task := &v1alpha1.Task{
			ApiVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindTask,
			Metadata: &v1alpha1.ObjectMeta{
				Name:     name,
				Atespace: *atespace,
				Labels:   map[string]string{"ax.io/role": "worker", "orchestrator": "sdk-example"},
			},
			Spec: &v1alpha1.TaskSpec{
				Agent:     *agentName,
				SessionId: *sessionID,
				Goal:      &v1alpha1.Goal{Text: "Run parallel analysis shard for " + name},
				Commands:  []string{"sh", "-c", "echo worker " + name + " session=$AX_SESSION_ID"},
			},
		}
		if ceilingGW != "" {
			task.Spec.Gateway = &v1alpha1.GatewayRef{Name: ceilingGW}
		}
		if _, err := ax.CreateTask(ctx, &v1alpha1.CreateTaskRequest{Task: task}); err != nil {
			log.Fatalf("creating %s: %v", name, err)
		}
		if _, err := ax.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: *atespace, Name: name}); err != nil {
			log.Fatalf("resuming %s: %v", name, err)
		}
		fmt.Printf("Started worker task %s (gateway=%q)\n", name, ceilingGW)
	}

	// 3. Demonstrate Gateway monotonicity: requesting a wider gateway is denied.
	wideGW := "sdk-wider-gw"
	_, _ = ax.CreateGateway(ctx, &v1alpha1.CreateGatewayRequest{
		Gateway: &v1alpha1.Gateway{
			ApiVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindGateway,
			Metadata:   &v1alpha1.ObjectMeta{Name: wideGW, Atespace: *atespace},
			Spec: &v1alpha1.GatewaySpec{
				Egress: []*ateapipb.EgressRule{{
					Https: &ateapipb.HttpsRule{Hostnames: []string{"evil.example.com"}},
				}},
			},
		},
	})
	defer func() {
		_, _ = ax.DeleteGateway(context.Background(), &v1alpha1.DeleteGatewayRequest{Atespace: *atespace, Name: wideGW})
	}()
	_, err = ax.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
		Task: &v1alpha1.Task{
			ApiVersion: v1alpha1.APIVersion,
			Kind:       v1alpha1.KindTask,
			Metadata:   &v1alpha1.ObjectMeta{Name: "sdk-policy-probe", Atespace: *atespace},
			Spec: &v1alpha1.TaskSpec{
				Agent:   *agentName,
				Gateway: &v1alpha1.GatewayRef{Name: wideGW},
			},
		},
	})
	if status.Code(err) == codes.PermissionDenied {
		fmt.Printf("Gateway ceiling enforced (PermissionDenied): %s\n", status.Convert(err).Message())
	} else {
		fmt.Fprintf(os.Stderr, "Expected PermissionDenied for wider gateway, got: %v\n", err)
	}

	// 4. Demonstrate concurrency cap: a 3rd concurrent task hits ResourceExhausted when maxConcurrentTasks=2.
	if maxConc := ag.GetSpec().GetBudget().GetMaxConcurrentTasks(); maxConc > 0 && int(maxConc) <= len(workers) {
		excessName := "sdk-worker-excess"
		if _, err := ax.CreateTask(ctx, &v1alpha1.CreateTaskRequest{
			Task: &v1alpha1.Task{
				ApiVersion: v1alpha1.APIVersion,
				Kind:       v1alpha1.KindTask,
				Metadata:   &v1alpha1.ObjectMeta{Name: excessName, Atespace: *atespace},
				Spec:       &v1alpha1.TaskSpec{Agent: *agentName, SessionId: *sessionID},
			},
		}); err == nil {
			_, resumeErr := ax.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: *atespace, Name: excessName})
			if status.Code(resumeErr) == codes.ResourceExhausted {
				fmt.Printf("Concurrency cap enforced (ResourceExhausted): %s\n", status.Convert(resumeErr).Message())
			} else {
				fmt.Fprintf(os.Stderr, "Expected ResourceExhausted on %s, got: %v\n", excessName, resumeErr)
			}
			_, _ = ax.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{Atespace: *atespace, Name: excessName})
		}
	}

	// 5. Fork a zero-egress clean-room verifier from sdk-worker-1's snapshot.
	// Suspend one worker first so a concurrency slot is available for the verifier.
	if _, err := ax.SuspendTask(ctx, &v1alpha1.SuspendTaskRequest{Atespace: *atespace, Name: workers[1]}); err != nil {
		log.Fatalf("suspending %s: %v", workers[1], err)
	}
	verifierName := "sdk-worker-1-verify"
	if _, err := ax.ForkTask(ctx, &v1alpha1.ForkTaskRequest{
		Atespace:     *atespace,
		SourceTask:   workers[0],
		Name:         verifierName,
		ClearGateway: true,
		Commands:     []string{"sh", "-c", "ls -la /workspace && echo clean-room-ok"},
		Budget:       &v1alpha1.BudgetSpec{MaxWallClock: durationpb.New(5 * time.Minute)},
		Labels:       map[string]string{"ax.io/role": "verifier"},
	}); err != nil {
		log.Fatalf("forking verifier %s: %v", verifierName, err)
	}
	if _, err := ax.ResumeTask(ctx, &v1alpha1.ResumeTaskRequest{Atespace: *atespace, Name: verifierName}); err != nil {
		log.Fatalf("resuming verifier %s: %v", verifierName, err)
	}
	fmt.Printf("Started zero-egress clean-room verifier %s (parent=%s)\n", verifierName, workers[0])

	// 6. List tasks scoped server-side to this Agent (zero full-cluster scan, zero actor wakes).
	listed, err := ax.ListTasks(ctx, &v1alpha1.ListTasksRequest{Atespace: *atespace, Agent: *agentName})
	if err != nil {
		log.Fatalf("listing agent tasks: %v", err)
	}
	fmt.Printf("Agent %q currently has %d task(s):\n", *agentName, len(listed.GetTasks()))
	for _, t := range listed.GetTasks() {
		fmt.Printf("  - %-22s state=%-10s parent=%-14s gateway=%q\n",
			t.GetMetadata().GetName(),
			v1alpha1.FormatTaskState(t),
			t.GetSpec().GetParentTask(),
			t.GetSpec().GetGateway().GetName(),
		)
	}

	// 7. Cascade cleanup (deletes sdk-worker-1 and its forked verifier bottom-up).
	if !*keepTasks {
		for _, name := range workers {
			if _, err := ax.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{
				Atespace: *atespace,
				Name:     name,
				Cascade:  true,
			}); err != nil {
				log.Printf("cleaning up %s: %v", name, err)
			}
		}
		fmt.Println("Cascading cleanup complete.")
	}
}
