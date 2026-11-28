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
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/timestamppb"
	"gopkg.in/yaml.v3"
)

const getUsage = `Usage:
  ax get <agent|task|workspace|gateway|model> [name] [flags]

List resources as a table or print a single resource manifest as YAML.
Run 'ax get tasks --help' for task filtering (--agent, --parent, --session, -l) and --tree.

Examples:
  ax get agents
  ax get agent code-review
  ax get tasks --agent code-review --tree
  ax get workspaces
  ax get gateways
  ax get models`

const describeUsage = `Usage:
  ax describe <agent|task|workspace|gateway|model> <name>

Show detailed configuration, status, and conditions for a resource.

Examples:
  ax describe agent code-review
  ax describe task worker-1
  ax describe workspace service-repo
  ax describe gateway platform-ai-gw
  ax describe model default-model`

const describeTaskUsage = `Usage:
  ax describe task <name>

Show detailed state, actor identity, agent/parent lineage, workspace, gateway,
budget, and conditions for a Task.

Examples:
  ax describe task worker-1
  ax describe -a team-a task worker-1`

const describeAgentUsage = `Usage:
  ax describe agent <name>

Show detailed workspace, gateway ceiling, worker profile, orchestrator mode
(external or sibling actor), budget usage, and conditions for an Agent.

Examples:
  ax describe agent code-review
  ax describe -a team-a agent code-review`

const suspendUsage = `Usage:
  ax suspend <agent|task> <name>

Suspend execution and checkpoint state. Suspending an Agent suspends its
sibling orchestrator (if configured) and active member tasks.

Examples:
  ax suspend task worker-1
  ax suspend agent code-review`

const resumeUsage = `Usage:
  ax resume <agent|task> <name>

Resume execution of a suspended Agent or Task. Fails closed if the wall-clock
budget has expired (BudgetExceeded) or the Agent concurrency limit is full.

Examples:
  ax resume task worker-1
  ax resume agent code-review`

const agentHelpUsage = `Usage:
  ax apply -f <agent.yaml>      Create an Agent envelope (immutable)
  ax get agents                 List Agents in the current atespace
  ax get agent <name>           Print an Agent manifest as YAML
  ax describe agent <name>      Show Agent workspace, gateway ceiling, orchestrator, budget, and conditions
  ax suspend agent <name>       Suspend an Agent's orchestrator and active member tasks
  ax resume agent <name>        Resume an Agent (and its sibling orchestrator if configured)
  ax delete agent <name>        Delete an Agent, cascading its member tasks and sibling orchestrator

Examples:
  ax apply -f examples/agent-platform.yaml
  ax get agents
  ax describe agent code-review
  ax run --agent code-review --gateway=agent -- python worker.py
  ax get tasks --agent code-review --tree
  ax suspend agent code-review
  ax delete agent code-review`

func formatTaskStateValue(state v1alpha1.TaskState) string {
	return v1alpha1.FormatTaskState(&v1alpha1.Task{
		Status: &v1alpha1.TaskStatus{State: state},
	})
}

func formatCompactDuration(d time.Duration) string {
	if d <= 0 {
		return "0s"
	}
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d/time.Second))
	}
	if d < time.Hour {
		mins := int(d / time.Minute)
		secs := int((d % time.Minute) / time.Second)
		if secs == 0 || mins >= 10 {
			return fmt.Sprintf("%dm", mins)
		}
		return fmt.Sprintf("%dm%ds", mins, secs)
	}
	if d < 24*time.Hour {
		hrs := int(d / time.Hour)
		mins := int((d % time.Hour) / time.Minute)
		if mins == 0 {
			return fmt.Sprintf("%dh", hrs)
		}
		return fmt.Sprintf("%dh%dm", hrs, mins)
	}
	return fmt.Sprintf("%dd", int(d/(24*time.Hour)))
}

func hasBudgetExceeded(conds []*v1alpha1.Condition) bool {
	for _, c := range conds {
		if c.GetType() == v1alpha1.ConditionBudget &&
			c.GetStatus() == "False" &&
			c.GetReason() == v1alpha1.ReasonBudgetExceeded {
			return true
		}
	}
	return false
}

func formatBudgetColumn(budget *v1alpha1.BudgetSpec, deadline *timestamppb.Timestamp, conds []*v1alpha1.Condition, now time.Time) string {
	if hasBudgetExceeded(conds) {
		return "EXCEEDED"
	}
	if budget.GetMaxWallClock() != nil {
		maxDur := budget.GetMaxWallClock().AsDuration()
		if deadline != nil {
			rem := deadline.AsTime().Sub(now)
			if rem <= 0 {
				return "EXCEEDED"
			}
			elapsed := maxDur - rem
			if elapsed < 0 {
				elapsed = 0
			}
			return fmt.Sprintf("%s/%s", formatCompactDuration(elapsed), formatCompactDuration(maxDur))
		}
		return fmt.Sprintf("0s/%s", formatCompactDuration(maxDur))
	}
	if deadline != nil {
		rem := deadline.AsTime().Sub(now)
		if rem <= 0 {
			return "EXCEEDED"
		}
		return fmt.Sprintf("%s left", formatCompactDuration(rem))
	}
	if budget != nil {
		var parts []string
		if mc := budget.GetMaxConcurrentTasks(); mc > 0 {
			parts = append(parts, fmt.Sprintf("conc:%d", mc))
		}
		if mt := budget.GetMaxTasks(); mt > 0 {
			parts = append(parts, fmt.Sprintf("max:%d", mt))
		}
		if len(parts) > 0 {
			return strings.Join(parts, ",")
		}
	}
	return "-"
}

func formatDeadline(deadline *timestamppb.Timestamp, conds []*v1alpha1.Condition, now time.Time) string {
	if deadline == nil {
		return ""
	}
	ts := deadline.AsTime().UTC().Format(time.RFC3339)
	if hasBudgetExceeded(conds) || !now.Before(deadline.AsTime()) {
		return fmt.Sprintf("%s (EXCEEDED)", ts)
	}
	rem := deadline.AsTime().Sub(now)
	return fmt.Sprintf("%s (%s remaining)", ts, formatCompactDuration(rem))
}

func printAgentRow(w io.Writer, a *v1alpha1.Agent, now time.Time) {
	meta := a.GetMetadata()
	spec := a.GetSpec()
	st := a.GetStatus()

	ws := spec.GetWorkspace().GetName()
	if ws == "" {
		ws = "-"
	}
	gw := spec.GetGateway().GetName()
	if gw == "" {
		gw = "none"
	}
	orch := "external"
	if spec.GetOrchestrator() != nil {
		orch = fmt.Sprintf("actor (%s)", formatTaskStateValue(st.GetOrchestratorState()))
	}
	tasks := fmt.Sprintf("%d/%d", st.GetActiveTasks(), st.GetTotalTasks())
	budget := formatBudgetColumn(spec.GetBudget(), st.GetBudgetDeadline(), st.GetConditions(), now)
	age := "<unknown>"
	if ct := meta.GetCreateTime(); ct != nil {
		age = formatAge(now.Sub(ct.AsTime()))
	}

	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
		meta.GetName(),
		ws,
		gw,
		orch,
		tasks,
		budget,
		age,
	)
}

func describeAgent(out io.Writer, a *v1alpha1.Agent, now time.Time) {
	meta := a.GetMetadata()
	spec := a.GetSpec()
	st := a.GetStatus()

	fmt.Fprintf(out, "Name:             %s\n", meta.GetName())
	fmt.Fprintf(out, "Atespace:         %s\n", meta.GetAtespace())
	if uid := meta.GetUid(); uid != "" {
		fmt.Fprintf(out, "UID:              %s\n", uid)
	}
	if ct := meta.GetCreateTime(); ct != nil {
		fmt.Fprintf(out, "Created:          %s\n", ct.AsTime().UTC().Format(time.RFC3339))
	}
	if labels := formatLabelsLine(meta.GetLabels()); labels != "" {
		fmt.Fprintf(out, "Labels:           %s\n", labels)
	}

	if ws := spec.GetWorkspace(); ws != nil && ws.GetName() != "" {
		if ws.GetPath() != "" {
			fmt.Fprintf(out, "Workspace:        %s  path=%s\n", ws.GetName(), ws.GetPath())
		} else {
			fmt.Fprintf(out, "Workspace:        %s\n", ws.GetName())
		}
	} else {
		fmt.Fprintln(out, "Workspace:        <none>")
	}

	if gw := spec.GetGateway().GetName(); gw != "" {
		fmt.Fprintf(out, "Gateway Ceiling:  %s\n", gw)
	} else {
		fmt.Fprintln(out, "Gateway Ceiling:  none (default-deny)")
	}

	if wp := spec.GetWorkerProfile(); wp != nil {
		fmt.Fprintln(out, "Worker Profile:")
		describeProfileIndented(out, wp)
	}

	if orch := spec.GetOrchestrator(); orch == nil {
		fmt.Fprintln(out, "Orchestrator:     external")
	} else {
		actor := st.GetOrchestratorActor()
		if actor == "" {
			actor = "<none>"
		}
		actorUID := st.GetOrchestratorActorUid()
		if actorUID == "" {
			actorUID = "<none>"
		}
		fmt.Fprintln(out, "Orchestrator:     sibling actor")
		fmt.Fprintf(out, "  Actor:          %s\n", actor)
		fmt.Fprintf(out, "  Actor UID:      %s\n", actorUID)
		fmt.Fprintf(out, "  State:          %s\n", formatTaskStateValue(st.GetOrchestratorState()))
		if gw := orch.GetGateway().GetName(); gw != "" {
			fmt.Fprintf(out, "  Gateway:        %s\n", gw)
		} else {
			fmt.Fprintln(out, "  Gateway:        none")
		}
		describeProfileIndented(out, orch.GetProfile())
		if cmds := orch.GetCommands(); len(cmds) > 0 {
			fmt.Fprintf(out, "  Commands:       %v\n", cmds)
		}
		if goal := orch.GetGoal().GetText(); goal != "" {
			fmt.Fprintf(out, "  Goal:           %s\n", goal)
		}
		if cfg := orch.GetConfig().AsMap(); len(cfg) > 0 {
			if cfgYAML, err := yaml.Marshal(cfg); err == nil {
				fmt.Fprintln(out, "  Config:")
				for _, line := range strings.Split(strings.TrimRight(string(cfgYAML), "\n"), "\n") {
					fmt.Fprintf(out, "    %s\n", line)
				}
			}
		}
	}

	budget := spec.GetBudget()
	if budget != nil || st.GetBudgetDeadline() != nil || st.GetActiveTasks() > 0 || st.GetTotalTasks() > 0 {
		fmt.Fprintln(out, "Budget:")
		if mwc := budget.GetMaxWallClock(); mwc != nil {
			fmt.Fprintf(out, "  Max Wall Clock: %s\n", formatCompactDuration(mwc.AsDuration()))
		}
		if dl := formatDeadline(st.GetBudgetDeadline(), st.GetConditions(), now); dl != "" {
			fmt.Fprintf(out, "  Deadline:       %s\n", dl)
		}
		if mc := budget.GetMaxConcurrentTasks(); mc > 0 {
			fmt.Fprintf(out, "  Active Tasks:   %d/%d\n", st.GetActiveTasks(), mc)
		} else {
			fmt.Fprintf(out, "  Active Tasks:   %d\n", st.GetActiveTasks())
		}
		if mt := budget.GetMaxTasks(); mt > 0 {
			fmt.Fprintf(out, "  Total Tasks:    %d/%d\n", st.GetTotalTasks(), mt)
		} else {
			fmt.Fprintf(out, "  Total Tasks:    %d\n", st.GetTotalTasks())
		}
	}

	if conds := st.GetConditions(); len(conds) > 0 {
		fmt.Fprintln(out, "\nConditions:")
		w := tabwriter.NewWriter(out, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "  TYPE\tSTATUS\tREASON\tMESSAGE")
		for _, c := range conds {
			fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", c.GetType(), c.GetStatus(), c.GetReason(), c.GetMessage())
		}
		_ = w.Flush()
	}
}

func describeProfileIndented(out io.Writer, prof *v1alpha1.Profile) {
	if prof == nil {
		return
	}
	if prof.GetImage() != "" {
		fmt.Fprintf(out, "  Image:          %s\n", prof.GetImage())
	}
	if limits := prof.GetResources().GetLimits(); limits != nil && (limits.GetCpu() != "" || limits.GetMemory() != "") {
		fmt.Fprintf(out, "  Resources:      cpu=%s memory=%s\n", limits.GetCpu(), limits.GetMemory())
	}
	if ate := prof.GetAteTemplate(); ate.GetName() != "" {
		if ate.GetAtespace() != "" {
			fmt.Fprintf(out, "  ATE Template:   %s/%s\n", ate.GetAtespace(), ate.GetName())
		} else {
			fmt.Fprintf(out, "  ATE Template:   %s\n", ate.GetName())
		}
	}
}

func formatLabelsLine(labels map[string]string) string {
	if len(labels) == 0 {
		return ""
	}
	keys := make([]string, 0, len(labels))
	for k := range labels {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%s", k, labels[k]))
	}
	return strings.Join(parts, ", ")
}
