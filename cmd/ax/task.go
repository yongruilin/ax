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
	"errors"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"gopkg.in/yaml.v3"
)

const getTasksUsage = `Usage:
  ax get tasks [flags]
  ax get task <name>

List tasks with optional server-side filters or render the parent/agent task tree.

Flags:
  --agent string              Filter tasks bound to this Agent
  --parent string             Filter tasks whose spec.parentTask matches this task
  --session string            Filter tasks whose spec.sessionId matches this ID
  -l, --selector k=v[,k2=v2]  Filter tasks matching all key=value labels (repeatable)
  --tree                      Render agent/parent hierarchy with state, budget, gateway, and age

Examples:
  ax get tasks
  ax get tasks --agent code-review --tree
  ax get tasks --session sess-42 -l ax.io/role=verifier
  ax get tasks --parent setup-task --tree
  ax get task worker-1`

const deleteUsage = `Usage:
  ax delete <agent|task|workspace|gateway|model> <name> [--cascade]
  ax delete tasks --session <id>

Delete an AX resource. Deleting an Agent cascades its member tasks and sibling
orchestrator. Deleting a Task with --cascade removes descendant tasks bottom-up.

Flags:
  --cascade           Delete descendant tasks bottom-up before deleting the task
  --session string    Delete all tasks matching spec.sessionId

Examples:
  ax delete task worker-1
  ax delete task setup-task --cascade
  ax delete tasks --session sess-42
  ax delete agent code-review`

// splitDashDash splits args at the first "--" token so command arguments after
// "--" are never interpreted as CLI flags.
func splitDashDash(args []string) (before, after []string, found bool) {
	for i, arg := range args {
		if arg == "--" {
			return args[:i], args[i+1:], true
		}
	}
	return args, nil, false
}

// labelFlag parses repeated or comma-separated key=value label arguments.
type labelFlag struct {
	values map[string]string
}

func (l *labelFlag) String() string {
	return formatLabelsLine(l.values)
}

func (l *labelFlag) Set(raw string) error {
	if raw == "" {
		return errors.New("label must be key=value")
	}
	if l.values == nil {
		l.values = make(map[string]string)
	}
	for _, pair := range strings.Split(raw, ",") {
		k, v, ok := strings.Cut(pair, "=")
		if !ok || k == "" {
			return fmt.Errorf("invalid label %q (expected key=value)", pair)
		}
		l.values[k] = v
	}
	return nil
}

type getTasksFlags struct {
	name          string
	agent         string
	parent        string
	session       string
	labelSelector map[string]string
	tree          bool
	help          bool
}

func parseGetTasksArgs(args []string) (getTasksFlags, error) {
	fs := flag.NewFlagSet("ax get tasks", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out getTasksFlags
	var labels labelFlag
	fs.StringVar(&out.agent, "agent", "", "filter by Agent name")
	fs.StringVar(&out.parent, "parent", "", "filter by parent Task name")
	fs.StringVar(&out.session, "session", "", "filter by session ID")
	fs.Var(&labels, "l", "label selector (k=v,k2=v2)")
	fs.Var(&labels, "selector", "label selector (k=v,k2=v2)")
	fs.BoolVar(&out.tree, "tree", false, "render hierarchy tree")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var names []string
	for rest := args; ; {
		if err := fs.Parse(rest); err != nil {
			return getTasksFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		names = append(names, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	out.labelSelector = labels.values
	if len(names) > 1 {
		return getTasksFlags{}, fmt.Errorf("expected at most one task name, got %d", len(names))
	}
	if len(names) == 1 {
		if out.agent != "" || out.parent != "" || out.session != "" || len(out.labelSelector) > 0 || out.tree {
			return getTasksFlags{}, errors.New("list flags (--agent, --parent, --session, -l, --tree) cannot be combined with a task name")
		}
		out.name = names[0]
	}
	return out, nil
}

type deleteFlags struct {
	kind    string
	name    string
	cascade bool
	session string
	help    bool
}

func parseDeleteArgs(args []string) (deleteFlags, error) {
	fs := flag.NewFlagSet("ax delete", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out deleteFlags
	fs.BoolVar(&out.cascade, "cascade", false, "cascade delete descendant tasks")
	fs.StringVar(&out.session, "session", "", "delete all tasks matching session ID")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	var pos []string
	for rest := args; ; {
		if err := fs.Parse(rest); err != nil {
			return deleteFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}
	if len(pos) == 0 {
		return deleteFlags{}, errors.New("usage: ax delete <agent|task|workspace|gateway|model> <name> [--cascade]")
	}
	kind, err := normalizeKind(pos[0])
	if err != nil {
		return deleteFlags{}, err
	}
	out.kind = kind

	if out.session != "" {
		if kind != v1alpha1.KindTask {
			return deleteFlags{}, fmt.Errorf("--session is only supported for tasks, not %s", strings.ToLower(kind))
		}
		if len(pos) > 1 {
			return deleteFlags{}, errors.New("cannot specify both a task name and --session")
		}
		return out, nil
	}
	if len(pos) < 2 {
		return deleteFlags{}, fmt.Errorf("usage: ax delete %s <name>", strings.ToLower(kind))
	}
	if len(pos) > 2 {
		return deleteFlags{}, fmt.Errorf("expected one resource name, got %d", len(pos)-1)
	}
	if out.cascade && kind != v1alpha1.KindTask {
		return deleteFlags{}, fmt.Errorf("--cascade is only supported for tasks, not %s", strings.ToLower(kind))
	}
	out.name = pos[1]
	return out, nil
}

func deleteTasksBySession(ctx context.Context, client v1alpha1.AXClient, atespace, sessionID string, cascade bool, out io.Writer) error {
	tasks, err := listAll(func(pageToken string) ([]*v1alpha1.Task, string, error) {
		resp, err := client.ListTasks(ctx, &v1alpha1.ListTasksRequest{
			Atespace:  atespace,
			SessionId: sessionID,
			PageToken: pageToken,
		})
		return resp.GetTasks(), resp.GetNextPageToken(), err
	})
	if err != nil {
		return fmt.Errorf("listing tasks for session %q: %w", sessionID, err)
	}
	if len(tasks) == 0 {
		fmt.Fprintf(out, "No tasks found in session %q.\n", sessionID)
		return nil
	}
	deleted := 0
	for _, t := range tasks {
		name := t.GetMetadata().GetName()
		ns := t.GetMetadata().GetAtespace()
		if ns == "" {
			ns = atespace
		}
		if _, err := client.DeleteTask(ctx, &v1alpha1.DeleteTaskRequest{
			Atespace: ns,
			Name:     name,
			Cascade:  cascade,
		}); err != nil {
			if cascade && status.Code(err) == codes.NotFound {
				continue
			}
			return fmt.Errorf("deleting task %s/%s: %w", ns, name, err)
		}
		fmt.Fprintf(out, "task.ax.io/%s deleted\n", name)
		deleted++
	}
	fmt.Fprintf(out, "Deleted %d task(s) in session %q.\n", deleted, sessionID)
	return nil
}

func printTaskRow(w io.Writer, t *v1alpha1.Task) {
	actor := t.GetStatus().GetActor()
	if actor == "" {
		actor = "<none>"
	}
	age := "<unknown>"
	if ct := t.GetMetadata().GetCreateTime(); ct != nil {
		age = formatAge(time.Since(ct.AsTime()))
	}
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
		t.GetMetadata().GetName(),
		t.GetMetadata().GetAtespace(),
		v1alpha1.FormatTaskState(t),
		actor,
		age,
	)
}

func sortTasksChronological(tasks []*v1alpha1.Task) {
	sort.Slice(tasks, func(i, j int) bool {
		ti, tj := tasks[i].GetMetadata().GetCreateTime(), tasks[j].GetMetadata().GetCreateTime()
		if ti != nil && tj != nil && !ti.AsTime().Equal(tj.AsTime()) {
			return ti.AsTime().Before(tj.AsTime())
		}
		return tasks[i].GetMetadata().GetName() < tasks[j].GetMetadata().GetName()
	})
}

func printTaskTree(out io.Writer, tasks []*v1alpha1.Task, now time.Time) error {
	w := tabwriter.NewWriter(out, 0, 8, 3, ' ', 0)
	fmt.Fprintln(w, "NAME\tSTATE\tBUDGET\tGATEWAY\tAGE")

	byName := make(map[string]*v1alpha1.Task, len(tasks))
	for _, t := range tasks {
		byName[t.GetMetadata().GetName()] = t
	}

	children := make(map[string][]*v1alpha1.Task)
	var roots []*v1alpha1.Task
	for _, t := range tasks {
		parent := t.GetSpec().GetParentTask()
		if parent != "" && byName[parent] != nil && parent != t.GetMetadata().GetName() {
			children[parent] = append(children[parent], t)
		} else {
			roots = append(roots, t)
		}
	}
	sortTasksChronological(roots)
	for parent := range children {
		sortTasksChronological(children[parent])
	}

	visited := make(map[string]bool, len(tasks))
	var renderNode func(t *v1alpha1.Task, linePrefix, childPrefix string)
	renderNode = func(t *v1alpha1.Task, linePrefix, childPrefix string) {
		name := t.GetMetadata().GetName()
		if visited[name] {
			return
		}
		visited[name] = true

		gw := t.GetSpec().GetGateway().GetName()
		if gw == "" {
			gw = "none"
		}
		budget := formatBudgetColumn(t.GetSpec().GetBudget(), t.GetStatus().GetBudgetDeadline(), t.GetStatus().GetConditions(), now)
		age := "<unknown>"
		if ct := t.GetMetadata().GetCreateTime(); ct != nil {
			age = formatAge(now.Sub(ct.AsTime()))
		}
		fmt.Fprintf(w, "%s%s\t%s\t%s\t%s\t%s\n",
			linePrefix,
			name,
			v1alpha1.FormatTaskState(t),
			budget,
			gw,
			age,
		)

		kids := children[name]
		for i, kid := range kids {
			last := i == len(kids)-1
			branch, nextPrefix := "├─ ", childPrefix+"│  "
			if last {
				branch, nextPrefix = "└─ ", childPrefix+"   "
			}
			renderNode(kid, childPrefix+branch, nextPrefix)
		}
	}

	byAgent := make(map[string][]*v1alpha1.Task)
	var agentNames []string
	var standalone []*v1alpha1.Task
	for _, r := range roots {
		if ag := r.GetSpec().GetAgent(); ag != "" {
			if _, ok := byAgent[ag]; !ok {
				agentNames = append(agentNames, ag)
			}
			byAgent[ag] = append(byAgent[ag], r)
		} else {
			standalone = append(standalone, r)
		}
	}
	sort.Strings(agentNames)

	for _, ag := range agentNames {
		fmt.Fprintf(w, "agent/%s\t-\t-\t-\t-\n", ag)
		agRoots := byAgent[ag]
		for i, r := range agRoots {
			last := i == len(agRoots)-1
			branch, nextPrefix := "├─ ", "│  "
			if last {
				branch, nextPrefix = "└─ ", "   "
			}
			renderNode(r, branch, nextPrefix)
		}
	}
	for _, r := range standalone {
		renderNode(r, "", "")
	}
	// Render any cyclic tasks defensively so none are hidden.
	for _, t := range tasks {
		if !visited[t.GetMetadata().GetName()] {
			renderNode(t, "", "")
		}
	}
	return w.Flush()
}

func describeTask(out io.Writer, task *v1alpha1.Task) {
	meta := task.GetMetadata()
	st := task.GetStatus()
	spec := task.GetSpec()
	now := time.Now()

	fmt.Fprintf(out, "Name:         %s\n", meta.GetName())
	fmt.Fprintf(out, "Atespace:     %s\n", meta.GetAtespace())
	if uid := meta.GetUid(); uid != "" {
		fmt.Fprintf(out, "UID:          %s\n", uid)
	}
	if labels := formatLabelsLine(meta.GetLabels()); labels != "" {
		fmt.Fprintf(out, "Labels:       %s\n", labels)
	}
	fmt.Fprintf(out, "State:        %s\n", v1alpha1.FormatTaskState(task))
	fmt.Fprintf(out, "Actor:        %s\n", st.GetActor())
	actorUID := st.GetActorUid()
	if actorUID == "" {
		actorUID = "<none>"
	}
	fmt.Fprintf(out, "Actor UID:    %s\n", actorUID)
	if tpl := st.GetAteTemplate(); tpl.GetName() != "" {
		if tpl.GetAtespace() != "" {
			fmt.Fprintf(out, "Template:     %s/%s\n", tpl.GetAtespace(), tpl.GetName())
		} else {
			fmt.Fprintf(out, "Template:     %s\n", tpl.GetName())
		}
	}

	if spec != nil {
		if agent := spec.GetAgent(); agent != "" {
			fmt.Fprintf(out, "Agent:        %s\n", agent)
		}
		if parent := spec.GetParentTask(); parent != "" {
			fmt.Fprintf(out, "Parent Task:  %s\n", parent)
		}
		if sid := spec.GetSessionId(); sid != "" {
			fmt.Fprintf(out, "Session ID:   %s\n", sid)
		}
		if ref := spec.GetWorkspace(); ref != nil {
			fmt.Fprintf(out, "Workspace:    %s  path=%s\n", ref.GetName(), spec.WorkspacePath())
		}
		if gw := spec.GetGateway().GetName(); gw != "" {
			fmt.Fprintf(out, "Gateway:      %s\n", gw)
		} else if spec.GetAgent() != "" {
			fmt.Fprintln(out, "Gateway:      none (default-deny)")
		}
		describeWorkspaceProfile(out, spec.GetProfile())
		if cmds := spec.GetCommands(); len(cmds) > 0 {
			fmt.Fprintf(out, "Commands:     %v\n", cmds)
		}
		if goal := spec.GetGoal().GetText(); goal != "" {
			fmt.Fprintf(out, "Goal:         %s\n", goal)
		}
		if config := spec.GetConfig().AsMap(); len(config) > 0 {
			if cfgYAML, err := yaml.Marshal(config); err == nil {
				fmt.Fprintln(out, "Config:")
				for _, line := range strings.Split(strings.TrimRight(string(cfgYAML), "\n"), "\n") {
					fmt.Fprintf(out, "  %s\n", line)
				}
			}
		}
	}

	if spec.GetBudget().GetMaxWallClock() != nil || st.GetBudgetDeadline() != nil {
		fmt.Fprintln(out, "Budget:")
		if mwc := spec.GetBudget().GetMaxWallClock(); mwc != nil {
			fmt.Fprintf(out, "  Max Wall Clock: %s\n", formatCompactDuration(mwc.AsDuration()))
		}
		if dl := formatDeadline(st.GetBudgetDeadline(), st.GetConditions(), now); dl != "" {
			fmt.Fprintf(out, "  Deadline:       %s\n", dl)
		}
	}

	if conditions := st.GetConditions(); len(conditions) > 0 {
		fmt.Fprintln(out, "\nConditions:")
		w := tabwriter.NewWriter(out, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "  TYPE\tSTATUS\tREASON\tMESSAGE")
		for _, c := range conditions {
			fmt.Fprintf(w, "  %s\t%s\t%s\t%s\n", c.GetType(), c.GetStatus(), c.GetReason(), c.GetMessage())
		}
		_ = w.Flush()
	}
}
