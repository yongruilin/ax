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
	"maps"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

func printBudgetRow(w io.Writer, b *v1alpha1.Budget) {
	age := "<unknown>"
	if ct := b.GetMetadata().GetCreateTime(); ct != nil {
		age = formatAge(time.Since(ct.AsTime()))
	}
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n",
		b.GetMetadata().GetName(),
		b.GetMetadata().GetAtespace(),
		v1alpha1.FormatBudgetState(b),
		formatBudgetUsageLimits(b),
		age,
	)
}

func formatBudgetUsageLimits(b *v1alpha1.Budget) string {
	limits := b.GetSpec().GetLimits()
	if len(limits) == 0 {
		return "-"
	}
	usage := b.GetStatus().GetUsage()
	parts := make([]string, 0, len(limits))
	for _, k := range slices.Sorted(maps.Keys(limits)) {
		parts = append(parts, fmt.Sprintf("%s=%d/%d", k, usage[k], limits[k]))
	}
	return strings.Join(parts, ", ")
}

func describeBudget(out io.Writer, b *v1alpha1.Budget) {
	meta := b.GetMetadata()
	st := b.GetStatus()
	limits := b.GetSpec().GetLimits()
	usage := st.GetUsage()

	fmt.Fprintf(out, "Name:         %s\n", meta.GetName())
	fmt.Fprintf(out, "Atespace:     %s\n", meta.GetAtespace())
	if uid := meta.GetUid(); uid != "" {
		fmt.Fprintf(out, "UID:          %s\n", uid)
	}
	fmt.Fprintf(out, "State:        %s\n", v1alpha1.FormatBudgetState(b))
	if msg := st.GetMessage(); msg != "" {
		fmt.Fprintf(out, "Message:      %s\n", msg)
	}

	units := map[string]bool{}
	for k := range limits {
		units[k] = true
	}
	for k := range usage {
		units[k] = true
	}
	if len(units) > 0 {
		fmt.Fprintln(out, "\nLimits & Usage:")
		w := tabwriter.NewWriter(out, 0, 8, 2, ' ', 0)
		fmt.Fprintln(w, "  UNIT\tUSAGE\tLIMIT\tSTATUS")
		for _, u := range slices.Sorted(maps.Keys(units)) {
			used := usage[u]
			limit, rowStatus := "-", "-"
			if lim, ok := limits[u]; ok {
				limit = strconv.FormatInt(lim, 10)
				rowStatus = "OK"
				if used >= lim {
					rowStatus = "EXHAUSTED"
				}
			}
			fmt.Fprintf(w, "  %s\t%d\t%s\t%s\n", u, used, limit, rowStatus)
		}
		_ = w.Flush()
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

// describeTaskUsage prints what a task that binds budgets has used, as `ax
// describe task` shows it.
func describeTaskUsage(out io.Writer, tu *v1alpha1.TaskUsage) {
	fmt.Fprintln(out, "\nUsage:")
	usage := tu.GetUsage()
	if len(usage) == 0 {
		fmt.Fprintln(out, "  <none recorded>")
		return
	}
	w := tabwriter.NewWriter(out, 0, 8, 2, ' ', 0)
	fmt.Fprintln(w, "  UNIT\tUSAGE")
	for _, u := range slices.Sorted(maps.Keys(usage)) {
		fmt.Fprintf(w, "  %s\t%d\n", u, usage[u])
	}
	_ = w.Flush()
}

// sshTaskNotRunningError is the error of `ax ssh` to a task that is not
// running. For a task that an exhausted Budget suspended, it says so and how to
// continue.
func sshTaskNotRunningError(taskName string, task *v1alpha1.Task) error {
	state := v1alpha1.FormatTaskState(task)
	for _, c := range task.GetStatus().GetConditions() {
		if c.GetType() != v1alpha1.ConditionBudgetSatisfied || c.GetStatus() != "False" {
			continue
		}
		budget := "<budget>"
		if refs := task.GetSpec().GetBudgets(); len(refs) > 0 {
			budget = refs[0].GetName()
		}
		return fmt.Errorf("task %q is in state %q because a budget is exhausted: %s\nHint: see 'ax describe budget %s', raise its limits with 'ax apply -f', then run 'ax resume task %s'",
			taskName, state, strings.TrimSpace(c.GetMessage()), budget, taskName)
	}
	return fmt.Errorf("task %q is in state %q (must be Running to ssh)", taskName, state)
}
