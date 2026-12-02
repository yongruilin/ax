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
	"slices"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
)

func formatBudgetTarget(t *v1alpha1.BudgetTarget) string {
	if tt := t.GetTask(); tt != nil {
		return "task/" + tt.GetName()
	}
	if st := t.GetSession(); st != nil {
		return "session/" + st.GetId()
	}
	return "<none>"
}

func formatDurationPB(d *durationpb.Duration, fallback string) string {
	if d == nil {
		return fallback
	}
	return d.AsDuration().Truncate(time.Millisecond).String()
}

func formatBudgetUsedLimit(b *v1alpha1.Budget) string {
	used := formatDurationPB(b.GetStatus().GetUsage().GetActiveDuration(), "0s")
	limit := formatDurationPB(b.GetSpec().GetLimits().GetActiveDuration(), "-")
	return fmt.Sprintf("%s / %s", used, limit)
}

func formatWarnAtPercent(pcts []int32) string {
	if len(pcts) == 0 {
		return ""
	}
	sorted := slices.Clone(pcts)
	slices.Sort(sorted)
	parts := make([]string, len(sorted))
	for i, p := range sorted {
		parts[i] = fmt.Sprintf("%d%%", p)
	}
	return strings.Join(parts, ", ")
}

func printBudgetRow(w io.Writer, b *v1alpha1.Budget) {
	age := "<unknown>"
	if ct := b.GetMetadata().GetCreateTime(); ct != nil {
		age = formatAge(time.Since(ct.AsTime()))
	}
	fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
		b.GetMetadata().GetName(),
		b.GetMetadata().GetAtespace(),
		formatBudgetTarget(b.GetSpec().GetTarget()),
		v1alpha1.EffectiveBudgetAction(b),
		v1alpha1.FormatBudgetState(b),
		formatBudgetUsedLimit(b),
		age,
	)
}

func describeBudget(out io.Writer, b *v1alpha1.Budget) {
	meta := b.GetMetadata()
	spec := b.GetSpec()
	st := b.GetStatus()

	fmt.Fprintf(out, "Name:         %s\n", meta.GetName())
	fmt.Fprintf(out, "Atespace:     %s\n", meta.GetAtespace())
	if uid := meta.GetUid(); uid != "" {
		fmt.Fprintf(out, "UID:          %s\n", uid)
	}
	fmt.Fprintf(out, "State:        %s\n", v1alpha1.FormatBudgetState(b))
	fmt.Fprintf(out, "Action:       %s\n", v1alpha1.EffectiveBudgetAction(b))
	if warnStr := formatWarnAtPercent(spec.GetWarnAtPercent()); warnStr != "" {
		fmt.Fprintf(out, "Warn At:      %s\n", warnStr)
	}
	if ver := st.GetVersion(); ver > 0 {
		fmt.Fprintf(out, "Version:      %d\n", ver)
	}
	fmt.Fprintf(out, "Target:       %s\n", formatBudgetTarget(spec.GetTarget()))
	targetUID := st.GetTargetUid()
	if targetUID == "" {
		targetUID = "<pending>"
	}
	fmt.Fprintf(out, "Target UID:   %s\n", targetUID)

	if lim := spec.GetLimits().GetActiveDuration(); lim != nil {
		fmt.Fprintln(out, "Limits:")
		fmt.Fprintf(out, "  Active Duration: %s\n", formatDurationPB(lim, "-"))
	}
	fmt.Fprintln(out, "Usage:")
	fmt.Fprintf(out, "  Active Duration: %s (%s)\n",
		formatDurationPB(st.GetUsage().GetActiveDuration(), "0s"),
		formatBudgetUsedLimit(b),
	)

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
