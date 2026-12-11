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

package budget

import (
	"context"
	"log/slog"
	"slices"
	"strings"

	"github.com/google/ax/internal/axattr"
	"github.com/google/ax/internal/store"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
)

const meterScope = "github.com/google/ax/internal/budget"

var (
	// EventBudgetExhausted is emitted whenever a Budget transitions to EXHAUSTED.
	EventBudgetExhausted = telemetry.Event{
		Name:     "ax.budget.exhausted",
		Body:     "Budget reached a configured limit and transitioned to EXHAUSTED",
		Severity: otellog.SeverityWarn,
	}

	// EventUnmeteredTask is emitted when a task bound to a Budget runs without
	// an active metering capture path (for example a standalone Task in Phase 1).
	EventUnmeteredTask = telemetry.Event{
		Name:     "ax.budget.unmetered_task",
		Body:     "Task bound to a budget is running without an active metering path",
		Severity: otellog.SeverityWarn,
	}
)

// budgetMetrics holds low-cardinality OpenTelemetry counters for budget
// enforcement. High-cardinality identifiers (atespace, budget name, task name,
// actor UID) MUST NEVER be added as metric labels.
type budgetMetrics struct {
	exhaustions       metric.Int64Counter
	enforcementErrors metric.Int64Counter
}

func newBudgetMetrics() *budgetMetrics {
	m := otel.Meter(meterScope)
	exhaustions, err := m.Int64Counter(
		"ax.budget.exhaustions",
		metric.WithDescription("Total number of budget exhaustion transitions"),
	)
	if err != nil {
		slog.Warn("failed to create ax.budget.exhaustions counter", "error", err)
	}
	enforcementErrors, err := m.Int64Counter(
		"ax.budget.enforcement.errors",
		metric.WithDescription("Total number of budget enforcement and metering errors by stage"),
	)
	if err != nil {
		slog.Warn("failed to create ax.budget.enforcement.errors counter", "error", err)
	}
	return &budgetMetrics{
		exhaustions:       exhaustions,
		enforcementErrors: enforcementErrors,
	}
}

func (m *budgetMetrics) recordExhaustion(ctx context.Context, unit string) {
	if m == nil || m.exhaustions == nil {
		return
	}
	if unit == "" {
		unit = "unknown"
	}
	m.exhaustions.Add(ctx, 1, metric.WithAttributes(attribute.String("unit", unit)))
}

func (m *budgetMetrics) recordEnforcementError(ctx context.Context, stage string) {
	if m == nil || m.enforcementErrors == nil {
		return
	}
	if stage == "" {
		stage = "unknown"
	}
	m.enforcementErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage)))
}

// EmitBudgetExhausted records the structured ax.budget.exhausted OTLP event and
// increments the low-cardinality ax.budget.exhaustions{unit} counter.
func (c *Controller) EmitBudgetExhausted(ctx context.Context, atespace string, b *v1alpha1.Budget, affectedTasks int) {
	atespace = defaultAtespace(atespace)
	unit, used, limit, exhausted := store.EvaluateBudgetLimits(b.GetSpec().GetLimits(), b.GetStatus().GetUsage())
	c.metrics.recordExhaustion(ctx, unit)

	attrs := []slog.Attr{
		slog.String(string(axattr.Atespace), atespace),
		slog.String(string(axattr.BudgetName), b.GetMetadata().GetName()),
		slog.Int("ax.budget.affected_tasks", affectedTasks),
	}
	if uid := b.GetMetadata().GetUid(); uid != "" {
		attrs = append(attrs, slog.String(string(axattr.BudgetUID), uid))
	}
	if exhausted && unit != "" {
		attrs = append(attrs,
			slog.String(string(axattr.BudgetUnit), unit),
			slog.Int64("ax.budget.usage", used),
			slog.Int64("ax.budget.limit", limit),
		)
	}
	if msg := b.GetStatus().GetMessage(); msg != "" {
		attrs = append(attrs, slog.String("ax.budget.message", msg))
	}
	telemetry.Emit(ctx, EventBudgetExhausted, attrs...)
}

// EmitUnmeteredTaskWarning emits the structured ax.budget.unmetered_task OTLP
// warning event when a budgeted task has no active metering source.
func (c *Controller) EmitUnmeteredTaskWarning(ctx context.Context, atespace, taskName, taskUID string, budgetNames []string) {
	atespace = defaultAtespace(atespace)
	sorted := slices.Clone(budgetNames)
	slices.Sort(sorted)
	attrs := []slog.Attr{
		slog.String(string(axattr.Atespace), atespace),
		slog.String(string(axattr.TaskName), taskName),
	}
	if taskUID != "" {
		attrs = append(attrs, slog.String(string(axattr.TaskUID), taskUID))
	}
	if len(sorted) > 0 {
		attrs = append(attrs, slog.String("ax.budget.names", strings.Join(sorted, ",")))
	}
	telemetry.Emit(ctx, EventUnmeteredTask, attrs...)
}
