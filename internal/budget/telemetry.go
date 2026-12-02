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
	"time"

	"github.com/google/ax/internal/axattr"
	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/internal/usage"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
)

const (
	meterScope = "github.com/google/ax/internal/budget"

	// DimensionActiveDuration is the bounded metric/event label value for
	// active_duration budgets.
	DimensionActiveDuration = usage.DimensionActiveDuration
)

// Structured OTLP events emitted by budget enforcement and mutations.
var (
	EventBudgetWarning = telemetry.Event{
		Name:     "ax.budget.warning",
		Body:     "budget warning threshold reached",
		Severity: log.SeverityWarn,
	}
	EventBudgetExhausted = telemetry.Event{
		Name:     "ax.budget.exhausted",
		Body:     "budget exhausted",
		Severity: log.SeverityWarn,
	}
	EventBudgetToppedUp = telemetry.Event{
		Name:     "ax.budget.topped_up",
		Body:     "budget topped up",
		Severity: log.SeverityInfo,
	}
	EventBudgetReSuspendedAfterWake = telemetry.Event{
		Name:     "ax.budget.re_suspended_after_wake",
		Body:     "re-suspended actor that woke while budget exhausted",
		Severity: log.SeverityWarn,
	}
)

// budgetMetrics holds low-cardinality Prometheus/OTel metrics for budget
// enforcement. High-cardinality identity labels (atespace, budget, task, actor)
// MUST NEVER be attached to these instruments.
type budgetMetrics struct {
	warnings          metric.Int64Counter
	exhaustions       metric.Int64Counter
	reSuspends        metric.Int64Counter
	enforcementErrors metric.Int64Counter
	sweepDuration     metric.Float64Histogram
}

func newBudgetMetrics(mp metric.MeterProvider) *budgetMetrics {
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	m := mp.Meter(meterScope)
	warnings, _ := m.Int64Counter(
		"ax.budget.warnings",
		metric.WithDescription("Total number of budget warning thresholds triggered"),
		metric.WithUnit("{warning}"),
	)
	exhaustions, _ := m.Int64Counter(
		"ax.budget.exhaustions",
		metric.WithDescription("Total number of budget exhaustions enforced"),
		metric.WithUnit("{exhaustion}"),
	)
	reSuspends, _ := m.Int64Counter(
		"ax.budget.re_suspends",
		metric.WithDescription("Total number of actors re-suspended after waking while budget exhausted"),
		metric.WithUnit("{re_suspend}"),
	)
	enforcementErrors, _ := m.Int64Counter(
		"ax.budget.enforcement.errors",
		metric.WithDescription("Total number of budget enforcement or reconciliation errors by stage"),
		metric.WithUnit("{error}"),
	)
	sweepDuration, _ := m.Float64Histogram(
		"ax.budget.sweep.duration",
		metric.WithDescription("Duration of budget controller sweeps in seconds"),
		metric.WithUnit("s"),
	)
	return &budgetMetrics{
		warnings:          warnings,
		exhaustions:       exhaustions,
		reSuspends:        reSuspends,
		enforcementErrors: enforcementErrors,
		sweepDuration:     sweepDuration,
	}
}

func (m *budgetMetrics) recordWarning(ctx context.Context, dimension string) {
	if m == nil || m.warnings == nil {
		return
	}
	m.warnings.Add(ctx, 1, metric.WithAttributes(attribute.String("dimension", dimension)))
}

func (m *budgetMetrics) recordExhaustion(ctx context.Context, dimension, action string) {
	if m == nil || m.exhaustions == nil {
		return
	}
	m.exhaustions.Add(ctx, 1, metric.WithAttributes(
		attribute.String("dimension", dimension),
		attribute.String("action", action),
	))
}

func (m *budgetMetrics) recordReSuspend(ctx context.Context, dimension string) {
	if m == nil || m.reSuspends == nil {
		return
	}
	m.reSuspends.Add(ctx, 1, metric.WithAttributes(attribute.String("dimension", dimension)))
}

func (m *budgetMetrics) recordError(ctx context.Context, stage string) {
	if m == nil || m.enforcementErrors == nil {
		return
	}
	m.enforcementErrors.Add(ctx, 1, metric.WithAttributes(attribute.String("stage", stage)))
}

func (m *budgetMetrics) recordSweepDuration(ctx context.Context, loop string, d time.Duration) {
	if m == nil || m.sweepDuration == nil {
		return
	}
	m.sweepDuration.Record(ctx, d.Seconds(), metric.WithAttributes(attribute.String("loop", loop)))
}

func budgetEventAttrs(b *v1alpha1.Budget, actorUID string) []slog.Attr {
	var targetKind, targetName string
	if tt := b.GetSpec().GetTarget().GetTask(); tt != nil {
		targetKind = "task"
		targetName = tt.GetName()
	} else if st := b.GetSpec().GetTarget().GetSession(); st != nil {
		targetKind = "session"
		targetName = st.GetId()
	}
	attrs := []slog.Attr{
		slog.String(string(axattr.Atespace), b.GetMetadata().GetAtespace()),
		slog.String(string(axattr.BudgetName), b.GetMetadata().GetName()),
		slog.String(string(axattr.BudgetUID), b.GetMetadata().GetUid()),
		slog.String(string(axattr.BudgetDimension), DimensionActiveDuration),
		slog.String(string(axattr.BudgetAction), v1alpha1.EffectiveBudgetAction(b)),
		slog.String(string(axattr.BudgetTargetKind), targetKind),
		slog.String(string(axattr.BudgetTargetName), targetName),
		slog.String(string(axattr.BudgetTargetUID), b.GetStatus().GetTargetUid()),
	}
	if actorUID != "" {
		attrs = append(attrs, slog.String(string(axattr.ActorUID), actorUID))
	}
	return attrs
}

func emitBudgetWarning(ctx context.Context, b *v1alpha1.Budget, actorUID string, thresholdPercent int32, limit, usage time.Duration) {
	attrs := append(budgetEventAttrs(b, actorUID),
		slog.Int("threshold_percent", int(thresholdPercent)),
		slog.Int64("limit_ms", limit.Milliseconds()),
		slog.Int64("usage_ms", usage.Milliseconds()),
	)
	telemetry.Emit(ctx, EventBudgetWarning, attrs...)
}

func emitBudgetExhausted(ctx context.Context, b *v1alpha1.Budget, actorUID string, limit, usage time.Duration) {
	attrs := append(budgetEventAttrs(b, actorUID),
		slog.Int64("limit_ms", limit.Milliseconds()),
		slog.Int64("usage_ms", usage.Milliseconds()),
	)
	telemetry.Emit(ctx, EventBudgetExhausted, attrs...)
}

func emitBudgetToppedUp(ctx context.Context, b *v1alpha1.Budget, oldLimit, newLimit, usage time.Duration) {
	attrs := append(budgetEventAttrs(b, ""),
		slog.Int64("old_limit_ms", oldLimit.Milliseconds()),
		slog.Int64("new_limit_ms", newLimit.Milliseconds()),
		slog.Int64("usage_ms", usage.Milliseconds()),
	)
	telemetry.Emit(ctx, EventBudgetToppedUp, attrs...)
}

func emitBudgetReSuspended(ctx context.Context, b *v1alpha1.Budget, actorUID string) {
	telemetry.Emit(ctx, EventBudgetReSuspendedAfterWake, budgetEventAttrs(b, actorUID)...)
}
