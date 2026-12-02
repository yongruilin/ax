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

// Package usage provides the UsageCollector seam and UsageService gRPC server
// for policy-agnostic active-duration usage telemetry.
package usage

import (
	"context"

	"github.com/google/ax/pkg/apis/v1alpha1"
)

// DimensionActiveDuration is the low-cardinality budget/usage dimension name
// for active execution duration limits.
const DimensionActiveDuration = "active_duration"

// Collector reads policy-agnostic active-duration usage telemetry for actors
// and sessions, regardless of whether any Budget is attached.
type Collector interface {
	GetUsage(ctx context.Context, key *v1alpha1.UsageKey) (*v1alpha1.UsageRecord, error)
	BatchGetUsage(ctx context.Context, keys []*v1alpha1.UsageKey) ([]*v1alpha1.UsageRecord, error)
	// SupportsDimension reports whether this collector can measure the named
	// budget limit dimension (for example DimensionActiveDuration). CreateBudget
	// and UpdateBudget fail fast with FailedPrecondition when false.
	SupportsDimension(dimension string) bool
}
