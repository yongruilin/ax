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

// Package budget enforces AX Budget limits on Substrate actors via a
// fast expiry loop, a targeted drift reconciler, and an ActorHolder seam.
package budget

import "context"

// HoldReasonBudget is the hold reason passed to ActorHolder when a Budget is
// exhausted (and released on DeleteBudget / permitted ResumeTask).
const HoldReasonBudget = "ax/budget"

// ActorHolder places and releases execution holds on Substrate actors.
//
// Until upstream Agent Substrate ships native Actor Holds (substrate#3066),
// AX wires NoopActorHolder by default while the controller's drift reconciler
// re-suspends any recently-exhausted actor that wakes out-of-band.
type ActorHolder interface {
	Hold(ctx context.Context, atespace, actorName, reason string) error
	Release(ctx context.Context, atespace, actorName, reason string) error
}

// NoopActorHolder is the default ActorHolder implementation prior to native
// Substrate Actor Holds (substrate#3066).
type NoopActorHolder struct{}

var _ ActorHolder = NoopActorHolder{}

// Hold is a no-op until native Substrate Actor Holds are available.
func (NoopActorHolder) Hold(context.Context, string, string, string) error { return nil }

// Release is a no-op until native Substrate Actor Holds are available.
func (NoopActorHolder) Release(context.Context, string, string, string) error { return nil }
