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

package usage

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/ax/internal/store"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

// LocalCollector is the Stage 1 in-process Collector backed directly by
// store.Store's actor_active_windows table. It tracks every task (budgeted or
// unbudgeted) and returns a zero UsageRecord with as_of for unseen keys.
type LocalCollector struct {
	store store.Store
}

var _ Collector = (*LocalCollector)(nil)

// NewLocalCollector creates a LocalCollector reading from s.
func NewLocalCollector(s store.Store) *LocalCollector {
	return &LocalCollector{store: s}
}

// GetUsage returns the active-duration UsageRecord for key.
func (c *LocalCollector) GetUsage(ctx context.Context, key *v1alpha1.UsageKey) (*v1alpha1.UsageRecord, error) {
	if key == nil {
		return nil, errors.New("usage key is required")
	}
	atespace := key.GetAtespace()
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	actorUID := key.GetActorUid()
	sessionID := key.GetSessionId()
	switch {
	case actorUID != "" && sessionID != "":
		return nil, errors.New("usage key must specify only one of actor_uid or session_id")
	case actorUID != "":
		return c.store.GetActorUsage(ctx, atespace, actorUID)
	case sessionID != "":
		return c.store.GetSessionUsage(ctx, atespace, sessionID)
	default:
		return nil, errors.New("usage key must specify actor_uid or session_id")
	}
}

// BatchGetUsage returns UsageRecords matching keys in order.
func (c *LocalCollector) BatchGetUsage(ctx context.Context, keys []*v1alpha1.UsageKey) ([]*v1alpha1.UsageRecord, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	out := make([]*v1alpha1.UsageRecord, 0, len(keys))
	for i, k := range keys {
		rec, err := c.GetUsage(ctx, k)
		if err != nil {
			return nil, fmt.Errorf("keys[%d]: %w", i, err)
		}
		out = append(out, rec)
	}
	return out, nil
}

// SupportsDimension reports that LocalCollector supports active_duration only.
func (c *LocalCollector) SupportsDimension(dimension string) bool {
	return dimension == DimensionActiveDuration
}
