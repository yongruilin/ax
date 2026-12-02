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
	"fmt"

	"github.com/google/ax/internal/telemetry"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// RemoteCollector is the Stage 2 Collector backed by a remote UsageService gRPC
// server (configured via --usage-collector-addr / AX_USAGE_COLLECTOR_ADDR).
type RemoteCollector struct {
	conn      *grpc.ClientConn
	ownedConn bool
	client    v1alpha1.UsageServiceClient
}

var _ Collector = (*RemoteCollector)(nil)

// NewRemoteCollector dials a remote UsageService at addr with OpenTelemetry
// client tracing/metrics enabled via telemetry.ClientStatsHandler. Extra
// dialOpts override defaults (for example custom TLS credentials).
func NewRemoteCollector(addr string, dialOpts ...grpc.DialOption) (*RemoteCollector, error) {
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(telemetry.ClientStatsHandler()),
	}
	opts = append(opts, dialOpts...)
	conn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, fmt.Errorf("dialing usage collector %q: %w", addr, err)
	}
	return &RemoteCollector{
		conn:      conn,
		ownedConn: true,
		client:    v1alpha1.NewUsageServiceClient(conn),
	}, nil
}

// NewRemoteCollectorFromConn wraps an existing gRPC ClientConn without taking
// ownership of its lifecycle.
func NewRemoteCollectorFromConn(conn *grpc.ClientConn) *RemoteCollector {
	return &RemoteCollector{
		conn:   conn,
		client: v1alpha1.NewUsageServiceClient(conn),
	}
}

// Close closes the underlying gRPC connection if owned by this collector.
func (c *RemoteCollector) Close() error {
	if c.ownedConn && c.conn != nil {
		return c.conn.Close()
	}
	return nil
}

// GetUsage calls UsageService.GetUsage.
func (c *RemoteCollector) GetUsage(ctx context.Context, key *v1alpha1.UsageKey) (*v1alpha1.UsageRecord, error) {
	resp, err := c.client.GetUsage(ctx, &v1alpha1.GetUsageRequest{Key: key})
	if err != nil {
		return nil, err
	}
	return resp.GetUsage(), nil
}

// BatchGetUsage calls UsageService.BatchGetUsage.
func (c *RemoteCollector) BatchGetUsage(ctx context.Context, keys []*v1alpha1.UsageKey) ([]*v1alpha1.UsageRecord, error) {
	resp, err := c.client.BatchGetUsage(ctx, &v1alpha1.BatchGetUsageRequest{Keys: keys})
	if err != nil {
		return nil, err
	}
	return resp.GetUsages(), nil
}

// SupportsDimension reports that v0.5 RemoteCollector supports active_duration.
func (c *RemoteCollector) SupportsDimension(dimension string) bool {
	return dimension == DimensionActiveDuration
}
