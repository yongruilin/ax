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

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Server implements v1alpha1.UsageServiceServer by validating requests via
// apivalidation and delegating to a Collector.
type Server struct {
	v1alpha1.UnimplementedUsageServiceServer
	collector Collector
}

var _ v1alpha1.UsageServiceServer = (*Server)(nil)

// NewServer creates a UsageService gRPC server backed by collector.
func NewServer(collector Collector) *Server {
	if collector == nil {
		panic("usage: NewServer requires a non-nil Collector")
	}
	return &Server{collector: collector}
}

// GetUsage validates req and returns active-duration telemetry for a single key.
func (s *Server) GetUsage(ctx context.Context, req *v1alpha1.GetUsageRequest) (*v1alpha1.GetUsageResponse, error) {
	if errs := apivalidation.ValidateGetUsageRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	rec, err := s.collector.GetUsage(ctx, req.GetKey())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Errorf(codes.Internal, "getting usage: %v", err)
	}
	return &v1alpha1.GetUsageResponse{Usage: rec}, nil
}

// BatchGetUsage validates req and returns active-duration telemetry for a batch of keys.
func (s *Server) BatchGetUsage(ctx context.Context, req *v1alpha1.BatchGetUsageRequest) (*v1alpha1.BatchGetUsageResponse, error) {
	if errs := apivalidation.ValidateBatchGetUsageRequest(ctx, req); len(errs) > 0 {
		return nil, status.Error(codes.InvalidArgument, errs.ToAggregate().Error())
	}
	recs, err := s.collector.BatchGetUsage(ctx, req.GetKeys())
	if err != nil {
		if _, ok := status.FromError(err); ok {
			return nil, err
		}
		return nil, status.Errorf(codes.Internal, "batch getting usage: %v", err)
	}
	return &v1alpha1.BatchGetUsageResponse{Usages: recs}, nil
}
