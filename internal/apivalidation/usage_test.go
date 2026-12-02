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

package apivalidation_test

import (
	"context"
	"testing"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateGetUsageRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *v1alpha1.GetUsageRequest
		want field.ErrorList
	}{
		{
			name: "valid actor_uid",
			req:  &v1alpha1.GetUsageRequest{Key: &v1alpha1.UsageKey{Atespace: "default", ActorUid: "actor-1"}},
		},
		{
			name: "valid session_id without atespace",
			req:  &v1alpha1.GetUsageRequest{Key: &v1alpha1.UsageKey{SessionId: "sess-1"}},
		},
		{
			name: "nil request",
			req:  nil,
			want: field.ErrorList{field.Required(field.NewPath("key"), "")},
		},
		{
			name: "missing key",
			req:  &v1alpha1.GetUsageRequest{},
			want: field.ErrorList{field.Required(field.NewPath("key"), "")},
		},
		{
			name: "empty key union",
			req:  &v1alpha1.GetUsageRequest{Key: &v1alpha1.UsageKey{Atespace: "default"}},
			want: field.ErrorList{field.Invalid(field.NewPath("key"), nil, "").WithOrigin("union")},
		},
		{
			name: "both actor_uid and session_id",
			req:  &v1alpha1.GetUsageRequest{Key: &v1alpha1.UsageKey{ActorUid: "a1", SessionId: "s1"}},
			want: field.ErrorList{field.Invalid(field.NewPath("key"), nil, "").WithOrigin("union")},
		},
		{
			name: "invalid atespace",
			req:  &v1alpha1.GetUsageRequest{Key: &v1alpha1.UsageKey{Atespace: "Bad_Space", ActorUid: "a1"}},
			want: field.ErrorList{field.Invalid(field.NewPath("key", "atespace"), nil, "").WithOrigin("format=k8s-short-name")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateGetUsageRequest(context.Background(), tt.req), tt.want)
		})
	}
}

func TestValidateBatchGetUsageRequest(t *testing.T) {
	tooMany := make([]*v1alpha1.UsageKey, 501)
	for i := range tooMany {
		tooMany[i] = &v1alpha1.UsageKey{ActorUid: "a"}
	}

	tests := []struct {
		name string
		req  *v1alpha1.BatchGetUsageRequest
		want field.ErrorList
	}{
		{
			name: "valid batch",
			req: &v1alpha1.BatchGetUsageRequest{Keys: []*v1alpha1.UsageKey{
				{Atespace: "default", ActorUid: "a1"},
				{SessionId: "s1"},
			}},
		},
		{
			name: "nil request",
			req:  nil,
			want: field.ErrorList{field.Required(field.NewPath("keys"), "")},
		},
		{
			name: "empty keys",
			req:  &v1alpha1.BatchGetUsageRequest{},
			want: field.ErrorList{field.Required(field.NewPath("keys"), "")},
		},
		{
			name: "too many keys",
			req:  &v1alpha1.BatchGetUsageRequest{Keys: tooMany},
			want: field.ErrorList{field.TooMany(field.NewPath("keys"), 501, 500).WithOrigin("maxItems")},
		},
		{
			name: "invalid key element",
			req: &v1alpha1.BatchGetUsageRequest{Keys: []*v1alpha1.UsageKey{
				{ActorUid: "a1"},
				{Atespace: "default"},
			}},
			want: field.ErrorList{field.Invalid(field.NewPath("keys").Index(1), nil, "").WithOrigin("union")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateBatchGetUsageRequest(context.Background(), tt.req), tt.want)
		})
	}
}
