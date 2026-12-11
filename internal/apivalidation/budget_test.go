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

func TestValidateCreateBudgetRequest(t *testing.T) {
	budget := func(limits map[string]int64) *v1alpha1.CreateBudgetRequest {
		return &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{
			Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"},
			Spec:     &v1alpha1.BudgetSpec{Limits: limits},
		}}
	}
	limitsPath := field.NewPath("budget", "spec", "limits")
	tests := []struct {
		name string
		req  *v1alpha1.CreateBudgetRequest
		want field.ErrorList
	}{
		{name: "valid tokens", req: budget(map[string]int64{v1alpha1.BudgetUnitTokens: 1000000})},
		{name: "valid well-known and custom", req: budget(map[string]int64{
			v1alpha1.BudgetUnitTokens:           1000000,
			v1alpha1.BudgetUnitToolCalls:        200,
			"example.com/inference_cost_micros": 5000000,
		})},
		{name: "valid zero limit", req: budget(map[string]int64{v1alpha1.BudgetUnitTokens: 0})},
		{name: "missing budget", req: &v1alpha1.CreateBudgetRequest{}, want: field.ErrorList{field.Required(field.NewPath("budget"), "")}},
		{
			name: "missing budget.metadata",
			req:  &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{"tokens": 10}}}},
			want: field.ErrorList{field.Required(field.NewPath("budget", "metadata"), "")},
		},
		{
			name: "missing budget.metadata.name",
			req:  &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{Metadata: &v1alpha1.ObjectMeta{}, Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{"tokens": 10}}}},
			want: field.ErrorList{field.Required(field.NewPath("budget", "metadata", "name"), "")},
		},
		{
			name: "invalid budget.metadata.name",
			req:  &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{Metadata: &v1alpha1.ObjectMeta{Name: "Bad_Name"}, Spec: &v1alpha1.BudgetSpec{Limits: map[string]int64{"tokens": 10}}}},
			want: field.ErrorList{field.Invalid(field.NewPath("budget", "metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")},
		},
		{
			name: "missing budget.spec",
			req:  &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"}}},
			want: field.ErrorList{field.Required(field.NewPath("budget", "spec"), "")},
		},
		{name: "nil limits", req: budget(nil), want: field.ErrorList{field.Required(limitsPath, "")}},
		{name: "empty limits", req: budget(map[string]int64{}), want: field.ErrorList{field.Required(limitsPath, "")}},
		{name: "negative tokens", req: budget(map[string]int64{"tokens": -1}), want: field.ErrorList{field.Invalid(limitsPath.Key("tokens"), nil, "")}},
		{name: "negative custom unit", req: budget(map[string]int64{"example.com/inference_cost_micros": -5}), want: field.ErrorList{field.Invalid(limitsPath.Key("example.com/inference_cost_micros"), nil, "")}},
		{name: "unknown unqualified key", req: budget(map[string]int64{"active_seconds": 60}), want: field.ErrorList{field.Invalid(limitsPath.Key("active_seconds"), nil, "")}},
		{name: "empty key", req: budget(map[string]int64{"": 10}), want: field.ErrorList{field.Invalid(limitsPath.Key(""), nil, "")}},
		{name: "domain without dot", req: budget(map[string]int64{"nodot/unit": 10}), want: field.ErrorList{field.Invalid(limitsPath.Key("nodot/unit"), nil, "")}},
		{name: "uppercase domain", req: budget(map[string]int64{"Example.com/unit": 10}), want: field.ErrorList{field.Invalid(limitsPath.Key("Example.com/unit"), nil, "")}},
		{name: "extra slash", req: budget(map[string]int64{"example.com/a/b": 10}), want: field.ErrorList{field.Invalid(limitsPath.Key("example.com/a/b"), nil, "")}},
		{
			name: "malformed key and negative value",
			req:  budget(map[string]int64{"bad": -1}),
			want: field.ErrorList{
				field.Invalid(limitsPath.Key("bad"), nil, ""),
				field.Invalid(limitsPath.Key("bad"), nil, ""),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateCreateBudgetRequest(context.Background(), tt.req), tt.want)
		})
	}
}

func TestValidateUpdateBudgetRequest(t *testing.T) {
	limitsPath := field.NewPath("budget", "spec", "limits")
	tests := []struct {
		name string
		req  *v1alpha1.UpdateBudgetRequest
		want field.ErrorList
	}{
		{
			name: "valid",
			req: &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{
				Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"},
				Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{"tokens": 2000000, "example.com/inference_cost_micros": 0}},
			}},
		},
		{name: "missing budget", req: &v1alpha1.UpdateBudgetRequest{}, want: field.ErrorList{field.Required(field.NewPath("budget"), "")}},
		{
			name: "missing spec",
			req:  &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"}}},
			want: field.ErrorList{field.Required(field.NewPath("budget", "spec"), "")},
		},
		{
			name: "empty limits",
			req: &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{
				Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"},
				Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{}},
			}},
			want: field.ErrorList{field.Required(limitsPath, "")},
		},
		{
			name: "negative limit",
			req: &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{
				Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"},
				Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{"tool_calls": -1}},
			}},
			want: field.ErrorList{field.Invalid(limitsPath.Key("tool_calls"), nil, "")},
		},
		{
			name: "malformed key",
			req: &v1alpha1.UpdateBudgetRequest{Budget: &v1alpha1.Budget{
				Metadata: &v1alpha1.ObjectMeta{Name: "fix-42"},
				Spec:     &v1alpha1.BudgetSpec{Limits: map[string]int64{"bad": 100}},
			}},
			want: field.ErrorList{field.Invalid(limitsPath.Key("bad"), nil, "")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateUpdateBudgetRequest(context.Background(), tt.req), tt.want)
		})
	}
}

func TestValidateListBudgetsRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *v1alpha1.ListBudgetsRequest
		want field.ErrorList
	}{
		{name: "zero page size", req: &v1alpha1.ListBudgetsRequest{}},
		{name: "positive page size", req: &v1alpha1.ListBudgetsRequest{PageSize: 50}},
		{name: "negative page size", req: &v1alpha1.ListBudgetsRequest{PageSize: -1}, want: field.ErrorList{field.Invalid(field.NewPath("page_size"), nil, "").WithOrigin("minimum")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateListBudgetsRequest(context.Background(), tt.req), tt.want)
		})
	}
}
