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
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func validBudget() *v1alpha1.Budget {
	return &v1alpha1.Budget{
		ApiVersion: v1alpha1.APIVersion,
		Kind:       v1alpha1.KindBudget,
		Metadata:   &v1alpha1.ObjectMeta{Name: "budget-1", Atespace: "default"},
		Spec: &v1alpha1.BudgetSpec{
			Target: &v1alpha1.BudgetTarget{
				Task: &v1alpha1.TaskTarget{Name: "task-1"},
			},
			Limits: &v1alpha1.BudgetLimits{
				ActiveDuration: durationpb.New(10 * time.Minute),
			},
		},
	}
}

func TestValidateCreateBudgetRequest(t *testing.T) {
	root := field.NewPath("budget")

	withTarget := func(target *v1alpha1.BudgetTarget) *v1alpha1.CreateBudgetRequest {
		b := validBudget()
		b.Spec.Target = target
		return &v1alpha1.CreateBudgetRequest{Budget: b}
	}
	withLimits := func(limits *v1alpha1.BudgetLimits) *v1alpha1.CreateBudgetRequest {
		b := validBudget()
		b.Spec.Limits = limits
		return &v1alpha1.CreateBudgetRequest{Budget: b}
	}
	withWarnAt := func(pcts ...int32) *v1alpha1.CreateBudgetRequest {
		b := validBudget()
		b.Spec.WarnAtPercent = pcts
		return &v1alpha1.CreateBudgetRequest{Budget: b}
	}
	withAction := func(action string) *v1alpha1.CreateBudgetRequest {
		b := validBudget()
		b.Spec.Action = action
		return &v1alpha1.CreateBudgetRequest{Budget: b}
	}

	tests := []struct {
		name string
		req  *v1alpha1.CreateBudgetRequest
		want field.ErrorList
	}{
		{
			name: "valid task budget",
			req:  &v1alpha1.CreateBudgetRequest{Budget: validBudget()},
		},
		{
			name: "valid zero duration (revoked budget)",
			req:  withLimits(&v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(0)}),
		},
		{
			name: "valid max duration 8760h",
			req:  withLimits(&v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(8760 * time.Hour)}),
		},
		{
			name: "valid session target in schema",
			req:  withTarget(&v1alpha1.BudgetTarget{Session: &v1alpha1.SessionTarget{Id: "sess-123"}}),
		},
		{
			name: "nil request",
			req:  nil,
			want: field.ErrorList{field.Required(root, "")},
		},
		{
			name: "missing budget",
			req:  &v1alpha1.CreateBudgetRequest{},
			want: field.ErrorList{field.Required(root, "")},
		},
		{
			name: "missing metadata and spec",
			req:  &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{}},
			want: field.ErrorList{
				field.Required(root.Child("metadata"), ""),
				field.Required(root.Child("spec"), ""),
			},
		},
		{
			name: "missing target and limits",
			req: &v1alpha1.CreateBudgetRequest{Budget: &v1alpha1.Budget{
				Metadata: &v1alpha1.ObjectMeta{Name: "b1"},
				Spec:     &v1alpha1.BudgetSpec{},
			}},
			want: field.ErrorList{
				field.Required(root.Child("spec", "target"), ""),
				field.Required(root.Child("spec", "limits"), ""),
			},
		},
		{
			name: "empty target union",
			req:  withTarget(&v1alpha1.BudgetTarget{}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "target"), nil, "").WithOrigin("union")},
		},
		{
			name: "both target union members set",
			req: withTarget(&v1alpha1.BudgetTarget{
				Task:    &v1alpha1.TaskTarget{Name: "task-1"},
				Session: &v1alpha1.SessionTarget{Id: "sess-1"},
			}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "target"), nil, "").WithOrigin("union")},
		},
		{
			name: "task target missing name",
			req:  withTarget(&v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{}}),
			want: field.ErrorList{field.Required(root.Child("spec", "target", "task", "name"), "")},
		},
		{
			name: "task target invalid short name",
			req:  withTarget(&v1alpha1.BudgetTarget{Task: &v1alpha1.TaskTarget{Name: "Bad_Task"}}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "target", "task", "name"), nil, "").WithOrigin("format=k8s-short-name")},
		},
		{
			name: "session target missing id",
			req:  withTarget(&v1alpha1.BudgetTarget{Session: &v1alpha1.SessionTarget{}}),
			want: field.ErrorList{field.Required(root.Child("spec", "target", "session", "id"), "")},
		},
		{
			name: "empty limits",
			req:  withLimits(&v1alpha1.BudgetLimits{}),
			want: field.ErrorList{field.Required(root.Child("spec", "limits", "active_duration"), "")},
		},
		{
			name: "negative active_duration",
			req:  withLimits(&v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(-1 * time.Second)}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "limits", "active_duration"), nil, "")},
		},
		{
			name: "active_duration exceeds 8760h",
			req:  withLimits(&v1alpha1.BudgetLimits{ActiveDuration: durationpb.New(8760*time.Hour + time.Nanosecond)}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "limits", "active_duration"), nil, "")},
		},
		{
			name: "active_duration invalid protobuf nanos",
			req:  withLimits(&v1alpha1.BudgetLimits{ActiveDuration: &durationpb.Duration{Seconds: 10, Nanos: -5}}),
			want: field.ErrorList{field.Invalid(root.Child("spec", "limits", "active_duration"), nil, "")},
		},
		{
			name: "valid warn_at_percent single",
			req:  withWarnAt(80),
		},
		{
			name: "valid warn_at_percent bounds and unsorted",
			req:  withWarnAt(99, 50, 1),
		},
		{
			name: "valid warn_at_percent max 10 items",
			req:  withWarnAt(10, 20, 30, 40, 50, 60, 70, 80, 90, 95),
		},
		{
			name: "warn_at_percent exceeds 10 items",
			req:  withWarnAt(5, 10, 20, 30, 40, 50, 60, 70, 80, 90, 95),
			want: field.ErrorList{field.TooMany(root.Child("spec", "warn_at_percent"), 11, 10).WithOrigin("maxItems")},
		},
		{
			name: "warn_at_percent out of range zero and 100",
			req:  withWarnAt(0, 100),
			want: field.ErrorList{
				field.Invalid(root.Child("spec", "warn_at_percent").Index(0), nil, ""),
				field.Invalid(root.Child("spec", "warn_at_percent").Index(1), nil, ""),
			},
		},
		{
			name: "warn_at_percent negative",
			req:  withWarnAt(-5),
			want: field.ErrorList{field.Invalid(root.Child("spec", "warn_at_percent").Index(0), nil, "")},
		},
		{
			name: "warn_at_percent duplicates rejected",
			req:  withWarnAt(80, 50, 80),
			want: field.ErrorList{field.Duplicate(root.Child("spec", "warn_at_percent").Index(2), nil)},
		},
		{
			name: "valid action omitted",
			req:  withAction(""),
		},
		{
			name: "valid action Suspend",
			req:  withAction(v1alpha1.BudgetActionSuspend),
		},
		{
			name: "valid action WarnOnly",
			req:  withAction(v1alpha1.BudgetActionWarnOnly),
		},
		{
			name: "invalid action unsupported value",
			req:  withAction("Kill"),
			want: field.ErrorList{field.NotSupported(root.Child("spec", "action"), "Kill", []string{v1alpha1.BudgetActionSuspend, v1alpha1.BudgetActionWarnOnly})},
		},
		{
			name: "invalid action case sensitive",
			req:  withAction("suspend"),
			want: field.ErrorList{field.NotSupported(root.Child("spec", "action"), "suspend", []string{v1alpha1.BudgetActionSuspend, v1alpha1.BudgetActionWarnOnly})},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateCreateBudgetRequest(context.Background(), tt.req), tt.want)
		})
	}
}

func TestValidateUpdateBudgetRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *v1alpha1.UpdateBudgetRequest
		want field.ErrorList
	}{
		{
			name: "valid unconditional",
			req:  &v1alpha1.UpdateBudgetRequest{Budget: validBudget()},
		},
		{
			name: "valid CAS expected_version",
			req:  &v1alpha1.UpdateBudgetRequest{Budget: validBudget(), ExpectedVersion: 3},
		},
		{
			name: "nil request",
			req:  nil,
			want: field.ErrorList{field.Required(field.NewPath("budget"), "")},
		},
		{
			name: "missing budget",
			req:  &v1alpha1.UpdateBudgetRequest{},
			want: field.ErrorList{field.Required(field.NewPath("budget"), "")},
		},
		{
			name: "negative expected_version",
			req:  &v1alpha1.UpdateBudgetRequest{Budget: validBudget(), ExpectedVersion: -1},
			want: field.ErrorList{field.Invalid(field.NewPath("expected_version"), nil, "").WithOrigin("minimum")},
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
		{name: "nil", req: nil},
		{name: "zero page size", req: &v1alpha1.ListBudgetsRequest{}},
		{name: "positive page size", req: &v1alpha1.ListBudgetsRequest{PageSize: 25}},
		{
			name: "negative page size",
			req:  &v1alpha1.ListBudgetsRequest{PageSize: -1},
			want: field.ErrorList{field.Invalid(field.NewPath("page_size"), nil, "").WithOrigin("minimum")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, apivalidation.ValidateListBudgetsRequest(context.Background(), tt.req), tt.want)
		})
	}
}
