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

package apivalidation

import (
	"context"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/types/known/durationpb"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

// MaxBudgetActiveDuration is the maximum active_duration limit allowed on a
// Budget (365 days = 8760h).
const MaxBudgetActiveDuration = 8760 * time.Hour

const maxBudgetActiveDurationSeconds = int64(MaxBudgetActiveDuration / time.Second)

// ValidateCreateBudgetRequest validates a CreateBudgetRequest.
func ValidateCreateBudgetRequest(ctx context.Context, req *v1alpha1.CreateBudgetRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath("budget"), "")}
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_CreateBudgetRequest(ctx, op, nil, req, nil)
}

// ValidateUpdateBudgetRequest validates an UpdateBudgetRequest.
func ValidateUpdateBudgetRequest(ctx context.Context, req *v1alpha1.UpdateBudgetRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath("budget"), "")}
	}
	// Model as Create because this validates the request itself without an
	// authoritative "old" object (matching ValidateUpdateGatewayRequest).
	op := operation.Operation{Type: operation.Create}
	return Validate_UpdateBudgetRequest(ctx, op, nil, req, nil)
}

// ValidateListBudgetsRequest validates a ListBudgetsRequest.
func ValidateListBudgetsRequest(ctx context.Context, req *v1alpha1.ListBudgetsRequest) field.ErrorList {
	if req == nil {
		return nil
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_ListBudgetsRequest(ctx, op, nil, req, nil)
}

// ValidateCustom_BudgetSpec_Limits requires at least one limit field to be set.
func ValidateCustom_BudgetSpec_Limits(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *v1alpha1.BudgetLimits) field.ErrorList {
	if value.GetActiveDuration() == nil {
		return field.ErrorList{field.Required(fldPath.Child("active_duration"), "at least one limit field must be set")}
	}
	return nil
}

// ValidateCustom_BudgetSpec_WarnAtPercent validates that each warning threshold
// percentage is in [1, 99] and contains no duplicates.
func ValidateCustom_BudgetSpec_WarnAtPercent(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ []int32) field.ErrorList {
	var errs field.ErrorList
	seen := make(map[int32]struct{}, len(value))
	for i, p := range value {
		if p < 1 || p > 99 {
			errs = append(errs, field.Invalid(fldPath.Index(i), p, "must be between 1 and 99"))
			continue
		}
		if _, dup := seen[p]; dup {
			errs = append(errs, field.Duplicate(fldPath.Index(i), p))
			continue
		}
		seen[p] = struct{}{}
	}
	return errs
}

// ValidateCustom_BudgetSpec_Action validates that spec.action is empty (default
// "Suspend"), "Suspend", or "WarnOnly".
func ValidateCustom_BudgetSpec_Action(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *string) field.ErrorList {
	if value == nil || *value == "" {
		return nil
	}
	switch *value {
	case v1alpha1.BudgetActionSuspend, v1alpha1.BudgetActionWarnOnly:
		return nil
	default:
		return field.ErrorList{field.NotSupported(fldPath, *value, []string{
			v1alpha1.BudgetActionSuspend,
			v1alpha1.BudgetActionWarnOnly,
		})}
	}
}

// ValidateCustom_BudgetLimits_ActiveDuration validates that active_duration is
// a valid protobuf Duration in [0s, 8760h]. 0s is valid (revoked/zero budget).
func ValidateCustom_BudgetLimits_ActiveDuration(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ *durationpb.Duration) field.ErrorList {
	if err := value.CheckValid(); err != nil {
		return field.ErrorList{field.Invalid(fldPath, field.OmitValueType{}, err.Error())}
	}
	if value.GetSeconds() < 0 || value.GetNanos() < 0 {
		return field.ErrorList{field.Invalid(fldPath, value.AsDuration().String(), "must be greater than or equal to 0s")}
	}
	if value.GetSeconds() > maxBudgetActiveDurationSeconds || (value.GetSeconds() == maxBudgetActiveDurationSeconds && value.GetNanos() > 0) {
		return field.ErrorList{field.Invalid(fldPath, value.AsDuration().String(), "must be at most 8760h")}
	}
	return nil
}
