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
	"maps"
	"slices"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateBudgetRequest(ctx context.Context, req *v1alpha1.CreateBudgetRequest) field.ErrorList {
	// Call the generated validation.
	op := operation.Operation{Type: operation.Create}
	return Validate_CreateBudgetRequest(ctx, op, nil, req, nil)
}

func ValidateListBudgetsRequest(ctx context.Context, req *v1alpha1.ListBudgetsRequest) field.ErrorList {
	// Call the generated validation.
	op := operation.Operation{Type: operation.Create}
	return Validate_ListBudgetsRequest(ctx, op, nil, req, nil)
}

func ValidateUpdateBudgetRequest(ctx context.Context, req *v1alpha1.UpdateBudgetRequest) field.ErrorList {
	// Call the generated validation.
	// We model this as a create rather than an update because updates assume
	// the existence of a "current" value, which we do not have. This is
	// validating the request itself.
	op := operation.Operation{Type: operation.Create}
	return Validate_UpdateBudgetRequest(ctx, op, nil, req, nil)
}

// ValidateCustom_BudgetSpec_Limits checks that BudgetSpec.limits has at least
// one entry, every key is a valid well-known or domain-prefixed unit key, and
// every limit value is non-negative. Whether a custom domain-prefixed key is
// configured on an external aggregator backend is checked later at the server
// layer (FailedPrecondition).
func ValidateCustom_BudgetSpec_Limits(_ context.Context, _ operation.Operation, fldPath *field.Path, value, _ map[string]int64) field.ErrorList {
	if len(value) == 0 {
		return field.ErrorList{field.Required(fldPath, "must specify at least one limit")}
	}
	var errs field.ErrorList
	for _, key := range slices.Sorted(maps.Keys(value)) {
		if !v1alpha1.IsValidBudgetUnitKey(key) {
			errs = append(errs, field.Invalid(fldPath.Key(key), key, "must be a well-known unit (tokens, tool_calls) or a domain-prefixed key (e.g. example.com/inference_cost_micros)"))
		}
		if limit := value[key]; limit < 0 {
			errs = append(errs, field.Invalid(fldPath.Key(key), limit, "must be greater than or equal to 0"))
		}
	}
	return errs
}
