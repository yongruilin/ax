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
	"errors"
	"fmt"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/protobuf/encoding/protojson"
	"gopkg.in/yaml.v3"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func ValidateCreateAgentRequest(ctx context.Context, req *v1alpha1.CreateAgentRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath("agent"), "agent is required")}
	}
	op := operation.Operation{Type: operation.Create}
	errs := Validate_CreateAgentRequest(ctx, op, nil, req, nil)
	errs = append(errs, toErrorList(field.NewPath("agent"), validateAgent(req.Agent))...)
	return errs
}

func ValidateGetAgentRequest(ctx context.Context, req *v1alpha1.GetAgentRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath(""), "request is required")}
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_GetAgentRequest(ctx, op, nil, req, nil)
}

func ValidateListAgentsRequest(_ context.Context, req *v1alpha1.ListAgentsRequest) field.ErrorList {
	if req == nil {
		return nil
	}
	var errs field.ErrorList
	if ns := req.GetAtespace(); ns != "" && ns != "*" {
		if err := ValidateName(ns); err != nil {
			errs = append(errs, field.Invalid(field.NewPath("atespace"), ns, err.Error()))
		}
	}
	if req.GetPageSize() < 0 {
		errs = append(errs, field.Invalid(field.NewPath("pageSize"), req.GetPageSize(), "must not be negative"))
	}
	return errs
}

func ValidateSuspendAgentRequest(ctx context.Context, req *v1alpha1.SuspendAgentRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath(""), "request is required")}
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_SuspendAgentRequest(ctx, op, nil, req, nil)
}

func ValidateResumeAgentRequest(ctx context.Context, req *v1alpha1.ResumeAgentRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath(""), "request is required")}
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_ResumeAgentRequest(ctx, op, nil, req, nil)
}

func ValidateDeleteAgentRequest(ctx context.Context, req *v1alpha1.DeleteAgentRequest) field.ErrorList {
	if req == nil {
		return field.ErrorList{field.Required(field.NewPath(""), "request is required")}
	}
	op := operation.Operation{Type: operation.Create}
	return Validate_DeleteAgentRequest(ctx, op, nil, req, nil)
}

func validateAgent(a *v1alpha1.Agent) error {
	if a == nil {
		return nil // generated validation flags it
	}
	if err := validateLabels("metadata.labels", a.GetMetadata().GetLabels()); err != nil {
		return err
	}
	spec := a.GetSpec()
	if spec == nil {
		return nil
	}
	if err := validateWorkspaceRef("spec.workspace", spec.GetWorkspace()); err != nil {
		return err
	}
	if err := validateGatewayRef("spec.gateway", spec.GetGateway()); err != nil {
		return err
	}
	if err := validateProfile("spec.workerProfile", spec.GetWorkerProfile()); err != nil {
		return err
	}
	if err := validateBudget("spec.budget", spec.GetBudget(), true); err != nil {
		return err
	}
	if orch := spec.GetOrchestrator(); orch != nil {
		if err := validateOrchestrator(orch); err != nil {
			return err
		}
	}
	return nil
}

func validateOrchestrator(orch *v1alpha1.AgentOrchestratorSpec) error {
	if err := validateProfile("spec.orchestrator.profile", orch.GetProfile()); err != nil {
		return err
	}
	if !ProfileNamesImage(orch.GetProfile()) {
		return errors.New("spec.orchestrator.profile: image or ateTemplate.name is required")
	}
	if err := validateGatewayRef("spec.orchestrator.gateway", orch.GetGateway()); err != nil {
		return err
	}
	for i, e := range orch.GetEnv() {
		if e.GetName() == "" {
			return fmt.Errorf("spec.orchestrator.env[%d].name: must not be empty", i)
		}
		if len(e.GetValue()) > MaxEnvValueSize {
			return fmt.Errorf("spec.orchestrator.env[%d].value: %d bytes exceeds the limit of %d bytes", i, len(e.GetValue()), MaxEnvValueSize)
		}
	}
	if cfg := orch.GetConfig(); cfg != nil {
		data, err := protojson.Marshal(cfg)
		if err != nil {
			return fmt.Errorf("spec.orchestrator.config: %w", err)
		}
		if len(data) > MaxTaskConfigSize {
			return fmt.Errorf("spec.orchestrator.config: %d bytes exceeds the limit of %d bytes", len(data), MaxTaskConfigSize)
		}
	}
	// Check that the orchestrator launch spec fits within MaxTaskYAMLSize.
	synth := &v1alpha1.Task{
		Spec: &v1alpha1.TaskSpec{
			Profile:  orch.GetProfile(),
			Commands: orch.GetCommands(),
			Env:      orch.GetEnv(),
			Goal:     orch.GetGoal(),
			Config:   orch.GetConfig(),
		},
	}
	data, err := yaml.Marshal(synth)
	if err != nil {
		return fmt.Errorf("encoding spec.orchestrator: %w", err)
	}
	if len(data) > MaxTaskYAMLSize {
		return fmt.Errorf("spec.orchestrator: encoded launch configuration is %d bytes, which exceeds the limit of %d bytes", len(data), MaxTaskYAMLSize)
	}
	return nil
}
