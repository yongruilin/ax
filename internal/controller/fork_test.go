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

package controller_test

import (
	"strings"
	"testing"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/internal/controller"
	"github.com/google/ax/internal/substrate/substratetest"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestForkTagName_RFC1123Safe(t *testing.T) {
	name := controller.ForkTagName("12345678-1234-1234-1234-123456789abc")
	if !strings.HasPrefix(name, controller.ForkTagPrefix) {
		t.Fatalf("ForkTagName = %q, want prefix %q", name, controller.ForkTagPrefix)
	}
	if len(name) != 24 {
		t.Fatalf("len(ForkTagName) = %d (%q), want 24", len(name), name)
	}
	if err := apivalidation.ValidateName(name); err != nil {
		t.Fatalf("ForkTagName %q invalid: %v", name, err)
	}
}

func TestTaskManager_ForkZeroEgressAndNarrowedGateway(t *testing.T) {
	ctx := t.Context()
	sub := substratetest.NewServer(t)
	tm := controller.NewTaskManager(sub.Client())

	srcGW := &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "setup-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{
			Egress: []*ateapipb.EgressRule{{Https: &ateapipb.HttpsRule{Hostnames: []string{"github.com"}}}},
		},
	}
	src := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "src-task", Atespace: "default", Uid: "uid-src"},
		Spec: &v1alpha1.TaskSpec{
			Profile: &v1alpha1.Profile{Image: "ghcr.io/org/dev@sha256:aaa"},
			Gateway: &v1alpha1.GatewayRef{Name: "setup-gw"},
		},
	}
	if err := tm.Suspend(ctx, src, nil, srcGW); err != nil {
		t.Fatalf("Suspend source: %v", err)
	}

	// Fork while source is already suspended -> zero egress (dst.Spec.Gateway == nil).
	dstZero := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "verify-fork", Atespace: "default", Uid: "uid-zero"},
		Spec: &v1alpha1.TaskSpec{
			Profile:  src.Spec.Profile,
			Commands: []string{"go", "test", "./..."},
		},
	}
	tagZero, err := tm.Fork(ctx, src, dstZero, nil)
	if err != nil {
		t.Fatalf("Fork(zero-egress): %v", err)
	}
	if _, ok := sub.Tag("default", tagZero); !ok {
		t.Fatalf("expected fork tag %q to exist on Substrate", tagZero)
	}
	forkedActor, ok := sub.Actor("default", "verify-fork")
	if !ok {
		t.Fatal("expected forked actor verify-fork to exist")
	}
	if forkedActor.GetSourceTag().GetName() != tagZero {
		t.Errorf("forked actor source_tag = %q, want %q", forkedActor.GetSourceTag().GetName(), tagZero)
	}
	if _, hasPolicy := sub.EgressPolicy("default", "verify-fork"); hasPolicy {
		t.Fatal("expected zero-egress forked actor to have NO EgressPolicy")
	}

	// Fork while source is RUNNING -> suspends source first, binds narrowed gateway.
	if _, _, err := sub.Client().ResumeActor(ctx, "default", "src-task"); err != nil {
		t.Fatal(err)
	}
	narrowGW := &v1alpha1.Gateway{
		Metadata: &v1alpha1.ObjectMeta{Name: "narrow-gw", Atespace: "default"},
		Spec: &v1alpha1.GatewaySpec{
			Egress: []*ateapipb.EgressRule{{Https: &ateapipb.HttpsRule{Hostnames: []string{"api.example.com"}}}},
		},
	}
	dstNarrow := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "narrow-fork", Atespace: "default", Uid: "uid-narrow"},
		Spec: &v1alpha1.TaskSpec{
			Profile: src.Spec.Profile,
			Gateway: &v1alpha1.GatewayRef{Name: "narrow-gw"},
		},
	}
	tagNarrow, err := tm.Fork(ctx, src, dstNarrow, narrowGW)
	if err != nil {
		t.Fatalf("Fork(narrow): %v", err)
	}
	srcAfter, _ := sub.Actor("default", "src-task")
	if srcAfter.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_SUSPENDED {
		t.Fatalf("source actor state = %v, want SUSPENDED", srcAfter.GetStatus().GetState())
	}
	pol, ok := sub.EgressPolicy("default", "narrow-fork")
	if !ok || len(pol.GetRules()) != 1 || pol.GetRules()[0].GetHttps().GetHostnames()[0] != "api.example.com" {
		t.Fatalf("narrowed fork EgressPolicy = %+v, want api.example.com", pol)
	}
	if tagNarrow == tagZero {
		t.Fatal("distinct forks produced colliding tag names")
	}

	// Rollback when gateway binding fails: deletes Actor FIRST, THEN Tag.
	sub.SetErrors(substratetest.Errors{CreateEgressPolicy: status.Error(codes.InvalidArgument, "rejected")})
	dstFail := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "fail-fork", Atespace: "default", Uid: "uid-fail"},
		Spec: &v1alpha1.TaskSpec{
			Profile: src.Spec.Profile,
			Gateway: &v1alpha1.GatewayRef{Name: "narrow-gw"},
		},
	}
	if _, err := tm.Fork(ctx, src, dstFail, narrowGW); err == nil {
		t.Fatal("expected Fork to fail when CreateEgressPolicy fails")
	}
	if _, exists := sub.Actor("default", "fail-fork"); exists {
		t.Fatal("failed fork actor was not rolled back")
	}
	if _, exists := sub.Tag("default", controller.ForkTagName("uid-fail")); exists {
		t.Fatal("failed fork tag was not rolled back")
	}
}
