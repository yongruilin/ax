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

package controller

import (
	"context"
	"crypto/sha256"
	"fmt"
	"log/slog"
	"slices"
	"time"

	"github.com/google/ax/internal/apivalidation"
	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ForkTagPrefix prefixes internal snapshot tags created by ForkTask. User Task
// names may not use this prefix.
const ForkTagPrefix = apivalidation.ForkTagPrefix

// ForkTagName returns a deterministic RFC 1123 Substrate Tag name
// ("ax-fork-<16hex(dstUID)>", 24 chars) for a forked Task.
func ForkTagName(dstUID string) string {
	sum := sha256.Sum256([]byte(dstUID))
	return fmt.Sprintf("%s%x", ForkTagPrefix, sum[:8])
}

// Fork snapshots src onto an internal Substrate Tag and provisions dst's
// suspended Actor from that Tag with dstGW (or zero egress when dst.Spec.Gateway
// is nil). If src's actor is already suspended, Fork tags its snapshot directly
// without waking it; if running, it suspends src synchronously first.
//
// Returns the internal Substrate Tag name, which the caller persists outside
// public TaskStatus and deletes only after dst's Actor is deleted.
func (m *TaskManager) Fork(ctx context.Context, src, dst *v1alpha1.Task, dstGW *v1alpha1.Gateway) (string, error) {
	atespace := src.GetMetadata().GetAtespace()
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	srcActorName := src.GetMetadata().GetName()
	dstActorName := dst.GetMetadata().GetName()
	dstUID := dst.GetMetadata().GetUid()
	if dstUID == "" {
		return "", fmt.Errorf("forked task %s/%s is missing metadata.uid", atespace, dstActorName)
	}
	if dst.Status == nil {
		dst.Status = &v1alpha1.TaskStatus{}
	}

	// 1. Inspect source actor; suspend synchronously only if not already suspended.
	srcActor, err := m.client.GetActor(ctx, atespace, srcActorName)
	if err != nil {
		return "", fmt.Errorf("getting source actor %s/%s: %w", atespace, srcActorName, err)
	}
	switch srcActor.GetStatus().GetState() {
	case ateapipb.ActorState_ACTOR_STATE_SUSPENDED:
		// Already suspended: tag snapshot directly without waking.
	case ateapipb.ActorState_ACTOR_STATE_CRASHED, ateapipb.ActorState_ACTOR_STATE_DELETING:
		return "", status.Errorf(codes.FailedPrecondition, "source task %q actor is %s and cannot be forked", srcActorName, srcActor.GetStatus().GetState())
	default:
		if err := m.client.SuspendActorAndWaitForSnapshot(ctx, atespace, srcActorName); err != nil {
			return "", fmt.Errorf("suspending source actor %s/%s for fork: %w", atespace, srcActorName, err)
		}
	}

	// 2. Match source actor's ActorTemplate so Substrate accepts SourceTag.
	tplAtespace := src.GetStatus().GetAteTemplate().GetAtespace()
	tplName := src.GetStatus().GetAteTemplate().GetName()
	if tplName == "" {
		tplAtespace = srcActor.GetActorTemplate().GetAtespace()
		tplName = srcActor.GetActorTemplate().GetName()
	}
	if tplAtespace == "" {
		tplAtespace = atespace
	}
	if tplName == "" {
		return "", fmt.Errorf("source task %s/%s has no resolved actor template", atespace, srcActorName)
	}

	// 3. Create internal snapshot Tag from source actor.
	tagName := ForkTagName(dstUID)
	if err := m.ensureForkTag(ctx, atespace, tagName, srcActorName); err != nil {
		return "", fmt.Errorf("creating fork snapshot tag %s/%s: %w", atespace, tagName, err)
	}

	// 4. Create forked actor from the snapshot Tag.
	if _, err := m.client.EnsureActorFromTag(ctx, atespace, dstActorName, tplAtespace, tplName, tagName); err != nil {
		m.cleanupForkTag(ctx, atespace, tagName)
		return "", fmt.Errorf("creating forked actor %s/%s from tag %q: %w", atespace, dstActorName, tagName, err)
	}

	// 5. Bind narrowed Gateway if requested; nil Gateway leaves actor with zero egress.
	if err := m.bindGateway(ctx, dst, dstGW); err != nil {
		// Strict cleanup order: delete Actor FIRST, then delete Tag.
		m.cleanupForkActorAndTag(ctx, atespace, dstActorName, tagName)
		return "", err
	}

	dst.Status.AteTemplate = &v1alpha1.ObjectRef{
		Name:     tplName,
		Atespace: tplAtespace,
	}
	if len(dst.GetSpec().GetCommands()) > 0 {
		dst.Status.ResolvedArgv = slices.Clone(dst.GetSpec().GetCommands())
	}
	if conditionTrue(src, v1alpha1.ConditionWorkspaceReady) {
		setCondition(dst, v1alpha1.ConditionWorkspaceReady, "True", v1alpha1.ReasonSetupComplete, "Workspace inherited from forked snapshot", time.Now())
	}
	return tagName, nil
}

// DeleteForkTag removes a temporary internal fork snapshot Tag from Substrate.
// Must only be called AFTER the forked actor has been deleted.
func (m *TaskManager) DeleteForkTag(ctx context.Context, atespace, tagName string) error {
	if tagName == "" {
		return nil
	}
	if atespace == "" {
		atespace = v1alpha1.DefaultAtespace
	}
	return m.client.DeleteTag(ctx, atespace, tagName)
}

func (m *TaskManager) ensureForkTag(ctx context.Context, atespace, tagName, srcActorName string) error {
	if _, err := m.client.CreateTag(ctx, atespace, tagName, srcActorName); err == nil {
		return nil
	} else if status.Code(err) != codes.AlreadyExists {
		return err
	}
	tag, err := m.client.GetTag(ctx, atespace, tagName)
	if err != nil {
		return err
	}
	if isTagCompleted(tag) {
		return nil
	}
	if err := m.client.DeleteTag(ctx, atespace, tagName); err != nil {
		return err
	}
	_, err = m.client.CreateTag(ctx, atespace, tagName, srcActorName)
	return err
}

func (m *TaskManager) cleanupForkTag(ctx context.Context, atespace, tagName string) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := m.client.DeleteTag(cleanCtx, atespace, tagName); err != nil {
		slog.Warn("failed to clean up fork tag", "atespace", atespace, "tag", tagName, "error", err)
	}
}

func (m *TaskManager) cleanupForkActorAndTag(ctx context.Context, atespace, actorName, tagName string) {
	cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if err := m.client.DeleteActor(cleanCtx, atespace, actorName); err != nil {
		slog.Warn("failed to roll back forked actor", "atespace", atespace, "actor", actorName, "error", err)
		return
	}
	if err := m.client.DeleteTag(cleanCtx, atespace, tagName); err != nil {
		slog.Warn("failed to clean up fork tag after actor rollback", "atespace", atespace, "tag", tagName, "error", err)
	}
}
