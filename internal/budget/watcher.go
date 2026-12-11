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

package budget

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"time"

	"github.com/google/ax/pkg/apis/v1alpha1"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const cursorSaveTimeout = 5 * time.Second

type watchKey struct {
	atespace string
	taskUID  string
}

type taskWatcher struct {
	gen       uint64
	taskName  string
	sessionID string
	cancel    context.CancelFunc
	wakeCh    chan struct{}
}

// EnsureWatchingTask starts (if not already running) a single background
// watcher goroutine for (atespace, taskUID) that subscribes to the task's
// AgentService.StreamEvents starting after the persisted cursor, persists
// last_seq, and feeds usage events into RecordAgentUsage. If a matching watcher
// is already running (e.g. sleeping in NotFound backoff before the first Send),
// EnsureWatchingTask wakes it immediately.
//
// The watcher lifecycle is bound to the Controller (stopped by StopWatchingTask,
// StopWatchingTaskByName, actor suspension, or Shutdown), not to the caller's
// request ctx.
func (c *Controller) EnsureWatchingTask(_ context.Context, atespace, taskName, taskUID, sessionID string) {
	if c.opts.AgentDialer == nil || taskName == "" || taskUID == "" || sessionID == "" {
		return
	}
	atespace = defaultAtespace(atespace)
	key := watchKey{atespace: atespace, taskUID: taskUID}

	c.watchMu.Lock()
	if c.closed {
		c.watchMu.Unlock()
		return
	}
	if existing, ok := c.watchers[key]; ok {
		if existing.taskName == taskName && existing.sessionID == sessionID {
			select {
			case existing.wakeCh <- struct{}{}:
			default:
			}
			c.watchMu.Unlock()
			return
		}
		existing.cancel()
	}
	c.nextGen++
	gen := c.nextGen
	watchCtx, watchCancel := context.WithCancel(c.stopCtx)
	wakeCh := make(chan struct{}, 1)
	c.watchers[key] = &taskWatcher{
		gen:       gen,
		taskName:  taskName,
		sessionID: sessionID,
		cancel:    watchCancel,
		wakeCh:    wakeCh,
	}
	c.watchWG.Add(1)
	c.watchMu.Unlock()

	go c.runTaskWatcher(watchCtx, key, gen, taskName, sessionID, wakeCh)
}

// StopWatchingTask cancels the active AgentService watcher for (atespace, taskUID),
// if one is running.
func (c *Controller) StopWatchingTask(atespace, taskUID string) {
	if taskUID == "" {
		return
	}
	key := watchKey{atespace: defaultAtespace(atespace), taskUID: taskUID}

	c.watchMu.Lock()
	if w, ok := c.watchers[key]; ok {
		delete(c.watchers, key)
		w.cancel()
	}
	c.watchMu.Unlock()
}

// StopWatchingTaskByName cancels any active AgentService watcher matching
// (atespace, taskName). It is non-blocking so it is safe to invoke from inside
// a watcher goroutine during budget exhaustion auto-suspend.
func (c *Controller) StopWatchingTaskByName(atespace, taskName string) {
	if taskName == "" {
		return
	}
	atespace = defaultAtespace(atespace)

	c.watchMu.Lock()
	for k, w := range c.watchers {
		if k.atespace == atespace && w.taskName == taskName {
			delete(c.watchers, k)
			w.cancel()
		}
	}
	c.watchMu.Unlock()
}

func (c *Controller) runTaskWatcher(ctx context.Context, key watchKey, gen uint64, taskName, sessionID string, wakeCh <-chan struct{}) {
	defer c.watchWG.Done()
	defer func() {
		c.watchMu.Lock()
		if cur, ok := c.watchers[key]; ok && cur.gen == gen {
			delete(c.watchers, key)
		}
		c.watchMu.Unlock()
	}()

	backoff := c.opts.WatchInitialBackoff
	var cursor int64

	waitRetry := func() bool {
		ok, woke := sleepOrWake(ctx, wakeCh, backoff)
		if !ok {
			return false
		}
		if woke {
			backoff = c.opts.WatchInitialBackoff
		} else {
			backoff = nextBackoff(backoff, c.opts.WatchMaxBackoff)
		}
		return true
	}

	for ctx.Err() == nil {
		// Gate every dial/reconnect on the actor being RUNNING so we NEVER dial
		// atenet-router for a suspended/crashed/deleted actor (atenet-router
		// auto-wakes suspended actors on demand).
		if c.actors != nil {
			actor, err := c.actors.GetActor(ctx, key.atespace, taskName)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				if status.Code(err) == codes.NotFound {
					return
				}
				c.metrics.recordEnforcementError(ctx, "watch_actor")
				slog.WarnContext(ctx, "failed to check actor state before dialing agent; retrying",
					"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "error", err)
				if !waitRetry() {
					return
				}
				continue
			}
			if actor.GetStatus().GetState() != ateapipb.ActorState_ACTOR_STATE_RUNNING {
				return
			}
		}

		storedCursor, err := c.store.GetTaskAgentCursor(ctx, key.atespace, key.taskUID)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.metrics.recordEnforcementError(ctx, "watch_cursor")
			slog.WarnContext(ctx, "failed to load task agent cursor; retrying",
				"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "error", err)
			if !waitRetry() {
				return
			}
			continue
		}
		if storedCursor > cursor {
			cursor = storedCursor
		}

		client, closeFn, err := c.opts.AgentDialer(ctx, key.atespace, taskName)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			c.metrics.recordEnforcementError(ctx, "watch_dial")
			slog.DebugContext(ctx, "dialing task agent for budget metering failed; retrying",
				"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "error", err)
			if !waitRetry() {
				return
			}
			continue
		}

		stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{
			Atespace:  key.atespace,
			SessionId: sessionID,
			SinceSeq:  cursor,
		})
		if err != nil {
			if closeFn != nil {
				closeFn()
			}
			if ctx.Err() != nil {
				return
			}
			// NotFound is expected before the first Send creates the session.
			if status.Code(err) != codes.NotFound {
				c.metrics.recordEnforcementError(ctx, "watch_stream")
				slog.WarnContext(ctx, "opening AgentService.StreamEvents failed; retrying",
					"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "error", err)
			}
			if !waitRetry() {
				return
			}
			continue
		}

		sessionClosed := false
		for {
			ev, recvErr := stream.Recv()
			if recvErr != nil {
				if closeFn != nil {
					closeFn()
				}
				if ctx.Err() != nil {
					return
				}
				if !errors.Is(recvErr, io.EOF) && status.Code(recvErr) != codes.NotFound {
					c.metrics.recordEnforcementError(ctx, "watch_stream")
					slog.WarnContext(ctx, "AgentService.StreamEvents disconnected; reconnecting",
						"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "error", recvErr)
				}
				break
			}
			backoff = c.opts.WatchInitialBackoff

			closed, handleErr := c.handleAgentEvent(ctx, key.atespace, key.taskUID, ev)
			if handleErr != nil {
				if closeFn != nil {
					closeFn()
				}
				if ctx.Err() != nil {
					return
				}
				slog.WarnContext(ctx, "processing agent usage event failed; reconnecting",
					"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "seq", ev.GetSeq(), "error", handleErr)
				break
			}

			// Persist the cursor using WithoutCancel so canceling watchCtx
			// during exhaustion auto-suspend does not drop the final cursor save.
			if seq := ev.GetSeq(); seq > cursor {
				curCtx, curCancel := context.WithTimeout(context.WithoutCancel(ctx), cursorSaveTimeout)
				curErr := c.store.SetTaskAgentCursor(curCtx, key.atespace, key.taskUID, seq)
				curCancel()
				if curErr != nil {
					c.metrics.recordEnforcementError(context.WithoutCancel(ctx), "watch_cursor")
					slog.WarnContext(ctx, "persisting task agent cursor failed",
						"atespace", key.atespace, "task", taskName, "task_uid", key.taskUID, "seq", seq, "error", curErr)
				} else {
					cursor = seq
				}
			}

			if closed || ctx.Err() != nil {
				if closeFn != nil {
					closeFn()
				}
				sessionClosed = true
				break
			}
		}

		if sessionClosed || ctx.Err() != nil {
			return
		}
		if !waitRetry() {
			return
		}
	}
}

// handleAgentEvent extracts usage from UsageEvent or terminal SessionStateEvent.Usage
// and feeds it into RecordAgentUsage. It returns closed=true when the event is
// SESSION_STATE_CLOSED.
func (c *Controller) handleAgentEvent(ctx context.Context, atespace, taskUID string, ev *v1alpha1.Event) (closed bool, err error) {
	if ev == nil {
		return false, nil
	}
	switch t := ev.GetType().(type) {
	case *v1alpha1.Event_Usage:
		ue := t.Usage
		if ue == nil {
			return false, nil
		}
		tokens := usageTotalTokens(ue.GetUsage())
		toolCalls := ue.GetToolCalls()
		if err := c.RecordAgentUsage(ctx, atespace, taskUID, ue.GetInputId(), tokens, toolCalls); err != nil {
			return false, err
		}
		return false, nil

	case *v1alpha1.Event_State:
		se := t.State
		if se == nil {
			return false, nil
		}
		if se.GetUsage() != nil {
			tokens := usageTotalTokens(se.GetUsage())
			epochID := se.GetInputId()
			if epochID == "" && ev.GetSeq() > 0 {
				epochID = fmt.Sprintf("seq-%d", ev.GetSeq())
			}
			if tokens > 0 && epochID != "" {
				if err := c.RecordAgentUsage(ctx, atespace, taskUID, epochID, tokens, 0); err != nil {
					return false, err
				}
			}
		}
		return se.GetState() == v1alpha1.SessionState_SESSION_STATE_CLOSED, nil

	default:
		return false, nil
	}
}

func usageTotalTokens(u *v1alpha1.Usage) int64 {
	if u == nil {
		return 0
	}
	if u.GetTotalTokens() > 0 {
		return u.GetTotalTokens()
	}
	return max(u.GetInputTokens(), 0) + max(u.GetOutputTokens(), 0)
}

func nextBackoff(cur, maxVal time.Duration) time.Duration {
	next := cur * 2
	if next <= 0 || next > maxVal {
		return maxVal
	}
	return next
}

// sleepOrWake waits until d elapses, wakeCh is signaled, or ctx is canceled.
// ok is false iff ctx was canceled; woke is true iff wakeCh fired early.
func sleepOrWake(ctx context.Context, wakeCh <-chan struct{}, d time.Duration) (ok bool, woke bool) {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false, false
	case <-wakeCh:
		return true, true
	case <-timer.C:
		return true, false
	}
}
