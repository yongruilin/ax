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

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const agentUsage = `Usage:
  ax agent send [--session <uuid> | --task <name>] [--budget <name>]... [--permission-mode <mode>] [--timeout <duration>] <prompt>

Send an input to an AgentService session and print the session's events until
the input ends.

Without --session and --task, the command creates a session and prints its ID.

Flags:
  --session string           ID of the session. It is created if it does not exist
  --task string              Use the session of this task, which binds budgets and runs an agent.
                             The session is created if the task has none
  --budget string            Budget of the task of a session that the command creates; repeat for more
  --permission-mode string   How the agent's tool calls are approved: ask, accept_edits, or bypass
  --timeout duration         How long to wait for the input to end (default: 5m)

Examples:
  ax agent send --budget team "summarize the repo"
  ax agent send --session 11111111-1111-4111-8111-111111111111 "refactor the handler"`

const defaultAgentSendTimeout = 5 * time.Minute

type agentSendFlags struct {
	sessionID      string
	taskName       string
	budgets        []string
	permissionMode v1alpha1.PermissionMode
	prompt         string
	timeout        time.Duration
	help           bool
}

// stringsFlag collects the values of a flag that can be repeated.
type stringsFlag []string

func (f *stringsFlag) String() string     { return strings.Join(*f, ",") }
func (f *stringsFlag) Set(v string) error { *f = append(*f, v); return nil }

func parsePermissionModeFlag(raw string) (v1alpha1.PermissionMode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "":
		return v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, nil
	case "ask":
		return v1alpha1.PermissionMode_PERMISSION_MODE_ASK, nil
	case "accept_edits", "accept-edits":
		return v1alpha1.PermissionMode_PERMISSION_MODE_ACCEPT_EDITS, nil
	case "bypass":
		return v1alpha1.PermissionMode_PERMISSION_MODE_BYPASS, nil
	default:
		return v1alpha1.PermissionMode_PERMISSION_MODE_UNSPECIFIED, fmt.Errorf("invalid --permission-mode %q (expected ask, accept_edits, or bypass)", raw)
	}
}

func parseAgentArgs(args []string) (agentSendFlags, error) {
	if len(args) == 0 {
		return agentSendFlags{}, errors.New("specify agent subcommand (e.g. 'ax agent send <prompt>')")
	}
	if args[0] == "-h" || args[0] == "--help" {
		return agentSendFlags{help: true}, nil
	}
	if args[0] != "send" {
		return agentSendFlags{}, fmt.Errorf("unknown agent subcommand %q (available: send)", args[0])
	}

	fs := flag.NewFlagSet("ax agent send", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var out agentSendFlags
	var permRaw string
	fs.StringVar(&out.sessionID, "session", "", "session ID")
	fs.StringVar(&out.taskName, "task", "", "task whose session to use")
	fs.Var((*stringsFlag)(&out.budgets), "budget", "budget of the session's new task")
	fs.StringVar(&permRaw, "permission-mode", "", "permission mode (ask, accept_edits, bypass)")
	fs.DurationVar(&out.timeout, "timeout", defaultAgentSendTimeout, "how long to wait for the input to end")
	fs.BoolVar(&out.help, "h", false, "help")
	fs.BoolVar(&out.help, "help", false, "help")

	// Flags may follow words of the prompt.
	var words []string
	for rest := args[1:]; len(rest) > 0; {
		if rest[0] == "--" {
			words = append(words, rest[1:]...)
			break
		}
		if err := fs.Parse(rest); err != nil {
			return agentSendFlags{}, err
		}
		if fs.NArg() == 0 {
			break
		}
		words = append(words, fs.Arg(0))
		rest = fs.Args()[1:]
	}
	if out.help {
		return out, nil
	}

	pm, err := parsePermissionModeFlag(permRaw)
	if err != nil {
		return agentSendFlags{}, err
	}
	out.permissionMode = pm

	if out.timeout <= 0 {
		return agentSendFlags{}, errors.New("--timeout must be positive")
	}
	if out.taskName != "" && (out.sessionID != "" || len(out.budgets) > 0) {
		return agentSendFlags{}, errors.New("--task cannot be used with --session or --budget: the session and the budgets are the task's")
	}
	out.prompt = strings.TrimSpace(strings.Join(words, " "))
	if out.prompt == "" {
		return agentSendFlags{}, errors.New("prompt is required (usage: ax agent send [flags] <prompt>)")
	}
	return out, nil
}

func runAgent(serverURL, atespace string, args []string) error {
	flags, err := parseAgentArgs(args)
	if err != nil {
		return err
	}

	ax, conn, err := client.Dial(context.Background(), client.Options{ServerURL: serverURL}, activeTrace.dialOptions()...)
	if err != nil {
		return err
	}
	defer conn.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, flags.timeout)
	defer cancel()

	return runAgentSend(ctx, ax, v1alpha1.NewAgentServiceClient(conn), atespace, flags, os.Stdout, os.Stderr)
}

// runAgentSend sends the prompt to the session that flags names, creating the
// session if it does not exist, and prints the session's events until the
// input ends.
func runAgentSend(ctx context.Context, ax v1alpha1.AXClient, agents v1alpha1.AgentServiceClient, atespace string, flags agentSendFlags, out, errOut io.Writer) error {
	sessionID := flags.sessionID
	if flags.taskName != "" {
		// The session of a task has the task's session ID.
		task, err := ax.GetTask(ctx, &v1alpha1.GetTaskRequest{Atespace: atespace, Name: flags.taskName})
		if err != nil {
			return fmt.Errorf("getting task %q: %w", flags.taskName, err)
		}
		sessionID = task.GetSpec().GetSessionId()
	}
	send := func() (*v1alpha1.Session, error) {
		return agents.Send(ctx, &v1alpha1.SendRequest{
			Atespace:       atespace,
			SessionId:      sessionID,
			Input:          &v1alpha1.InputEvent{Text: flags.prompt},
			PermissionMode: flags.permissionMode,
		})
	}

	var sess *v1alpha1.Session
	err := status.Error(codes.NotFound, "no session")
	if sessionID != "" {
		sess, err = send()
	}
	if status.Code(err) == codes.NotFound {
		req := &v1alpha1.CreateSessionRequest{Atespace: atespace, SessionId: flags.sessionID, TaskName: flags.taskName}
		for _, name := range flags.budgets {
			req.Budgets = append(req.Budgets, &v1alpha1.BudgetRef{Name: name})
		}
		created, err := agents.CreateSession(ctx, req)
		if err != nil {
			return fmt.Errorf("creating session: %w", err)
		}
		sessionID = created.GetId()
		fmt.Fprintf(errOut, "[session] %s\n", sessionID)
		sess, err = send()
		if err != nil {
			return fmt.Errorf("sending input: %w", err)
		}
	} else if err != nil {
		return fmt.Errorf("sending input: %w", err)
	}
	return followInput(ctx, agents, atespace, sessionID, sess.GetUpdateTime(), out, errOut)
}

// followInput prints the events of the input that the session accepted at
// accepted, the update time of the session that Send returned, until the
// input ends. The session's events are read from the first one, because Send
// does not say which event starts the input: the events before accepted are
// those of earlier inputs and are skipped.
func followInput(ctx context.Context, agents v1alpha1.AgentServiceClient, atespace, sessionID string, accepted *timestamppb.Timestamp, out, errOut io.Writer) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := agents.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{Atespace: atespace, SessionId: sessionID})
	if err != nil {
		return fmt.Errorf("streaming events: %w", err)
	}

	p := &eventPrinter{out: out, errOut: errOut}
	// earlier holds the events before accepted since the last input started.
	// They are this input's when its agent processed it before Send returned,
	// which shows when the first event from accepted on ends an input.
	var earlier []*v1alpha1.Event
	following := accepted == nil
	for {
		ev, err := stream.Recv()
		if err != nil {
			p.endLine()
			switch {
			case ctx.Err() != nil:
				return ctx.Err()
			case errors.Is(err, io.EOF):
				return errors.New("the session's events ended before the input did")
			}
			// The error says why, for example that the session's task
			// was suspended because a Budget is exhausted.
			return fmt.Errorf("following the input: %w", err)
		}
		if !following {
			if ev.GetTime().AsTime().Before(accepted.AsTime()) {
				if ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_RUNNING {
					earlier = earlier[:0]
				}
				earlier = append(earlier, ev)
				continue
			}
			following = true
			if ev.GetState().GetState() == v1alpha1.SessionState_SESSION_STATE_IDLE {
				for _, e := range earlier {
					p.print(e)
				}
			}
		}
		if p.print(ev) {
			return nil
		}
	}
}

// eventPrinter prints the events of one input.
type eventPrinter struct {
	out, errOut io.Writer
	// midLine says that the output so far does not end with a newline.
	midLine bool
	// sawUsage says that the input reported usage while it ran.
	sawUsage bool
}

func (p *eventPrinter) endLine() {
	if p.midLine {
		fmt.Fprintln(p.out)
		p.midLine = false
	}
}

func (p *eventPrinter) usage(u *v1alpha1.Usage, toolCalls int64) {
	p.endLine()
	fmt.Fprintf(p.out, "[usage] tokens=%d tool_calls=%d (input=%d output=%d cached=%d)\n",
		usageTotalTokens(u), toolCalls, u.GetInputTokens(), u.GetOutputTokens(), u.GetCachedTokens())
}

// print prints ev and reports whether ev ends the input.
func (p *eventPrinter) print(ev *v1alpha1.Event) bool {
	switch t := ev.GetType().(type) {
	case *v1alpha1.Event_Thinking:
		if text := strings.TrimSpace(t.Thinking.GetText()); text != "" {
			p.endLine()
			fmt.Fprintf(p.out, "[thinking] %s\n", text)
		}
	case *v1alpha1.Event_ToolUse:
		p.endLine()
		if summary := strings.TrimSpace(t.ToolUse.GetText()); summary != "" {
			fmt.Fprintf(p.out, "[tool_use] %s: %s\n", t.ToolUse.GetTool(), summary)
		} else {
			fmt.Fprintf(p.out, "[tool_use] %s\n", t.ToolUse.GetTool())
		}
	case *v1alpha1.Event_Usage:
		p.sawUsage = true
		p.usage(t.Usage.GetUsage(), t.Usage.GetToolCalls())
	case *v1alpha1.Event_Output:
		if text := t.Output.GetText(); text != "" {
			fmt.Fprint(p.out, text)
			p.midLine = !strings.HasSuffix(text, "\n")
		}
	case *v1alpha1.Event_Error:
		p.endLine()
		fmt.Fprintf(p.errOut, "[error] %s\n", t.Error.GetText())
	case *v1alpha1.Event_State:
		switch t.State.GetState() {
		case v1alpha1.SessionState_SESSION_STATE_IDLE:
			if !p.sawUsage && t.State.GetUsage() != nil {
				p.usage(t.State.GetUsage(), 0)
			}
			p.endLine()
			if msg := strings.TrimSpace(t.State.GetError()); msg != "" {
				fmt.Fprintf(p.errOut, "[status] error: %s\n", msg)
			}
			return true
		case v1alpha1.SessionState_SESSION_STATE_CLOSED:
			p.endLine()
			fmt.Fprintln(p.errOut, "[status] closed")
			return true
		}
	}
	return false
}

func usageTotalTokens(u *v1alpha1.Usage) int64 {
	if u == nil {
		return 0
	}
	if u.GetTotalTokens() > 0 {
		return u.GetTotalTokens()
	}
	return u.GetInputTokens() + u.GetOutputTokens()
}
