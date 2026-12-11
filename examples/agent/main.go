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

// Command agent chats with the default agent over AgentService.
//
// It reaches ax-server the way the ax CLI does, through the port-forward of the
// current kubeconfig context. It creates a session, and each message is sent
// to that session; after each Send, it follows the
// session with StreamEvents and prints the agent's text events until the
// input ends. It deletes the session when it exits.
//
// The default agent needs only the API key, in a Secret of the atespace:
//
//	kubectl create secret generic gemini-api-secret \
//	  --from-literal=GEMINI_API_KEY="$GEMINI_API_KEY"
//	go run ./examples/agent
//
// Type a message and press Enter; an empty line or EOF (Ctrl-D) quits.
//
// When ax-server has a default agent image (--default-agent-image), the
// session's agent runs in a task named after the session, which the command
// prints. The task shows in ax get tasks, and it can be suspended: the next
// message resumes it. A message that the agent is processing when its task is
// suspended is not processed further.
package main

import (
	"bufio"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/google/ax/client"
	"github.com/google/ax/pkg/apis/v1alpha1"
)

func main() {
	var (
		atespace  = flag.String("atespace", "default", "atespace of the session")
		kubeCtx   = flag.String("context", "", "kubeconfig context (default: current context)")
		serverURL = flag.String("server", "", "ax-server address, such as http://127.0.0.1:8080, instead of a port-forward")
	)
	flag.Parse()
	log.SetFlags(0)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	_, conn, err := client.Dial(ctx, client.Options{ServerURL: *serverURL, Context: *kubeCtx, FromEnv: true})
	if err != nil {
		log.Fatalf("connecting to ax-server: %v", err)
	}
	defer conn.Close()
	agents := v1alpha1.NewAgentServiceClient(conn)

	session, err := agents.CreateSession(ctx, &v1alpha1.CreateSessionRequest{Atespace: *atespace})
	if err != nil {
		log.Fatalf("creating session: %v", err)
	}
	log.Printf("session %s", session.GetId())
	// Deleting the session also deletes the task its agent may run in. The
	// command may be exiting on an interrupt, which has canceled ctx.
	defer func() {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if _, err := agents.DeleteSession(ctx, &v1alpha1.DeleteSessionRequest{Atespace: *atespace, SessionId: session.GetId()}); err != nil {
			log.Printf("deleting session %s: %v", session.GetId(), err)
		}
	}()
	c := &chat{client: agents, atespace: *atespace, sessionID: session.GetId()}
	in := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !in.Scan() {
			break
		}
		msg := strings.TrimSpace(in.Text())
		if msg == "" {
			break
		}
		if err := c.send(ctx, msg); err != nil {
			log.Printf("error: %v", err)
		}
		if ctx.Err() != nil {
			break
		}
	}
	if err := in.Err(); err != nil {
		log.Printf("reading input: %v", err)
	}
}

// chat is a conversation with the default agent, held in one session.
type chat struct {
	client   v1alpha1.AgentServiceClient
	atespace string
	// sessionID is the conversation's session.
	sessionID string
	// seq is the seq of the last event of the session already handled.
	seq int64
}

// send sends msg to the session and prints the agent's text as its events
// are published.
func (c *chat) send(ctx context.Context, msg string) error {
	_, err := c.client.Send(ctx, &v1alpha1.SendRequest{
		Atespace:  c.atespace,
		SessionId: c.sessionID,
		Input:     &v1alpha1.InputEvent{Text: msg},
	})
	if err != nil {
		return err
	}

	// Follow the session until the input ends. The stream itself goes on
	// until the session is deleted, so stop it then.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stream, err := c.client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{
		Atespace:  c.atespace,
		SessionId: c.sessionID,
		SinceSeq:  c.seq,
	})
	if err != nil {
		return err
	}
	// The input's events start with the session becoming
	// SESSION_STATE_RUNNING. Events before that are the rest of an earlier
	// input that this command did not follow to its end, because the stream
	// broke: the session's task was suspended, and the agent ended the input
	// when the task resumed.
	started := false
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return errors.New("the session was closed")
		}
		if err != nil {
			return err
		}
		c.seq = ev.GetSeq()
		switch t := ev.GetType().(type) {
		case *v1alpha1.Event_Output:
			fmt.Print(t.Output.GetText())
		case *v1alpha1.Event_ToolUse:
			fmt.Printf("[%s %s]\n", t.ToolUse.GetTool(), t.ToolUse.GetText())
		case *v1alpha1.Event_State:
			switch t.State.GetState() {
			case v1alpha1.SessionState_SESSION_STATE_RUNNING:
				started = true
			case v1alpha1.SessionState_SESSION_STATE_IDLE:
				fmt.Println()
				msg := t.State.GetError()
				if !started {
					if msg != "" {
						log.Printf("the previous input did not finish: %s", msg)
					}
					continue
				}
				if msg != "" {
					return fmt.Errorf("input: %s", msg)
				}
				return nil
			}
		}
	}
}
