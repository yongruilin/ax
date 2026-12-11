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

package metadata

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	ateenvv1alpha "github.com/agent-substrate/env/proto/ateenv/v1alpha"
	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// stubAgent is a task's agent: it has one session, "known", whose events are
// three outputs.
type stubAgent struct {
	v1alpha1.UnimplementedAgentServiceServer
}

func (stubAgent) GetSession(_ context.Context, req *v1alpha1.GetSessionRequest) (*v1alpha1.Session, error) {
	if req.GetSessionId() != "known" {
		return nil, status.Errorf(codes.NotFound, "session %q not found", req.GetSessionId())
	}
	return &v1alpha1.Session{Id: "known", State: v1alpha1.SessionState_SESSION_STATE_IDLE}, nil
}

func (stubAgent) StreamEvents(req *v1alpha1.StreamEventsRequest, stream grpc.ServerStreamingServer[v1alpha1.Event]) error {
	for seq := req.GetSinceSeq() + 1; seq <= 3; seq++ {
		ev := &v1alpha1.Event{Seq: seq, Type: &v1alpha1.Event_Output{Output: &v1alpha1.OutputEvent{Text: "out"}}}
		if err := stream.Send(ev); err != nil {
			return err
		}
	}
	return nil
}

// startStubAgent serves a stubAgent on a loopback port and returns its address.
func startStubAgent(t *testing.T) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	v1alpha1.RegisterAgentServiceServer(srv, stubAgent{})
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// dialProbePort returns a gRPC connection to the probe port of a metadata
// server that forwards AgentService to agentAddr.
func dialProbePort(t *testing.T, agentAddr string) *grpc.ClientConn {
	t.Helper()
	// spec.debug is unset: reaching the agent does not need it.
	task := &v1alpha1.Task{
		Metadata: &v1alpha1.ObjectMeta{Name: "agent-task", Atespace: "default"},
		Spec:     &v1alpha1.TaskSpec{Profile: &v1alpha1.Profile{Image: "ghcr.io/test/img"}},
	}
	srv := NewServer(0, task, nil, ServerOptions{AgentServiceAddr: agentAddr})
	if err := srv.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = srv.Stop(context.Background()) })
	conn, err := grpc.NewClient(srv.probeAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestMetadataServer_ForwardsAgentService(t *testing.T) {
	conn := dialProbePort(t, startStubAgent(t))
	client := v1alpha1.NewAgentServiceClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	sess, err := client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: "known"})
	if err != nil || sess.GetId() != "known" {
		t.Fatalf("GetSession = %v, %v; want the agent's session", sess, err)
	}

	// An error of the agent arrives as the agent sent it. Its response has a
	// status and no message.
	_, err = client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: "other"})
	if status.Code(err) != codes.NotFound {
		t.Fatalf("GetSession of an unknown session = %v, want NotFound", err)
	}

	stream, err := client.StreamEvents(ctx, &v1alpha1.StreamEventsRequest{SessionId: "known", SinceSeq: 1})
	if err != nil {
		t.Fatal(err)
	}
	var seqs []int64
	for {
		ev, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("StreamEvents: %v", err)
		}
		seqs = append(seqs, ev.GetSeq())
	}
	if len(seqs) != 2 || seqs[0] != 2 || seqs[1] != 3 {
		t.Fatalf("StreamEvents delivered events %v, want 2 and 3", seqs)
	}

	// The guest services stay off without spec.debug.
	_, err = ateenvv1alpha.NewProcessServiceClient(conn).StartProcess(ctx, &ateenvv1alpha.StartProcessRequest{Command: []string{"true"}})
	if err == nil {
		t.Fatal("StartProcess succeeded without spec.debug")
	}
}

func TestMetadataServer_AgentServiceWithoutAgent(t *testing.T) {
	// Nothing listens on a port that was just closed.
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := lis.Addr().String()
	_ = lis.Close()

	client := v1alpha1.NewAgentServiceClient(dialProbePort(t, addr))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = client.GetSession(ctx, &v1alpha1.GetSessionRequest{SessionId: "known"})
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("GetSession without an agent = %v, want Unavailable", err)
	}
}
