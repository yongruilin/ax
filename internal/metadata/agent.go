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
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"

	"github.com/google/ax/pkg/apis/v1alpha1"
	"google.golang.org/grpc/codes"
)

// agentServicePrefix is the path prefix of the gRPC methods of AgentService.
var agentServicePrefix = "/" + v1alpha1.AgentService_ServiceDesc.ServiceName + "/"

// newAgentProxy returns a handler that forwards gRPC requests to the task's
// agent, which serves them at addr over cleartext HTTP/2, and a function that
// closes the handler's idle connections to the agent.
func newAgentProxy(addr string) (http.Handler, func()) {
	protocols := new(http.Protocols)
	protocols.SetUnencryptedHTTP2(true)
	transport := &http.Transport{Protocols: protocols}
	target := &url.URL{Scheme: "http", Host: addr}
	proxy := &httputil.ReverseProxy{
		Rewrite:   func(r *httputil.ProxyRequest) { r.SetURL(target) },
		Transport: transport,
		// StreamEvents sends events as they happen, so none may wait in a
		// buffer.
		FlushInterval: -1,
		// The agent cannot be reached: the task runs none, or its command is
		// still starting. Report that as a gRPC status rather than as the
		// proxy's HTTP 502.
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			if errors.Is(err, context.Canceled) {
				return
			}
			slog.Warn("could not forward a request to the task's agent", "agent", addr, "method", r.URL.Path, "error", err)
			w.Header().Set("Content-Type", "application/grpc")
			w.Header().Set("Grpc-Status", strconv.Itoa(int(codes.Unavailable)))
			w.Header().Set("Grpc-Message", "the task's agent is not serving at "+addr)
			w.WriteHeader(http.StatusOK)
		},
	}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxy.ServeHTTP(trailersOnlyWriter{w}, r)
	})
	return handler, transport.CloseIdleConnections
}

// trailersOnlyWriter keeps a gRPC response that has no messages, only a
// status, in one HEADERS frame. Such a response carries Grpc-Status as a
// header. Flushing it before the handler returns would send the headers
// without END_STREAM, and the client then misses the trailers it expects and
// reports an Internal error instead of the status.
type trailersOnlyWriter struct {
	http.ResponseWriter
}

func (w trailersOnlyWriter) Flush() {
	if w.Header().Get("Grpc-Status") != "" {
		return
	}
	if f, ok := w.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (w trailersOnlyWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}
