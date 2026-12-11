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
	"fmt"
	"net"
	"net/url"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
)

// targetActorHeader names the actor that atenet-router sends a request to, as
// <atespace>/<actor>.
const targetActorHeader = "ate-target-actor"

// DialActors returns a gRPC connection to atenet-router at routerURL, the
// only way into an actor. Every call on the connection goes to port 80 of the
// actor that WithActor names in the call's context. An https URL uses the TLS
// configuration of the task manager's HTTP requests, and an http URL uses
// cleartext HTTP/2.
func DialActors(routerURL string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	u, err := url.Parse(routerURL)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("router URL %q is not an http:// or https:// URL", routerURL)
	}
	var creds credentials.TransportCredentials
	port := u.Port()
	switch u.Scheme {
	case "https":
		creds = credentials.NewTLS(routerTLSConfig())
		if port == "" {
			port = "443"
		}
	case "http":
		creds = insecure.NewCredentials()
		if port == "" {
			port = "80"
		}
	default:
		return nil, fmt.Errorf("router URL %q is not an http:// or https:// URL", routerURL)
	}
	opts = append([]grpc.DialOption{grpc.WithTransportCredentials(creds)}, opts...)
	return grpc.NewClient(net.JoinHostPort(u.Hostname(), port), opts...)
}

// WithActor returns a context whose calls on a DialActors connection go to
// the named actor. A task's actor has the task's name.
func WithActor(ctx context.Context, atespace, actor string) context.Context {
	return metadata.AppendToOutgoingContext(ctx, targetActorHeader, atespace+"/"+actor)
}
