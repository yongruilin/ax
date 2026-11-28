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

package gatewaypolicy_test

import (
	"strings"
	"testing"

	"github.com/google/ax/internal/gatewaypolicy"
	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/encoding/protowire"
)

func httpsRule(hosts []string, ports *ateapipb.Ports, headers ...*ateapipb.CredentialHeader) *ateapipb.EgressRule {
	var effects *ateapipb.HttpRuleEffects
	if len(headers) > 0 {
		effects = &ateapipb.HttpRuleEffects{ReplaceHeaders: headers}
	}
	return &ateapipb.EgressRule{
		Https: &ateapipb.HttpsRule{
			Hostnames: hosts,
			Ports:     ports,
			Effects:   effects,
		},
	}
}

func httpRule(hosts []string, ports *ateapipb.Ports) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{
		Http: &ateapipb.HttpRule{
			Hostnames: hosts,
			Ports:     ports,
		},
	}
}

func tlsRule(hosts []string, ports *ateapipb.Ports) *ateapipb.EgressRule {
	return &ateapipb.EgressRule{
		TlsPassthrough: &ateapipb.TlsPassthroughRule{
			Hostnames: hosts,
			Ports:     ports,
		},
	}
}

func credHeader(name, prefix, uri string) *ateapipb.CredentialHeader {
	return &ateapipb.CredentialHeader{
		Header:        name,
		Prefix:        prefix,
		CredentialUri: uri,
	}
}

func jwtHeader(name, prefix string, audiences []string, exp int64) *ateapipb.CredentialHeader {
	return &ateapipb.CredentialHeader{
		Header: name,
		Prefix: prefix,
		ActorJwt: &ateapipb.ActorJwtSource{
			Audiences:         audiences,
			ExpirationSeconds: exp,
		},
	}
}

func TestValidateSubset(t *testing.T) {
	allPorts := &ateapipb.Ports{All: &ateapipb.AllPorts{}}
	port443 := &ateapipb.Ports{Numbers: []int32{443}}
	port8443 := &ateapipb.Ports{Numbers: []int32{8443}}
	ports443And8443 := &ateapipb.Ports{Numbers: []int32{443, 8443}}

	authA := credHeader("Authorization", "Bearer ", "ate-secret://k8s.io/default/default/tok/a")
	authB := credHeader("Authorization", "Bearer ", "ate-secret://k8s.io/default/default/tok/b")
	jwtWide := jwtHeader("Authorization", "Bearer ", []string{"aud-a", "aud-b"}, 600)
	jwtNarrow := jwtHeader("Authorization", "Bearer ", []string{"aud-a"}, 300)
	jwtLongerTTL := jwtHeader("Authorization", "Bearer ", []string{"aud-a"}, 900)
	jwtExtraAud := jwtHeader("Authorization", "Bearer ", []string{"aud-a", "aud-c"}, 300)

	unknownRule := &ateapipb.EgressRule{}
	unknownRule.ProtoReflect().SetUnknown(protowire.AppendTag(nil, 99, protowire.VarintType))
	unknownRule.ProtoReflect().SetUnknown(protowire.AppendVarint(unknownRule.ProtoReflect().GetUnknown(), 1))

	unknownAllPorts := &ateapipb.AllPorts{}
	unknownAllPorts.ProtoReflect().SetUnknown(protowire.AppendTag(nil, 99, protowire.VarintType))
	unknownAllPorts.ProtoReflect().SetUnknown(protowire.AppendVarint(unknownAllPorts.ProtoReflect().GetUnknown(), 1))
	port80 := &ateapipb.Ports{Numbers: []int32{80}}

	tests := []struct {
		name    string
		ceiling []*ateapipb.EgressRule
		child   []*ateapipb.EgressRule
		wantErr string
	}{
		{
			name:    "empty child always allowed even with empty ceiling",
			ceiling: nil,
			child:   nil,
		},
		{
			name:    "non-empty child rejected when ceiling is empty",
			ceiling: nil,
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil)},
			wantErr: "ceiling gateway permits no outbound egress",
		},
		{
			name:    "identical rules fast path",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, authA)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, authA)},
		},
		{
			name:    "exact host narrowed from wildcard ceiling",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"*.example.com"}, nil, authA)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, authA)},
		},
		{
			name:    "wildcard ceiling with replace_headers allows child dropping credential (#793/#795)",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"*.example.com"}, nil, authA)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"*.example.com"}, nil)},
		},
		{
			name:    "multi-label subdomain does NOT match single-label wildcard",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"*.example.com"}, nil)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"deep.api.example.com"}, nil)},
			wantErr: `host "deep.api.example.com" port 443 (https) is not allowed`,
		},
		{
			name:    "apex domain does NOT match wildcard",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"*.example.com"}, nil)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"example.com"}, nil)},
			wantErr: `host "example.com" port 443 (https) is not allowed`,
		},
		{
			name: "CRITICAL: wildcard child cannot strip parent exact no-cred carve-out",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, nil, authA),
				httpsRule([]string{"untrusted.example.com"}, nil), // carve-out: no credential!
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, nil, authA), // missing carve-out!
			},
			wantErr: `host "untrusted.example.com" port 443: header "Authorization" is not permitted`,
		},
		{
			name: "wildcard child preserving parent exact no-cred carve-out succeeds",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, nil, authA),
				httpsRule([]string{"untrusted.example.com"}, nil),
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, nil, authA),
				httpsRule([]string{"untrusted.example.com"}, nil),
			},
		},
		{
			name: "CRITICAL: allPorts child cannot strip parent explicit-port carve-out",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, allPorts, authA),
				httpsRule([]string{"api.example.com"}, port8443), // port 8443 has no credential!
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, allPorts, authA),
			},
			wantErr: `host "api.example.com" port 8443: header "Authorization" is not permitted`,
		},
		{
			name: "narrowing allPorts ceiling to explicit port 443 skips port 8443 carve-out safely",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, allPorts, authA),
				httpsRule([]string{"api.example.com"}, port8443),
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, port443, authA),
			},
		},
		{
			name:    "port widening rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, port443)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, ports443And8443)},
			wantErr: `host "api.example.com" port 8443 (https) is not allowed`,
		},
		{
			name:    "allPorts child rejected against explicit port ceiling",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, port443)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, allPorts)},
			wantErr: `host "api.example.com" port all (https) is not allowed`,
		},
		{
			name:    "protocol downgrade from https to tlsPassthrough rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, port443)},
			child:   []*ateapipb.EgressRule{tlsRule([]string{"api.example.com"}, port443)},
			wantErr: `protocol "tlsPassthrough" does not match ceiling protocol "https"`,
		},
		{
			name:    "protocol mismatch http vs https on port 80 rejected",
			ceiling: []*ateapipb.EgressRule{httpRule([]string{"api.example.com"}, nil)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, &ateapipb.Ports{Numbers: []int32{80}})},
			wantErr: `host "api.example.com" port 80 (https) is not allowed`,
		},
		{
			name: "CRITICAL (#62 P0-1): cross-protocol http rule cannot shadow https no-cred carve-out",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, port80, authA),
				httpsRule([]string{"evil.example.com"}, allPorts), // HTTPS carve-out: NO cred
				httpRule([]string{"evil.example.com"}, port80),    // HTTP rule on same host:80
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"*.example.com"}, port80, authA), // omitted HTTPS carve-out!
				httpRule([]string{"evil.example.com"}, port80),
			},
			wantErr: `host "evil.example.com" port 80: header "Authorization" is not permitted`,
		},
		{
			name: "CRITICAL (#62 P0-2): star child rejected against *.invalid ceiling",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"*.invalid"}, nil),
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"*"}, nil),
			},
			wantErr: `host "*" port 443 (https) is not allowed`,
		},
		{
			name:    "#62 P2-4: non-nil empty Ports rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, &ateapipb.Ports{})},
			wantErr: "ports: must set either all or at least one port number",
		},
		{
			name:    "#62 P2-4: unknown field on Ports.All fails closed",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, allPorts)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, &ateapipb.Ports{All: unknownAllPorts})},
			wantErr: "ports.all: unsupported unknown field",
		},
		{
			name:    "different credential_uri rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, authA)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, authB)},
			wantErr: `credentialUri`,
		},
		{
			name:    "different header prefix rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, credHeader("Authorization", "Bearer ", "ate-secret://k8s.io/a"))},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, credHeader("Authorization", "Token ", "ate-secret://k8s.io/a"))},
			wantErr: `prefix "Token " does not match ceiling prefix "Bearer "`,
		},
		{
			name:    "case-insensitive header matching succeeds",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, credHeader("Authorization", "Bearer ", "ate-secret://k8s.io/a"))},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, credHeader("authorization", "Bearer ", "ate-secret://k8s.io/a"))},
		},
		{
			name:    "actor_jwt audience and TTL narrowing succeeds",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtWide)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtNarrow)},
		},
		{
			name:    "actor_jwt TTL widening rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtWide)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtLongerTTL)},
			wantErr: "expirationSeconds 900 exceeds ceiling 600",
		},
		{
			name:    "actor_jwt audience widening rejected",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtWide)},
			child:   []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil, jwtExtraAud)},
			wantErr: `audience "aud-c" is not permitted`,
		},
		{
			name:    "fail closed on unknown EgressRule fields",
			ceiling: []*ateapipb.EgressRule{httpsRule([]string{"api.example.com"}, nil)},
			child:   []*ateapipb.EgressRule{unknownRule},
			wantErr: "unsupported unknown EgressRule field",
		},
		{
			name: "Substrate admission tie rejected across protocols",
			ceiling: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, port443),
			},
			child: []*ateapipb.EgressRule{
				httpsRule([]string{"api.example.com"}, port443),
				tlsRule([]string{"api.example.com"}, port443),
			},
			wantErr: `tie on hostname "api.example.com" port 443`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := gatewaypolicy.ValidateSubset(tt.ceiling, tt.child)
			if tt.wantErr == "" {
				if err != nil {
					t.Fatalf("ValidateSubset() unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("ValidateSubset() error = %v, want containing %q", err, tt.wantErr)
			}
		})
	}
}
