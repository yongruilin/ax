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

// Package gatewaypolicy enforces monotonic narrowing of Agent Substrate
// EgressRule lists so a child Gateway can never widen outbound destinations,
// protocols, ports, or injected credentials beyond its parent ceiling Gateway.
package gatewaypolicy

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	ateapipb "go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/proto"
)

type ruleKind string

const (
	kindHTTP           ruleKind = "http"
	kindHTTPS          ruleKind = "https"
	kindTLSPassthrough ruleKind = "tlsPassthrough"
)

type hostPatternKind int

const (
	patternStar hostPatternKind = iota
	patternWildcard
	patternExact
)

type hostPattern struct {
	raw    string
	kind   hostPatternKind
	suffix string // for "*.example.com", suffix is "example.com"
}

type parsedRule struct {
	index    int
	kind     ruleKind
	patterns []hostPattern
	allPorts bool
	ports    map[int32]struct{}
	headers  map[string]*ateapipb.CredentialHeader // lowercased header name -> header spec
}

// ValidateSubset verifies that child is a monotonic subset of ceiling under
// Agent Substrate's exact egress precedence semantics:
//
//   - An empty child rule list (zero egress) is always permitted.
//   - Unknown EgressRule / HttpRuleEffects / CredentialHeader fields fail closed.
//   - Substrate's admission tie check is enforced on both policies (no two rules
//     may tie on the same hostname pattern and port/all-ports across protocols).
//   - For every concrete (hostname, port) matched by child, the winning rule in
//     ceiling MUST exist, MUST have the exact same protocol kind, and MUST
//     authorize every replace_headers entry of the winning child rule (matching
//     header name, prefix, credential_uri, or subsetted actor_jwt audiences and
//     non-increasing expiration_seconds).
//   - Exact-hostname and explicit-port carve-outs in ceiling are preserved: a
//     wildcard or all-ports child rule cannot strip a more-specific parent
//     carve-out (for example, omitting a no-credential exact host rule).
func ValidateSubset(ceiling, child []*ateapipb.EgressRule) error {
	if len(child) == 0 {
		return nil
	}

	parsedChild, err := parsePolicy("child", child)
	if err != nil {
		return err
	}
	if len(ceiling) == 0 {
		return errors.New("ceiling gateway permits no outbound egress")
	}
	parsedCeiling, err := parsePolicy("ceiling", ceiling)
	if err != nil {
		return err
	}

	// Fast path: identical validated rule lists are trivially a subset.
	if rulesEqual(ceiling, child) {
		return nil
	}

	// Collect all exact hosts, wildcard base domains, and explicit ports across
	// both policies to build a complete finite witness set over all destination
	// equivalence classes.
	exactHosts := make(map[string]struct{})
	wildcardDomains := make(map[string]struct{})
	explicitPorts := make(map[int32]struct{})

	collect := func(rules []parsedRule) {
		for _, r := range rules {
			for _, pat := range r.patterns {
				switch pat.kind {
				case patternExact:
					exactHosts[pat.raw] = struct{}{}
				case patternWildcard:
					wildcardDomains[pat.suffix] = struct{}{}
				}
			}
			for p := range r.ports {
				explicitPorts[p] = struct{}{}
			}
		}
	}
	collect(parsedCeiling)
	collect(parsedChild)

	freshLabel := pickFreshLabel(exactHosts, wildcardDomains)
	freshPort := pickFreshPort(explicitPorts)

	// Sorted deterministic iteration for reproducible error messages.
	sortedExact := sortedKeys(exactHosts)
	sortedDomains := sortedKeys(wildcardDomains)
	sortedPorts := sortedPortsList(explicitPorts)

	type dest struct {
		host string
		port int32
	}
	checked := make(map[dest]struct{})

	for _, cr := range parsedChild {
		hosts := witnessHosts(cr.patterns, sortedExact, sortedDomains, freshLabel)
		ports := witnessPorts(cr, sortedPorts, freshPort)
		for _, h := range hosts {
			for _, p := range ports {
				d := dest{host: h, port: p}
				if _, seen := checked[d]; seen {
					continue
				}
				checked[d] = struct{}{}

				cWin, err := decideRule(parsedChild, h, p)
				if err != nil {
					return fmt.Errorf("child gateway ambiguous for %s:%s: %w", formatHost(h, freshLabel), formatPort(p, freshPort), err)
				}
				if cWin == nil {
					continue
				}
				pWin, err := decideRule(parsedCeiling, h, p)
				if err != nil {
					return fmt.Errorf("ceiling gateway ambiguous for %s:%s: %w", formatHost(h, freshLabel), formatPort(p, freshPort), err)
				}
				if pWin == nil {
					return fmt.Errorf("host %q port %s (%s) is not allowed by ceiling gateway",
						formatHost(h, freshLabel), formatPort(p, freshPort), cWin.kind)
				}
				if cWin.kind != pWin.kind {
					return fmt.Errorf("host %q port %s: protocol %q does not match ceiling protocol %q",
						formatHost(h, freshLabel), formatPort(p, freshPort), cWin.kind, pWin.kind)
				}
				if err := validateEffectsSubset(pWin.headers, cWin.headers, formatHost(h, freshLabel), formatPort(p, freshPort)); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func rulesEqual(a, b []*ateapipb.EgressRule) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !proto.Equal(a[i], b[i]) {
			return false
		}
	}
	return true
}

func parsePolicy(label string, rules []*ateapipb.EgressRule) ([]parsedRule, error) {
	parsed := make([]parsedRule, 0, len(rules))
	type tieKey struct {
		pattern string
		port    int32 // 0 means AllPorts
	}
	seen := make(map[tieKey]int)

	for i, rule := range rules {
		pr, err := parseRule(label, i, rule)
		if err != nil {
			return nil, err
		}
		for _, pat := range pr.patterns {
			if pr.allPorts {
				k := tieKey{pattern: pat.raw, port: 0}
				if prev, dup := seen[k]; dup {
					return nil, fmt.Errorf("%s egress rules %d and %d tie on hostname %q (all ports)", label, prev, i, pat.raw)
				}
				seen[k] = i
			} else {
				for p := range pr.ports {
					k := tieKey{pattern: pat.raw, port: p}
					if prev, dup := seen[k]; dup {
						return nil, fmt.Errorf("%s egress rules %d and %d tie on hostname %q port %d", label, prev, i, pat.raw, p)
					}
					seen[k] = i
				}
			}
		}
		parsed = append(parsed, pr)
	}
	return parsed, nil
}

func parseRule(label string, idx int, rule *ateapipb.EgressRule) (parsedRule, error) {
	if rule == nil {
		return parsedRule{}, fmt.Errorf("%s egress[%d]: rule must not be nil", label, idx)
	}
	// Fail closed on unknown EgressRule fields (e.g. a future Substrate rule kind).
	if len(rule.ProtoReflect().GetUnknown()) > 0 {
		return parsedRule{}, fmt.Errorf("%s egress[%d]: unsupported unknown EgressRule field", label, idx)
	}

	httpRule := rule.GetHttp()
	httpsRule := rule.GetHttps()
	tlsRule := rule.GetTlsPassthrough()

	var (
		kind      ruleKind
		hostnames []string
		portsMsg  *ateapipb.Ports
		effects   *ateapipb.HttpRuleEffects
	)
	switch {
	case httpRule != nil && httpsRule == nil && tlsRule == nil:
		if len(httpRule.ProtoReflect().GetUnknown()) > 0 {
			return parsedRule{}, fmt.Errorf("%s egress[%d].http: unsupported unknown field", label, idx)
		}
		kind = kindHTTP
		hostnames = httpRule.GetHostnames()
		portsMsg = httpRule.GetPorts()
		effects = httpRule.GetEffects()
	case httpsRule != nil && httpRule == nil && tlsRule == nil:
		if len(httpsRule.ProtoReflect().GetUnknown()) > 0 {
			return parsedRule{}, fmt.Errorf("%s egress[%d].https: unsupported unknown field", label, idx)
		}
		kind = kindHTTPS
		hostnames = httpsRule.GetHostnames()
		portsMsg = httpsRule.GetPorts()
		effects = httpsRule.GetEffects()
	case tlsRule != nil && httpRule == nil && httpsRule == nil:
		if len(tlsRule.ProtoReflect().GetUnknown()) > 0 {
			return parsedRule{}, fmt.Errorf("%s egress[%d].tlsPassthrough: unsupported unknown field", label, idx)
		}
		kind = kindTLSPassthrough
		hostnames = tlsRule.GetHostnames()
		portsMsg = tlsRule.GetPorts()
	default:
		return parsedRule{}, fmt.Errorf("%s egress[%d]: unsupported or ambiguous rule kind (expected exactly one of http, https, or tlsPassthrough)", label, idx)
	}

	if len(hostnames) == 0 {
		return parsedRule{}, fmt.Errorf("%s egress[%d].%s: at least one hostname is required", label, idx, kind)
	}
	patterns := make([]hostPattern, 0, len(hostnames))
	seenPatterns := make(map[string]struct{}, len(hostnames))
	for _, h := range hostnames {
		pat, err := parseHostPattern(h)
		if err != nil {
			return parsedRule{}, fmt.Errorf("%s egress[%d].%s: %w", label, idx, kind, err)
		}
		if _, dup := seenPatterns[pat.raw]; dup {
			continue
		}
		seenPatterns[pat.raw] = struct{}{}
		patterns = append(patterns, pat)
	}

	allPorts, ports, err := parsePorts(kind, portsMsg)
	if err != nil {
		return parsedRule{}, fmt.Errorf("%s egress[%d].%s: %w", label, idx, kind, err)
	}

	headers, err := parseEffects(label, idx, kind, effects)
	if err != nil {
		return parsedRule{}, err
	}

	return parsedRule{
		index:    idx,
		kind:     kind,
		patterns: patterns,
		allPorts: allPorts,
		ports:    ports,
		headers:  headers,
	}, nil
}

func parseHostPattern(h string) (hostPattern, error) {
	if h == "" {
		return hostPattern{}, errors.New("hostname pattern must not be empty")
	}
	norm := strings.ToLower(strings.TrimSpace(h))
	if norm != h || strings.HasSuffix(norm, ".") || strings.ContainsAny(norm, " \t:/") {
		return hostPattern{}, fmt.Errorf("invalid hostname pattern %q", h)
	}
	if norm == "*" {
		return hostPattern{raw: "*", kind: patternStar}, nil
	}
	if strings.HasPrefix(norm, "*.") {
		suffix := norm[2:]
		if suffix == "" || strings.Contains(suffix, "*") || strings.HasPrefix(suffix, ".") {
			return hostPattern{}, fmt.Errorf("invalid wildcard hostname %q", h)
		}
		return hostPattern{raw: norm, kind: patternWildcard, suffix: suffix}, nil
	}
	if strings.Contains(norm, "*") {
		return hostPattern{}, fmt.Errorf("invalid wildcard hostname %q", h)
	}
	return hostPattern{raw: norm, kind: patternExact}, nil
}

func parsePorts(kind ruleKind, p *ateapipb.Ports) (all bool, nums map[int32]struct{}, err error) {
	if p != nil && len(p.ProtoReflect().GetUnknown()) > 0 {
		return false, nil, errors.New("ports: unsupported unknown field")
	}
	hasAll := p.GetAll() != nil
	numbers := p.GetNumbers()
	if hasAll && len(numbers) > 0 {
		return false, nil, errors.New("ports: cannot set both all and numbers")
	}
	if hasAll {
		return true, nil, nil
	}
	if len(numbers) == 0 {
		switch kind {
		case kindHTTP:
			return false, map[int32]struct{}{80: {}}, nil
		case kindHTTPS:
			return false, map[int32]struct{}{443: {}}, nil
		default:
			return false, nil, errors.New("ports: required for tlsPassthrough")
		}
	}
	nums = make(map[int32]struct{}, len(numbers))
	for _, n := range numbers {
		if n < 1 || n > 65535 {
			return false, nil, fmt.Errorf("ports: invalid port %d", n)
		}
		nums[n] = struct{}{}
	}
	return false, nums, nil
}

func parseEffects(label string, idx int, kind ruleKind, effects *ateapipb.HttpRuleEffects) (map[string]*ateapipb.CredentialHeader, error) {
	if effects == nil {
		return nil, nil
	}
	if len(effects.ProtoReflect().GetUnknown()) > 0 {
		return nil, fmt.Errorf("%s egress[%d].%s.effects: unsupported unknown field", label, idx, kind)
	}
	headers := make(map[string]*ateapipb.CredentialHeader, len(effects.GetReplaceHeaders()))
	for j, h := range effects.GetReplaceHeaders() {
		if h == nil {
			return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d]: must not be nil", label, idx, kind, j)
		}
		if len(h.ProtoReflect().GetUnknown()) > 0 {
			return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d]: unsupported unknown field", label, idx, kind, j)
		}
		name := strings.TrimSpace(h.GetHeader())
		if name == "" {
			return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d]: header is required", label, idx, kind, j)
		}
		hasURI := h.GetCredentialUri() != ""
		hasJWT := h.GetActorJwt() != nil
		if hasURI == hasJWT {
			return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d]: exactly one of credentialUri or actorJwt is required", label, idx, kind, j)
		}
		if hasJWT {
			jwt := h.GetActorJwt()
			if len(jwt.ProtoReflect().GetUnknown()) > 0 {
				return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d].actorJwt: unsupported unknown field", label, idx, kind, j)
			}
			if len(jwt.GetAudiences()) == 0 || jwt.GetExpirationSeconds() <= 0 {
				return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders[%d].actorJwt: audiences and positive expirationSeconds are required", label, idx, kind, j)
			}
		}
		key := strings.ToLower(name)
		if _, dup := headers[key]; dup {
			return nil, fmt.Errorf("%s egress[%d].%s.effects.replaceHeaders: duplicate header %q", label, idx, kind, name)
		}
		headers[key] = h
	}
	return headers, nil
}

func (p hostPattern) matches(host string) bool {
	switch p.kind {
	case patternExact:
		return host == p.raw
	case patternWildcard:
		// "*.example.com" matches exactly one non-empty leftmost label.
		if !strings.HasSuffix(host, "."+p.suffix) {
			return false
		}
		left := strings.TrimSuffix(host, "."+p.suffix)
		return left != "" && !strings.Contains(left, ".")
	case patternStar:
		return host != ""
	}
	return false
}

// matchRank reports whether r matches (host, port) and its Substrate precedence
// rank: exact hostname beats wildcard; explicit port beats all-ports.
func (r parsedRule) matchRank(host string, port int32) (matched bool, hostRank int, portRank int) {
	if !r.allPorts {
		if _, ok := r.ports[port]; !ok {
			return false, 0, 0
		}
		portRank = 1
	}
	hostRank = -1
	for _, pat := range r.patterns {
		if pat.matches(host) {
			rank := int(pat.kind)
			if rank > hostRank {
				hostRank = rank
			}
		}
	}
	if hostRank < 0 {
		return false, 0, 0
	}
	return true, hostRank, portRank
}

// decideRule returns the single winning rule for (host, port) under Substrate's
// precedence criteria, or nil if no rule matches.
func decideRule(rules []parsedRule, host string, port int32) (*parsedRule, error) {
	var best *parsedRule
	bestHostRank, bestPortRank := -1, -1
	tied := false
	for i := range rules {
		ok, hr, pr := rules[i].matchRank(host, port)
		if !ok {
			continue
		}
		if best == nil || hr > bestHostRank || (hr == bestHostRank && pr > bestPortRank) {
			best = &rules[i]
			bestHostRank, bestPortRank = hr, pr
			tied = false
		} else if hr == bestHostRank && pr == bestPortRank {
			tied = true
		}
	}
	if tied {
		return nil, errors.New("multiple rules tie with identical specificity")
	}
	return best, nil
}

func validateEffectsSubset(ceiling, child map[string]*ateapipb.CredentialHeader, host, port string) error {
	keys := make([]string, 0, len(child))
	for k := range child {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, key := range keys {
		ch := child[key]
		ph, ok := ceiling[key]
		if !ok {
			return fmt.Errorf("host %q port %s: header %q is not permitted by ceiling gateway", host, port, ch.GetHeader())
		}
		if ch.GetPrefix() != ph.GetPrefix() {
			return fmt.Errorf("host %q port %s: header %q prefix %q does not match ceiling prefix %q",
				host, port, ch.GetHeader(), ch.GetPrefix(), ph.GetPrefix())
		}
		if ch.GetCredentialUri() != "" {
			if ph.GetCredentialUri() == "" || ch.GetCredentialUri() != ph.GetCredentialUri() {
				return fmt.Errorf("host %q port %s: header %q credentialUri %q is not permitted by ceiling gateway",
					host, port, ch.GetHeader(), ch.GetCredentialUri())
			}
			continue
		}
		cJWT := ch.GetActorJwt()
		pJWT := ph.GetActorJwt()
		if pJWT == nil {
			return fmt.Errorf("host %q port %s: header %q actorJwt is not permitted by ceiling gateway",
				host, port, ch.GetHeader())
		}
		parentAuds := make(map[string]struct{}, len(pJWT.GetAudiences()))
		for _, a := range pJWT.GetAudiences() {
			parentAuds[a] = struct{}{}
		}
		for _, a := range cJWT.GetAudiences() {
			if _, allowed := parentAuds[a]; !allowed {
				return fmt.Errorf("host %q port %s: header %q actorJwt audience %q is not permitted by ceiling gateway",
					host, port, ch.GetHeader(), a)
			}
		}
		if cJWT.GetExpirationSeconds() > pJWT.GetExpirationSeconds() {
			return fmt.Errorf("host %q port %s: header %q actorJwt expirationSeconds %d exceeds ceiling %d",
				host, port, ch.GetHeader(), cJWT.GetExpirationSeconds(), pJWT.GetExpirationSeconds())
		}
	}
	return nil
}

func pickFreshLabel(exactHosts, wildcardDomains map[string]struct{}) string {
	for i := 0; ; i++ {
		cand := fmt.Sprintf("ax-wild-%d", i)
		if _, clash := exactHosts[cand+".invalid"]; clash {
			continue
		}
		clashed := false
		for d := range wildcardDomains {
			if _, ok := exactHosts[cand+"."+d]; ok {
				clashed = true
				break
			}
		}
		if !clashed {
			return cand
		}
	}
}

func pickFreshPort(explicitPorts map[int32]struct{}) int32 {
	for p := int32(1); p <= 65535; p++ {
		if _, used := explicitPorts[p]; !used {
			return p
		}
	}
	return 0
}

func witnessHosts(patterns []hostPattern, exactHosts, wildcardDomains []string, freshLabel string) []string {
	var out []string
	seen := make(map[string]struct{})
	add := func(h string) {
		if _, ok := seen[h]; !ok {
			seen[h] = struct{}{}
			out = append(out, h)
		}
	}
	for _, pat := range patterns {
		switch pat.kind {
		case patternExact:
			add(pat.raw)
		case patternWildcard:
			add(freshLabel + "." + pat.suffix)
			for _, eh := range exactHosts {
				if pat.matches(eh) {
					add(eh)
				}
			}
		case patternStar:
			add(freshLabel + ".invalid")
			for _, eh := range exactHosts {
				add(eh)
			}
			for _, d := range wildcardDomains {
				add(freshLabel + "." + d)
			}
		}
	}
	return out
}

func witnessPorts(r parsedRule, explicitPorts []int32, freshPort int32) []int32 {
	if !r.allPorts {
		out := make([]int32, 0, len(r.ports))
		for p := range r.ports {
			out = append(out, p)
		}
		slices.Sort(out)
		return out
	}
	out := make([]int32, 0, len(explicitPorts)+1)
	out = append(out, explicitPorts...)
	if freshPort > 0 {
		out = append(out, freshPort)
	}
	return out
}

func formatHost(h, freshLabel string) string {
	if h == freshLabel+".invalid" {
		return "*"
	}
	prefix := freshLabel + "."
	if strings.HasPrefix(h, prefix) {
		return "*." + strings.TrimPrefix(h, prefix)
	}
	return h
}

func formatPort(p, freshPort int32) string {
	if freshPort > 0 && p == freshPort {
		return "all"
	}
	return fmt.Sprintf("%d", p)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

func sortedPortsList(m map[int32]struct{}) []int32 {
	out := make([]int32, 0, len(m))
	for p := range m {
		out = append(out, p)
	}
	slices.Sort(out)
	return out
}
