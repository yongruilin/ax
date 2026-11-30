#!/usr/bin/env bash
# Copyright 2026 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Automated 4-step live Kind demo of AX InteractionsService with server-side
# `run_in_sandbox` orchestration, native REQUIRES_ACTION human approval,
# PostgreSQL durability across an ax-server restart, and session task auditing.
#
# Usage:
#   ./hack/demo-agent-interactions.sh
#
# Environment variables:
#   KIND_CONTEXT          Kubeconfig context of the Kind cluster (default: kind-ax-e2e)
#   KUBECONFIG            Path to kubeconfig (auto-detects .tmp/kubeconfig-<cluster> if needed)
#   AX_SYSTEM_NAMESPACE   Namespace where AX runs (default: ax-system)
#   REGISTRY_ADDR         Local container registry address (default: localhost:5001)
#   CONTAINER_CLI         Container engine: docker or podman (auto-detected)
#   SKIP_BUILD            Set to true to reuse already-deployed images & ax-server
#   AX_TASK_IMAGE         Digest-pinned ax-runner image (required if SKIP_BUILD=true and not auto-detected)
#   USE_REAL_GEMINI       Set to 1 to call the real Gemini API instead of the in-cluster mock-gemini
#   GEMINI_API_KEY        Required when USE_REAL_GEMINI=1 (if default/gemini-api-secret does not exist)

set -euo pipefail
export GOWORK=off

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
E2E_MANIFESTS_DIR="${REPO_ROOT}/test/e2e/manifests"

KIND_CONTEXT="${KIND_CONTEXT:-kind-ax-e2e}"
AX_SYSTEM_NAMESPACE="${AX_SYSTEM_NAMESPACE:-ax-system}"
REGISTRY_ADDR="${REGISTRY_ADDR:-localhost:5001}"
SKIP_BUILD="${SKIP_BUILD:-false}"
USE_REAL_GEMINI="${USE_REAL_GEMINI:-0}"
GOARCH="${IMAGE_ARCH:-$(go env GOARCH)}"
CONTAINER_CLI="${CONTAINER_CLI:-$(command -v docker || command -v podman || true)}"

# Avoid corporate proxies intercepting localhost port-forwards.
export NO_PROXY="${NO_PROXY:+${NO_PROXY},}127.0.0.1,localhost"
export no_proxy="${no_proxy:+${no_proxy},}127.0.0.1,localhost"

# Auto-detect the E2E kubeconfig created by hack/setup-e2e-kind.sh when
# KIND_CONTEXT is not in the default kubeconfig.
if [[ -z "${KUBECONFIG:-}" ]]; then
  if ! kubectl config get-contexts -o name 2> /dev/null | grep -qx "${KIND_CONTEXT}"; then
    candidate_kc="${REPO_ROOT}/.tmp/kubeconfig-${KIND_CONTEXT#kind-}"
    if [[ -f "${candidate_kc}" ]]; then
      export KUBECONFIG="${candidate_kc}"
    fi
  fi
fi

DEMO_TMP="$(mktemp -d "${TMPDIR:-/tmp}/ax-demo-XXXXXX")"

# Use an isolated temporary DOCKER_CONFIG so expired credential helpers in
# ~/.docker/config.json do not break pulling base images or pushing locally.
if [[ -z "${DOCKER_CONFIG:-}" ]]; then
  export DOCKER_CONFIG="${DEMO_TMP}/docker-config"
  mkdir -p "${DOCKER_CONFIG}"
  printf '{}\n' > "${DOCKER_CONFIG}/config.json"
fi

PF_PID=""
PF_PORT=""
AX_SERVER=""
AX_BIN="${AX_BIN:-${REPO_ROOT}/bin/ax}"
IX1_ID=""
TASK1_NAME=""
TASK2_NAME=""
CREATED_GEMINI_SECRET=0
SET_MOCK_GEMINI_ENV=0
DEPLOYED_MOCK_GEMINI=0
CLEANED_UP=0

bold=$'\033[1m' cyan=$'\033[36m' green=$'\033[32m' red=$'\033[31m' reset=$'\033[0m'

log() {
  printf '\n%s==> %s%s\n' "${bold}" "$*" "${reset}" >&2
}

step() {
  printf '\n%s━━ %s%s\n' "${bold}${cyan}" "$*" "${reset}"
}

ok() {
  printf '%s[OK]%s %s\n' "${green}" "${reset}" "$*"
}

fail() {
  printf '%s[FAIL]%s %s\n' "${red}" "${reset}" "$*" >&2
  exit 1
}

is_true() {
  case "${1:-}" in
    1 | true | TRUE | yes | YES) return 0 ;;
    *) return 1 ;;
  esac
}

k() {
  kubectl --context "${KIND_CONTEXT}" "$@"
}

stop_port_forward() {
  if [[ -n "${PF_PID}" ]]; then
    kill "${PF_PID}" 2> /dev/null || true
    wait "${PF_PID}" 2> /dev/null || true
    PF_PID=""
    PF_PORT=""
  fi
}

start_port_forward() {
  stop_port_forward
  PF_PORT="$(python3 -c 'import socket; s = socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')"
  k -n "${AX_SYSTEM_NAMESPACE}" port-forward svc/ax-server "${PF_PORT}:8080" > "${DEMO_TMP}/port-forward.log" 2>&1 &
  PF_PID=$!
  AX_SERVER="http://127.0.0.1:${PF_PORT}"
  export AX_SERVER

  for _ in $(seq 1 60); do
    if ! kill -0 "${PF_PID}" 2> /dev/null; then
      cat "${DEMO_TMP}/port-forward.log" >&2 || true
      fail "port-forward to svc/ax-server exited unexpectedly"
    fi
    if curl -fsS "${AX_SERVER}/healthz" > /dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  cat "${DEMO_TMP}/port-forward.log" >&2 || true
  fail "timed out waiting for port-forward to ${AX_SERVER}/healthz"
}

build_and_push() {
  local tag="$1"
  shift
  "${CONTAINER_CLI}" build -q --platform "linux/${GOARCH}" -t "${tag}" "$@" "${REPO_ROOT}" > /dev/null
  if "${CONTAINER_CLI}" --version 2> /dev/null | grep -qi podman; then
    local digest_file="${DEMO_TMP}/digest-$(date +%s%N)"
    local push_args=(-q --digestfile "${digest_file}")
    case "${tag}" in
      localhost[:/]* | 127.0.0.1[:/]*) push_args+=(--tls-verify=false) ;;
    esac
    "${CONTAINER_CLI}" push "${push_args[@]}" "${tag}" > /dev/null
    printf '%s@%s\n' "${tag%:*}" "$(cat "${digest_file}")"
  else
    "${CONTAINER_CLI}" push -q "${tag}" > /dev/null
    "${CONTAINER_CLI}" image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "${tag}" |
      grep "^${tag%:*}@" | head -n1
  fi
}

render_e2e_manifest() {
  local manifest="${E2E_MANIFESTS_DIR}/$1"
  sed -e "s|\${AX_SYSTEM_NAMESPACE}|${AX_SYSTEM_NAMESPACE}|g" \
    -e "s|\${AX_SERVER_IMAGE}|${AX_SERVER_IMAGE}|g" \
    -e "s|\${AX_RUNNER_VOLUME_IMAGE}|${AX_RUNNER_VOLUME_IMAGE}|g" \
    "${manifest}"
}

cleanup() {
  if [[ "${CLEANED_UP}" == "1" ]]; then
    return 0
  fi
  CLEANED_UP=1
  set +e

  log "Cleaning up demo resources..."
  if [[ -n "${AX_SERVER}" ]] && curl -fsS "${AX_SERVER}/healthz" > /dev/null 2>&1 && [[ -x "${AX_BIN}" ]]; then
    if [[ -n "${IX1_ID}" ]]; then
      local session_tasks t
      session_tasks="$("${AX_BIN}" --server "${AX_SERVER}" get tasks --session "${IX1_ID}" 2> /dev/null | awk 'NR > 1 { print $1 }')"
      while IFS= read -r t; do
        [[ -n "${t}" ]] && "${AX_BIN}" --server "${AX_SERVER}" delete task "${t}" > /dev/null 2>&1 || true
      done <<< "${session_tasks}"
    fi
    for t in "${TASK1_NAME}" "${TASK2_NAME}"; do
      [[ -n "${t}" ]] && "${AX_BIN}" --server "${AX_SERVER}" delete task "${t}" > /dev/null 2>&1 || true
    done
    "${AX_BIN}" --server "${AX_SERVER}" delete agent bug-fixer > /dev/null 2>&1 || true
    "${AX_BIN}" --server "${AX_SERVER}" delete workspace calc-repo > /dev/null 2>&1 || true
  fi

  stop_port_forward

  if [[ "${DEPLOYED_MOCK_GEMINI}" == "1" ]]; then
    k -n "${AX_SYSTEM_NAMESPACE}" delete deployment mock-gemini --ignore-not-found > /dev/null 2>&1 || true
    k -n "${AX_SYSTEM_NAMESPACE}" delete service mock-gemini --ignore-not-found > /dev/null 2>&1 || true
  fi
  if [[ "${CREATED_GEMINI_SECRET}" == "1" ]]; then
    k -n default delete secret gemini-api-secret --ignore-not-found > /dev/null 2>&1 || true
  fi
  if [[ "${SET_MOCK_GEMINI_ENV}" == "1" ]]; then
    k -n "${AX_SYSTEM_NAMESPACE}" set env deployment/ax-server GEMINI_API_BASE_URL- > /dev/null 2>&1 || true
    k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s > /dev/null 2>&1 || true
  fi

  rm -rf "${DEMO_TMP}"
}
trap cleanup EXIT

# Verify cluster connectivity upfront.
k cluster-info > /dev/null 2>&1 || fail "cannot reach Kubernetes context '${KIND_CONTEXT}' (check KIND_CONTEXT / KUBECONFIG)"

# -----------------------------------------------------------------------------
# Build & rollout AX binaries/images (unless SKIP_BUILD=true)
# -----------------------------------------------------------------------------
if ! is_true "${SKIP_BUILD}"; then
  [[ -n "${CONTAINER_CLI}" ]] || fail "neither docker nor podman found in PATH (set CONTAINER_CLI or SKIP_BUILD=true)"
  log "Building ax CLI, ax-server, and ax-runner (linux/${GOARCH})..."
  (
    cd "${REPO_ROOT}"
    mkdir -p bin "bin/linux_${GOARCH}"
    CGO_ENABLED=0 go build -o "${AX_BIN}" ./cmd/ax
    CGO_ENABLED=0 GOOS=linux GOARCH="${GOARCH}" go build -o "bin/linux_${GOARCH}/ax-server" ./cmd/ax-server
    CGO_ENABLED=0 GOOS=linux GOARCH="${GOARCH}" go build -o "bin/linux_${GOARCH}/ax-runner" ./cmd/ax-runner
  )

  log "Building and pushing demo images to ${REGISTRY_ADDR}..."
  AX_SERVER_IMAGE="$(build_and_push "${REGISTRY_ADDR}/ax-server:demo" \
    --build-arg TARGETARCH="${GOARCH}" -f "${REPO_ROOT}/Dockerfile.server")"
  AX_TASK_IMAGE="$(build_and_push "${REGISTRY_ADDR}/ax-runner:demo" \
    --build-arg TARGETARCH="${GOARCH}" -f "${REPO_ROOT}/Dockerfile.runner")"
  AX_RUNNER_VOLUME_IMAGE="$(build_and_push "${REGISTRY_ADDR}/ax-runner-volume:demo" \
    --build-arg TARGETARCH="${GOARCH}" -f "${REPO_ROOT}/Dockerfile.runner-volume")"
  export AX_SERVER_IMAGE AX_TASK_IMAGE AX_RUNNER_VOLUME_IMAGE
  printf '  AX_SERVER_IMAGE=%s\n  AX_TASK_IMAGE=%s\n  AX_RUNNER_VOLUME_IMAGE=%s\n' \
    "${AX_SERVER_IMAGE}" "${AX_TASK_IMAGE}" "${AX_RUNNER_VOLUME_IMAGE}"

  log "Rolling out ax-server in ${AX_SYSTEM_NAMESPACE}..."
  render_e2e_manifest ax-server.yaml | k apply -f -
  k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s
else
  log "SKIP_BUILD=true: reusing deployed ax-server and images..."
  if [[ ! -x "${AX_BIN}" ]]; then
    mkdir -p "$(dirname "${AX_BIN}")"
    (cd "${REPO_ROOT}" && CGO_ENABLED=0 go build -o "${AX_BIN}" ./cmd/ax)
  fi
  if [[ -z "${AX_TASK_IMAGE:-}" && -f "${REPO_ROOT}/bin/ax-runner.digest" ]]; then
    AX_TASK_IMAGE="${REGISTRY_ADDR}/ax-runner@$(cat "${REPO_ROOT}/bin/ax-runner.digest")"
  fi
  if [[ -z "${AX_TASK_IMAGE:-}" && -f "${REPO_ROOT}/.tmp/e2e.env" ]]; then
    AX_TASK_IMAGE="$(bash -c 'source "$1" && printf %s "${AX_E2E_TASK_IMAGE:-}"' _ "${REPO_ROOT}/.tmp/e2e.env")"
  fi
  if [[ "${AX_TASK_IMAGE:-}" != *@sha256:* ]]; then
    fail "SKIP_BUILD=true requires AX_TASK_IMAGE (digest-pinned @sha256:...) to be set or discoverable in bin/ax-runner.digest / .tmp/e2e.env"
  fi
  k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s
fi

# Build the Go Interactions client binary once for Turn 1 and Turn 2.
log "Building examples/agent-sandbox client..."
(cd "${REPO_ROOT}" && go build -o "${DEMO_TMP}/agent-sandbox" ./examples/agent-sandbox)

# -----------------------------------------------------------------------------
# Configure Gemini backend (in-cluster mock-gemini by default; USE_REAL_GEMINI=1 for real API)
# -----------------------------------------------------------------------------
if is_true "${USE_REAL_GEMINI}"; then
  log "USE_REAL_GEMINI=1: configuring real Gemini API backend..."
  if ! k -n default get secret gemini-api-secret > /dev/null 2>&1; then
    [[ -n "${GEMINI_API_KEY:-}" ]] || fail "USE_REAL_GEMINI=1 requires GEMINI_API_KEY or an existing default/gemini-api-secret"
    k -n default create secret generic gemini-api-secret \
      --from-literal=GEMINI_API_KEY="${GEMINI_API_KEY}" > /dev/null
    CREATED_GEMINI_SECRET=1
  fi
  k -n "${AX_SYSTEM_NAMESPACE}" set env deployment/ax-server GEMINI_API_BASE_URL- > /dev/null 2>&1 || true
  k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s
else
  log "Deploying deterministic in-cluster mock-gemini (reusing ${AX_TASK_IMAGE})..."
  sed -e "s|\${AX_SYSTEM_NAMESPACE}|${AX_SYSTEM_NAMESPACE}|g" \
    -e "s|\${AX_TASK_IMAGE}|${AX_TASK_IMAGE}|g" << 'EOF' | k apply -f -
apiVersion: apps/v1
kind: Deployment
metadata:
  name: mock-gemini
  namespace: ${AX_SYSTEM_NAMESPACE}
  labels:
    app.kubernetes.io/name: mock-gemini
spec:
  replicas: 1
  selector:
    matchLabels:
      app.kubernetes.io/name: mock-gemini
  template:
    metadata:
      labels:
        app.kubernetes.io/name: mock-gemini
    spec:
      containers:
        - name: mock-gemini
          image: ${AX_TASK_IMAGE}
          imagePullPolicy: IfNotPresent
          command:
            - python3
            - -u
            - -c
            - |
              import http.server
              import json

              class MockGeminiHandler(http.server.BaseHTTPRequestHandler):
                  def _send_json(self, code, payload):
                      body = json.dumps(payload).encode("utf-8")
                      self.send_response(code)
                      self.send_header("Content-Type", "application/json")
                      self.send_header("Content-Length", str(len(body)))
                      self.end_headers()
                      self.wfile.write(body)

                  def do_GET(self):
                      if self.path == "/healthz":
                          body = b"ok\n"
                          self.send_response(200)
                          self.send_header("Content-Length", str(len(body)))
                          self.end_headers()
                          self.wfile.write(body)
                          return
                      self.send_response(404)
                      self.end_headers()

                  def do_POST(self):
                      if self.path != "/v1beta/interactions":
                          self.send_response(404)
                          self.end_headers()
                          return
                      length = int(self.headers.get("Content-Length", "0"))
                      req = json.loads(self.rfile.read(length).decode("utf-8"))
                      inputs = req.get("input", [])
                      sandbox_results = [
                          s for s in inputs
                          if s.get("type") == "function_result" and s.get("name") == "run_in_sandbox"
                      ]
                      approve_results = [
                          s for s in inputs
                          if s.get("type") == "function_result" and s.get("name") == "approve_patch"
                      ]
                      print(
                          f"mock-gemini: inputs={len(inputs)} sandbox_results={len(sandbox_results)} approve_results={len(approve_results)}",
                          flush=True,
                      )

                      if len(sandbox_results) == 0 and len(approve_results) == 0:
                          resp = {
                              "id": "mock-call-1",
                              "status": "requires_action",
                              "steps": [
                                  {
                                      "type": "function_call",
                                      "id": "sb-1",
                                      "name": "run_in_sandbox",
                                      "arguments": {
                                          "script": "echo GEMINI_API_KEY_SET=${GEMINI_API_KEY:-}; python3 -m unittest test_calc.py",
                                      },
                                  }
                              ],
                          }
                      elif len(sandbox_results) == 1 and len(approve_results) == 0:
                          resp = {
                              "id": "mock-call-2",
                              "status": "requires_action",
                              "steps": [
                                  {
                                      "type": "function_call",
                                      "id": "ap-1",
                                      "name": "approve_patch",
                                      "arguments": {
                                          "summary": "Fix calc.py:2 return a - b -> return a + b and verify in fresh isolated sandbox",
                                      },
                                  }
                              ],
                          }
                      elif len(approve_results) >= 1 and len(sandbox_results) < 2:
                          approved = bool((approve_results[-1].get("result") or {}).get("approved"))
                          if approved:
                              resp = {
                                  "id": "mock-call-3",
                                  "status": "requires_action",
                                  "steps": [
                                      {
                                          "type": "function_call",
                                          "id": "sb-2",
                                          "name": "run_in_sandbox",
                                          "arguments": {
                                              "script": "printf 'def add(a, b):\\n    return a + b\\n' > calc.py && python3 -m unittest test_calc.py",
                                          },
                                      }
                                  ],
                              }
                          else:
                              resp = {
                                  "id": "mock-call-declined",
                                  "status": "completed",
                                  "steps": [
                                      {
                                          "type": "model_output",
                                          "content": [
                                              {
                                                  "type": "text",
                                                  "text": "Patch approval declined; leaving calc.py unchanged.",
                                              }
                                          ],
                                      }
                                  ],
                              }
                      else:
                          resp = {
                              "id": "mock-call-4",
                              "status": "completed",
                              "steps": [
                                  {
                                      "type": "model_output",
                                      "content": [
                                          {
                                              "type": "text",
                                              "text": "Fixed calc.py and verified in isolated AX sandbox task — all tests pass!",
                                          }
                                      ],
                                  }
                              ],
                          }
                      self._send_json(200, resp)

              server = http.server.ThreadingHTTPServer(("", 8080), MockGeminiHandler)
              server.serve_forever()
          ports:
            - containerPort: 8080
              name: http
          readinessProbe:
            httpGet:
              path: /healthz
              port: 8080
            initialDelaySeconds: 1
            periodSeconds: 2
---
apiVersion: v1
kind: Service
metadata:
  name: mock-gemini
  namespace: ${AX_SYSTEM_NAMESPACE}
  labels:
    app.kubernetes.io/name: mock-gemini
spec:
  ports:
    - port: 8080
      targetPort: 8080
      name: http
  selector:
    app.kubernetes.io/name: mock-gemini
EOF
  DEPLOYED_MOCK_GEMINI=1
  k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/mock-gemini --timeout=120s

  if ! k -n default get secret gemini-api-secret > /dev/null 2>&1; then
    k -n default create secret generic gemini-api-secret \
      --from-literal=GEMINI_API_KEY="mock-demo-api-key" > /dev/null
    CREATED_GEMINI_SECRET=1
  fi

  k -n "${AX_SYSTEM_NAMESPACE}" set env deployment/ax-server \
    "GEMINI_API_BASE_URL=http://mock-gemini.${AX_SYSTEM_NAMESPACE}.svc.cluster.local:8080" > /dev/null
  SET_MOCK_GEMINI_ENV=1
  k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s
fi

start_port_forward

# -----------------------------------------------------------------------------
# Step 1: Apply Workspace calc-repo + Agent bug-fixer
# -----------------------------------------------------------------------------
step "Step 1: Apply Workspace (calc-repo) and air-gapped Agent (bug-fixer)"

# Remove any leftover demo Agent/Workspace from an aborted run so the workspace
# always pre-warms with the current AX_TASK_IMAGE.
"${AX_BIN}" --server "${AX_SERVER}" delete agent bug-fixer > /dev/null 2>&1 || true
"${AX_BIN}" --server "${AX_SERVER}" delete workspace calc-repo > /dev/null 2>&1 || true

sed -E "s|ghcr\.io/google/ax/ax-runner@sha256:[0-9a-f]+|${AX_TASK_IMAGE}|g" \
  "${REPO_ROOT}/examples/agent-sandbox/agent.yaml" > "${DEMO_TMP}/agent.yaml"
grep -Fq "${AX_TASK_IMAGE}" "${DEMO_TMP}/agent.yaml" || fail "failed to substitute AX_TASK_IMAGE into examples/agent-sandbox/agent.yaml"

"${AX_BIN}" --server "${AX_SERVER}" apply -f "${DEMO_TMP}/agent.yaml"
"${AX_BIN}" --server "${AX_SERVER}" get agents
ok "Workspace calc-repo pre-warmed and air-gapped Agent bug-fixer created (no Gateway)."

# -----------------------------------------------------------------------------
# Step 2: Turn 1 — Reproduce Bug in Isolated Sandbox -> Native REQUIRES_ACTION
# -----------------------------------------------------------------------------
step "Step 2: Turn 1 — Reproduce bug in isolated sandbox and pause on approve_patch"

"${DEMO_TMP}/agent-sandbox" \
  --server "${AX_SERVER}" \
  --atespace default \
  --agent bug-fixer \
  --turn1-only \
  --json-out "${DEMO_TMP}/turn1.json"

eval "$(
  python3 - "${DEMO_TMP}/turn1.json" "${USE_REAL_GEMINI}" << 'PYEOF'
import json
import shlex
import sys

path, use_real = sys.argv[1], sys.argv[2]
with open(path, encoding="utf-8") as f:
    data = json.load(f)

status = data.get("status", "")
if status != "INTERACTION_STATUS_REQUIRES_ACTION":
    sys.exit(f"Turn 1 status = {status!r}, want 'INTERACTION_STATUS_REQUIRES_ACTION'")

ix_id = data.get("interaction_id", "")
if not ix_id:
    sys.exit("Turn 1 missing interaction_id")

pending = data.get("pending_calls") or []
approve_calls = [c for c in pending if c.get("name") == "approve_patch"]
if not approve_calls or not approve_calls[0].get("id"):
    sys.exit(f"Turn 1 missing pending approve_patch call: {pending!r}")
call_id = approve_calls[0]["id"]

sb_results = data.get("sandbox_results") or []
if not sb_results:
    sys.exit("Turn 1 expected at least one run_in_sandbox result")

first_sb = sb_results[0]
task1 = first_sb.get("task", "")
exit1 = first_sb.get("exit_code")
out1 = first_sb.get("output", "")
if not task1:
    sys.exit("Turn 1 sandbox result missing task name")
if exit1 == 0:
    sys.exit(f"Turn 1 expected failing unittest (exit_code != 0), got exit_code=0, output={out1!r}")
if "FAIL" not in out1 and "AssertionError" not in out1:
    sys.exit(f"Turn 1 expected test_calc.py failure output, got:\n{out1}")

if use_real not in ("1", "true", "TRUE", "yes", "YES"):
    secret_lines = [line for line in out1.splitlines() if line.startswith("GEMINI_API_KEY_SET=")]
    if not secret_lines:
        sys.exit(f"Turn 1 missing GEMINI_API_KEY_SET= check in sandbox output:\n{out1}")
    if secret_lines[0] != "GEMINI_API_KEY_SET=":
        sys.exit(f"SECURITY FAILURE: GEMINI_API_KEY leaked into sandbox: {secret_lines[0]!r}")

print(f"IX1_ID={shlex.quote(ix_id)}")
print(f"CALL1_ID={shlex.quote(call_id)}")
print(f"TASK1_NAME={shlex.quote(task1)}")
PYEOF
)"

ok "Turn 1 stopped with INTERACTION_STATUS_REQUIRES_ACTION (ix=${IX1_ID}, call=${CALL1_ID}, task1=${TASK1_NAME})."
ok "Verified zero LLM secrets inside sandbox (GEMINI_API_KEY_SET= empty) and test_calc.py failed as expected."

# -----------------------------------------------------------------------------
# Step 3: Restart ax-server (Postgres Durability) + Turn 2 Approval
# -----------------------------------------------------------------------------
step "Step 3: Restart ax-server (prove Postgres durability) and resume Turn 2 with approval"

stop_port_forward
k -n "${AX_SYSTEM_NAMESPACE}" rollout restart deployment/ax-server
k -n "${AX_SYSTEM_NAMESPACE}" rollout status deployment/ax-server --timeout=180s
start_port_forward
ok "ax-server restarted cleanly and port-forward re-established (${AX_SERVER})."

"${DEMO_TMP}/agent-sandbox" \
  --server "${AX_SERVER}" \
  --atespace default \
  --agent bug-fixer \
  --previous-id "${IX1_ID}" \
  --call-id "${CALL1_ID}" \
  --approve \
  --json-out "${DEMO_TMP}/turn2.json"

eval "$(
  python3 - "${DEMO_TMP}/turn2.json" "${IX1_ID}" "${TASK1_NAME}" << 'PYEOF'
import json
import shlex
import sys

path, want_prev, task1 = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path, encoding="utf-8") as f:
    data = json.load(f)

status = data.get("status", "")
if status != "INTERACTION_STATUS_COMPLETED":
    sys.exit(f"Turn 2 status = {status!r}, want 'INTERACTION_STATUS_COMPLETED'")

prev_id = data.get("previous_interaction_id", "")
if prev_id != want_prev:
    sys.exit(f"Turn 2 previous_interaction_id = {prev_id!r}, want {want_prev!r}")

sb_results = data.get("sandbox_results") or []
if not sb_results:
    sys.exit("Turn 2 expected at least one run_in_sandbox result")

last_sb = sb_results[-1]
task2 = last_sb.get("task", "")
exit2 = last_sb.get("exit_code")
out2 = last_sb.get("output", "")
if not task2 or task2 == task1:
    sys.exit(f"Turn 2 expected a fresh isolated sandbox task distinct from {task1!r}, got {task2!r}")
if exit2 != 0:
    sys.exit(f"Turn 2 expected unittest to pass (exit_code=0), got exit_code={exit2}, output:\n{out2}")
if "OK" not in out2:
    sys.exit(f"Turn 2 expected 'OK' in unittest output, got:\n{out2}")

print(f"TASK2_NAME={shlex.quote(task2)}")
PYEOF
)"

ok "Turn 2 completed across ax-server restart in fresh isolated sandbox (task2=${TASK2_NAME}, exit=0, unittest OK)."

# -----------------------------------------------------------------------------
# Step 4: Audit Session Tasks & Clean Teardown
# -----------------------------------------------------------------------------
step "Step 4: Audit sandbox tasks by session ID and clean up"

session_table="$("${AX_BIN}" --server "${AX_SERVER}" get tasks --session "${IX1_ID}")"
printf '%s\n' "${session_table}"

grep -Fwq "${TASK1_NAME}" <<< "${session_table}" || fail "ax get tasks --session ${IX1_ID} missing Turn 1 task ${TASK1_NAME}"
grep -Fwq "${TASK2_NAME}" <<< "${session_table}" || fail "ax get tasks --session ${IX1_ID} missing Turn 2 task ${TASK2_NAME}"
ok "Both isolated sandbox tasks (${TASK1_NAME}, ${TASK2_NAME}) listed under --session ${IX1_ID}."

describe_out="$("${AX_BIN}" --server "${AX_SERVER}" describe task "${TASK2_NAME}")"
printf '\n%s\n' "${describe_out}"
grep -Fq "Session ID:   ${IX1_ID}" <<< "${describe_out}" || fail "ax describe task ${TASK2_NAME} missing Session ID:   ${IX1_ID}"
ok "ax describe task confirms Session ID: ${IX1_ID}."

cleanup
printf '\n%sAll 4 demo steps passed and cluster cleaned up.%s\n' "${green}${bold}" "${reset}"
