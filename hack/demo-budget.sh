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

# AX Core Budget API (v0.5 P0) 7-step live Kind demo.
#
# Usage:
#   ./hack/demo-budget.sh [flags]
#
# Flags:
#   --ax-bin <path>       Path to ax CLI binary (default: go build ./cmd/ax, else ./bin/ax or PATH)
#   --server <url>        AX server URL (default: $AX_SERVER or auto port-forward)
#   --image <digest-ref>  Digest-pinned task image override (default: .tmp/e2e.env or examples/simple.yaml)
#   --context <name>      Kube context for kubectl (default: ${KIND_CONTEXT:-kind-ax-e2e})
#   --keep                Keep demo resources after exit instead of cleaning up
#   --no-port-forward     Do not start an automatic kubectl port-forward to svc/ax-server
#   -h, --help            Show this help message
#
# Environment:
#   KIND_CONTEXT          Kind kube context (default: kind-ax-e2e)
#   AX_SYSTEM_NAMESPACE   Namespace running ax-server (default: ax-system)
#   AX_SERVER             AX server URL (same as --server)
#   AX_BIN                Path to ax CLI binary (same as --ax-bin)
#   AX_E2E_TASK_IMAGE     Digest-pinned task image override

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
EXAMPLES_DIR="${REPO_ROOT}/examples/budget"

# Snapshot pre-set env vars so they take precedence over .tmp/e2e.env defaults.
PRESET_KIND_CONTEXT="${KIND_CONTEXT:-}"
PRESET_KUBE_CONTEXT="${KUBE_CONTEXT:-}"
PRESET_KUBECONFIG="${KUBECONFIG:-}"
PRESET_AX_SYSTEM_NAMESPACE="${AX_SYSTEM_NAMESPACE:-}"
PRESET_AX_BIN="${AX_BIN:-}"
PRESET_AX_SERVER="${AX_SERVER:-}"
PRESET_TASK_IMAGE="${AX_E2E_TASK_IMAGE:-}"

FLAG_AX_BIN=""
FLAG_SERVER_URL=""
FLAG_TASK_IMAGE=""
FLAG_KIND_CONTEXT=""
KEEP=0
NO_PORT_FORWARD=0

TASK_NAME="budget-demo-task"
BUDGET_NAME="budget-demo"
WARNONLY_BUDGET_NAME="budget-warnonly-demo"
UNBUDGETED_TASK_NAME="unbudgeted-demo-task"
ATESPACE="default"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --ax-bin)
      FLAG_AX_BIN="${2:-}"
      shift 2
      ;;
    --server)
      FLAG_SERVER_URL="${2:-}"
      shift 2
      ;;
    --image)
      FLAG_TASK_IMAGE="${2:-}"
      shift 2
      ;;
    --context)
      FLAG_KIND_CONTEXT="${2:-}"
      shift 2
      ;;
    --keep)
      KEEP=1
      shift
      ;;
    --no-port-forward)
      NO_PORT_FORWARD=1
      shift
      ;;
    -h | --help)
      awk '/^# AX Core Budget API/{p=1} p&&!/^#/{exit} p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
      exit 0
      ;;
    *)
      echo "unknown argument: $1 (see --help)" >&2
      exit 2
      ;;
  esac
done

# Auto-source .tmp/e2e.env written by hack/setup-e2e-kind.sh when present.
if [[ -f "${REPO_ROOT}/.tmp/e2e.env" ]]; then
  # shellcheck source=/dev/null
  source "${REPO_ROOT}/.tmp/e2e.env"
fi

# Precedence: CLI flags > pre-set env vars > .tmp/e2e.env > defaults.
KUBECONFIG="${PRESET_KUBECONFIG:-${KUBECONFIG:-}}"
if [[ -n "${KUBECONFIG}" ]]; then
  export KUBECONFIG
fi
KIND_CONTEXT="${FLAG_KIND_CONTEXT:-${PRESET_KIND_CONTEXT:-${PRESET_KUBE_CONTEXT:-${KUBE_CONTEXT:-kind-ax-e2e}}}}"
AX_SYSTEM_NAMESPACE="${PRESET_AX_SYSTEM_NAMESPACE:-${AX_SYSTEM_NAMESPACE:-ax-system}}"
SERVER_URL="${FLAG_SERVER_URL:-${PRESET_AX_SERVER:-${AX_SERVER:-}}}"
TASK_IMAGE="${FLAG_TASK_IMAGE:-${PRESET_TASK_IMAGE:-${AX_E2E_TASK_IMAGE:-}}}"
E2E_AX_BIN="${AX_BIN:-}"
AX_BIN="${FLAG_AX_BIN:-${PRESET_AX_BIN:-}}"

# Auto-detect .tmp/kubeconfig-ax-e2e when KUBECONFIG is unset and KIND_CONTEXT
# is not in the default kubeconfig.
if [[ -z "${KUBECONFIG:-}" && -f "${REPO_ROOT}/.tmp/kubeconfig-ax-e2e" ]]; then
  if ! kubectl config get-contexts "${KIND_CONTEXT}" >/dev/null 2>&1; then
    export KUBECONFIG="${REPO_ROOT}/.tmp/kubeconfig-ax-e2e"
  fi
fi

LOCAL_NO_PROXY="127.0.0.1,localhost${NO_PROXY:+,${NO_PROXY}}"

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ax-budget-demo.XXXXXX")"
PF_PID=""
STARTED_AT="${SECONDS}"

# Explicitly scope every kubectl call to the target Kind context so we never
# touch a user's default GKE or production kube context.
run_kubectl() {
  kubectl --context "${KIND_CONTEXT}" "$@"
}

# Always pass --server explicitly and bypass proxies for localhost dials so ax
# never reaches an unintended kube context or corp HTTP proxy.
ax_cmd() {
  NO_PROXY="${LOCAL_NO_PROXY}" no_proxy="${LOCAL_NO_PROXY}" \
    "${AX_BIN}" --server "${SERVER_URL}" -a "${ATESPACE}" "$@"
}

cleanup_resources() {
  if [[ -n "${AX_BIN}" && -n "${SERVER_URL}" ]]; then
    ax_cmd delete budget "${BUDGET_NAME}" >/dev/null 2>&1 || true
    ax_cmd delete budget "${WARNONLY_BUDGET_NAME}" >/dev/null 2>&1 || true
    ax_cmd delete task "${TASK_NAME}" >/dev/null 2>&1 || true
    ax_cmd delete task "${UNBUDGETED_TASK_NAME}" >/dev/null 2>&1 || true
  fi
}

cleanup() {
  local exit_code=$?
  if [[ "${KEEP}" -eq 0 ]]; then
    echo ""
    echo "==> Cleaning up demo resources (pass --keep to preserve)..."
    cleanup_resources
  else
    echo ""
    echo "==> Keeping demo resources (--keep set)."
  fi
  if [[ -n "${PF_PID}" ]]; then
    kill "${PF_PID}" >/dev/null 2>&1 || true
    wait "${PF_PID}" >/dev/null 2>&1 || true
  fi
  rm -rf "${TMP_DIR}"
  exit "${exit_code}"
}
trap cleanup EXIT

# Resolve ax binary: honor explicit --ax-bin / AX_BIN, otherwise build ./cmd/ax
# from this working tree before falling back to prebuilt binaries or $PATH so
# an older ax on $PATH is never picked up by mistake.
if [[ -z "${AX_BIN}" ]]; then
  if command -v go >/dev/null 2>&1; then
    echo "==> Building ax CLI into ${TMP_DIR}/ax..."
    if ! (cd "${REPO_ROOT}" && go build -o "${TMP_DIR}/ax" ./cmd/ax); then
      echo "ERROR: failed to build ./cmd/ax" >&2
      exit 1
    fi
    AX_BIN="${TMP_DIR}/ax"
  elif [[ -n "${E2E_AX_BIN}" && -x "${E2E_AX_BIN}" ]]; then
    AX_BIN="${E2E_AX_BIN}"
  elif [[ -x "${REPO_ROOT}/bin/ax" ]]; then
    AX_BIN="${REPO_ROOT}/bin/ax"
  elif command -v ax >/dev/null 2>&1; then
    AX_BIN="$(command -v ax)"
  else
    echo "ERROR: ax CLI not found and go is unavailable to build ./cmd/ax" >&2
    exit 1
  fi
fi

# Fallback task image digest from examples/simple.yaml when unset.
if [[ -z "${TASK_IMAGE}" && -f "${REPO_ROOT}/examples/simple.yaml" ]]; then
  TASK_IMAGE="$(awk '/image:/{val=$2; gsub(/^["'\'']|["'\'']$/, "", val); print val; exit}' "${REPO_ROOT}/examples/simple.yaml")"
fi

render_task_manifest() {
  local src="$1"
  local dst="$2"
  python3 - "${src}" "${dst}" "${TASK_IMAGE}" <<'PY'
import re
import sys

src, dst, image = sys.argv[1:4]
with open(src, "r", encoding="utf-8") as f:
    text = f.read()
if image:
    text, count = re.subn(
        r'^(\s*image:\s*)"[^"]*"',
        lambda m: f'{m.group(1)}"{image}"',
        text,
        count=1,
        flags=re.MULTILINE,
    )
    if count != 1:
        raise SystemExit(f"failed to substitute spec.profile.image in {src}")
with open(dst, "w", encoding="utf-8") as f:
    f.write(text)
PY
}

RENDERED_TASK_YAML="${TMP_DIR}/task.yaml"
RENDERED_UNBUDGETED_YAML="${TMP_DIR}/unbudgeted-task.yaml"
render_task_manifest "${EXAMPLES_DIR}/task.yaml" "${RENDERED_TASK_YAML}"
render_task_manifest "${EXAMPLES_DIR}/unbudgeted-task.yaml" "${RENDERED_UNBUDGETED_YAML}"

pick_free_port() {
  if command -v python3 >/dev/null 2>&1; then
    python3 - <<'PY'
import socket
with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
    s.bind(("127.0.0.1", 0))
    print(s.getsockname()[1])
PY
  else
    echo "18080"
  fi
}

check_healthz() {
  local url="$1"
  if command -v curl >/dev/null 2>&1; then
    curl -fsS --noproxy '*' --max-time 2 "${url}/healthz" >/dev/null 2>&1
  else
    python3 - "${url}/healthz" <<'PY' >/dev/null 2>&1
import sys, urllib.request
opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
with opener.open(sys.argv[1], timeout=2) as r:
    raise SystemExit(0 if r.status == 200 else 1)
PY
  fi
}

# Start port-forward to Kind svc/ax-server when --server / AX_SERVER is unset.
if [[ -z "${SERVER_URL}" ]]; then
  if [[ "${NO_PORT_FORWARD}" -eq 1 ]]; then
    SERVER_URL="http://127.0.0.1:8080"
  else
    PF_PORT="$(pick_free_port)"
    echo "==> Port-forwarding ${KIND_CONTEXT} ${AX_SYSTEM_NAMESPACE}/svc/ax-server -> 127.0.0.1:${PF_PORT}..."
    run_kubectl -n "${AX_SYSTEM_NAMESPACE}" port-forward svc/ax-server "${PF_PORT}:8080" >"${TMP_DIR}/port-forward.log" 2>&1 &
    PF_PID=$!
    SERVER_URL="http://127.0.0.1:${PF_PORT}"
    ready=0
    for _ in $(seq 1 40); do
      if check_healthz "${SERVER_URL}"; then
        ready=1
        break
      fi
      if ! kill -0 "${PF_PID}" >/dev/null 2>&1; then
        break
      fi
      sleep 0.5
    done
    if [[ "${ready}" -ne 1 ]]; then
      echo "ERROR: port-forward to svc/ax-server did not become ready:" >&2
      cat "${TMP_DIR}/port-forward.log" >&2 || true
      exit 1
    fi
  fi
fi

field_val() {
  local text="$1"
  local label="$2"
  printf '%s\n' "${text}" | awk -v lbl="${label}" '$0 ~ "^"lbl { sub("^"lbl"[[:space:]]*", ""); print; exit }'
}

STEPS=(
  "1. Zero-Unbudgeted-Window Attach"
  "2. Active-Only Clock & Suspend Freeze"
  "3. Soft Warning (60%) & Auto-Exhaustion Suspend"
  "4. Fail-Closed Resume Rejection"
  "5. Top-Up Without Auto-Resume"
  "6. 0s Tighten, Unbrick, Delete Freeze & Unbudgeted Usage"
  "7. WarnOnly Non-Blocking Exhaustion & Resume"
)
STATUS=()
NOTE=()

mark_pass() {
  local idx="${1%%.*}"
  STATUS[idx]="🟢 PASS"
  NOTE[idx]="$2"
  echo "  -> PASS: $2"
}

mark_fail() {
  local idx="${1%%.*}"
  STATUS[idx]="🔴 FAIL"
  NOTE[idx]="$2"
  echo "  -> FAIL: $2" >&2
}

banner() {
  echo ""
  echo "================================================================================"
  echo "  $1"
  echo "================================================================================"
}

echo "AX Core Budget API (v0.5 P0) Live Kind Demo"
echo "  Context:    ${KIND_CONTEXT}"
echo "  Kubeconfig: ${KUBECONFIG:-<default>}"
echo "  Namespace:  ${AX_SYSTEM_NAMESPACE}"
echo "  Server:     ${SERVER_URL}"
echo "  ax CLI:     ${AX_BIN}"
echo "  Image:      ${TASK_IMAGE:-<manifest default>}"

# Clear any leftover resources from a previous --keep run.
cleanup_resources

TASK_UID_1=""

# ------------------------------------------------------------------------------
# Step 1: Zero-Unbudgeted-Window Attach
# ------------------------------------------------------------------------------
step1() {
  local step="${STEPS[0]}"
  banner "${step}"

  if ! ax_cmd apply -f "${RENDERED_TASK_YAML}"; then
    mark_fail "${step}" "failed to apply task.yaml"
    return 1
  fi
  if ! ax_cmd apply -f "${EXAMPLES_DIR}/budget-10s.yaml"; then
    mark_fail "${step}" "failed to apply budget-10s.yaml"
    return 1
  fi

  echo ""
  ax_cmd get budgets
  echo ""
  local b_desc t_desc t_yaml
  b_desc="$(ax_cmd describe budget "${BUDGET_NAME}")"
  printf '%s\n' "${b_desc}"
  t_desc="$(ax_cmd describe task "${TASK_NAME}")"
  t_yaml="$(ax_cmd get task "${TASK_NAME}")"

  local t_state b_state b_action b_warn_at b_target_uid
  t_state="$(field_val "${t_desc}" "State:")"
  TASK_UID_1="$(field_val "${t_desc}" "UID:")"
  b_state="$(field_val "${b_desc}" "State:")"
  b_action="$(field_val "${b_desc}" "Action:")"
  b_warn_at="$(field_val "${b_desc}" "Warn At:")"
  b_target_uid="$(field_val "${b_desc}" "Target UID:")"

  if [[ "${t_state}" != "Suspended" ]]; then
    mark_fail "${step}" "expected task initial state Suspended, got ${t_state}"
    return 1
  fi
  if [[ -z "${TASK_UID_1}" || "${b_target_uid}" != "${TASK_UID_1}" ]]; then
    mark_fail "${step}" "budget Target UID (${b_target_uid}) did not pin to task UID (${TASK_UID_1})"
    return 1
  fi
  if [[ "${b_state}" != "Active" ]]; then
    mark_fail "${step}" "expected budget state Active, got ${b_state}"
    return 1
  fi
  if [[ "${b_action}" != "Suspend" || "${b_warn_at}" != "60%" ]]; then
    mark_fail "${step}" "expected Action=Suspend and Warn At=60%, got Action=${b_action}, Warn At=${b_warn_at}"
    return 1
  fi
  if [[ "${b_desc}" != *"0s / 10s"* ]]; then
    mark_fail "${step}" "expected initial budget usage '0s / 10s'"
    return 1
  fi
  if printf '%s\n' "${t_yaml}" | grep -Eiq '^[[:space:]]*budget(s)?[[:space:]]*:'; then
    mark_fail "${step}" "Task YAML unexpectedly contains budget fields"
    return 1
  fi

  mark_pass "${step}" "pinned targetUid=${TASK_UID_1}, 0s / 10s, warnAt=60%, action=Suspend, Task immutable"
}

# ------------------------------------------------------------------------------
# Step 2: Active-Only Clock & Suspend Freeze
# ------------------------------------------------------------------------------
step2() {
  local step="${STEPS[1]}"
  banner "${step}"

  if ! ax_cmd resume task "${TASK_NAME}"; then
    mark_fail "${step}" "failed to resume ${TASK_NAME}"
    return 1
  fi
  sleep 3

  local u_active active_now_1 eff_running
  u_active="$(ax_cmd usage task "${TASK_NAME}")"
  printf '%s\n' "${u_active}"
  active_now_1="$(field_val "${u_active}" "Active Now:")"
  eff_running="$(field_val "${u_active}" "Effective Active:")"
  if [[ "${active_now_1}" != "true" || -z "${eff_running}" || "${eff_running}" == "0s" ]]; then
    mark_fail "${step}" "expected running task usage ticking (Active Now=${active_now_1}, Effective=${eff_running})"
    return 1
  fi

  if ! ax_cmd suspend task "${TASK_NAME}"; then
    mark_fail "${step}" "failed to suspend ${TASK_NAME}"
    return 1
  fi

  local u_susp1 active_susp1 eff1
  u_susp1="$(ax_cmd usage task "${TASK_NAME}")"
  active_susp1="$(field_val "${u_susp1}" "Active Now:")"
  eff1="$(field_val "${u_susp1}" "Effective Active:")"
  echo "  Suspended snapshot #1: Active Now=${active_susp1}, Effective Active=${eff1} (sleeping 4s to prove freeze...)"

  sleep 4

  local u_susp2 active_susp2 eff2
  u_susp2="$(ax_cmd usage task "${TASK_NAME}")"
  printf '%s\n' "${u_susp2}"
  active_susp2="$(field_val "${u_susp2}" "Active Now:")"
  eff2="$(field_val "${u_susp2}" "Effective Active:")"

  if [[ "${active_susp1}" != "false" || "${active_susp2}" != "false" ]]; then
    mark_fail "${step}" "expected Active Now=false while suspended (got ${active_susp1}, ${active_susp2})"
    return 1
  fi
  if [[ "${eff1}" != "${eff2}" ]]; then
    mark_fail "${step}" "suspended clock drifted: u1=${eff1} != u2=${eff2}"
    return 1
  fi

  mark_pass "${step}" "ticked to ${eff_running} while active, frozen at ${eff1} == ${eff2} across 4s suspend"
}

# ------------------------------------------------------------------------------
# Step 3: Soft Warning (60%) + Auto-Exhaustion Suspend + OTLP Events
# ------------------------------------------------------------------------------
step3() {
  local step="${STEPS[2]}"
  banner "${step}"

  local saw_warning=0 warn_desc=""
  local pre_desc pre_state
  pre_desc="$(ax_cmd describe budget "${BUDGET_NAME}" 2>/dev/null || true)"
  pre_state="$(field_val "${pre_desc}" "State:")"
  if [[ "${pre_state}" == "Warning" ]]; then
    saw_warning=1
    warn_desc="${pre_desc}"
  fi

  if ! ax_cmd resume task "${TASK_NAME}"; then
    mark_fail "${step}" "failed to resume ${TASK_NAME} for exhaustion"
    return 1
  fi

  echo "  Waiting for 60% soft warning (6s) and 100% auto-suspend (10s)..."
  local b_desc="" t_desc="" b_state="" t_state=""
  local deadline=$((SECONDS + 30))
  while ((SECONDS < deadline)); do
    b_desc="$(ax_cmd describe budget "${BUDGET_NAME}" 2>/dev/null || true)"
    t_desc="$(ax_cmd describe task "${TASK_NAME}" 2>/dev/null || true)"
    b_state="$(field_val "${b_desc}" "State:")"
    t_state="$(field_val "${t_desc}" "State:")"
    if [[ "${b_state}" == "Warning" && "${saw_warning}" -eq 0 ]]; then
      saw_warning=1
      warn_desc="${b_desc}"
      echo "  Observed Budget State=Warning (Task=${t_state}; still running before 10s cliff)"
    fi
    if [[ "${b_state}" == "Exhausted" && "${t_state}" == "Suspended" ]]; then
      break
    fi
    sleep 0.5
  done

  echo ""
  printf '%s\n' "${b_desc}"
  echo ""
  printf '%s\n' "${t_desc}"

  if [[ "${saw_warning}" -ne 1 ]]; then
    mark_fail "${step}" "never observed intermediate State: Warning before exhaustion"
    return 1
  fi
  if ! printf '%s\n' "${warn_desc}" | grep -Eq 'WithinLimits[[:space:]]+True[[:space:]]+Warning'; then
    mark_fail "${step}" "missing WithinLimits=True (Warning) condition during Warning state"
    return 1
  fi
  if [[ "${b_state}" != "Exhausted" || "${t_state}" != "Suspended" ]]; then
    mark_fail "${step}" "timed out waiting for auto-exhaustion (budget=${b_state}, task=${t_state})"
    return 1
  fi
  if ! printf '%s\n' "${t_desc}" | grep -Eq 'WithinBudget[[:space:]]+False[[:space:]]+BudgetExhausted'; then
    mark_fail "${step}" "missing WithinBudget=False (BudgetExhausted) condition on task"
    return 1
  fi

  local log_note="logs verified"
  if command -v kubectl >/dev/null 2>&1; then
    local found_warn=0 found_exhaust=0 kubectl_ok=0
    for _ in 1 2 3 4 5; do
      local server_logs
      if server_logs="$(run_kubectl -n "${AX_SYSTEM_NAMESPACE}" logs deployment/ax-server --tail=500 2>/dev/null)"; then
        kubectl_ok=1
        if printf '%s\n' "${server_logs}" | grep -q 'ax\.budget\.warning'; then
          found_warn=1
        fi
        if printf '%s\n' "${server_logs}" | grep -q 'ax\.budget\.exhausted'; then
          found_exhaust=1
        fi
        if [[ "${found_warn}" -eq 1 && "${found_exhaust}" -eq 1 ]]; then
          break
        fi
      fi
      sleep 1
    done
    if [[ "${kubectl_ok}" -eq 1 ]]; then
      if [[ "${found_warn}" -ne 1 ]]; then
        mark_fail "${step}" "ax.budget.warning event not found in ax-server logs"
        return 1
      fi
      if [[ "${found_exhaust}" -ne 1 ]]; then
        mark_fail "${step}" "ax.budget.exhausted event not found in ax-server logs"
        return 1
      fi
      log_note="ax.budget.warning + ax.budget.exhausted logged"
    else
      log_note="kubectl logs skipped (context unreachable)"
    fi
  fi

  mark_pass "${step}" "Warning (60%) -> Exhausted auto-suspend with WithinBudget=False & ${log_note}"
}

# ------------------------------------------------------------------------------
# Step 4: Fail-Closed Resume Rejection
# ------------------------------------------------------------------------------
step4() {
  local step="${STEPS[3]}"
  banner "${step}"

  local out rc=0
  out="$(ax_cmd resume task "${TASK_NAME}" 2>&1)" || rc=$?
  printf '  ax resume output (exit=%d):\n    %s\n' "${rc}" "${out}"

  if [[ "${rc}" -eq 0 ]]; then
    mark_fail "${step}" "ax resume unexpectedly succeeded on exhausted budget"
    return 1
  fi
  if [[ "${out}" != *"FailedPrecondition"* || "${out}" != *"${BUDGET_NAME}"* ]]; then
    mark_fail "${step}" "expected FailedPrecondition naming ${BUDGET_NAME}, got: ${out}"
    return 1
  fi

  # Also show actionable ax ssh hint while exhausted.
  local ssh_out="" ssh_rc=0
  ssh_out="$(ax_cmd ssh "${TASK_NAME}" -- true </dev/null 2>&1)" || ssh_rc=$?
  printf '  ax ssh hint (exit=%d):\n    %s\n' "${ssh_rc}" "${ssh_out//$'\n'/$'\n'    }"

  mark_pass "${step}" "resume rejected fail-closed with FailedPrecondition naming ${BUDGET_NAME}"
}

# ------------------------------------------------------------------------------
# Step 5: Top-Up Without Auto-Resume + Explicit Resume
# ------------------------------------------------------------------------------
step5() {
  local step="${STEPS[4]}"
  banner "${step}"

  if ! ax_cmd apply -f "${EXAMPLES_DIR}/budget-topup-30s.yaml"; then
    mark_fail "${step}" "failed to apply budget-topup-30s.yaml"
    return 1
  fi

  echo ""
  ax_cmd get budgets
  echo ""
  local b_desc t_desc b_state t_state
  b_desc="$(ax_cmd describe budget "${BUDGET_NAME}")"
  t_desc="$(ax_cmd describe task "${TASK_NAME}")"
  printf '%s\n' "${b_desc}"

  b_state="$(field_val "${b_desc}" "State:")"
  t_state="$(field_val "${t_desc}" "State:")"
  if [[ "${b_state}" != "Active" ]]; then
    mark_fail "${step}" "expected budget Active after top-up, got ${b_state}"
    return 1
  fi
  if [[ "${t_state}" != "Suspended" ]]; then
    mark_fail "${step}" "task unexpectedly changed state to ${t_state} after top-up (must NOT auto-resume)"
    return 1
  fi
  if printf '%s\n' "${t_desc}" | grep -q 'BudgetExhausted'; then
    mark_fail "${step}" "WithinBudget/BudgetExhausted condition was not cleared on top-up"
    return 1
  fi

  echo ""
  echo "  Task stayed Suspended after top-up; now issuing explicit ax resume..."
  if ! ax_cmd resume task "${TASK_NAME}"; then
    mark_fail "${step}" "explicit ax resume failed after top-up"
    return 1
  fi
  t_desc="$(ax_cmd describe task "${TASK_NAME}")"
  t_state="$(field_val "${t_desc}" "State:")"
  if [[ "${t_state}" != "Running" ]]; then
    mark_fail "${step}" "expected task Running after explicit resume, got ${t_state}"
    return 1
  fi

  mark_pass "${step}" "budget Active, task stayed Suspended (no auto-resume), explicit resume -> Running"
}

# ------------------------------------------------------------------------------
# Step 6: 0s Tighten, DeleteBudget Unbrick, DeleteTask Freeze & Unbudgeted Usage
# ------------------------------------------------------------------------------
step6() {
  local step="${STEPS[5]}"
  banner "${step}"

  # 6a. Apply 0s revoked budget -> immediate exhaust & suspend.
  if ! ax_cmd apply -f "${EXAMPLES_DIR}/budget-0s.yaml"; then
    mark_fail "${step}" "failed to apply budget-0s.yaml"
    return 1
  fi
  local b_state t_state
  b_state="$(field_val "$(ax_cmd describe budget "${BUDGET_NAME}")" "State:")"
  t_state="$(field_val "$(ax_cmd describe task "${TASK_NAME}")" "State:")"
  if [[ "${b_state}" != "Exhausted" || "${t_state}" != "Suspended" ]]; then
    mark_fail "${step}" "0s budget did not immediately exhaust/suspend (budget=${b_state}, task=${t_state})"
    return 1
  fi
  echo "  6a. 0s budget immediately exhausted & suspended ${TASK_NAME}."

  # 6b. DeleteBudget unbricks the task so explicit resume succeeds.
  if ! ax_cmd delete budget "${BUDGET_NAME}"; then
    mark_fail "${step}" "failed to delete ${BUDGET_NAME}"
    return 1
  fi
  if ! ax_cmd resume task "${TASK_NAME}"; then
    mark_fail "${step}" "ax resume failed after DeleteBudget unbrick"
    return 1
  fi
  t_state="$(field_val "$(ax_cmd describe task "${TASK_NAME}")" "State:")"
  if [[ "${t_state}" != "Running" ]]; then
    mark_fail "${step}" "expected Running after DeleteBudget + resume, got ${t_state}"
    return 1
  fi
  echo "  6b. DeleteBudget unbricked ${TASK_NAME} -> Running."

  # 6c. Re-attach budget (pins TASK_UID_1), DeleteTask -> Budget freezes Inactive/TargetDeleted.
  if ! ax_cmd apply -f "${EXAMPLES_DIR}/budget-topup-30s.yaml"; then
    mark_fail "${step}" "failed to re-apply budget-topup-30s.yaml"
    return 1
  fi
  local repinned_uid
  repinned_uid="$(field_val "$(ax_cmd describe budget "${BUDGET_NAME}")" "Target UID:")"
  if [[ "${repinned_uid}" != "${TASK_UID_1}" ]]; then
    mark_fail "${step}" "re-applied budget target UID (${repinned_uid}) != ${TASK_UID_1}"
    return 1
  fi
  sleep 2
  if ! ax_cmd delete task "${TASK_NAME}"; then
    mark_fail "${step}" "failed to delete ${TASK_NAME}"
    return 1
  fi

  local frozen_desc frozen_state frozen_uid
  frozen_desc="$(ax_cmd describe budget "${BUDGET_NAME}")"
  echo ""
  printf '%s\n' "${frozen_desc}"
  frozen_state="$(field_val "${frozen_desc}" "State:")"
  frozen_uid="$(field_val "${frozen_desc}" "Target UID:")"
  if [[ "${frozen_state}" != "Inactive" || "${frozen_uid}" != "${TASK_UID_1}" || "${frozen_desc}" != *"TargetDeleted"* ]]; then
    mark_fail "${step}" "budget did not freeze cleanly on DeleteTask (state=${frozen_state}, uid=${frozen_uid})"
    return 1
  fi

  # 6d. Recreate task with the same name -> fresh UID, old Inactive budget MUST NOT re-bind.
  if ! ax_cmd apply -f "${RENDERED_TASK_YAML}"; then
    mark_fail "${step}" "failed to recreate ${TASK_NAME}"
    return 1
  fi
  local task_uid_2 after_recreate_desc after_recreate_state after_recreate_uid
  task_uid_2="$(field_val "$(ax_cmd describe task "${TASK_NAME}")" "UID:")"
  after_recreate_desc="$(ax_cmd describe budget "${BUDGET_NAME}")"
  after_recreate_state="$(field_val "${after_recreate_desc}" "State:")"
  after_recreate_uid="$(field_val "${after_recreate_desc}" "Target UID:")"
  if [[ -z "${task_uid_2}" || "${task_uid_2}" == "${TASK_UID_1}" ]]; then
    mark_fail "${step}" "recreated task did not receive a fresh UID (${task_uid_2})"
    return 1
  fi
  if [[ "${after_recreate_state}" != "Inactive" || "${after_recreate_uid}" != "${TASK_UID_1}" ]]; then
    mark_fail "${step}" "old Inactive budget mutated after task recreation (state=${after_recreate_state}, uid=${after_recreate_uid})"
    return 1
  fi
  echo "  6c/d. DeleteTask froze ${BUDGET_NAME} Inactive (uid=${TASK_UID_1}); recreated task uid=${task_uid_2} isolated."

  # 6e. Unbudgeted task tracked by policy-agnostic UsageService with zero Budgets attached.
  if ! ax_cmd apply -f "${RENDERED_UNBUDGETED_YAML}"; then
    mark_fail "${step}" "failed to apply unbudgeted-task.yaml"
    return 1
  fi
  if ! ax_cmd resume task "${UNBUDGETED_TASK_NAME}"; then
    mark_fail "${step}" "failed to resume ${UNBUDGETED_TASK_NAME}"
    return 1
  fi
  sleep 2

  local unb_usage unb_active unb_eff all_budgets
  unb_usage="$(ax_cmd usage task "${UNBUDGETED_TASK_NAME}")"
  echo ""
  printf '%s\n' "${unb_usage}"
  unb_active="$(field_val "${unb_usage}" "Active Now:")"
  unb_eff="$(field_val "${unb_usage}" "Effective Active:")"
  all_budgets="$(ax_cmd get budgets)"

  if [[ "${unb_active}" != "true" || -z "${unb_eff}" || "${unb_eff}" == "0s" ]]; then
    mark_fail "${step}" "unbudgeted task usage not ticking (Active Now=${unb_active}, Effective=${unb_eff})"
    return 1
  fi
  if printf '%s\n' "${all_budgets}" | grep -q "${UNBUDGETED_TASK_NAME}"; then
    mark_fail "${step}" "unexpected budget attached to ${UNBUDGETED_TASK_NAME}"
    return 1
  fi

  mark_pass "${step}" "0s exhaust, unbrick, Inactive/UID isolation (${TASK_UID_1} != ${task_uid_2}), unbudgeted UsageService=${unb_eff}"
}

# ------------------------------------------------------------------------------
# Step 7: WarnOnly Non-Blocking Exhaustion & Resume
# ------------------------------------------------------------------------------
step7() {
  local step="${STEPS[6]}"
  banner "${step}"

  # Attach a 3s action=WarnOnly budget to unbudgeted-demo-task (already running ~2s from Step 6e).
  if ! ax_cmd apply -f "${EXAMPLES_DIR}/budget-warnonly.yaml"; then
    mark_fail "${step}" "failed to apply budget-warnonly.yaml"
    return 1
  fi

  echo "  Waiting for 3s WarnOnly budget to reach Exhausted without suspending ${UNBUDGETED_TASK_NAME}..."
  local b_desc="" t_desc="" b_state="" b_action="" t_state=""
  local deadline=$((SECONDS + 20))
  while ((SECONDS < deadline)); do
    b_desc="$(ax_cmd describe budget "${WARNONLY_BUDGET_NAME}" 2>/dev/null || true)"
    b_state="$(field_val "${b_desc}" "State:")"
    if [[ "${b_state}" == "Exhausted" ]]; then
      break
    fi
    sleep 0.5
  done

  t_desc="$(ax_cmd describe task "${UNBUDGETED_TASK_NAME}" 2>/dev/null || true)"
  b_action="$(field_val "${b_desc}" "Action:")"
  t_state="$(field_val "${t_desc}" "State:")"

  echo ""
  ax_cmd get budgets
  echo ""
  printf '%s\n' "${b_desc}"
  echo ""
  printf '%s\n' "${t_desc}"

  if [[ "${b_state}" != "Exhausted" || "${b_action}" != "WarnOnly" ]]; then
    mark_fail "${step}" "expected WarnOnly budget Exhausted, got state=${b_state}, action=${b_action}"
    return 1
  fi
  if [[ "${t_state}" != "Running" ]]; then
    mark_fail "${step}" "WarnOnly unexpectedly changed task state to ${t_state} (must remain Running)"
    return 1
  fi
  if printf '%s\n' "${t_desc}" | grep -q 'WithinBudget'; then
    mark_fail "${step}" "WarnOnly unexpectedly set WithinBudget condition on task"
    return 1
  fi

  # Prove ResumeTask is NOT blocked by an Exhausted WarnOnly budget.
  if ! ax_cmd suspend task "${UNBUDGETED_TASK_NAME}"; then
    mark_fail "${step}" "failed to suspend ${UNBUDGETED_TASK_NAME} for WarnOnly resume test"
    return 1
  fi
  if ! ax_cmd resume task "${UNBUDGETED_TASK_NAME}"; then
    mark_fail "${step}" "ax resume was unexpectedly blocked by Exhausted WarnOnly budget"
    return 1
  fi
  t_state="$(field_val "$(ax_cmd describe task "${UNBUDGETED_TASK_NAME}")" "State:")"
  if [[ "${t_state}" != "Running" ]]; then
    mark_fail "${step}" "expected Running after WarnOnly suspend+resume, got ${t_state}"
    return 1
  fi

  local log_note="logs verified"
  if command -v kubectl >/dev/null 2>&1; then
    local found_wo=0 kubectl_ok=0
    for _ in 1 2 3 4 5; do
      local server_logs
      if server_logs="$(run_kubectl -n "${AX_SYSTEM_NAMESPACE}" logs deployment/ax-server --tail=500 2>/dev/null)"; then
        kubectl_ok=1
        if printf '%s\n' "${server_logs}" | grep -E 'ax\.budget\.exhausted.*WarnOnly|WarnOnly.*ax\.budget\.exhausted' >/dev/null 2>&1; then
          found_wo=1
          break
        fi
      fi
      sleep 1
    done
    if [[ "${kubectl_ok}" -eq 1 ]]; then
      if [[ "${found_wo}" -ne 1 ]]; then
        mark_fail "${step}" "ax.budget.exhausted with WarnOnly action not found in ax-server logs"
        return 1
      fi
      log_note="ax.budget.exhausted(WarnOnly) logged"
    else
      log_note="kubectl logs skipped (context unreachable)"
    fi
  fi

  mark_pass "${step}" "WarnOnly Exhausted kept task Running, suspend+resume succeeded, ${log_note}"
}

overall_rc=0
step1 || overall_rc=1
if [[ "${overall_rc}" -eq 0 ]]; then step2 || overall_rc=1; else mark_fail "${STEPS[1]}" "skipped due to earlier failure"; fi
if [[ "${overall_rc}" -eq 0 ]]; then step3 || overall_rc=1; else mark_fail "${STEPS[2]}" "skipped due to earlier failure"; fi
if [[ "${overall_rc}" -eq 0 ]]; then step4 || overall_rc=1; else mark_fail "${STEPS[3]}" "skipped due to earlier failure"; fi
if [[ "${overall_rc}" -eq 0 ]]; then step5 || overall_rc=1; else mark_fail "${STEPS[4]}" "skipped due to earlier failure"; fi
if [[ "${overall_rc}" -eq 0 ]]; then step6 || overall_rc=1; else mark_fail "${STEPS[5]}" "skipped due to earlier failure"; fi
if [[ "${overall_rc}" -eq 0 ]]; then step7 || overall_rc=1; else mark_fail "${STEPS[6]}" "skipped due to earlier failure"; fi

elapsed=$((SECONDS - STARTED_AT))
echo ""
echo "================================================================================"
echo "  AX Core Budget API (v0.5 P0) Demo Scoreboard (${elapsed}s)"
echo "================================================================================"
for i in 0 1 2 3 4 5 6; do
  idx=$((i + 1))
  printf '  %-10s %-56s %s\n' "${STATUS[idx]:-🔴 FAIL}" "${STEPS[i]}" "${NOTE[idx]:-}"
done
echo "================================================================================"

exit "${overall_rc}"
