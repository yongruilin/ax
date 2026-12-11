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

# Demo of a Budget on the LLM usage of AgentService sessions. It runs the steps
# of examples/llm-budget/README.md and checks what each of them shows.
#
# It needs an ax-server that runs sessions in tasks (--default-agent-image)
# whose agent is test/e2e/mock-claude, as on the cluster of `make e2e-setup`.
# The mock calls no model and its usage is fixed, so the demo's numbers are
# exact.
#
# Usage:
#   hack/demo-llm-budget.sh [--context <name>] [--kubeconfig <path>] [--image <ref>] [--keep]
#
#   --context     kube context of the cluster that runs AX (default: the current one)
#   --kubeconfig  kubeconfig of that cluster (default: $KUBECONFIG)
#   --image       agent image of the demo's own tasks
#                 (default: the AX_DEFAULT_AGENT_IMAGE of ax-server)
#   --keep        leave the demo's Budget and tasks in place at the end
#
# Environment:
#   AX_BIN               the ax CLI to use (default: built from this tree)
#   AX_SYSTEM_NAMESPACE  namespace of ax-server (default: ax-system)

set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
NAMESPACE="${AX_SYSTEM_NAMESPACE:-ax-system}"
BUDGET="llm-demo-budget"
EXAMPLES="examples/llm-budget"
CONTEXT=""
IMAGE=""
KEEP=""

usage() {
  sed -n '/^# Demo of/,/^$/p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --context)
      CONTEXT="${2:?--context needs a value}"
      shift 2
      ;;
    --kubeconfig)
      export KUBECONFIG="${2:?--kubeconfig needs a value}"
      shift 2
      ;;
    --image)
      IMAGE="${2:?--image needs a value}"
      shift 2
      ;;
    --keep)
      KEEP=1
      shift
      ;;
    -h | --help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

# The manifests are named relative to the repository, as in the README.
cd "${ROOT}"

if [[ -z "${AX_BIN:-}" ]]; then
  AX_BIN="${ROOT}/.tmp/bin/ax"
  CGO_ENABLED=0 go build -o "${AX_BIN}" ./cmd/ax
fi
AX=("${AX_BIN}")
KUBECTL=(kubectl -n "${NAMESPACE}")
if [[ -n "${CONTEXT}" ]]; then
  AX+=(--context "${CONTEXT}")
  KUBECTL+=(--context "${CONTEXT}")
fi

if [[ -z "${IMAGE}" ]]; then
  IMAGE="$("${KUBECTL[@]}" get deployment ax-server \
    -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="AX_DEFAULT_AGENT_IMAGE")].value}')"
fi
if [[ -z "${IMAGE}" ]]; then
  echo "ax-server has no AX_DEFAULT_AGENT_IMAGE: sessions do not run in tasks there. See docs/agents.md." >&2
  exit 1
fi

TMP="$(mktemp -d)"
OUT="" # output of the last command
RC=0   # its exit status
FAILED=0

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
pass() { printf '   \033[32mPASS\033[0m %s\n' "$1"; }
fail() {
  printf '   \033[31mFAIL\033[0m %s\n' "$1"
  FAILED=$((FAILED + 1))
}

# show prints the command line of `ax` with the arguments given.
show() {
  local line='$ ax' arg
  for arg in "$@"; do
    [[ "${arg}" == *" "* ]] && arg="\"${arg}\""
    line+=" ${arg}"
  done
  printf '%s\n' "${line}"
}

# ax runs the CLI and shows its command line and its output as it comes.
ax() {
  show "$@"
  set +e
  "${AX[@]}" "$@" 2>&1 | tee "${TMP}/out"
  RC="${PIPESTATUS[0]}"
  set -e
  OUT="$(cat "${TMP}/out")"
}

# apply_task applies the Task manifest $1 with the agent image filled in.
apply_task() {
  printf '$ sed "s|image: .*|image: <agent image>|" %s | ax apply -f -\n' "$1"
  set +e
  OUT="$(sed "s|image: .*|image: \"${IMAGE}\"|" "$1" | "${AX[@]}" apply -f - 2>&1)"
  RC=$?
  set -e
  printf '%s\n' "${OUT}"
}

# shows <what> <pattern>: the last command printed the pattern.
shows() {
  if grep -Eq -- "$2" <<<"${OUT}"; then pass "$1"; else fail "$1"; fi
}

# expect <what> <pattern>: the last command succeeded and printed the pattern.
expect() {
  if [[ "${RC}" -eq 0 ]] && grep -Eq -- "$2" <<<"${OUT}"; then pass "$1"; else fail "$1"; fi
}

# refused <what> <pattern>: the last command failed with an error that has
# the pattern.
refused() {
  if [[ "${RC}" -ne 0 ]] && grep -Eq -- "$2" <<<"${OUT}"; then pass "$1"; else fail "$1"; fi
}

# wait_for <pattern> <ax arguments...>: runs the command, without showing it,
# until it succeeds and prints the pattern, or for 30 seconds. ax-server
# counts usage and suspends tasks on its own time, shortly after the agent
# reports the usage.
wait_for() {
  local pattern="$1" deadline=$((SECONDS + 30))
  shift
  while true; do
    set +e
    OUT="$("${AX[@]}" "$@" 2>&1)"
    RC=$?
    set -e
    if { [[ "${RC}" -eq 0 ]] && grep -Eq -- "${pattern}" <<<"${OUT}"; } || ((SECONDS >= deadline)); then
      return 0
    fi
    sleep 1
  done
}

# eventually <what> <pattern> <ax arguments...>: like ax and expect, after
# wait_for.
eventually() {
  local what="$1" pattern="$2"
  shift 2
  wait_for "${pattern}" "$@"
  show "$@"
  printf '%s\n' "${OUT}"
  expect "${what}" "${pattern}"
}

# cleanup deletes the demo's tasks and its Budget, if they exist.
cleanup() {
  local task
  for task in $("${AX[@]}" get tasks --budget "${BUDGET}" 2>/dev/null | awk 'NR > 1 { print $1 }'); do
    "${AX[@]}" delete task "${task}" >/dev/null 2>&1 || true
  done
  "${AX[@]}" delete budget "${BUDGET}" >/dev/null 2>&1 || true
}

finish() {
  rm -rf "${TMP}"
  if [[ -z "${KEEP}" ]]; then
    cleanup
  fi
}
trap finish EXIT

# What an earlier run left would change the numbers.
cleanup

step "1. Create a Budget: 5000 tokens, 3 tool calls"
ax apply -f "${EXAMPLES}/budget-tight.yaml"
expect "the Budget is created" "budget.ax.io/${BUDGET} created"
ax get budgets
expect "it is Active, with nothing used" "${BUDGET} .*Active .*tokens=0/5000, tool_calls=0/3"

step "2. Send an input in a new session that binds the Budget"
ax agent send --budget "${BUDGET}" "summarize the repo"
expect "the agent answered" "Input 1: summarized"
expect "the agent reported its usage: 2500 tokens, 1 tool call" "\[usage\] tokens=2500 tool_calls=1 "
SESSION="$(sed -n 's/^\[session\] //p' <<<"${OUT}" | head -n1)"
if [[ -z "${SESSION}" ]]; then
  fail "the session's ID is printed"
  exit 1
fi
TASK="session-${SESSION}"
eventually "the Budget counts the usage" "${BUDGET} .*Active .*tokens=2500/5000, tool_calls=1/3" get budgets
ax get tasks --budget "${BUDGET}"
expect "the session runs in a task that binds the Budget" "^${TASK} .*Running"
ax describe task "${TASK}"
expect "the task shows its usage" "tokens +2500"
expect "the task is within the Budget" "BudgetSatisfied +True +WithinLimits"
expect "the agent of the session reports the task's usage" "MeteringActive +True +AgentService"

step "3. The next input exhausts the Budget while it runs"
ax agent send --session "${SESSION}" "refactor the handler"
shows "the input's first model turn is within the Budget" "\[usage\] tokens=1500 tool_calls=1 "
shows "its second model turn exceeds it" "\[usage\] tokens=3000 tool_calls=2 "
refused "the input is stopped, and the error names the Budget" "FailedPrecondition.*cannot continue the session.*budget \"${BUDGET}\" is exhausted"
if grep -q "refactored" <<<"${OUT}"; then
  fail "the agent did not get to answer"
else
  pass "the agent did not get to answer"
fi
eventually "the Budget is Exhausted" "${BUDGET} .*Exhausted .*tokens=5500/5000, tool_calls=3/3" get budgets
eventually "the task is suspended" "State: +Suspended" describe task "${TASK}"
expect "the task says why" "BudgetSatisfied +False +BudgetExhausted"

step "4. An exhausted Budget refuses more work"
ax agent send --session "${SESSION}" "run the tests"
refused "an input to the session" "FailedPrecondition.*budget \"${BUDGET}\" is exhausted"
ax resume task "${TASK}"
refused "a resume of its task" "FailedPrecondition.*budget \"${BUDGET}\" is exhausted"
ax agent send --budget "${BUDGET}" "hello"
refused "a new session that binds the Budget" "FailedPrecondition.*${BUDGET}"

step "5. Top up the Budget: 20000 tokens, 10 tool calls"
ax apply -f "${EXAMPLES}/budget-topup.yaml"
expect "the Budget is updated" "budget.ax.io/${BUDGET} configured"
ax get budgets
expect "it is Active again and keeps its usage" "${BUDGET} .*Active .*tokens=5500/20000, tool_calls=3/10"
ax get tasks --budget "${BUDGET}"
expect "the top-up resumes no task" "^${TASK} .*Suspended"

step "6. The next input resumes the session's task"
ax agent send --session "${SESSION}" "run the tests"
expect "the conversation continues where it stopped" "Input 3: you said"
eventually "the Budget counts the usage" "${BUDGET} .*Active .*tokens=6700/20000, tool_calls=4/10" get budgets

step "7. A task of your own shares the Budget"
apply_task "${EXAMPLES}/task-agent.yaml"
expect "the task is created" "task.ax.io/llm-agent created"
ax agent send --task llm-agent "run the tests"
expect "a session is created in the task, under the task's sessionId" "\[session\] 22222222-2222-4222-8222-222222222222"
expect "the agent in the task answered" "Input 1: you said"
eventually "the Budget counts the usage of both tasks" "${BUDGET} .*Active .*tokens=7900/20000, tool_calls=5/10" get budgets
ax get tasks --budget "${BUDGET}"
expect "both tasks bind the Budget" "^llm-agent .*Running"

step "8. A task without an agent is not metered"
apply_task "${EXAMPLES}/task-unmetered.yaml"
expect "the task is created" "task.ax.io/unmetered created"
ax resume task unmetered
expect "the task runs" "task.ax.io/unmetered resumed"
ax describe task unmetered
expect "the task says that its Budget cannot stop it" "MeteringActive +False +UnmeteredTask"

step "9. Lower the limits below the usage: every task of the Budget is suspended"
ax apply -f "${EXAMPLES}/budget-tight.yaml"
expect "the Budget is updated" "budget.ax.io/${BUDGET} configured"
eventually "the Budget is Exhausted at once" "${BUDGET} .*Exhausted .*tokens=7900/5000, tool_calls=5/3" get budgets
for task in "${TASK}" llm-agent unmetered; do
  wait_for "^${task} .*Suspended" get tasks --budget "${BUDGET}"
done
ax get tasks --budget "${BUDGET}"
for task in "${TASK}" llm-agent unmetered; do
  expect "task ${task} is suspended" "^${task} .*Suspended"
done

if [[ -n "${KEEP}" ]]; then
  step "10. Skipped: --keep leaves the Budget and its tasks"
  printf 'Delete the tasks of `ax get tasks --budget %s`, then `ax delete budget %s`.\n' "${BUDGET}" "${BUDGET}"
else
  step "10. Delete the tasks, then the Budget"
  ax delete budget "${BUDGET}"
  refused "a Budget that tasks bind cannot be deleted" "FailedPrecondition"
  for task in "${TASK}" llm-agent unmetered; do
    ax delete task "${task}"
    expect "task ${task} is deleted" "task.ax.io/${task} deleted"
  done
  ax describe budget "${BUDGET}"
  expect "the Budget keeps the usage of its deleted tasks" "tokens +7900 +5000"
  eventually "the Budget is deleted" "budget.ax.io/${BUDGET} deleted" delete budget "${BUDGET}"
fi

echo
if [[ "${FAILED}" -ne 0 ]]; then
  printf '\033[31m%d checks failed\033[0m\n' "${FAILED}"
  exit 1
fi
printf '\033[32mAll checks passed\033[0m\n'
