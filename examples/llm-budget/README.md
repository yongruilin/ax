# LLM budget

A `Budget` limits what the agents of `AgentService` sessions may use, in tokens and in tool calls. This folder holds the manifests of a demo in which two sessions share one Budget: the Budget stops a session in the middle of an input, refuses more work, and lets the session continue after a top-up.

> [!WARNING]
> Budgets are a prototype. The API may change.

| File | What it is |
|---|---|
| `budget-tight.yaml` | The Budget `llm-demo-budget`: 5000 tokens, 3 tool calls |
| `budget-topup.yaml` | The same Budget with higher limits: 20000 tokens, 10 tool calls |
| `task-agent.yaml` | A task of your own that runs an agent and binds the Budget |
| `task-unmetered.yaml` | A task that binds the Budget and runs no agent |

## Before you start

The demo needs an ax-server that runs sessions in tasks, so one with a default agent image (see [Agents](../../docs/agents.md)). The numbers below are those of the E2E cluster, whose agent image has a stand-in for Claude Code that calls no model and uses a fixed number of tokens for each input:

| The input contains | Model turns | Tokens | Tool calls |
|---|---|---|---|
| `summarize` | 1 | 2500 | 1 |
| `refactor` | 2, with 1.5 seconds between them and 3 seconds before the answer | 3000 | 2 |
| anything else | 1 | 1200 | 1 |

```bash
make e2e-setup                      # a Kind cluster with Substrate and AX, and the ax CLI in .tmp/bin
source .tmp/e2e.env                 # KUBECONFIG, KUBE_CONTEXT and AX_BIN of that cluster
alias ax="$AX_BIN --context $KUBE_CONTEXT"
```

## Run it

`hack/demo-llm-budget.sh` runs the steps below and checks what each of them shows:

```bash
hack/demo-llm-budget.sh --context "$KUBE_CONTEXT"
```

## Step by step

### 1. Create a Budget

```bash
ax apply -f examples/llm-budget/budget-tight.yaml
ax get budgets
```

```text
NAME              ATESPACE   STATE    USAGE/LIMITS                    AGE
llm-demo-budget   default    Active   tokens=0/5000, tool_calls=0/3   0s
```

### 2. Send an input in a session that binds the Budget

`--budget` creates a session whose task binds the Budget (`CreateSessionRequest.budgets`). The command prints the session's ID; put it in `SESSION`.

```bash
ax agent send --budget llm-demo-budget "summarize the repo"
```

```text
[session] 6fdd753d-a1e0-485a-bc4e-a46d5c0f7dea
[tool_use] Read: README.md
[usage] tokens=2500 tool_calls=1 (input=2000 output=500 cached=800)
Input 1: summarized README.md.
```

The session runs in the task `session-$SESSION`. The Budget lists it, and the task shows what it used and its two budget conditions:

```bash
SESSION=6fdd753d-a1e0-485a-bc4e-a46d5c0f7dea
ax get budgets                              # tokens=2500/5000, tool_calls=1/3
ax get tasks --budget llm-demo-budget
ax describe task session-$SESSION
```

```text
Usage:
  UNIT        USAGE
  tokens      2500
  tool_calls  1

Conditions:
  TYPE             STATUS  REASON         MESSAGE
  MeteringActive   True    AgentService   The agent of session 6fdd753d-... reports the task's usage
  BudgetSatisfied  True    WithinLimits   Every bound budget is within its limits
```

### 3. The next input exhausts the Budget while it runs

The input has two model turns. The agent reports its usage after each of them. The second takes the Budget to 5500 of 5000 tokens, and ax-server suspends the task before the agent answers:

```bash
ax agent send --session $SESSION "refactor the handler"
```

```text
[tool_use] Grep: func Authenticate
[usage] tokens=1500 tool_calls=1 (input=1200 output=300 cached=400)
[tool_use] Edit: internal/auth/handler.go
[usage] tokens=3000 tool_calls=2 (input=2400 output=600 cached=800)
Error: following the input: rpc error: code = FailedPrecondition desc = cannot continue the session in task "session-6fdd753d-...": budget "llm-demo-budget" is exhausted (tokens usage 5500 reached limit 5000)
```

```bash
ax get budgets                              # Exhausted, tokens=5500/5000, tool_calls=3/3
ax describe task session-$SESSION           # State: Suspended
```

```text
  BudgetSatisfied  False   BudgetExhausted  budget "llm-demo-budget" exhausted: tokens usage 5500 reached limit 5000
```

The Budget is over its limit by the usage of one model turn: ax-server acts on what the agent has reported, so it cannot stop a turn that is under way.

### 4. An exhausted Budget refuses more work

Each of these fails with `FAILED_PRECONDITION`:

```bash
ax agent send --session $SESSION "run the tests"    # an input to the session
ax resume task session-$SESSION                     # a resume of its task
ax agent send --budget llm-demo-budget "hello"      # a new session that binds the Budget
```

### 5. Top up the Budget

Applying the Budget again replaces its limits. The Budget is `Active` again and keeps its usage. The top-up resumes no task:

```bash
ax apply -f examples/llm-budget/budget-topup.yaml
ax get budgets                              # Active, tokens=5500/20000, tool_calls=3/10
ax get tasks --budget llm-demo-budget       # session-$SESSION is still Suspended
```

### 6. The next input resumes the session

```bash
ax agent send --session $SESSION "run the tests"
```

```text
[tool_use] Bash: go test ./...
[usage] tokens=1200 tool_calls=1 (input=1000 output=200 cached=300)
Input 3: you said "run the tests".
```

It is input 3: the agent kept the conversation in the task's workspace. The input that the Budget stopped does not continue; the agent ended it with an error when the task resumed. The Budget is at 6700 tokens and 4 tool calls.

### 7. A task of your own shares the Budget

`task-agent.yaml` is a task that binds the Budget in `spec.budgets` and runs `ax-uniharness`. Set its image to the agent image of your ax-server. `--task` creates a session in that task (`CreateSessionRequest.task_name`); the session's ID is the task's `spec.sessionId`:

```bash
IMAGE=$(kubectl --context "$KUBE_CONTEXT" -n ax-system get deployment ax-server \
  -o jsonpath='{.spec.template.spec.containers[0].env[?(@.name=="AX_DEFAULT_AGENT_IMAGE")].value}')
sed "s|image: .*|image: \"$IMAGE\"|" examples/llm-budget/task-agent.yaml | ax apply -f -
ax agent send --task llm-agent "run the tests"
ax get budgets                              # tokens=7900/20000, tool_calls=5/10
ax get tasks --budget llm-demo-budget       # llm-agent and session-$SESSION
```

Both tasks draw on the same Budget.

### 8. A task without an agent is not metered

The usage that a Budget counts is what an `AgentService` agent reports. A task that binds a Budget and runs something else is not stopped by it, and says so:

```bash
sed "s|image: .*|image: \"$IMAGE\"|" examples/llm-budget/task-unmetered.yaml | ax apply -f -
ax resume task unmetered
ax describe task unmetered
```

```text
  MeteringActive   False   UnmeteredTask  No AgentService session runs in the task, so nothing reports its usage and its budgets cannot stop it
```

### 9. Lower the limits below the usage

A Budget whose limits drop below its usage is exhausted at once, and every task that binds it is suspended, the one that is not metered too:

```bash
ax apply -f examples/llm-budget/budget-tight.yaml
ax get budgets                              # Exhausted, tokens=7900/5000, tool_calls=5/3
ax get tasks --budget llm-demo-budget       # all three are Suspended
```

### 10. Clean up

A Budget cannot be deleted while tasks bind it. It keeps the usage of its deleted tasks:

```bash
ax delete budget llm-demo-budget            # fails with FAILED_PRECONDITION
ax delete task session-$SESSION
ax delete task llm-agent
ax delete task unmetered
ax describe budget llm-demo-budget          # tokens 7900, tool_calls 5
ax delete budget llm-demo-budget
```

## How it works

- The agent in a task, `ax-uniharness`, publishes a `UsageEvent` in its session's events after every model turn: the tokens and tool calls of the input so far.
- ax-server follows the events of each session whose task binds budgets and adds the usage to the task's budgets.
- When the usage of a Budget reaches a limit, ax-server marks the Budget `Exhausted`, suspends the tasks that bind it, and sets their `BudgetSatisfied` condition to `False`. The workspaces of the tasks stay as they are.
- While a Budget is `Exhausted`, `CreateTask`, `ResumeTask`, `CreateSession` and `Send` fail with `FAILED_PRECONDITION` for its tasks.
