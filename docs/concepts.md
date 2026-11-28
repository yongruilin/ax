# Core concepts

Every AX resource lives in an **atespace**. The default atespace is `default`.

## Task

The smallest unit of isolated execution. A `Task` declares the container image and command, compute limits, environment variables, and optionally references to a `Workspace` (`spec.workspace`), a `Gateway` (`spec.gateway`), an `Agent` envelope (`spec.agent`), a parent `Task` (`spec.parentTask`), and a wall-clock `BudgetSpec` (`spec.budget`). The workspace is mounted at `/workspace` unless the binding sets a path, and that path is the command's working directory.

The unit is deliberately small. An agent is not one process that runs to completion; over its lifetime it plans, delegates, retries, and fans work out. AX does not try to model that shape inside the control plane. It gives you one primitive that is cheap to create, isolate, suspend, fork, and throw away, and lets an orchestrator compose as many of them as its work demands. A single task may be the whole job, or it may be the root of a tree of tasks spawned via `spec.parentTask` or `ForkTask`. Either way each node gets the same sandbox, the same lifecycle, and the same tooling.

### Lifecycle

`status.state` summarizes where the task is. While its actor exists, it is the actor's state on Agent Substrate, with the same name (`TASK_STATE_RESUMING`, `TASK_STATE_RUNNING`, `TASK_STATE_SUSPENDING`, `TASK_STATE_SUSPENDED`, `TASK_STATE_CRASHED`, `TASK_STATE_DELETING`, `TASK_STATE_REVERTING`). AX adds `TASK_STATE_QUEUED` (a resume failed with a transient error and can be repeated). A task whose actor no longer exists has no state; its `Ready` condition says why. `metadata.deleteTime` marks a task whose deletion is in progress. Conditions carry the detail. Check them with `ax describe`.

| Condition | Meaning |
|---|---|
| `WorkspaceReady` | `True` once the workspace has finished setting up. Stays `True` afterwards. |
| `Ready` | `True` while the task is running and `WorkspaceReady` is `True`. This is the one to wait on. |
| `Budget` | `False` with reason `BudgetExceeded` once `status.budgetDeadline` passes; subsequent resumes fail closed with `FailedPrecondition`. |

New tasks created with `ax apply` start in the `Suspended` phase (`Ready` is `False` with reason `Suspended`). A create that fails leaves no task behind. Running `ax resume task <name>` starts or restores the sandbox and sets `Ready` to `True` once `WorkspaceReady` is `True` (or use `ax run` to create and resume in one step); running `ax suspend task <name>` checkpoints the sandbox back to `Suspended`. Deleting a task tears down the sandbox on Agent Substrate and removes the record, and `--cascade` deletes descendant tasks bottom-up first. `ax delete` blocks until that has completed.

### Forking and clean-room verification

`ForkTask` (`ax fork task <source> <name>`) snapshots an existing task and creates a suspended child task from that snapshot (`spec.parentTask` points to `<source>` and `spec.sessionId` is inherited unless overridden). A fork can narrow or clear the source task's gateway (`--gateway none` sets `clearGateway: true` for zero egress), enabling two patterns without extra control-plane primitives:

- **Set up once, branch many times**: complete setup in one task, then fork workers with narrower egress so setup credentials never reach worker sandboxes.
- **Clean-room verification**: `ax verify task <name> -- <cmd...>` forks a zero-egress child task (`clearGateway: true`, label `ax.io/role=verifier`, optional wall-clock `--timeout`) and resumes it against the frozen snapshot.

## Agent

An `Agent` is an immutable, platform-managed orchestration envelope above `Task`. Platform teams declare an `Agent` once to bound what a group of worker tasks may access and consume:

- **Shared `Workspace` (`spec.workspace`)**: member tasks inherit this workspace when they omit `spec.workspace` and cannot bind a different one.
- **`Gateway` policy ceiling (`spec.gateway`)**: member tasks remain default-deny (zero egress) when they omit `spec.gateway`. Any member task that sets `spec.gateway` must stay within the Agent's ceiling rules (monotonic subset).
- **Default worker `Profile` (`spec.workerProfile`)**: whole-profile precedence (`Task.spec.profile > Agent.spec.workerProfile > Workspace.spec.profile`), never field-merged.
- **Platform budgets (`spec.budget`)**: hard wall-clock cap (`maxWallClock`), concurrency cap (`maxConcurrentTasks`), and lifetime task cap (`maxTasks`) enforced outside the agent loop.
- **Protocol-agnostic orchestration (`spec.orchestrator`)**: omit `spec.orchestrator` to drive the Agent from an external orchestrator (Temporal, ADK, Go SDK via `client/`) over gRPC, or set `spec.orchestrator` to provision a sibling Substrate Actor (`ax-agent-<uid-prefix>`) outside worker sandboxes. Untrusted worker tasks never receive control-plane credentials.

Deleting an `Agent` (`ax delete agent <name>`) cascades its member tasks and any sibling orchestrator actor so no sandboxes are orphaned.

## Workspace

Getting an agent to the point where it can start working is tedious. Before the first useful action it needs its data sources in place, such as repositories cloned at the right revision or buckets mounted, the tools it is allowed to call, and the skills it should bring along. Every task that needs the same environment repeats that setup, and every agent framework reinvents it. A `Workspace` exists to make that work declarative and done once.

A `Workspace` populates the filesystem and tool landscape. Declare it once, bind it from as many tasks as you like, and the runner materializes it inside each sandbox before the command starts:

- **Git repositories** cloned into subdirectories of the workspace path.
- **MCP servers and registries** (Model Context Protocol) that the agent can call.
- **Skill registries** and the path where skills are materialized.

## Model

A configuration for a model provider and its parameters: which provider to call, the model identifier, provider-specific generation parameters such as max_tokens, and references to the Kubernetes secret holding the credentials.

Declaring models as cluster resources makes them manageable and reusable across tasks. The configuration lives in one place instead of in every agent's environment, so rotating a key, pinning a new model version, or tuning parameters is a single `ax apply` rather than a hunt through task definitions. AX's own components read `Model` resources as well.
