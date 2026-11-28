# Writing manifests

All five kinds (`Agent`, `Task`, `Workspace`, `Gateway`, `Model`) can live in one multi-document YAML file. The examples below show every kind; [`examples/simple.yaml`](../examples/simple.yaml) is the smallest working Task and [`examples/agent-platform.yaml`](../examples/agent-platform.yaml) shows a platform `Gateway` + `Workspace` + `Agent` setup.

`metadata.name` and `metadata.atespace` become Substrate resource names, so they must be lowercase RFC 1123 labels: at most 63 lowercase alphanumeric characters or `-`, starting and ending with an alphanumeric character. `ax apply` rejects anything else up front rather than letting Agent Substrate refuse it.

When `metadata.atespace` is omitted, `ax apply -a team-a -f manifest.yaml` uses `team-a`. Without `-a` or `--atespace`, the manifest's atespace is preserved, or defaults to `default` if omitted. If an explicit flag disagrees with `metadata.atespace`, that resource is rejected before it is submitted.

`metadata.uid`, `metadata.createTime`, `metadata.updateTime`, `metadata.deleteTime`, and `status` are assigned by the server and ignored in a manifest, so the output of `ax get` can be applied as it is.

## Task

```yaml
apiVersion: ax.io/v1alpha1
kind: Task
metadata:
  name: task123
  atespace: default
  labels:
    team: platform
spec:
  profile:
    image: "ghcr.io/my-org/my-agent-image@sha256:..."   # image or ateTemplate.name; pinned by digest. Omit spec.profile to use the Workspace's
    resources:
      limits:
        cpu: "2"
        memory: "4Gi"
    # Or use an existing Substrate ActorTemplate directly (mutually exclusive with image and resources):
    # ateTemplate:
    #   name: "base-tmpl"
    #   atespace: "shared"   # optional; defaults to the task's atespace

  commands: ["python", "agent.py"]
  env:
    - name: ENVIRONMENT
      value: "production"

  workspace:
    name: default-workspace
    path: "/workspace"   # optional; this is the default

  goal:
    text: "Fix the failing unit tests."

  agent: "code-review"      # optional; bind an Agent envelope in the same atespace
  parentTask: "setup-task"  # optional; lineage parent Task for tree view & cascade delete
  budget:
    maxWallClock: "1800s"   # 30m; protojson duration uses seconds (CLI --budget accepts 30m)

  sessionId: "session-42"   # optional; defaults to metadata.uid on creation
  debug: true               # serve guest services inside the sandbox so `ax ssh` works; off by default
```

### Task lifecycle (initial `Suspended` phase)

`ax apply` provisions a new task's `ActorTemplate` and `Actor` in the `Suspended` phase (`Ready=False`, `Reason=Suspended`) without running `spec.commands` immediately. Start execution by resuming the task:

```bash
ax resume task task123
```

`ax resume` waits for the sandbox and workspace to report `Ready=True`, which is also required before connecting with `ax ssh`. Run `ax suspend task task123` to checkpoint the sandbox and pause it again.

### Actor identity

`status.actorUid` is the current actor's Substrate UID, also recorded as
`ate.actor.uid` in Substrate telemetry. Use it to correlate a task with
Substrate logs and events. `ax describe task <name>` shows it as `Actor UID`.
AX reads it from Substrate on each get or list and never stores it. It changes
if the actor is recreated and is empty when the actor is missing or Substrate
cannot be reached; `describe` shows `<none>` in those cases.

### Compute profile and image references

`spec.profile` configures the task's sandbox compute environment (`image` and `resources.limits`, or a mutually exclusive `ateTemplate.name` referencing an existing `ActorTemplate`, in the task's atespace unless `ateTemplate.atespace` names another).

A Task runs the image named by its `spec.profile.image` or `spec.profile.ateTemplate.name`; there is no server-wide default image. When a task binds a `Workspace`, profile selection operates on the **whole `Profile`** rather than merging individual fields:

- **Omitted `Task.spec.profile` (warm path):** the task uses `Workspace.spec.profile` and starts directly from the Workspace's pre-warmed snapshot. ax-server rejects a Task that omits `spec.profile` unless it binds a Workspace whose `spec.profile` sets `image` or `ateTemplate.name`.
- **Explicit `Task.spec.profile` (independent override / cold-boot on mismatch):** it must set `image` or `ateTemplate.name` and is used **as-is**; `Workspace.spec.profile` never constrains or leaks fields into it. Unset `resources.limits` default to `1` CPU (`1000m`) and `512Mi` memory, never to `Workspace.spec.profile`. If the profile differs from `Workspace.spec.profile`, the task misses the pre-warmed snapshot and cold-boots to run workspace setup in its own sandbox first.

Substrate requires `spec.profile.image` (and a Workspace's `spec.profile.image`) to be pinned by digest, e.g. `ghcr.io/my-org/my-agent-image@sha256:...`. A tag-only reference such as `my-agent:v1` is rejected when the ActorTemplate is created, because a tag can move and would silently invalidate the actor's snapshots. If that happens `ax apply` fails with the Substrate error and the task is not created. Resolve a tag to its digest with `docker buildx imagetools inspect <image:tag>` or `crane digest <image:tag>`.

### Binding a workspace

A task binds at most one `Workspace` through `spec.workspace`. The binding needs a `name`; without a `path` the workspace is mounted at `/workspace`. That path is the working directory of `spec.commands`, and the task reports `WorkspaceReady` once the workspace is prepared. A task with no `workspace` gets an empty working directory at `/workspace`. `spec.commands`, the workspace's `spec.setup` commands and `ax ssh` sessions find the path in `AX_WORKSPACE`.

The bound `Workspace` must already exist in the task's atespace. Creating a task that binds a missing workspace fails with `FailedPrecondition` and stores nothing. `ax apply` creates documents in file order, so list a `Workspace` before the `Task` that binds it.

To work on content from several sources, put it all in one `Workspace`, for example by listing several repositories under `spec.setup.git` or adding files through `spec.setup.files`.

### Binding a gateway

A task binds at most one `Gateway` through `spec.gateway`, for example `gateway: {name: review-bot-gw}`, and can reach only the external hosts that gateway's rules allow. A task with no `gateway` has no external network access. Workspace setup runs in the task's sandbox, so the same rules apply to it: allow the hosts that the workspace's `spec.setup` reaches, such as its Git repositories.

A task gets a copy of the gateway's rules when it is created. Editing or deleting the `Gateway` afterwards does not change tasks that already exist; create a new task to pick up the new rules. The bound `Gateway` must already exist in the task's atespace, so list it before the `Task` that binds it.

If Agent Substrate refuses one of the rules, `ax apply` fails and the task is not created.

### Sizing the sandbox

`spec.profile.resources.limits` caps the CPU and memory of the task's sandbox. The controller copies the limits onto the Substrate `ActorTemplate` it provisions for the task, using Kubernetes quantity syntax (`500m`, `2`, `4Gi`). Only `cpu` and `memory` are supported, each quantity must be greater than zero, and the CPU limit must be below 1000 cores. `ax apply` rejects values outside these rules, and a task whose limits Substrate refuses is not created rather than run without them. Because Substrate requires both CPU and memory limits on every `ActorTemplate`, any omitted dimension defaults to `1` CPU (`1000m`) and `512Mi` memory.

Substrate sizes sandboxes by limits alone, so `spec.profile.resources.requests` is not supported and `ax apply` rejects a manifest that sets it.

### Goal, lineage, budget, and session ID

- **`spec.goal.text`** is an optional natural-language description of the task's objective, delivered as part of the task metadata.
- **`spec.agent`** binds an `Agent` envelope in the same atespace. Member tasks inherit `Agent.spec.workspace` when omitting `spec.workspace` (and cannot bind a different workspace), inherit `Agent.spec.workerProfile` when omitting `spec.profile` (whole-profile precedence: `Task.spec.profile > Agent.spec.workerProfile > Workspace.spec.profile`), and must keep `spec.gateway` within `Agent.spec.gateway` (default-deny when omitted).
- **`spec.parentTask`** records an optional parent Task in the same atespace for hierarchy rendering (`ax get tasks --tree`), session inheritance, and bottom-up cascade deletion (`ax delete task <name> --cascade`).
- **`spec.budget.maxWallClock`** sets a hard wall-clock execution cap. Because manifests decode through protojson, write YAML durations in seconds (for example `"1800s"` for 30 minutes); CLI flags such as `ax run --budget 30m` and `ax verify --timeout 5m` accept standard Go duration strings. The server stamps `status.budgetDeadline` once on first resume and never resets it; once exceeded, `ConditionBudget` becomes `False` (`Reason=BudgetExceeded`) and subsequent resumes fail closed with `FailedPrecondition`.
- **`spec.sessionId`** associates related tasks or multi-turn runs with one correlation ID. When omitted, `CreateTask` defaults it to the server-assigned `metadata.uid`. AX does not store session state; see [Sessions](session.md).

### CLI shortcuts: `ax run`, `ax fork`, `ax verify`, and task filters

- **One-step launch (`ax run`)**: creates and resumes a Task in one command (auto-generating `run-<8hex>` if `[name]` is omitted). Egress stays default-deny when `--gateway` is omitted; pass `--gateway=agent` with `--agent <name>` to resolve and bind the Agent's ceiling gateway client-side, and `--dry-run` to inspect the generated `ax.io/v1alpha1` YAML without mutating the cluster:

  ```bash
  ax run --agent code-review --gateway=agent --budget 20m --goal "Fix tests" -- python worker.py
  ax run --agent code-review --gateway=agent --dry-run -- pytest
  ```

- **Snapshot & fork (`ax fork task`)**: snapshots an existing task and creates a suspended child task from it (`ForkTask`), setting `spec.parentTask` and optionally narrowing or clearing egress (`--gateway none` sets `clearGateway: true`):

  ```bash
  # Post-setup fan-out without leaking setup credentials
  ax fork task setup-task worker-1 --gateway worker-gw --resume -- python worker.py
  # Zero-egress fork
  ax fork task worker-1 worker-1-check --gateway none --budget 5m --resume -- go test ./...
  ```

- **Clean-room verification (`ax verify task`)**: thin client helper composing zero-egress `ForkTask` (`clearGateway: true`, label `ax.io/role=verifier`, optional `--timeout`) + `ResumeTask`:

  ```bash
  ax verify task worker-1 --timeout 5m -- go test ./...
  ```

- **Server-side filters, tree view, and bulk cleanup**:

  ```bash
  ax get tasks --agent code-review --tree
  ax get tasks --session sess-42 -l ax.io/role=verifier
  ax delete task setup-task --cascade
  ax delete tasks --session sess-42
  ```

### Runner configuration

`spec.config` is an arbitrary YAML object of per-task settings for the task's [runner](runner.md) or command. AX stores it and hands it over unchanged as part of the `Task`, both in `AX_TASK_YAML` and from the `/metadata/v1alpha1/ax/task` endpoint, so one runner image can serve many tasks that differ only in their settings. Nested maps and lists are kept as they are, instead of being flattened into `spec.env` strings.

The control plane does not interpret `spec.config`; its schema belongs to the runner. `ax apply` only rejects a config that is not an object or whose JSON encoding exceeds 16 KiB. The whole task, config included, must also stay under 31 KiB once encoded as YAML, because it reaches the runner in a single environment variable and Substrate caps each value at 32 KiB. Numbers are stored as JSON numbers (double precision), so quote large integers or IDs that must survive exactly. Like the rest of the spec, the config is immutable once the task is created: changing it means creating a new task.

`spec.config` is stored in plain text and shown by `ax get task` and `ax describe task`, so don't put credentials in it. Use secrets instead, for example `Model.spec.secretKey`.

Inside the task, the command can read its config through the metadata server:

```bash
curl -s "$AX_METADATA_URL/metadata/v1alpha1/ax/task" | yq .spec.config
```

## Agent

An `Agent` is an **immutable** (`CreateAgent`) platform-managed envelope that governs a shared `Workspace`, a `Gateway` policy ceiling, a default worker `Profile`, hard `BudgetSpec` guardrails, and an optional sibling orchestrator Substrate Actor. See [`examples/agent-platform.yaml`](../examples/agent-platform.yaml) and [`examples/sdk-orchestrator/main.go`](../examples/sdk-orchestrator/main.go).

```yaml
apiVersion: ax.io/v1alpha1
kind: Agent
metadata:
  name: code-review
  atespace: default
  labels:
    team: platform
spec:
  workspace:
    name: service-repo
  gateway:
    name: platform-ai-gw          # egress ceiling for member tasks (tasks default to zero egress)
  workerProfile:
    image: "ghcr.io/google/ax/ax-runner@sha256:..."
    resources:
      limits:
        cpu: "2"
        memory: "4Gi"
  budget:
    maxWallClock: "1800s"         # 30m; protojson duration uses seconds (CLI --budget accepts 30m)
    maxConcurrentTasks: 2         # max concurrently active member tasks
    maxTasks: 10                  # monotonic lifetime member task cap
  # Omit spec.orchestrator for external-orchestrator mode (Temporal, ADK, Go SDK).
  # Set spec.orchestrator to provision a sibling orchestrator Actor outside worker sandboxes:
  # orchestrator:
  #   profile:
  #     image: "ghcr.io/google/ax/ax-runner@sha256:..."
  #   gateway:
  #     name: platform-ai-gw
  #   commands: ["python", "orchestrator.py"]
  #   env:
  #     - name: LOG_LEVEL
  #       value: "info"
  #   goal:
  #     text: "Coordinate review workers."
  #   config:
  #     mode: "parallel"
```

### Agent fields and lifecycle

- **`spec.workspace`**: optional shared `Workspace` inherited by member tasks that omit `spec.workspace`. Member tasks cannot bind a different workspace.
- **`spec.gateway`**: optional `Gateway` policy ceiling. Member tasks omitting `spec.gateway` run with zero egress; any member task specifying `spec.gateway` must be a monotonic subset of the ceiling (wider rules fail with `PermissionDenied`). If `spec.gateway` is omitted on the Agent, member tasks cannot bind any gateway.
- **`spec.workerProfile`**: optional default compute profile for member tasks. Precedence is whole-profile, never field-merged: `Task.spec.profile > Agent.spec.workerProfile > Workspace.spec.profile`.
- **`spec.budget`**: hard platform guardrails (`maxWallClock`, `maxConcurrentTasks`, `maxTasks`). `status.totalTasks` increments monotonically; `status.activeTasks` is computed live on read. Exceeding concurrency or task limits fails with `ResourceExhausted`; exceeding `maxWallClock` sets `ConditionBudget=False (Reason=BudgetExceeded)` and fails subsequent `CreateTask`/`ResumeTask`/`ResumeAgent` calls with `FailedPrecondition`.
- **`spec.orchestrator`**: optional sibling Substrate Actor (`ax-agent-<uid-prefix>`) provisioned suspended on `CreateAgent`. Omit it to drive the Agent externally over gRPC with `github.com/google/ax/client`.
- **Lifecycle commands**:

  ```bash
  ax apply -f examples/agent-platform.yaml
  ax get agents
  ax describe agent code-review
  ax suspend agent code-review
  ax resume agent code-review
  ax delete agent code-review   # cascades member tasks and sibling orchestrator
  ```

## Workspace

Workspaces are **immutable** once created (`CreateWorkspace`): re-applying an identical manifest succeeds as `unchanged`, while modifying an existing Workspace fails with `FailedPrecondition`. To evolve an environment cleanly, create a new Workspace name (for example `backend-ws-v2`) and delete the old one once tasks drain.

```yaml
apiVersion: ax.io/v1alpha1
kind: Workspace
metadata:
  name: default-workspace
  atespace: default
spec:
  profile:
    image: "ghcr.io/my-org/my-agent-image@sha256:..."
    resources:
      limits:
        cpu: "2"
        memory: "4Gi"
    # Or use an existing Substrate ActorTemplate directly (mutually exclusive with image and resources):
    # ateTemplate:
    #   name: "base-tmpl"
    #   atespace: "shared"   # optional; defaults to the workspace's atespace

  setup:
    git:
      - name: origin
        repo: "https://github.com/chalk/chalk.git"
        ref: "main"                  # branch, tag, or commit SHA (defaults to "main")
        dir: "."                     # relative to workspace root (defaults to repo basename)
        depth: 1                     # optional shallow clone depth (>= 0)
    files:
      - path: "AGENTS.md"
        content: |
          # Project Guidelines
          - Run `npm test` before submitting changes.
          - Keep dependencies minimal.
    skills:
      registries:
        - provider: google
          project: my-gcp-project
          query: "skills.tags:nodejs"
      path: "/workspace/.ax/skills"  # optional; defaults to <workspace>/.ax/skills
    commands:
      - "npm ci --prefer-offline"
    # gateway:                       # egress for setup only; the Gateway must already exist
    #   name: build-egress

  mcp:
    registries:
      - provider: google
        project: my-gcp-project
        query: "mcp.tags:build"
    servers:
      - name: git-tools
        endpoint: "http://git-mcp.default.svc.cluster.local:8080/mcp"
      - name: local-stdio
        command: "git-mcp"
        args: ["--repo", "/workspace"]
```

### Workspace fields

- **`spec.profile`** defines the compute profile pre-warmed upon Workspace creation for fast warm task startup (`image` and `resources.limits`, which synthesize an AX-managed `ActorTemplate` defaulting to `ROOTFS` snapshot fidelity, or a mutually exclusive `ateTemplate.name` referencing an existing `ActorTemplate`, in the workspace's atespace unless `ateTemplate.atespace` names another). It must set `image` or `ateTemplate.name`, and a Workspace with setup steps must set it, because setup runs in a sandbox started from it. Tasks that bind this Workspace and omit `Task.spec.profile` use `Workspace.spec.profile` as their default profile and start warm from the snapshot; tasks that set their own `Task.spec.profile` use it as-is without field-merging from `Workspace.spec.profile` (cold-booting workspace setup when the profiles differ). Because `ateTemplate.name` is used directly without `BuildActorTemplate`, a user-supplied template must provide the [sandbox contract](sandbox.md) itself (`ax-runner` entrypoint, HTTP `/readyz` wakeup probe on port 80, durable `/workspace` volume, and the `egress-trust-bundle` `SystemInfo` mount at `/run/ate/egress-trust-bundle/trust-bundle.pem` for Gateway HTTPS).
- **`spec.setup`** groups deterministic environment preparation steps executed once when initializing the workspace volume:
  - `git`: HTTPS repositories cloned under the workspace directory (`dir` must stay within the workspace root; `ref` accepts a branch, tag, or commit SHA and defaults to `"main"`; `depth` optionally configures `--depth`).
  - `files`: inline files written under the workspace directory (relative paths that traverse outside the workspace root are rejected).
  - `skills`: skill registries (`provider`, `project`, `query`) and optional destination `path` (defaults to `<workspace>/.ax/skills`).
  - `commands`: deterministic shell commands executed sequentially (`sh -c`) inside the workspace, whose path is in `AX_WORKSPACE`, after git/files/skills complete (5m timeout per command). A non-zero exit or timeout aborts workspace setup without recording the initialization marker.
  - `gateway`: optional `Gateway` binding for setup-time network egress (applies to the setup actor only; tasks do not inherit it).
- **`spec.mcp`** declares static `servers` (remote `endpoint` or local `command`/`args`) and `registries` (`provider`, `project`, `query`) read by agents through the in-sandbox metadata server.

### Workspace pre-warming

A Workspace with a `spec.profile` or any `spec.setup` step is pre-warmed when it is created. `ax apply` returns once that finishes (the CLI waits up to 5 minutes), so the first apply takes as long as the image pull, the setup steps, and the snapshot upload:

1. `ax-server` starts a temporary setup actor from the workspace's profile.
2. The actor runs `spec.setup` in `/workspace`.
3. `ax-server` suspends the actor, tags its snapshot, and deletes the actor.

`ax describe workspace <name>` shows the result: `Phase` is `Ready`, and the `SnapshotReady` condition names the snapshot tag. A task that binds the Workspace at the default path (`/workspace`) is created from that tag, so `spec.setup` does not run again; `ax describe task <name>` shows `Workspace seeded from snapshot tag <tag>` on its `WorkspaceReady` condition. A task that mounts the Workspace at another `spec.workspace.path` skips the snapshot and runs setup in its own sandbox.

If setup fails, `Phase` is `Failed` and `Last Error` holds the cause; delete the Workspace and create it again. If the apply is interrupted, `Phase` stays `Preparing` and applying the same manifest again retries.

## Gateway

A `Gateway` lists the external traffic a task may send. Traffic that matches no rule is refused.

```yaml
apiVersion: ax.io/v1alpha1
kind: Gateway
metadata:
  name: review-bot-gw
  atespace: default
spec:
  egress:
    - https:
        hostnames: ["api.anthropic.com"]
        effects:
          replaceHeaders:
            - header: x-api-key
              credentialUri: "ate-secret://k8s.io/default/default/anthropic-creds/api-key"
    - https:
        hostnames: ["github.com", "api.github.com", "*.githubusercontent.com"]
    - tlsPassthrough:
        hostnames: ["smtp.example.com"]
        ports:
          numbers: [465]
```

Each entry of `spec.egress` is an Agent Substrate `EgressRule` and sets exactly one of:

- `http`: cleartext HTTP to the named hosts, on port 80 unless `ports` is set.
- `https`: HTTPS to the named hosts, on port 443 unless `ports` is set. The egress gateway intercepts these connections so that it can apply `effects` to each request.
- `tlsPassthrough`: TLS to the named hosts, forwarded without decryption. `ports` is required. The connection must begin with TLS: a protocol that starts in cleartext and upgrades, such as PostgreSQL's, does not match.

`hostnames` are lowercase DNS names. `*` can stand for the whole leftmost label: `*.example.com` matches `api.example.com`, but not `example.com` or `a.b.example.com`. `ports` is either `numbers: [443, 8443]` or `all: {}`.

### Injecting credentials

`effects.replaceHeaders` adds a credential to matching requests outside the sandbox, so the task never holds it. The task sends the header with any placeholder value, and the egress gateway replaces that value with `prefix` followed by the credential that `credentialUri` names. A request that does not send the header is forwarded unchanged. Only an `https` rule whose hostnames have no wildcard can inject a credential.

A tool sends the header only when it has a key, so give it a placeholder: set the variable it reads its key from to any value, in the task's `spec.env` or in the image. For the gateway above:

```yaml
spec:
  gateway:
    name: review-bot-gw
  env:
    - name: ANTHROPIC_API_KEY
      value: placeholder   # replaced with the real key outside the sandbox
```

`credentialUri` has the form `ate-secret://<provider>/<path>` and is resolved by a credential provider registered with Agent Substrate. For the bundled Kubernetes Secrets provider it is `ate-secret://k8s.io/default/<namespace>/<secret>/<key>`. That provider denies by default: matching requests get a 403 until a cluster admin grants the task's atespace the Secret's namespace in the `k8s-credential-provider-namespace-policy` ConfigMap in `ate-system`. A grant can be limited to Secrets with given labels, such as `ax.io/credential: "true"`, so that other Secrets in that namespace stay out of reach. See Substrate's [egress credential injection](https://github.com/agent-substrate/substrate/blob/v1.0.0/docs/guides/egress-credential-injection.md) guide.

### What `ax apply` rejects

`ax apply` rejects a rule that:

- uses `*` alone as a hostname, which would match every host, including hosts inside the cluster;
- names an IP address;
- names `localhost` or a name under it, which would be the egress gateway's own: a task reaches its own localhost without a rule;
- replaces headers in an `http` rule, where the credential would travel in cleartext, or for a wildcard hostname: name each host that gets the credential;
- is a `tlsPassthrough` rule without `ports`.

A hostname can name a service inside the cluster, such as `git-mcp.default.svc.cluster.local`: the egress gateway resolves it and connects from inside the cluster. Name only the hosts the task should reach.

Substrate checks the rest of a rule's syntax when a task that binds the gateway is created.

## Model

`google` is the only supported `provider` for now. Store the API key in a Secret:

```bash
kubectl create secret generic gemini-api-secret --from-literal=GEMINI_API_KEY="AIzaSy..."
```

Then reference it from the `Model`:

```yaml
apiVersion: ax.io/v1alpha1
kind: Model
metadata:
  name: default-model
  atespace: default
spec:
  provider: google
  model: gemini-3.8-flash
  secretKey:
    name: gemini-api-secret
    key: GEMINI_API_KEY
```
