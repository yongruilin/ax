# Agents

`AgentService` is a gRPC API for talking to an agent: create a session, send it inputs, and follow the agent's events. The AX server serves it next to the `AX` service. Its definition is [`agent_service.proto`](../pkg/apis/v1alpha1/agent_service.proto), and [`examples/agent`](../examples/agent/main.go) is a small chat client for it.

> [!WARNING]
> `AgentService` is an early preview. Its RPCs and messages may change in any release.

There is one agent for now, the default agent. Where it runs depends on how ax-server is started:

| ax-server runs | The default agent is | A session is |
|---|---|---|
| without `--default-agent-image` | Gemini, called from inside ax-server with the API key in the Secret `gemini-api-secret` of the session's atespace. It has no tools. | Rows in the AX database |
| with `--default-agent-image` | An agent CLI, such as Claude Code, in a sandbox | A task named `session-<session ID>` |

## Sessions in tasks

Start ax-server with `--default-agent-image` (or `AX_DEFAULT_AGENT_IMAGE`) set to an [agent image](#the-agent-image) pinned by digest. It then runs the agent of every new session in a task of its own, and only forwards the session's requests:

- `CreateSession` creates the task `session-<session ID>` in the session's atespace. The task has the agent image, the command `/usr/local/bin/ax-uniharness`, and the session's ID as its `spec.sessionId`. `CreateSession` resumes the task and returns once the agent has the session.
- The session's requests go through the atenet router to port 80 of the task, where the runner forwards them to the agent on `127.0.0.1:7777` (see [Sandbox](sandbox.md#agent-service)).
- The agent keeps the conversation and the session's events in the task's workspace. ax-server stores nothing about the session.
- The task is a task like any other: `ax get tasks` lists it and `ax suspend task` suspends it. `Send` resumes a suspended session. Every other request to a suspended session fails with `FAILED_PRECONDITION`, and so does a `StreamEvents` stream that is open when the task is suspended.
- An input that the agent is processing when the task is suspended does not continue. When the task resumes, the agent ends that input with an error, in a `SESSION_STATE_IDLE` event, before it starts the next one. So the end of an input is the first `SESSION_STATE_IDLE` event after the `SESSION_STATE_RUNNING` event that starts it, not the first one after `Send` returns.
- `DeleteSession` deletes the task, and the conversation with it.

A task has no external network access unless it binds a [Gateway](manifests.md#gateway), and an agent has to reach its model. Name the Gateway with `--default-agent-gateway` (or `AX_DEFAULT_AGENT_GATEWAY`): every session's task binds the Gateway of that name in the session's atespace, and `CreateSession` fails in an atespace that has none. Let the Gateway put the model's API key on the request, and set a placeholder for the key in the agent image, as in [Injecting credentials](manifests.md#injecting-credentials).

Sessions that were created without the flag stay inside ax-server.

### The agent image

The image needs two programs:

- `ax-uniharness` at `/usr/local/bin/ax-uniharness`. It serves `AgentService` for one session with an agent CLI and keeps the session under `$AX_WORKSPACE/.ax/uniharness`. `Dockerfile.uniharness` builds a base image that has it, and `make images` pushes that image.
- The agent CLI, `claude` or `codex`, on the `PATH`. `ax-uniharness` runs the first of the two that it finds.

```dockerfile
FROM <the ax-uniharness image>

RUN apk add --no-cache nodejs npm && npm install -g @anthropic-ai/claude-code
# The Gateway replaces the placeholder with the real key outside the sandbox.
ENV ANTHROPIC_API_KEY=placeholder
```

### Limits

- `ax local` and `ax install` do not set a default agent image yet, so the default agent runs inside ax-server unless you set one.
- The agent cannot ask for permission to use a tool: an input sent without a permission mode is processed with `PERMISSION_MODE_ACCEPT_EDITS`, and `PERMISSION_MODE_ASK` and `AnswerPermission` fail with `UNIMPLEMENTED`.
- A session's task is not suspended when the session is idle. Suspend it with `ax suspend task`.
