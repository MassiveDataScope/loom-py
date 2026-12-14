# The A2A Surface

A2A (Agent-to-Agent) is how an agent talks to agents outside this application.
Two independent directions, both optional. With no `ai.a2a` section nothing is
published and no endpoint exists.

| Direction | What it means | Status |
|---|---|---|
| **Outbound** | your agent delegates to a remote agent (`kind: a2a` capability) | wired end to end |
| **Inbound** | other agents call *your* agent, and read its card | configured with `ai.a2a.expose` |

Set `ai.a2a.base_url` and list the agents to publish in `ai.a2a.expose`. The
FastAPI `create_app` function mounts their cards and JSON-RPC endpoints
automatically. See [Publishing your agent](#inbound--publishing-your-agent)
for the configuration example.

## Outbound — delegating to a remote agent

The artifact **names** a remote agent; the deployment says where it is.

In `ai/agents/incident-triage/agent.yaml`:

```yaml
capabilities:
  - kind: a2a
    agent: oncall
    include: ["page_oncall"]
```

`include` empty means every skill it advertises.

In `config/api.yaml`:

```yaml
ai:
  a2a_agents:
    oncall:
      url: https://oncall.partner.example.com/a2a/rota
      headers_ref: ${secrets:/loom/oncall/api-key}
```

`headers_ref` stores e.g. `X-API-Key=abc123`.

At start-up the remote card is fetched and validated. An unreachable agent fails
start-up with `A2A_AGENT_UNREACHABLE` — by name, not as a hung lifespan and not
as a surprise on the first user request.

A delegation is a capability like any other, with none of the exemptions a
"trusted partner" framing would invite:

- the **caller's** identity governs whether it is permitted;
- `policies.tool_timeout_ms` bounds the call;
- it counts against `policies.max_iterations`;
- it appears in the trace as a capability call under `Scope.TOOL`;
- delegation failures are infrastructure-class and retriable.

A delegation reads the parts of a message or the artifacts of a completed task.
It joins parts with newlines within each message or artifact, then joins the
non-empty groups with newlines.

| Part | Answer text |
| --- | --- |
| Text | The text as sent, including empty parts within a group. |
| Data object whose only key is `result` | Read the value of `result` as data. |
| String data | The string itself. |
| Other data | Compact JSON, with numbers as the SDK delivers them. For example, `[1, 2]` becomes `[1.0,2.0]`. |
| File or a part with no content | The whole reply is refused. |

| Failure | Run code | Warning fields |
| --- | --- | --- |
| Task in any state other than completed, unsupported part, or blank answer | `TOOL_CALL_FAILED` (HTTP 500) | `loom.ai.tool_remote_agent_reply_unusable` records the tool and a fixed `loom.reason`. |
| Card, connection, protocol, or reply decoding failure | `TOOL_UNAVAILABLE` (HTTP 503) | `loom.ai.tool_remote_agent_unreachable` records the tool, `error.type` and, for an HTTP status error, `http.response.status_code`. |
| Tool deadline | `TOOL_TIMEOUT` (HTTP 504) | |

The reply is untrusted data and reaches the model as a tool value. Delegation
warnings omit the reply bytes and SDK traceback.

The remote URL must be `https://`, with no credentials in its userinfo and no
query string. Compilation refuses anything else, and the offending URL is
redacted in the error message.

### Authenticating to the remote agent

A remote agent declares its credential exactly as an MCP server does, and loom
resolves it through the same registry — see
[mcp.md § Authentication](mcp.md#authentication) for the full reference:

```yaml
ai:
  a2a_agents:
    oncall:
      url: https://oncall.partner.example.com/a2a/rota
      headers_ref: ${secrets:/loom/oncall/api-key}
    market:
      url: https://market.partner.example.com/a2a
      auth:
        kind: bearer
        token_ref: ${secrets:/loom/market/token}
    orders:
      url: https://orders.internal.example.com/a2a
      auth:
        kind: agent-session
        session_url: https://orders.internal.example.com/auth/agent/session
        bootstrap_ref: ${secrets:/agents/prod/agent-sales}
```

| Key | Meaning |
|---|---|
| `headers_ref` | one `Name=value` pair |
| `kind: bearer` | `Authorization: Bearer <token>` |
| `kind: agent-session` | a strategy you register |

The credential is set on the HTTP client, not on one request, so **every** call
carries it — including the card fetch, which is the *first* request of the
session. An agent that authenticates its card endpoint would otherwise fail
start-up before a skill was ever called.

`kind` names an entry point in the group `loom.ai.remote_auth`, the same group
MCP servers resolve against: the strategy contract is the HTTP client's own
[`Auth`](https://www.python-httpx.org/advanced/authentication/), which knows
nothing of either protocol, so a deployment registers its strategy once and
grants it to either transport. The A2A client is loom's own, built with `httpx`,
while an MCP server is reached through a client using `httpx2` — a strategy
registered as a class is refused by the other flavour, and a strategy returning
a plain callable serves both: see
[mcp.md § Two HTTP libraries, one callable](mcp.md#two-http-libraries-one-callable).

The one strategy an A2A agent cannot use is `kind: oauth`, which delegates to the MCP client library's own flow; naming it
here is refused with `MCP_AUTH_STRATEGY_INVALID` rather than connecting without
the credential the deployment asked for.

What compilation guarantees is what it guarantees for an MCP server:
`headers_ref` and `auth` are **mutually exclusive** (`MCP_AUTH_CONFLICT`); a
`kind` nobody registers fails at compile time naming what is installed
(`MCP_AUTH_STRATEGY_UNKNOWN`); and no literal secret is accepted anywhere in the
block (`MCP_CREDENTIALS_INLINE`, and the rejection never repeats the value).

The authentication object is built **once per configured agent and shared by
every agent granted it**: the credential belongs to the deployment, so a
renewing strategy renews once rather than once per caller.

## Inbound — publishing your agent

```yaml
ai:
  a2a:
    base_url: https://api.example.com
    expose: [incident-triage]
```

`expose` must be non-empty. Empty means **none**, never all. An empty list fails start-up with
`A2A_EXPOSE_EMPTY`, because "publish everything by default" is the wrong
direction for a decision this consequential.

### What the card publishes

Served per agent at `{prefix}/{name}/.well-known/agent-card.json` — `/a2a` by
default. The path is **per agent** rather than at the deployment root, because
`expose` is a list and one root path cannot serve N agents.

```json
{
  "protocolVersion": "0.3.0",
  "name": "incident-triage",
  "description": "Investigates production incidents by combining warehouse data, tools and a remote agent.",
  "url": "https://api.example.com/a2a/incident-triage",
  "version": "1",
  "capabilities": {
    "streaming": true,
    "pushNotifications": false,
    "stateTransitionHistory": false
  },
  "defaultInputModes": ["text/plain"],
  "defaultOutputModes": ["application/json"],
  "skills": [
    {
      "id": "incident-triage",
      "name": "incident-triage",
      "description": "Investigates production incidents by combining warehouse data, tools and a remote agent.",
      "tags": ["agent"]
    }
  ],
  "securitySchemes": {
    "bearer": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}
  }
}
```

### The projection, field by field

The card is what a stranger sees. It says **what** the agent does and **never
how it is built**. Every row below is a unit test, not a convention — and the
projection imports neither an A2A library nor a web framework, so the redaction
guarantee is provable in the base wheel:

| Plan field | Card field | Rule |
|---|---|---|
| `name` | `name`, `skills[].id`, `skills[].name` | published |
| `description` | `description`, `skills[].description` | published |
| `spec_version` | `version` | published, as a string |
| `instructions` | — | **never published** |
| `inference` | — | **never published**: no model, no provider, no region, no endpoint, no credentials |
| `capabilities[]` | — | **never published**: no use-case key, no SQL connection, no MCP URL, no remote agent leaks |
| `policies` | — | not published |
| `metadata` | — | **never published** — it carries owner, cost centre and ticket references |
| `A2AConfig.base_url` | `url` | deployment fact |
| what the host actually serves | `capabilities` | must match reality |
| the constant `("agent",)` | `skills[].tags` | **fixed**, never derived from `metadata` |
| the authenticator actually in use | `securitySchemes` | derived, never a hardcoded guess |

`skills[].tags` being a constant is the clearest example of the principle: it
would be tempting to derive tags from `metadata`, and `metadata` is exactly
where owner, cost centre and ticket references live. A convenient derivation
would have published all three.

### Security schemes are derived, not assumed

| Authenticator | Published scheme |
|---|---|
| `jwt` | `{"bearer": {"type": "http", "scheme": "bearer", "bearerFormat": "JWT"}}` |
| `api-key` | `{"apiKey": {"type": "apiKey", "in": "header", "name": "X-API-Key"}}` |
| `mtls` | `{"mutualTLS": {"type": "mutualTLS"}}` |
| anything else, or none | `{}` |

A mechanism with no A2A representation publishes **no scheme at all**, never a
bearer guess. A client that acts on a guessed scheme sends a credential the
wrong way.

### Conversations

The A2A `contextId` **is** the `conversation_id`. When an agent declares
`conversation` (see [`conversation` — loading the prior
turns](artifacts.md#conversation--loading-the-prior-turns)), the loader and the
`on_output` hook receive the `contextId` the client sent; when the client sends
none — or an empty string — loom mints one. Either way the id is echoed as
`contextId` on the returned `Task` and on every stream frame, so a client
continues a thread by sending back what it received.

| The message carries | Answer |
|---|---|
| `contextId` absent or `""` | A fresh id is minted and echoed. |
| `contextId` longer than 128 characters | `-32602`, naming the field and the bound. |
| `taskId` non-empty | `-32001` `Task not found`: loom retains no task, so there is none to continue. Omit it. No run, no span. |
| `taskId` `""` | Treated as absent. |
| Malformed message, including a non-string `taskId` or `contextId` | `-32602`, naming the first invalid path, before checking task or thread state. |
| Valid `referenceTaskIds` or `metadata` | Accepted and ignored. |
| A valid file or data part | `-32005` `Incompatible content types`, including a file with MIME type `text/plain`. |

Two consequences follow from the id being the same value on both surfaces.
For the same caller, the HTTP `conversation_id` and the A2A `contextId` of the
same agent select the **same** loader conversation: a thread started over one
surface continues over the other. And over A2A the hook's `conversation_id` is
**never `None`**, because a `contextId` is minted before the run starts.

With authenticated callers, isolation is the loader's: it receives `subject`
beside the id and must scope its lookup by both, refusing a thread that belongs
to someone else (see [Tenancy is the application's](artifacts.md#tenancy-is-the-applications)).
A `contextId` is client-controlled input: treat it as untrusted when the loader
or the hook logs or persists it.

Under `allow_anonymous` every caller shares one subject, so nothing but the
`contextId` separates their threads: **the id is the credential**. Whoever
presents an id reads that thread. The start-up WARNING of such a mount says so;
if that is not acceptable, authenticate the callers or leave `conversation`
undeclared on that agent.

## Methods

The endpoint serves A2A 0.3 over HTTPS and JSON-RPC 2.0, with SSE for
streaming. A2A SDK 1.x clients read `protocolVersion: "0.3.0"` from the card
and select their 0.3 transport.

| A2A 0.3 method | Answer |
|---|---|
| `message/send` | Runs the agent and returns a terminal `Task`. |
| `message/stream` | Starts with a `Task` and streams artifact and status updates over SSE. Disconnect to cancel the run. |
| `tasks/get` | `-32001` Task not found |
| `tasks/cancel` | `-32001` Task not found |
| `tasks/resubscribe` | `-32001` Task not found |
| `tasks/pushNotificationConfig/set` | `-32003` Push notification not supported |
| `tasks/pushNotificationConfig/get` | `-32003` Push notification not supported |
| `tasks/pushNotificationConfig/list` | `-32003` Push notification not supported |
| `tasks/pushNotificationConfig/delete` | `-32003` Push notification not supported |
| `agent/getAuthenticatedExtendedCard` | `-32004` This operation is not supported |

Task snapshots and updates are scoped to one request. Loom retains no task
state for retrieval, cancellation, or resubscription by ID. The card offers
neither push notifications nor an authenticated extended card.

For methods it cannot serve, loom chooses the error from the method name
alone. The SDK reference server validates parameters first and answers
`-32600` for a malformed request. Loom returns the `tasks/resubscribe`
error in a JSON body. The reference server reports it inside the stream.

### Refusal order

The first applicable row determines the answer.

| Check | Refusal |
|---|---|
| Caller authentication | HTTP 401 or 503 before JSON-RPC. |
| Body size | `-32602` with `id: null` for a body above the prompt byte limit plus 64 KiB, or a request-body transport refusal. |
| UTF-8 and JSON grammar | `-32700` with `id: null` for invalid UTF-8 anywhere in the body, malformed JSON, or an escaped unpaired surrogate anywhere in the body. The JSON decoder rejects unpaired surrogates, including in unused fields. |
| Object and readable ID | `-32600` with `id: null` for a non-object body or an unreadable ID. |
| JSON-RPC envelope | `-32600` with the readable ID if `jsonrpc` is other than `"2.0"`, `method` is absent or is not a string, or `id` is absent or null. A valid ID is a string or integer. |
| Method name | `-32601` for unknown names, including `""`, `tasks/list`, and `SendMessage`. Recognized methods the endpoint cannot serve return the error above without reading `params`. |
| Message shape | `-32602` if the message is not admitted by the installed A2A 0.3 SDK model. The reason quotes the first invalid path, at most three levels below `params`, and omits the input value. |
| Task | `-32001` for a non-empty `taskId`. |
| Thread | `-32602` for a `contextId` longer than 128 characters. |
| Part kind | `-32005` for any file or data part. |
| Content | `-32602` for an empty `parts` list. |
| Prompt size | `-32602` if the concatenated text exceeds the prompt limit in UTF-8 bytes. |

These refusals start no run and open no agent-run span. JSON-RPC refusals
return HTTP 200 with a JSON body, including refusals of `message/stream`.
Once a run starts, a coded send failure returns `-32603` with the stable
code. A stream failure emits a final status of `failed`.

### Result

The output artifact carries one data part in both send modes. A JSON
object result becomes the part's `data` directly. A string, number,
boolean, array, or null is carried as `{"result": <value>}`. The card
advertises `application/json` as its output mode. Clients that need to
distinguish a result of `1` from a result of `{"result": 1}` need the
agent's declared output schema because both produce the same data part.

## Event mapping

Both the HTTP/SSE surface and A2A streaming are projections of the *same*
internal event union. There is no second event set to keep in sync.

| Internal event | A2A |
|---|---|
| `text_delta` | `TaskArtifactUpdateEvent` (append text part) |
| `tool_call` | `TaskStatusUpdateEvent` (`working`, opaque ordinal such as `step 3/12`, with `messageId` `<taskId>-step-3`) |
| `tool_result` | `TaskStatusUpdateEvent` (`working`, no summary, no payload) |
| `final` | `TaskArtifactUpdateEvent` (output) + `TaskStatusUpdateEvent` (`completed`, final) |
| `error` | `TaskStatusUpdateEvent` (`failed`, final, code in metadata) |

The `tool_call` row is the one that matters. On the internal HTTP surface a
`tool_call` event carries the capability key and its arguments, because that
surface serves authenticated callers inside your own application. Outward, it
projects to an **opaque ordinal**. Redacting the card while publishing the same
information event by event would have been a leak sitting right beside a
guarantee.

## Security

The card advertises the scheme; **enforcement is the REST authentication layer
you already run**, unchanged. The agent layer defines no authentication of its
own. An A2A caller is an identity like any other, and an anonymous one is
refused unless that specific agent opted out.

**Only the card is unauthenticated.** The card route never asks for a caller;
the JSON-RPC route asks the same lock every private route asks, before it reads
the body, and answers a refusal with the same `401` or `503`. An agent whose
endpoint sets `allow_anonymous` asks the mechanism too: it runs as `ANONYMOUS`
only when the caller presents nothing, and still refuses a credential the
mechanism refuses. No path list decides it, so no setting can open the
invocation surface by accident.

### Untrusted input

The prompt from an external caller, and the output of any remote agent this
agent delegates to, are **untrusted input**. Treat a remote agent's answer the
way you would treat a form field from the internet, not the way you would treat
a return value from your own function.

This does not, on its own, make an agent dangerous. The agent's blast radius is
the **intersection of its capability grants and the caller's identity** — never
its instructions. A prompt injection can make an agent *try* anything; it cannot
widen a grant, and it cannot borrow an identity the caller does not have. That
is why the grant model and the identity propagation matter far more on this
surface than anywhere else, and why `instructions` are explicitly not an
authorization mechanism.

**Publication is announced.** Start-up logs exactly which agents are externally
published, with their security state, so "we did not realise that was public"
is not reachable from a clean log.
