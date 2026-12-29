# MCP Mediator Integration Kit for an Agent Registry

A step-by-step reference for putting MCP servers registered in the **Registry** behind the **MCP Mediator**, so that every Octo agent reaches its tools through one governed endpoint instead of calling each MCP server directly. Teams onboard the server to the Mediator, record the Mediator endpoint and approved tools in the Registry, give the agent an IdP identity, test locally against Mediator DEV, and then promote through pre-dev → dev → UAT → PROD.

You can integrate in two ways:

- **Self-service (Registry UI):** use the MCP Servers and Agents tabs. Best for non-technical owners. This is the "no-code" path.
- **Code-first (ADK Agent Starter Kit):** declare the server in `tools.yaml`, test locally, and promote with `scripts/promote.py`. Best for domain developers.

Both paths end in the same Registry records, the same Kafka outbox event (for agents and skills) and the same capability descriptor served to the orchestrator.

> **Legend:** ✅ exists today · 🛠 change needed in the Registry (proposed by this kit) · ❓ to confirm with the owning team.
> Worked example used throughout: **`writeup_agent`** calling **`client_data_mcp`** (app ID 100001).

---

## Table of Contents

- [0. How the Mediator Fits into the Registry](#0-how-the-mediator-fits-into-the-registry)
- [1. Prerequisites and Access](#1-prerequisites-and-access)
- [2. Check the Server Is in the Enterprise MCP Registry](#2-check-the-server-is-in-the-enterprise-mcp-registry)
- [3. Onboard the MCP Server to the Mediator](#3-onboard-the-mcp-server-to-the-mediator)
- [4. Approve Tools](#4-approve-tools)
- [5. Register the Server in the Registry](#5-register-the-server-in-the-registry)
- [6. Give the Agent an IdP Identity](#6-give-the-agent-an-idp-identity)
- [7. Configure the Agent](#7-configure-the-agent)
- [8. Agent Runtime Changes (Two Tokens)](#8-agent-runtime-changes-two-tokens)
- [9. Try It Out](#9-try-it-out)
- [10. Testing It All Together](#10-testing-it-all-together)
- [11. Environments, Limits and Troubleshooting](#11-environments-limits-and-troubleshooting)
- [12. Promote to DEV Environment and Beyond](#12-promote-to-dev-environment-and-beyond)
- [13. Code Changes in the Registry Repos](#13-code-changes-in-the-registry-repos)
- [Appendix A. Who Does What](#appendix-a-who-does-what)
- [Appendix B. Open Questions](#appendix-b-open-questions)

---

## 0. How the Mediator Fits into the Registry

### What the Registry does today ✅

1. A domain team creates a capability (agent, skill or tool) in the **Registry** UI, or with the starter kit's promotion script.
2. After maker-checker approval, the **Registry service** writes the capability to **Postgres** (`registry_config`) and, in the same transaction, a row to the **Kafka outbox** table. If either write fails, both roll back.
3. After commit, `kafka_publisher.drain_pending` publishes the outbox row (key `agent_registry_updates`, source system `agent-registry`). The row starts as `pending` and becomes `sent` when Kafka acknowledges it. After `KAFKA_OUTBOX_MAX_ATTEMPTS` failures (default **10**) it becomes `failed`, or `superseded` if a newer event replaced it. Only **approved agents and skills** are published. **Tools and RAG connectors emit nothing.**
4. **VaaS** (Vector as a Service) consumes the topic, embeds the searchable fields (display name, description, document ID, prompts) and stores them in the vector DB.
5. The registry service caches reads through `common-sdk`'s `cache_backend` (in-memory by default, Hazelcast as a POC; Redis would be a new provider). Operators clear it with `POST /api/v1/cache/clear` (**Settings → Tech Ops** in the UI).
6. The **orchestrator** keeps a **local copy** of the registry. Per the *Capability Registry – orchestrator requirements and API* spec, it refreshes every minute with `GET /v1/capabilities` and an `ETag` (`304` if nothing changed). Older platform notes describe this copy as a Redis catalogue loaded at pod start ❓.
7. At runtime the orchestrator splits the banker's query into intents, asks the registry for the top-k candidates per intent (`POST /v1/capabilities:search`), validates the plan against its local copy, and reads the capability's **invocation block** (`GET /v1/capabilities/{id}`) to call it. The agent then calls its MCP servers **directly**, using the MCP URL and auth scope stored on the server record.

### Where this lives in code ✅

| Repo | What is there | Relevant to the Mediator |
| --- | --- | --- |
| `registry-service` (FastAPI, SQLAlchemy, Alembic, Python/uv) | `src/app/models` (Pydantic: `ToolConfig`, `AgentConfig`, `SkillConfig`, enums), `db_models.py` (`AgentRow`, `ToolRow`, `SkillRow`, junction tables), `repositories/` (`tool_repo.py`, `agent_repo.py`, `kafka_outbox_repo.py`, `promotion_repo.py`, …), `services/` (`registry_service.py`, `capabilities_service.py`, `mcp_registry_client.py`, `metadata_validator.py`, `conflict_detector.py`, `kafka_publisher.py`, `authorization.py`, `cache_backend.py`, …), `routers/` (`agents`, `tools`, `skills`, `mcp_servers`, `capabilities`, `approvals`, `cache`, `kafka_outbox`, …) | `mcp_registry_client.py` already lists MCP servers from the Enterprise MCP Registry and embeds MCP tool refs in agents. The capability descriptor comes from `capabilities_service.py`. |
| `registry-ui` (Angular 20, standalone components, Angular Material) | `src/app/` folders: `agents`, `skills`, `mcp-servers` (custom MCP servers merged with enterprise-registry servers, card list, skill-style detail), `promotions`, `settings` (Tech Ops), `usage`, `rag-pipeline-onboarding`. Calls `/<ui-base>/registry/api/v1/*`, proxied to `localhost:8091/api/v1/*` in development. | The MCP server detail page and the Tools picker are where the new fields and approval badges go |

Both repos follow the **spec-hub** workflow: read `AGENTS.md` first, and put a spec under `spec-hub/local/specs/<date>-<jira>-<slug>/` before changing code. Jira keys use the team's project prefix.

### What the Mediator changes

The Mediator changes **only one hop: agent → MCP server**. The UI, orchestrator, VaaS, Kafka outbox, persona matching and the MCP servers themselves stay the same. In the registry, the change comes down to what goes in the capability descriptor's **`invocation`** and **`policy`** blocks (see [Section 5](#5-register-the-server-in-the-registry)).

```mermaid
flowchart LR
    B[Banker] --> UI[Octo / Registry UI]
    UI --> O[Orchestrator]
    O -- "search / GET /v1/capabilities (ETag)" --> API[Registry API]
    API -- top-k --> V[(VaaS)]
    O --> A[Agent<br/>e.g. writeup_agent]
    A -- "Authorization + X-Agent-Authorization" --> M{{MCP Mediator<br/>/mcp/&lt;id&gt;/mcp}}
    M -- verify agent + user --> C[(IdP)]
    M -- read FID / secrets --> VA[(Vault)]
    M -- server list --> CR[(Enterprise MCP Registry)]
    M -- "X-Agent-Identity" --> S[MCP server<br/>e.g. client_data_mcp]

    subgraph Registry data path
      REG[Registry UI / promote.py] --> SVC[Registry service]
      SVC --> PG[(Postgres registry_config<br/>+ Kafka outbox)]
      PG --> K[[Kafka]] --> V
      SVC --> CA[(cache_backend<br/>in-memory / Hazelcast)]
      SVC --> API
    end
```

### What the Mediator does on every call

| Job | What it means for the Registry |
| --- | --- |
| Logs in for the caller | The agent never runs the upstream OAuth flow itself |
| Keeps secrets in Vault | No FID passwords or client secrets in the Registry, YAML files or agent code |
| Allows approved tools only | `tools/list` returns only approved tools, and calls to any other tool are blocked |
| Verifies agent identity | Checks the IdP agent token, then passes a verified `X-Agent-Identity` upstream |
| Applies rate limits | 1,000 req/min per server and 100 req/min per caller by default |
| Audits every call | Every request is logged with agent, client and IP |

> **Golden rule:** once a server is behind the Mediator, agents must call the **Mediator endpoint**, never the server's own URL. Calling the upstream directly skips login, secrets handling, tool approval, limits and audit, and it is not supported.

---

## 1. Prerequisites and Access

Before you start, make sure you have the following.

| Item | Needed by | How to get it |
| --- | --- | --- |
| Registry access (pre-dev and dev) | Everyone | Access is tied to your managed segment (HR feed). In QA/UAT you need the user-ID mock from the access-troubleshooting page. |
| Owner or editor rights on the capability | Server owner, agent owner | Your employee ID must be in the record's **Contacts → Editors / Publisher**. Everyone else gets read-only. |
| Admin of the server's app in the Enterprise MCP Registry | Server owner | Through the Registry Ops team |
| Mediator admin UI access | Server owner | Through the Mediator Ops team |
| IdP agent client (`<uuid>-agent`) | Agent owner | See [Section 6](#6-give-the-agent-an-idp-identity) |
| Local setup for code-first (Git, Python, uv, model access) | Domain developer | Follow the ADK Agent Starter Kit README, Sections 0–5 |
| Local registry service (only if you change the Registry itself) | Registry team | `uv run uvicorn src.app.main:app --host 0.0.0.0 --port 8091 --log-config src/app/logging.json`, Swagger at `http://localhost:8091/docs`, tests with `uv run pytest`. The UI runs against it through `proxy.conf.json`, or against QA with the CP override. |
| Network path from your runtime to the Mediator host | Platform | Network change request if blocked ❓ |

---

## 2. Check the Server Is in the Enterprise MCP Registry

The Mediator only accepts servers that are listed **and certified** in the **Enterprise MCP Registry** for the target environment. This matches the Registry's direction that MCP servers should come from the Enterprise MCP Registry.

1. Search the Enterprise MCP Registry for your server, for example `client_data_mcp`.
2. Confirm it is **certified for DEV**. UAT and PROD are certified separately.
3. If it isn't listed, register it there first through Registry Ops.

> **Important:** the Registry lets teams create custom MCP servers in the MCP Servers tab. These are offered in the agent and skill Tools tab alongside the Enterprise MCP Registry. A custom server **cannot** be put behind the Mediator until it is in the Enterprise MCP Registry.

---

## 3. Onboard the MCP Server to the Mediator

The **server owner** does this once per environment. Who owns a server is identified by its app ID. For `client_data_mcp`, that is the client-data team, app ID 100001.

### Option A: internal server (self-service wizard)

In the Mediator admin UI, open **Onboard internal MCP server** and complete the 4 steps:

| Step | What you do | Result |
| --- | --- | --- |
| 1. Select app | Pick the server from the Enterprise MCP Registry list | The server is selected |
| 2. Verify access | Confirm you are an admin of that registry app | The upstream URL is looked up |
| 3. Test connectivity | The Mediator tries SSE and Streamable HTTP. One working is enough. | If neither works, raise a network change request to open the network path |
| 4. Configure authentication | Choose **internal OIDC** (existing IdP H2M client, a manually entered ID, or a new one) or a third-party IdP | The server appears in the **MCP servers** grid with its Mediator endpoint |

### Option B: External vendor server (request form)

Submit the vendor form to Mediator Ops: vendor name, MCP URL, OAuth endpoints, JWKS, DCR or CIMD support, client ID and secret, and scopes. Track the request: `Initial Onboarding → Change Requested → Change Done → Onboarding Done` (or `Blocked`).

### After onboarding: the Manage page

| Setting | What to do |
| --- | --- |
| Callback URLs | Register **both** Mediator callback URLs on the OIDC client, because the Mediator runs on two hosts. For IdP clients the wizard adds them through an IdP workflow; wait for it to finish before testing. |
| Scopes | `openid`, `email` and `profile` are always included. Add any custom scopes the server needs. |
| CORS | Only for browser callers. List the allowed origins. |
| Agent mode | Ask Mediator Ops to turn it on per server and per environment. The FID and client-credentials agent grants need it. |
| Expected TPS | Send it to Mediator Ops so rate limits are sized correctly. |

**Output of this step:** the server's **MCP ID** and Mediator endpoint, for example:

```text
https://mediator-dev.example.internal/mcp/<MCP_ID>/mcp
```

---

## 4. Approve Tools

Callers see **nothing** until tools are approved. Each tool has one of 4 statuses:

| Status | Meaning |
| --- | --- |
| `pending` | Newly discovered. Not shown to callers. |
| `approved` | Shown in `tools/list` and callable |
| `prohibited` | Blocked. A reason is required and recorded. |
| `changed` | The definition changed after approval (detected by hash), so it is hidden again until re-approved |

**For `client_data_mcp`:**

| Tool | Decision | Why |
| --- | --- | --- |
| `get_primary_data` | approve | First of the two ordered data calls |
| `get_secondary_data` | approve | Second call, keyed by the client ID returned by the first |
| `multiply` | **prohibit** | Leftover test tool ("multiplies two numbers together") |

> **Important:** approve only the tools the Registry agent actually lists in its Components → Tools. Anything else stays pending or prohibited.

---

## 5. Register the Server in the Registry

This is where the Registry stops storing a direct server URL and starts storing the Mediator connection.

### Today's MCP server record ✅

The MCP server detail page (`/registry/mcp-servers/<id>`) shows: **Name, Display Name, Description, App ID, Domain, Status**, a **Connection** section (**MCP URL**, **Auth Scope**) and **Tools (Discovered Tools)**.

For `client_data_mcp` today: the MCP URL is `https://<server-host>/mcp` (direct), the auth scope is empty, and 3 tools were discovered, including `multiply`.

### Fields to add or change 🛠

| Field | Description |
| --- | --- |
| `connection.mode` | `direct` or `mediator`. New servers default to `mediator`. `direct` stays only for servers not yet onboarded, during migration. |
| `connection.mediator_server_id` | The MCP ID from the Mediator admin UI. The Registry builds the endpoint from it as `https://<mediator host for this env>/mcp/<MCP_ID>/mcp`. |
| `connection.mcp_url` | Read-only when `mode = mediator`. Shows the resolved Mediator endpoint. The upstream URL is never stored here. |
| `connection.auth_scope` | Not used in `mediator` mode, because the Mediator handles upstream auth. Kept for `direct` servers only. |
| `connection.auth_grant` | Which flow the agent uses: `agent_on_behalf_of_user` (banker in Chat), `agent_functional_id_authorization` (FID), `agent_authorization` (service client) or `client_credentials` (batch/M2M) |
| `connection.agent_mode_enabled` | Read-only flag synced from the Mediator. Required for the FID and service-client grants. |
| `tools[].approval_status` | Synced from the Mediator: `approved`, `pending`, `prohibited` or `changed`. Only `approved` tools can be selected in an agent's or skill's Tools tab. |
| `tools[].definition_hash` ❓ | Lets the Registry show "changed since approval" next to the tool |

> **Important:** the Registry must **never** store FID passwords, client secrets or tokens. They stay in Vault and are read only by the Mediator.

### Validation on save 🛠

The Registry service should reject the save with `HTTP 400` and a clear message, before maker-checker, if any of these checks fail. These checks belong next to the existing ones in `metadata_validator.py` / `registry_service.py`.

1. The server exists and is certified in the Enterprise MCP Registry for this environment. `mcp_registry_client.py` already calls the Enterprise MCP Registry, so extend it.
2. The Mediator discovery URL answers: `https://<mediator host>/.well-known/oauth-protected-resource/mcp/<MCP_ID>`. Note that `.well-known` goes after the **origin**, not after `/mcp/<id>`.
3. The endpoint host matches the Registry environment, so a DEV host can never be saved in UAT or PROD. The service already derives its environment server-side from `DEPLOYMENT_ENV` (as promotions do), so resolve the Mediator host from that and never take it from the client.
4. At least one tool is `approved`.

### What happens downstream

| Component | Change |
| --- | --- |
| Postgres (`ToolRow` / MCP server row) | New connection fields, added through an **Alembic migration**. Migrations run automatically at startup (`main.py` lifespan). 🛠 |
| Kafka outbox → VaaS | **No change.** The outbox only carries approved agents and skills, never tools, and the search contract (display name, description, document ID, prompts) is unchanged. |
| Capability descriptor (`GET /v1/capabilities`, `GET /v1/capabilities/{id}`) | The `invocation` block carries the **resolved Mediator endpoint**, and `policy` carries the auth scheme and grant (see below) 🛠. The `registry_version` / `ETag` changes, so the orchestrator picks it up on its next refresh, within about a minute. |
| Registry cache (`cache_backend`) | Invalidated automatically on insert, update or delete. If it isn't, an admin uses **Settings → Tech Ops → Clear cache** (`POST /api/v1/cache/clear`). |

### Capability descriptor: the `invocation` and `policy` blocks 🛠

The orchestrator requirements spec defines the descriptor that A1/A2 return in six groups: **Identity, Matching, Contract, Invocation, Policy, Operational**. It has one firm rule: the descriptor holds everything needed to call the capability, and **never secrets or tokens** (REG-F-07). The Mediator fits into it as follows:

```json
{
  "id": "client_data_mcp.get_primary_data",
  "kind": "tool",
  "status": "active",
  "invocation": {
    "protocol": "mcp",
    "mcp_server": "client_data_mcp",
    "tool_name": "get_primary_data",
    "endpoint": "https://mediator-dev.example.internal/mcp/<MCP_ID>/mcp",
    "connection_mode": "mediator",
    "transport": "streamable_http"
  },
  "policy": {
    "auth_scheme": "mcp_mediator_oauth",
    "auth_grant": "agent_on_behalf_of_user",
    "requires_agent_token": true,
    "tool_approval_status": "approved",
    "required_entitlements": ["..."],
    "data_classification": "..."
  }
}
```

The `protocol`, `mcp_server`, `tool_name`, `endpoint`, `required_entitlements` and `data_classification` fields are in the spec. The fields `connection_mode`, `transport`, `auth_scheme` values, `auth_grant`, `requires_agent_token` and `tool_approval_status` are proposed ❓. The orchestrator reads `invocation.endpoint` and `policy.auth_grant` to decide which two tokens to fetch ([Section 8](#8-agent-runtime-changes-two-tokens)). The descriptor should only list tools whose status is `approved`.

### Example: `client_data_mcp` after the change

| Field | Before | After |
| --- | --- | --- |
| MCP URL | `https://<server-host>/mcp` | `https://mediator-dev.example.internal/mcp/<MCP_ID>/mcp` |
| Auth Scope | empty | not used (handled by the Mediator) |
| Tools | 3 discovered | 2 approved (`get_primary_data`, `get_secondary_data`); `multiply` prohibited |
| User identity | employee ID passed as a tool argument | Carried in the verified agent token ❓ (the server still expects the employee ID argument until its owner changes it) |

---

## 6. Give the Agent an IdP Identity

Every Registry agent that calls a Mediator-fronted server needs an **IdP agent identity**.

| Step | What to do |
| --- | --- |
| 1 | Register the agent in the internal app inventory |
| 2 | Provision an **IdP agent client**. Its ID ends in `-agent`, and the token `sub` also ends in `-agent`. |
| 3 | If it uses a FID, link the role `<UUID>-FID:<FIDNAME>`. For a service client, link `<UUID>-CLIENT_CREDENTIALS:<client id>`. |
| 4 | Do everything in the **same environment**. A DEV token is rejected in UAT and PROD. |
| 5 | Record the agent client ID in the Registry (new agent field `agent_identity.agent_client_id` 🛠). This lets the orchestrator request the right token. |

> **Important:** when requesting the agent token for a FID grant, include the agent's own ID (`<agent uuid>-agent`) in the scope. Otherwise the token carries no FID roles and you get `403 fid_not_authorized`. This is the most common mistake.

❓ **Open:** one IdP identity for the orchestrator, or one per Registry agent? One per agent gives per-agent audit and limits. See [Appendix B](#appendix-b-open-questions).

---

## 7. Configure the Agent

### Self-service (Registry UI)

1. Open the agent, for example `writeup_agent`, and go to **Components → Tools**.
2. Select the MCP server (`client_data_mcp`) and only its **approved** tools. With the 🛠 change, unapproved tools are greyed out.
3. In **Experience**, confirm the interfaces (Chatbot, API, Email, Agent-as-tool, Auto-trigger). The interface decides which token flow applies:

| Interface (Registry Experience tab) | `metadata.interfaces` keys | Who triggers it | Mediator flow | `auth_grant` |
| --- | --- | --- | --- | --- |
| Chatbot (Octo Chat) | `chatbot`, `chatbot_*` channel variants | Banker online | Agent on behalf of a human | `agent_on_behalf_of_user` |
| Auto-trigger / Feed / Email | `autoTrigger`, `autoTrigger_schedule`, … | No human online | AI agent, acting as a FID or service client | `agent_functional_id_authorization` or `agent_authorization` |
| API (server-to-server, M2M) | `api`, `api_*` | Batch job | Machine | `client_credentials` |
| Developer testing | n/a | You, in VS Code or MCP Inspector | Interactive (loopback login) | n/a |

The allowed `metadata.interfaces` keys are enforced by the registry service: any unknown key is rejected with `HTTP 400`. Derive `auth_grant` from these keys by default, and let the owner override it only where the server allows it 🛠.

4. Save. The change goes through the usual maker-checker approval before the Registry writes it to Postgres and the outbox.

### Code-first (`tools.yaml` in the starter kit) 🛠

Proposed tool entry. Check the field names against the starter kit's current `tools.yaml` schema ❓.

```yaml
tools:
  - name: "client_data_mcp"
    type: "mcp"
    app_id: "100001"
    connection:
      mode: "mediator"                      # direct | mediator
      mediator_server_id: "<MCP_ID>"        # from the Mediator admin UI
      transport: "streamable_http"
    auth:
      grant: "agent_on_behalf_of_user"
      agent_client_id: "<uuid>-agent"
    allowed_tools:                          # must be approved in the Mediator
      - "get_primary_data"
      - "get_secondary_data"
```

Agent entry (`agents.yaml`) referencing it:

```yaml
agents:
  - name: "writeup_agent"
    agent_type: "simple"
    execution_mode: "chat"
    model: "gemini-3.7-flash"
    tools:
      - "client_data_mcp"
```

> **Important:** never put the Mediator host in YAML. Store only `mediator_server_id`, and let the environment config resolve the host. That way the same file promotes unchanged from DEV to UAT to PROD.

---

## 8. Agent Runtime Changes (Two Tokens)

This is the only code change in the orchestrator or agent runtime.

### The two headers

| Header | Answers | Comes from |
| --- | --- | --- |
| `Authorization: Bearer <access token>` | Whose data may I touch? | The Mediator's `/token` endpoint |
| `X-Agent-Authorization: Bearer <IdP agent token>` | Which agent is calling? | The IdP, through an IdP library (Java, JS, Go, .NET, Python) or the Token Management Service. Lives about 30 minutes. Don't cache it across runs. |

For **banker in Chat**, the banker's H2M token is exchanged for an agent token, using either the Token Management Service `/token/services/exchange/<agent id>` or an IdP library's `exchangeToken`. The banker's login scope must include the agent client ID (with `-agent`) and the Octo H2M client.

The Mediator verifies the agent token, uses it for roles, audit and per-agent limits, then **strips it**. The upstream server only receives `X-Agent-Identity`.

### MCP session rules

1. Send `Accept: application/json, text/event-stream` on every call. Without both types you get a 406.
2. `initialize` returns an `Mcp-Session-Id` header. Send it back on every later call.
3. `tools/list` returns approved tools only.
4. Refresh the access token while working, and revoke it at the end.

### ADK example (illustrative)

```python
from google.adk.tools.mcp_tool.mcp_toolset import McpToolset
from google.adk.tools.mcp_tool.mcp_session_manager import StreamableHTTPConnectionParams

def mediator_headers(ctx) -> dict:
    # Tokens are fetched per request; nothing is stored in YAML or code.
    return {
        "Authorization": f"Bearer {get_mediator_access_token(ctx)}",
        "X-Agent-Authorization": f"Bearer {get_idp_agent_token(ctx)}",
    }

client_data_tools = McpToolset(
    connection_params=StreamableHTTPConnectionParams(
        url=resolve_mediator_endpoint("client_data_mcp"),   # https://<host>/mcp/<MCP_ID>/mcp
    ),
    header_provider=mediator_headers,                   # check your ADK version supports this ❓
    tool_filter=["get_primary_data", "get_secondary_data"],
)
```

### Errors the agent must handle

| Code | Agent behaviour |
| --- | --- |
| 401 | Get a new token once and retry. If it fails again, report an auth error. |
| 403 (`fid_not_authorized`, `client_credentials_not_authorized`, tool not approved) | Don't retry. Report that the capability is not authorised. |
| 429 | Back off for `Retry-After`, then retry |
| 502 / 504 | Retry with backoff. If it persists, report the upstream as unavailable. |

Replace today's generic "Apologies, I wasn't able…" reply with a message that matches the error.

---

## 9. Try It Out

Run against **Mediator DEV** from your machine. The curl calls are for debugging; most MCP SDKs do steps 1–3 for you.

```bash
export MEDIATOR_ORIGIN="https://mediator-dev.example.internal"
export MCP_ID="<MCP_ID>"
export MCP_BASE="$MEDIATOR_ORIGIN/mcp/$MCP_ID"

# 1. Discovery (note: .well-known goes after the ORIGIN)
curl -s "$MEDIATOR_ORIGIN/.well-known/oauth-protected-resource/mcp/$MCP_ID"

# 2. initialize: keep the Mcp-Session-Id response header
curl -i -X POST "$MCP_BASE/mcp" \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -H "Authorization: Bearer $ACCESS_TOKEN" \
  -H "X-Agent-Authorization: Bearer $AGENT_TOKEN" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"writeup_agent","version":"1.0.49"}}}'

# 3. list tools: expect exactly 2
curl -s -X POST "$MCP_BASE/mcp" ...same headers... -H "Mcp-Session-Id: $MCP_SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list"}'

# 4. call the first data tool
curl -s -X POST "$MCP_BASE/mcp" ...same headers... -H "Mcp-Session-Id: $MCP_SESSION_ID" \
  -d '{"jsonrpc":"2.0","id":3,"method":"tools/call","params":{"name":"get_primary_data","arguments":{"<arg>":"<value>"}}}'
```

| Endpoint | Purpose |
| --- | --- |
| `$MCP_BASE/mcp` | MCP calls (JSON-RPC) |
| `$MCP_BASE/register` | Register a client (Dynamic Client Registration) |
| `$MCP_BASE/authorize` | Browser login |
| `$MCP_BASE/token` | Get or refresh a token |
| `$MCP_BASE/revoke` | Revoke a token |

Then run the agent locally (ADK Web or FastAPI from the starter kit) and ask: *"Write up the client summary for client `<CLIENT_ID>`."*

---

## 10. Testing It All Together

### One request, hop by hop

```mermaid
sequenceDiagram
    participant B as Banker
    participant O as Octo orchestrator + writeup_agent
    participant M as MCP Mediator
    participant C as IdP
    participant S as client_data_mcp
    B->>O: "Write up the client summary for client <CLIENT_ID>"
    O->>O: registry search (VaaS) → local copy → invocation.endpoint = Mediator
    O->>M: tools/call get_primary_data (Authorization + X-Agent-Authorization)
    M->>C: verify agent token + banker
    M->>M: tool approved? caller within limit?
    M->>S: forward with X-Agent-Identity
    S-->>M: primary data pack
    M-->>O: result
    O->>M: tools/call get_secondary_data (same path)
    M-->>O: secondary data
    O-->>B: formatted client write-up
```

### Acceptance tests

| # | Test | Expected |
| --- | --- | --- |
| 1 | Banker asks for a client write-up in Chat | Output is identical to today's direct call |
| 2 | `tools/list` through the Mediator | Exactly 2 tools. `multiply` is absent. |
| 3 | `tools/call multiply` | Blocked: "Tool is not approved for use" (403). The call never reaches the server. |
| 4 | Call without `X-Agent-Authorization` | `401 token_missing` |
| 5 | DEV agent token used against UAT | Rejected |
| 6 | More than 100 req/min from one caller | `429` with `Retry-After`. The agent backs off. |
| 7 | Mediator audit log | Every call is listed with agent, client and IP ❓ (who can read it) |
| 8 | Registry MCP server record | Shows the Mediator endpoint, 2 approved tools and `multiply` as prohibited |
| 9 | Registry rejects a DEV endpoint saved in UAT | Validation error before maker-checker |
| 10 | Server owner changes `get_primary_data` | The tool becomes `changed`, is hidden in the Registry and the Mediator, and the agent reports a clear error |
| 11 | Latency | Added p95 latency within the agreed budget ❓ |

---

## 11. Environments, Limits and Troubleshooting

### Environment mapping

| Registry environment | Registry URL | Mediator environment | Mediator host |
| --- | --- | --- | --- |
| Local | localhost | DEV | `mediator-dev.example.internal` |
| Pre-dev | `<registry-predev-host>` | DEV ❓ | `mediator-dev.example.internal` |
| Dev | `<registry-dev-host>` | DEV ❓ | `mediator-dev.example.internal` |
| UAT | `<registry-uat-host>` | UAT | `mediator-uat.example.internal` |
| PROD | `<registry-prod-host>` | PROD | `mediator.example.internal` |

> **Important:** a server onboarded in Mediator DEV is **not** automatically in UAT or PROD. Onboarding, callbacks, tool approvals, agent mode and tokens are all repeated per environment.

### Default rate limits

| Limit | Value |
| --- | --- |
| One MCP server, all callers together | 1,000 / min |
| One MCP server, per caller (by agent ID, then Mediator client ID, then IP) | 100 / min |
| `tools/call` | 600 / min |
| Other MCP methods (`initialize`, `tools/list`, …) | 800 / min |
| Token requests | 120 / min |
| Client registrations | 20 / min |

Mediator Ops can raise these. Send the expected TPS per agent.

### Troubleshooting

| You see | It means | Fix |
| --- | --- | --- |
| `400 invalid_grant` (agent mode not enabled) | The server isn't set up for agent grants | Ask Mediator Ops to turn on agent mode for this environment |
| `403 fid_not_authorized` | No matching FID role in the token, or the Vault secret is missing | Link the FID, and request the token with `<agent uuid>-agent` in scope |
| `403 client_credentials_not_authorized` | The same, for the service-client grant | Get the `CLIENT_CREDENTIALS` role, and check the Vault secret |
| `400 invalid_request` (client_secret required) | The FID grant was used with a public client registration | Register a confidential client |
| `401 token_missing` | `X-Agent-Authorization` is missing | Send both headers |
| `401` on an MCP call | The token expired, was revoked, or was issued for another server | Get a new token. Tokens don't work across servers. |
| `406` | `Accept` doesn't list both JSON and event-stream | Fix the header |
| `412 precondition_failed` | The server's upstream OAuth isn't fully configured | The server admin finishes setup |
| `429` | Rate limit hit | Wait for `Retry-After`, or ask for a higher limit |
| `502` / `504` | The Mediator can't reach the upstream | Retry, then contact Mediator Ops |
| Tool missing from `tools/list` | The tool is pending, prohibited or changed | Ask the server owner to approve it |
| Login stuck on "redirect URI mismatch" | One of the two callbacks isn't registered | Register both, or wait for the IdP workflow |
| Agent still calls the old URL | The registry cache or the orchestrator's local copy is stale | Registry **Settings → Tech Ops → Clear cache** (`POST /api/v1/cache/clear`, admin), then wait for the next `ETag` refresh (about a minute) |
| Agent change not searchable in Octo | The outbox row is `failed` (after 10 attempts) or still `pending` | Check **Tech Ops → Kafka outbox**. Use the event ID to trace it in the RAG ingestion table. A change to a tool or MCP server emits no event, so only the agents that use it show up. |

Still stuck? Collect the request (without tokens or secrets), the full response, the MCP ID and the environment, and send them to Mediator Ops.

---

## 12. Promote to DEV Environment and Beyond

Once the agent works locally against Mediator DEV, promote it to the shared Registry: `https://<registry-dev-host>/onboarding`

### Step 1: Configure `scripts/promote_config.yaml`

This is the only file you need to edit before promoting.

| Field | Description |
| --- | --- |
| `access_control.editors` | List of employee IDs of colleagues who should have edit/delete access to the promoted entities. Can be left empty. |
| `promote.tools` | Names of tools (from `tools.yaml`) to promote, including Mediator-fronted MCP servers. Leave empty to skip tools. |
| `promote.skills` | Names of skills (from `skills.yaml`) to promote. Leave empty to skip skills. |
| `promote.agents` | Names of agents (from `agents.yaml`) to promote. Leave empty to skip agents. |

> **Important:** when promoting agents, any tools or skills they reference must either be in the same promotion batch (if new) or already exist in the registry. For Mediator servers, the server must also already be **onboarded, with tools approved, in the target Mediator environment**. Otherwise the dry run should fail 🛠.

Example `promote_config.yaml`:

```yaml
access_control:
  editors:
    - "ab12345"
    - "cd67890"

promote:
  tools:
    - "client_data_mcp"
  skills: []
  agents:
    - "writeup_agent"
```

### Step 2: Run the Promotion Script

The `--mode` parameter is required. Use `dry-run` to validate or `live-run` to promote. Always dry-run first.

```bash
# Dry-run
python scripts/promote.py --mode=dry-run

# Live promotion
python scripts/promote.py --mode=live-run
```

Proposed dry-run checks for Mediator servers 🛠:

- `mediator_server_id` resolves in the target environment (discovery URL answers)
- every tool in `allowed_tools` is `approved` in the Mediator
- the agent's IdP client exists in the target environment
- no `direct` URL is set for a server that is already onboarded to the Mediator

### Step 3: Move up the environments

The registry derives the target environment **server-side** from `DEPLOYMENT_ENV`, so clients never send it. A config moves through `DRAFT → REVIEW → APPROVED_DEV → APPROVED_UAT → APPROVED_PROD`. Creating an agent, tool or skill with `POST /api/v1/{agents|tools|skills}` stages a promotion row in the same transaction (a payload with status `DRAFT` stays a draft). The Mediator host must follow the same rule: it is resolved from `DEPLOYMENT_ENV`, never copied from the source environment.

| From → To | Registry step | Mediator step (repeat per environment) |
| --- | --- | --- |
| Local → pre-dev | `promote.py` or **New agent** wizard | Mediator DEV: onboarded, tools approved |
| Pre-dev → dev | Registry **Promotion → New request** (maker-checker) | Same DEV setup ❓ |
| Dev → UAT | Promotion request with the approval chain | Onboard in **UAT**: callbacks, approvals, agent mode, UAT IdP agent client |
| UAT → PROD | Promotion request with the approval chain | Onboard in **PROD**: the same again |

### Rollout plan

1. **Pilot:** `writeup_agent` + `client_data_mcp` in DEV. Approve the 2 data tools and prohibit `multiply`.
2. Pass the acceptance tests in [Section 10](#10-testing-it-all-together), then UAT, then PROD.
3. Repeat one server at a time across the other active MCP servers in the Registry (for example a wallet-analytics server, a loans server and a market-data vendor server), each with its own owner.
4. Once every server is migrated, make `connection.mode = mediator` mandatory and remove direct URLs from the Registry.

---

## 13. Code Changes in the Registry Repos

This is for the Registry team. The 🛠 items above map to these files. Start each change with a spec under `spec-hub/local/specs/<date>-<jira>-<slug>/`, as `AGENTS.md` requires.

### `registry-service`

| File | Change |
| --- | --- |
| `src/app/models/enums.py` | Add a `ConnectionMode` enum (`direct`, `mediator`), an `AuthGrant` enum and a `ToolApprovalStatus` enum (`pending`, `approved`, `prohibited`, `changed`) |
| `src/app/models/tool.py` (and the MCP server model) | Add the `connection.*` fields from [Section 5](#5-register-the-server-in-the-registry) to `ToolConfig`, `ToolConfigCreate` and `ToolConfigUpdate`, plus `approval_status` on each discovered tool |
| `src/app/models/agent.py` | Add `agent_identity.agent_client_id` to `AgentConfig` |
| `src/app/db_models.py` + `migrations/` | New columns on `ToolRow` / the MCP server table, in one Alembic revision. It runs automatically at startup, and is a no-op on databases that already have it. |
| `src/app/config.py` | `MEDIATOR_HOST` per environment, keyed by `DEPLOYMENT_ENV`. Never per request. |
| `src/app/services/mcp_registry_client.py` | Extend the Enterprise MCP Registry lookup: check the server is certified for this environment, and resolve `mediator_server_id` |
| New `src/app/services/mediator_client.py` | Call the Mediator discovery URL (`/.well-known/oauth-protected-resource/mcp/<MCP_ID>`) and read tool approval status, if the Mediator exposes an API ❓ |
| `src/app/services/metadata_validator.py`, `registry_service.py` | The four save-time checks. Reject with `HTTP 400` before maker-checker. |
| `src/app/services/capabilities_service.py`, `routers/capabilities.py` | Put `invocation.endpoint`, `invocation.connection_mode`, `policy.auth_scheme` and `policy.auth_grant` in the A1/A2 descriptor. Leave out non-approved tools. Bump `registry_version` so the `ETag` changes. |
| `src/app/routers/mcp_servers.py` | `POST /api/v1/mcp-servers/{id}/sync-tools`: pulls approval status from the Mediator, or accepts it from an admin ❓ |
| `src/app/routers/_promotion_helpers.py` | The dry-run and promotion checks from [Section 12](#12-promote-to-dev-environment-and-beyond): server onboarded and tools approved in the target Mediator environment |
| `tests/` | Unit tests for validation, the descriptor shape (no secrets, endpoint host matches `DEPLOYMENT_ENV`) and the migration |

**No change:** `kafka_publisher.py` and `kafka_outbox_repo.py`, because tools emit no outbox events, and `cache_backend.py`, because invalidation on write already covers the new fields.

### `registry-ui`

| Folder | Change |
| --- | --- |
| `src/app/mcp-servers/` | Detail page: **Connection mode** toggle, **Mediator server ID** input, read-only resolved endpoint, approval badge on each discovered tool, and Auth Scope hidden in `mediator` mode. Card list: a "via Mediator" chip. |
| `src/app/agents/`, `src/app/skills/` | Tools picker: tools that aren't approved are greyed out, with a tooltip giving the reason. Agent form: **IdP agent client ID**. |
| `src/app/promotions/` | Show the new connection fields in the current-vs-incoming diff |
| `src/app/settings/` (Tech Ops) | No change. Clear cache already exists. |

---

## Appendix A. Who Does What

| Party | Responsibilities |
| --- | --- |
| **Registry Ops** | Runs the Enterprise MCP Registry. Deploys internal MCP servers and onboards vendor servers. |
| **Mediator Ops** | Runs the Mediator. Handles vendor requests, turns on agent mode, sets redirect patterns and rate limits. |
| **MCP server owner** (domain team, by app ID) | Onboards the server through the wizard, approves tools, manages scopes, callbacks and CORS. Keeps the Registry server record correct. |
| **Agent owner** (domain team) | Sets up the IdP agent identity, configures the agent in the Registry, sends the expected TPS, handles errors |
| **Registry team** | Builds the 🛠 changes: new connection fields, tool approval sync, save validation, capability descriptor fields and promotion checks (see Section 13) |
| **Orchestrator team** | Changes the MCP client: two headers, session handling, token exchange and error handling |

## Appendix B. Open Questions

| # | Question | Owner |
| --- | --- | --- |
| 1 | One IdP agent identity for the orchestrator, or one per Registry agent? | Orchestrator + Mediator Ops |
| 2 | Which grant backs the banker's access token in Chat (H2M exchange vs `authorization_code`)? | Orchestrator + Mediator Ops |
| 3 | Do the Registry's pre-dev and dev both use Mediator DEV? | Registry team |
| 4 | Is the MCP ID the same in every Mediator environment? This decides whether `mediator_server_id` can be stored once. | Mediator Ops |
| 5 | Can the Registry read tool approval status from a Mediator API, or must it be entered manually? | Mediator Ops |
| 6 | Who can read the Mediator audit log, and can it join with the Registry's usage (sessions by capability and user)? | Mediator Ops |
| 7 | What latency budget does the extra hop get? | Platform |
| 8 | Rate limits for heavy agents (Feed and batch) | Agent owners + Mediator Ops |
| 9 | Do servers keep taking the employee ID as a tool argument, or read it from `X-Agent-Identity`? | Server owners |
| 10 | Are the starter kit's `tools.yaml` field names final? | Starter kit owners |
| 11 | Does the orchestrator already refresh from `GET /v1/capabilities` with an ETag, as the spec says, or does it still load a Redis catalogue at pod start? | Orchestrator team |
| 12 | The orchestrator API spec uses `/v1/capabilities…`, but the service serves `/api/v1/…`. Which path does the orchestrator call? | Registry team |
| 13 | Are the `invocation` / `policy` field names proposed in Section 5 acceptable in the capability descriptor? | Registry team + Orchestrator team |
