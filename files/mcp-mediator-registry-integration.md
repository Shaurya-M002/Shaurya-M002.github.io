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
- [8. Agent Runtime Changes (Identity and Tokens)](#8-agent-runtime-changes-identity-and-tokens)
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
7. At runtime the orchestrator splits the banker's query into intents, asks the registry for the top-k candidates per intent (`POST /v1/capabilities:search`), validates the plan against its local copy, and reads the capability's **invocation block** (`GET /v1/capabilities/{id}`) to call it.

### How the Registry calls an MCP server today ✅ (code-verified in the orchestrator)

| Concern | Today | Where |
| --- | --- | --- |
| Who owns MCP server records | **The Registry does not.** It reads the Enterprise MCP Registry read-only (`/api/v1/mcp-servers`). An agent or skill refers to a server as `registry://mcp-servers/<uuid>`. There is a second path: a **custom** MCP tool record (`/tools`), with a free-text `mcp_server_url`, `mcp_tool_names` and `idp_scope`. | `mcp_registry_client.py`, `capabilities_service._ims_tool_detail` |
| What the orchestrator gets | `ToolConfig` with `mcp_server_url` (the enterprise registry `url`, **copied verbatim**), `mcp_tool_names` and `auth_config = {"scope": "<idp scope>"}` | `capabilities_service.py` |
| Who makes the call | The **orchestrator's** MCP client (streamable HTTP, 30 s timeout, one connection per call by default; `MCP_SESSION_REUSE_ENABLED` is off by default) | `integrations/mcp.py` |
| Auth types | Only `none`, `bearer` (env `MCP_TOKEN_<SERVER>`) and `idp`. Projection accepts only `auth_config == {"scope": str}`. Anything else fails closed with `UNSUPPORTED_AUTH`. The binding contract is https-only. | `projection.py`, `readiness.py`, `contracts/capability.py` |
| Token sent | **One shared orchestrator IdP `client_credentials` token** (secret from Vault) for the stored scope, plus **asserted** `x-employee-id` / `x-user-id` headers. The banker's inbound token is **not** forwarded. `common-sdk` has no token exchange and no agent support. | `integrations/mcp.py` header builder, `idp_auth.py`, SDK `token_client.py` |
| Tool list | Fetched with `tools/list` and **cached per caller for 3,600 s**. The entry is dropped when the registry entry changes, or on a `METHOD_NOT_FOUND` / `INVALID_PARAMS` / `is_error` reply. A cache hit **skips the per-caller permission check**. | `mcp_tools_cache.py`, `mcp_tool.py` |
| Errors | 401/403 refuse the step (`McpRefused`). Anything else is `unavailable` or `timeout`. **No 429 / `Retry-After` handling.** | `integrations/mcp.py`, `executor.py` |

> **Why this matters:** the Registry's current shape matches **none** of the identity flows the Mediator documents. The Mediator expects its own token from `$MCP_BASE/token` (tokens are not interchangeable), and it removes client-supplied identity headers. So a Registry service IdP token plus an asserted `x-employee-id` should be assumed **not** to work through the Mediator until Mediator Ops confirms it.

### Where this lives in code ✅

| Repo | What is there | Relevant to the Mediator |
| --- | --- | --- |
| `registry-service` (FastAPI, SQLAlchemy, Alembic, Python/uv) | `src/app/models` (Pydantic: `ToolConfig`, `AgentConfig`, `SkillConfig`, enums), `db_models.py` (`AgentRow`, `ToolRow`, `SkillRow`, junction tables), `repositories/` (`tool_repo.py`, `agent_repo.py`, `kafka_outbox_repo.py`, `promotion_repo.py`, …), `services/` (`registry_service.py`, `capabilities_service.py`, `mcp_registry_client.py`, `metadata_validator.py`, `conflict_detector.py`, `kafka_publisher.py`, `authorization.py`, `cache_backend.py`, …), `routers/` (`agents`, `tools`, `skills`, `mcp_servers`, `capabilities`, `approvals`, `cache`, `kafka_outbox`, …) | `mcp_registry_client.py` already lists MCP servers from the Enterprise MCP Registry and embeds MCP tool refs in agents. The capability descriptor comes from `capabilities_service.py`. |
| `registry-ui` (Angular 20, standalone components, Angular Material) | `src/app/` folders: `agents`, `skills`, `mcp-servers` (custom MCP servers merged with enterprise registry servers, card list, skill-style detail), `promotions`, `settings` (Tech Ops), `usage`, `rag-pipeline-onboarding`. Calls `/<ui-base>/registry/api/v1/*`, proxied to `localhost:8091/api/v1/*` in development. | The MCP server detail page and the Tools picker are where the new fields and approval badges go. `mcp-servers/mcp-server-form` is the custom-server form. Its **Validate** button calls `GET /tools/mcp-discover`. |
| `orchestrator` | `integrations/mcp.py` (MCP client and header builder), `mcp_tools_cache.py`, `idp_auth.py`, `capabilities/registry_mcp.py`, `projection.py`, `readiness.py`, `mcp_tool.py`, `executor.py`, `tool_policy.py`, `contracts/capability.py` (`McpBinding`), `docs/registry-integration/` | This is where the Mediator lands at runtime: header provider, auth gate, cache key and TTL, error classes |
| `common-sdk` | IdP `client_credentials` token client (`authentication/idp/token_client.py`), `create_idp_header_provider`, JWT middleware, cache | It needs new provider hooks, and token exchange only if a delegated profile is chosen |

Both repos follow the **spec-hub** workflow: read `AGENTS.md` first, and put a spec under `spec-hub/local/specs/<date>-<jira>-<slug>/` before changing code. Jira keys use the team's project prefix.

### What the Mediator changes

The Mediator changes **only one hop: orchestrator → MCP server**. VaaS, the Kafka outbox, persona matching and the MCP servers themselves stay the same. Three places in the Registry change:

- **Registry:** where the server is called, and with which identity. These are new `auth_config` fields, carried into the capability descriptor's **`invocation`** and **`policy`** blocks ([Section 5](#5-register-the-server-in-the-registry)).
- **Orchestrator:** a header provider in place of today's fixed header builder, plus cache and error handling ([Section 8](#8-agent-runtime-changes-identity-and-tokens)).
- **UI:** the new fields.

> **No direct fallback:** a server bound to the Mediator must **never** be called on its upstream URL. That holds even when the Mediator fails, the server is on hold, or someone switches the mode. Three points enforce it:
> - **E1, registry save rules:** an allow-listed Mediator host, and the endpoint must not equal the upstream URL.
> - **E2, orchestrator readiness gate and call-time host check:** no mode downgrade on failure.
> - **E3, network egress:** Registry runtimes may reach the Mediator, but not the upstream hosts of Mediator-bound servers. The owner of this control is not yet known ❓.

```mermaid
flowchart LR
    B[Banker] --> UI[Octo / Registry UI]
    UI --> O[Orchestrator]
    O -- "search / GET /v1/capabilities (ETag)" --> API[Registry API]
    API -- top-k --> V[(VaaS)]
    O --> A[Agent<br/>e.g. writeup_agent]
    A --> HP[Orchestrator MCP client<br/>+ header provider<br/>one identity profile per binding]
    HP -- "Authorization (+ X-Agent-Authorization for agent profiles)" --> M{{MCP Mediator<br/>/mcp/&lt;id&gt;/mcp}}
    HP -. "never: no direct fallback" .-x S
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
| Keeps secrets in Vault | For the agent grants, the FID password and upstream client secret stay in the **Mediator's** Vault. The Registry still holds its own IdP agent secret and, for some grants, a Mediator registration secret. The plain `machine_client` profile makes the Registry hold the **upstream IdP secret** itself (see [Section 6](#6-give-the-agent-an-idp-identity)). |
| Allows approved tools only | `tools/list` returns only approved tools, and calls to any other tool are blocked. The list may **differ per user**, and it carries `resultType`, `ttlMs` and `cacheScope`. |
| Verifies agent identity | Checks the IdP agent token, strips it, and passes a verified `X-Agent-Identity` upstream. Its own client ID goes upstream as **`X-Caller-ID`**. A client-sent `X-Caller-ID` is removed; client-sent identity headers (such as the Registry's `x-employee-id`) should not be assumed to reach the server. |
| Applies rate limits | 1,000 req/min per server and 100 req/min per caller by default. Callers are keyed by agent ID, then client ID, then IP. With one shared Registry identity, all users would share one 100/min budget. |
| Holds unlisted servers | A daily check puts a server that is no longer certified in the MCP Servers Registry **on hold**: `403 mcp_server_on_hold`, or a JSON-RPC error on MCP calls |
| Verifies TLS | In PROD it always verifies the upstream certificate. "Ignore TLS" works only in DEV and UAT. |
| Audits every call | Every request is logged with agent, client and IP. With an exchanged agent token, the user behind it is recorded too. |

> **Golden rule:** once a server is behind the Mediator, agents must call the **Mediator endpoint**, never the server's own URL. Calling the upstream directly skips login, secrets handling, tool approval, limits and audit, and it is not supported.

---

## 1. Prerequisites and Access

Before you start, make sure you have the following.

| Item | Needed by | How to get it |
| --- | --- | --- |
| Registry access (pre-dev and dev) | Everyone | Access is tied to your managed segment (HR feed). In QA/UAT you need the user-ID mock from the access-troubleshooting page. |
| Owner or editor rights on the capability | Server owner, agent owner | Your employee ID must be in the record's **Contacts → Editors / Publisher**. Everyone else gets read-only. |
| Admin of the server's app in the Enterprise MCP Registry | Server owner | Through the Registry Ops team |
| Mediator admin UI access (Mediator) | Server owner | Through the Mediator Ops team |
| IdP agent client (`<uuid>-agent`) | Agent owner | See [Section 6](#6-give-the-agent-an-idp-identity) |
| Local setup for code-first (Git, Python, uv, model access) | Domain developer | Follow the ADK Agent Starter Kit README, Sections 0–5 |
| Local registry service (only if you change the Registry itself) | Registry team | `uv run uvicorn src.app.main:app --host 0.0.0.0 --port 8091 --log-config src/app/logging.json`, Swagger at `http://localhost:8091/docs`, tests with `uv run pytest`. The UI runs against it through `proxy.conf.json`, or against QA with the CP override. |
| Network path from your runtime to the Mediator host | Platform | Network change request if blocked ❓ |

---

## 2. Check the Server Is in the Enterprise MCP Registry

The Mediator only accepts servers that are listed **and certified** in the **Enterprise MCP Registry** for the target environment. This matches the Registry direction that MCP servers should come from the Enterprise MCP Registry.

1. Search the Enterprise MCP Registry for your server, for example `client_data_mcp`.
2. Confirm it is **certified for DEV**. UAT and PROD are certified separately.
3. If it isn't listed, register it there first through Registry Ops.

> **Important:** the Registry lets teams create custom MCP servers in the MCP Servers tab. These are offered in the agent and skill Tools tab alongside the Enterprise MCP Registry. A custom server **cannot** be put behind the Mediator until it is in the Enterprise MCP Registry. A listing that lapses later puts the server **on hold** in the Mediator.

❓ **Open (decides the design):** is enterprise registry the same system as the "Enterprise MCP Registry", and is the enterprise registry `url` the **upstream** URL or already a Mediator URL? The Mediator docs say the registry holds the upstream URL and that the Mediator endpoint is published in the Mediator admin UI. The Registry copies the enterprise registry `url` verbatim. The answer picks one of three branches:

- **A:** `url` is the upstream URL, so the Registry needs a separate Mediator endpoint. This is the assumption used in this kit.
- **B:** `url` already is the Mediator endpoint, so no new field is needed. The allow-list and no-fallback rules still apply.
- **C:** neither can be known from enterprise registry, so the team enters the endpoint and the Registry validates it.

---

## 3. Onboard the MCP Server to the Mediator

The **server owner** does this once per environment. Who owns a server is identified by its app ID. For `client_data_mcp`, that is the client-data team, app ID 100001.

### Option A: enterprise internal server (self-service wizard)

In the Mediator admin UI, open **Onboard internal MCP server** and complete the 4 steps:

| Step | What you do | Result |
| --- | --- | --- |
| 1. Select app | Pick the server from the Enterprise MCP Registry list | The server is selected |
| 2. Verify access | Confirm you are an admin of that registry app | The upstream URL is looked up |
| 3. Test connectivity | The Mediator tries SSE and Streamable HTTP. One working is enough. | If neither works, raise a network change request |
| 4. Configure authentication | Choose **Enterprise OIDC** (existing IdP H2M client, a manually entered ID, or a new one) or a third-party IdP | The server appears in the **MCP servers** grid with its Mediator endpoint |

### Option B: External vendor server (request form)

Submit the vendor form to Mediator Ops: vendor name, MCP URL, OAuth endpoints, JWKS, DCR or CIMD support, client ID and secret, and scopes. Track the request: `Initial Onboarding → Change Requested → Change Done → Onboarding Done` (or `Blocked`).

### After onboarding: the Manage page

| Setting | What to do |
| --- | --- |
| Callback URLs | Register **both** Mediator callback URLs on the OIDC client, because the Mediator runs on two hosts. For IdP clients the wizard adds them through an IdP workflow; wait for it to finish in the IdP before testing. |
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
| `get_primary_data` | approve | First of the two ordered calls |
| `get_secondary_data` | approve | Second call, keyed by the client ID returned by the first |
| `multiply` | **prohibit** | Leftover test tool ("multiplies two numbers together") |

> **Important:** approve only the tools Registry agent actually lists in its Components → Tools. Anything else stays pending or prohibited.

---

## 5. Register the Server in the Registry

This is where the Registry stops storing a direct server URL and starts storing the Mediator connection.

### Today's MCP server record ✅

The MCP server detail page (`/registry/mcp-servers/<id>`) shows: **Name, Display Name, Description, App ID, Domain, Status**, a **Connection** section (**MCP URL**, **IdP Scope**) and **Tools (Discovered Tools)**.

For `client_data_mcp` today: the MCP URL is `https://<upstream-host>/mcp` (direct), the IdP scope is empty, and 3 tools were discovered, including `multiply`.

### Fix first: existing defects, independent of the Mediator (Phase 0) 🛠

These exist in the Registry today and should be fixed before any Mediator traffic, because the Mediator work makes them worse:

| Defect (code-verified) | Where | Fix |
| --- | --- | --- |
| **Validate sends a Registry IdP token to any URL** the user typed into the custom-server form | `GET /tools/mcp-discover` (`routers/tools.py`, `common_service.py`) | Check the scheme and host against an allow-list **before** sending any request. Attach no token to unlisted hosts, and don't follow redirects off the list. |
| **TLS verification is off** (`verify=False`) when no `SSL_CERT_FILE` / `REQUESTS_CA_BUNDLE` is set. The same pattern exists in two other registry services. | `common_service.py`, `servicenow_service.py`, `refresh_notifier.py` | Fail closed with no CA bundle. The bundle must trust the Mediator chain in each environment. |
| The UI accepts `http://` URLs, but the orchestrator contract is https-only | UI `mcp-server-form`, `contracts/capability.py` | https-only pattern in the UI |
| The registry README documents `oauth2_client_credentials`, `static_token` and `header_provider` auth, but the runtime blocks them, and a test asserts the block. The registry stores any `auth_config`, so an unrunnable config can be saved. | `README.md` auth_config section, `projection.py`, `test_service_registry.py`, `registry_service.py` | Validate `auth_config` at save time against the same schema as the orchestrator readiness gate, and correct the README |
| Registry discovery sends `initialize` (protocol 2025-03-26) and `tools/list`, but never `notifications/initialized` | `common_service.py` | Add it, and make the protocol version configurable. The Mediator docs say 2025-06-18, and the release notes say 2026-07-28. |

### Fields to add or change 🛠

The new fields extend the existing `tool_config.auth_config` (today `{"scope": str}`) as a **version 2** shape. The v1 shape stays valid, so existing bindings keep working unchanged.

| Field | Description |
| --- | --- |
| `auth_config.version` | `2` selects the new shape |
| `auth_config.access_mode` | `direct` (default) or `mediator`. Existing enterprise registry bindings stay `direct` and appear on a "direct bindings" report until a mandate exists. Switching `mediator` → `direct` is a privileged, audited change and is never automatic. |
| `auth_config.mediator_endpoint` | `https://<mediator host for this env>/mcp/<MCP_ID>/mcp`, **per environment**. Required in `mediator` mode. The host must be on the Mediator allow-list, and the value must differ from `upstream_url`. Resolve it from a server-and-environment mapping, not from free text typed at promotion. |
| `auth_config.identity_profile` | Exactly **one** per binding: `service_idp`, `machine_client`, `agent`, `user_exchange_agent` or `user_exchange_server_client` (see [Section 6](#6-give-the-agent-an-idp-identity)). There is no fallback between profiles. Readiness rejects a profile until a recorded decision enables it. |
| `auth_config.agent_grant` | Only for the `agent` and `user_exchange_agent` profiles: `authorization_code`, `agent_functional_id` (FID) or `agent_authorization` (upstream client credentials). There is no fallback between grants. |
| `auth_config.discovery_identity` | Which identity the registry uses for Validate and discovery: `binding_profile`, or `registry_service` (today's registry IdP client). The tool list it gets is advisory and is recorded with the identity that produced it. |
| `auth_config.scope` | As in v1. What it means in `mediator` mode is unknown ❓ |
| `auth_config.upstream_url` | Optional and informational only. The Registry never calls it and never sends it a token. |
| `tools[].approval_status` | Synced from the Mediator: `approved`, `pending`, `prohibited` or `changed`. Only `approved` tools can be selected in an agent's or skill's Tools tab. |
| `tools[].definition_hash` ❓ | Lets the Registry show "changed since approval" next to the tool |

> **Important:** registry rows hold **references only**: no secrets, no tokens and no `http://`. Any secret the Registry must hold (see the custody table in [Section 6](#6-give-the-agent-an-idp-identity)) lives only in Vault, per binding, read through the SDK provider. Store only known keys.

### Validation on save 🛠

The Registry service should reject the save with `HTTP 400` and a clear message, before maker-checker, if any of these checks fail. These checks belong next to the existing ones in `metadata_validator.py` / `registry_service.py`.

1. The server exists and is certified in the Enterprise MCP Registry for this environment. `mcp_registry_client.py` already calls enterprise registry, so extend it.
2. `mediator_endpoint` is https, its host is on the Mediator allow-list, and it is not the same as `upstream_url`. **Run this check before any discovery request is sent.**
3. The Mediator discovery URL answers, with TLS verified: `https://<mediator host>/.well-known/oauth-protected-resource/mcp/<MCP_ID>`. Note that `.well-known` goes after the **origin**, not after `/mcp/<id>`.
4. The endpoint host matches the Registry environment, so a DEV host can never be saved in UAT or PROD. The service already derives its environment server-side from `DEPLOYMENT_ENV` (as promotions do), so resolve the Mediator host from that and never take it from the client.
5. `identity_profile` (and `agent_grant`, where needed) is a value that has been enabled by decision.
6. At least one tool is `approved`. Discovery (`initialize`, `notifications/initialized`, `tools/list` as `discovery_identity`) succeeds. A `401`/`403` or `403 mcp_server_on_hold` blocks the save. The Registry never retries with another identity and never saves the binding as `direct` instead.

### What happens downstream

| Component | Change |
| --- | --- |
| Postgres (`ToolRow`, which holds custom records and the `auth_config` JSON) | `auth_config` v2 is JSON, so most fields need no new column. Add an **Alembic migration** only for anything that must be indexed or reported on (for example `access_mode` for the direct-bindings report). Migrations run automatically at startup (`main.py` lifespan). 🛠 enterprise registry servers stay in enterprise registry: the Mediator endpoint for an enterprise registry reference comes from the endpoint mapping (branch A). |
| Orchestrator `McpBinding` | `auth` gains `mediator`. `url` becomes the Mediator endpoint. `access_mode`, `identity_profile` and the host allow-list result are copied from the registry, and the host is checked again at call time. 🛠 |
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
    "access_mode": "mediator",
    "transport": "streamable_http"
  },
  "policy": {
    "auth_scheme": "mediator",
    "identity_profile": "<one profile, chosen by decision>",
    "agent_grant": "<only for agent profiles>",
    "tool_approval_status": "approved",
    "required_entitlements": ["..."],
    "data_classification": "..."
  }
}
```

The `protocol`, `mcp_server`, `tool_name`, `endpoint`, `required_entitlements` and `data_classification` fields are in the spec. The fields `access_mode`, `transport`, `identity_profile`, `agent_grant` and `tool_approval_status` are proposed ❓, and they mirror `auth_config` v2. The orchestrator reads `invocation.endpoint` and `policy.identity_profile` / `agent_grant` to decide which headers to build ([Section 8](#8-agent-runtime-changes-identity-and-tokens)). The descriptor should only list tools whose status is `approved`. **No profile is pre-selected here:** choosing one is an open decision ([Appendix B](#appendix-b-open-questions), Q1).

### Example: `client_data_mcp` after the change

| Field | Before | After |
| --- | --- | --- |
| MCP URL | `https://<upstream-host>/mcp` | `https://mediator-dev.example.internal/mcp/<MCP_ID>/mcp` |
| Access mode | `direct` (implicit) | `mediator`, upstream URL kept as `upstream_url` (informational, never called) |
| IdP Scope | empty | meaning in `mediator` mode to be confirmed ❓ |
| Identity | Shared orchestrator IdP token + asserted `x-employee-id` | One chosen `identity_profile` (none selected yet) |
| Tools | 3 discovered | 2 approved (`get_primary_data`, `get_secondary_data`); `multiply` prohibited |
| User identity at the server | employee ID passed as a tool argument | Only the `user_exchange_*` profiles (or `authorization_code`) carry the user. The Mediator strips client identity headers, so an asserted `x-employee-id` won't arrive. The server keeps expecting the employee ID argument until its owner changes it ❓ |

---

## 6. Give the Agent an IdP Identity

### Choose one identity profile per binding (none is selected yet) ❓

The Mediator separates three identities: the **agent identity** (`X-Agent-Authorization`), the **upstream access grant** (`Authorization`, always from `$MCP_BASE/token`) and **human delegation** (H2M token exchange). Each binding uses exactly **one** of these profiles, with no runtime fallback between them. For example, an `agent` failure must never retry as `service_idp`.

| Profile | Headers | Identity it proves | Documented as accepted by the Mediator | Registry-held secret |
| --- | --- | --- | --- | --- |
| `service_idp` | `Authorization` = today's Registry service IdP token | Service only (`x-employee-id` is asserted, not proven) | **No.** Tokens must come from `$MCP_BASE/token`. | Existing orchestrator IdP secret |
| `machine_client` | `Authorization` from plain `client_credentials` at `$MCP_BASE/token`, using the caller's **own upstream IdP** client ID and secret (passed through). No agent header and no registration. | Machine client | Yes. The `X-Machine-Authorization` check exists but is off by default and off in PROD. | **Upstream IdP secret per server**, which breaks the "no upstream credentials in the Registry" rule and needs a recorded exception |
| `agent` | `X-Agent-Authorization` (IdP `-agent` token) **plus** `Authorization` from one `agent_grant` | Agent plus the grant's principal | Yes | IdP agent secret (+ Mediator registration secret for `authorization_code` / FID) |
| `user_exchange_agent` | Step 1: the banker's H2M token is exchanged at IdP for an agent M2M token (`username = employee ID`), sent as `X-Agent-Authorization`. **Step 2 is mandatory:** an `agent_grant` must still get the `Authorization` token. The exchange alone is not an access token. | Banker behind the agent, recorded in the Mediator audit | Yes | Agent secret + what the grant needs |
| `user_exchange_server_client` | The H2M token is exchanged for the **server's own client** token, sent as `Authorization`. No agent header. Enterprise-OIDC servers only, enabled per server. | Banker, at the upstream | Yes | **Server's client secret** (also needs an exception) |

**The three agent grants** (for `agent` and `user_exchange_agent`):

| | `authorization_code` | `agent_functional_id` (FID) | `agent_authorization` |
| --- | --- | --- | --- |
| Token represents | The logged-in user | The FID | The upstream service client |
| Mediator registration (DCR) | Required (non-loopback redirect URIs) | Required, **confidential** | None |
| Browser login | **Required** (a server-side Registry agent may not be able to do it ❓) | No | No |
| IdP role checked | None | `<UUID>-FID:<FIDNAME>` | `<UUID>-CLIENT_CREDENTIALS:<client_id>` |
| Agent mode on the server | Not needed | **Needed** | **Needed** |
| Secret in the Mediator's Vault | None | FID password | Upstream client secret |
| Renewal | `refresh_token`, otherwise a new login | `refresh_token` if returned, otherwise repeat the grant | Repeat the grant (no refresh token) |
| Refusals | `401 token_missing` | `403 fid_not_authorized`, `400 invalid_request`, `500 server_error` | `403 client_credentials_not_authorized`, `400 invalid_grant` |

A `CLIENT_CREDENTIALS` role does not authorise the FID grant, and a `FID` role does not authorise client credentials. The interactive (loopback browser) flow is for people testing locally. It is **not** a candidate for a server-side Registry client.

> **Today the Registry can do none of these except `service_idp`, and that one is not documented as accepted.** The SDK has no token exchange or agent support, and the orchestrator doesn't receive the banker's token. So `user_exchange_*` stays blocked until an inbound-token path is designed. Credential custody (Vault path convention, rotation, owner) is not defined anywhere yet ❓.

### Provision the IdP agent (for `agent` / `user_exchange_agent` profiles)

| Step | What to do |
| --- | --- |
| 1 | Register the agent in the enterprise agent inventory and create it in the agent platform |
| 2 | Provision a **IdP agent client**. Its ID ends in `-agent`, and the token `sub` also ends in `-agent`. |
| 3 | If it uses a FID, link the role `<UUID>-FID:<FIDNAME>`. For a service client, link `<UUID>-CLIENT_CREDENTIALS:<client id>`. |
| 4 | Do everything in the **same environment**. DEV and UAT verify agent tokens against their own IdP, so a DEV token is rejected in UAT and PROD. Agent-token verification can't be turned off. |
| 5 | Record the agent client ID in the Registry (new agent field `agent_identity.idp_client_id` 🛠). This lets the orchestrator request the right token. |

> **Important:** when requesting the agent token for a FID grant, include the agent's own ID (`<agent uuid>-agent`) in the scope. Otherwise the token carries no FID roles and you get `403 fid_not_authorized`. This is the most common mistake.

❓ **Open:** one IdP identity for the orchestrator, or one per Registry agent? Today the orchestrator uses **one shared IdP client for all scopes**. One credential set per binding gives per-binding revocation, audit and rate-limit budgets. See [Appendix B](#appendix-b-open-questions).

---

## 7. Configure the Agent

### Self-service (Registry UI)

1. Open the agent, for example `writeup_agent`, and go to **Components → Tools**.
2. Select the MCP server (`client_data_mcp`) and only its **approved** tools. With the 🛠 change, unapproved tools are greyed out.
3. In **Experience**, confirm the interfaces (Chatbot, API, Email, Agent-as-tool, Auto-trigger). The interface decides which token flow applies:

| Interface (Registry Experience tab) | `metadata.interfaces` keys | Who triggers it | Candidate profiles (to be decided) ❓ |
| --- | --- | --- | --- |
| Chatbot (Octo Chat) | `chatbot`, `chatbot_*` channel variants | Banker online | `user_exchange_agent` + an `agent_grant`, or `user_exchange_server_client`. Both need the banker's token to reach the orchestrator, which it doesn't today. |
| Auto-trigger / Feed / Email | `autoTrigger`, `autoTrigger_schedule`, … | No human online | `agent` + `agent_functional_id` or `agent_authorization` |
| API (server-to-server, M2M) | `api`, `api_*` | Batch job | `machine_client` (needs the upstream-secret exception) |
| Developer testing | n/a | You, in VS Code or MCP Inspector | Interactive (loopback login), not used by the Registry |

The allowed `metadata.interfaces` keys are enforced by the registry service: any unknown key is rejected with `HTTP 400`. The interface can **suggest** a profile, but the binding stores exactly one `identity_profile`, and readiness rejects it until that profile has been enabled by decision 🛠.

4. Save. The change goes through the usual maker-checker approval before the Registry writes it to Postgres and the outbox.

### Code-first (`tools.yaml` in the starter kit) 🛠

Proposed tool entry. Check the field names against the starter kit's current `tools.yaml` schema ❓.

```yaml
tools:
  - name: "client_data_mcp"
    type: "mcp"
    app_id: "100001"
    auth_config:                            # v2; v1 {"scope": ...} still valid
      version: 2
      access_mode: "mediator"               # direct | mediator
      mediator_server_id: "<MCP_ID>"        # endpoint resolved per env from the mapping
      identity_profile: "agent"             # ONE profile, once enabled by decision
      agent_grant: "agent_authorization"    # only for agent profiles
      discovery_identity: "binding_profile"
    idp_agent_client_id: "<uuid>-agent"    # only for agent profiles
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

## 8. Agent Runtime Changes (Identity and Tokens)

The orchestrator needs these changes:

- **Header provider:** replace the fixed header builder in `integrations/mcp.py` with a provider that builds credentials for the one bound profile and grant. Secrets come from Vault only.
- **Readiness gate:** add the `mediator` variants behind the existing fail-closed gate (`projection.py` / `readiness.py`). An unknown profile, a missing endpoint or a host off the allow-list gives `UNSUPPORTED_AUTH`, never `direct`.
- **Call-time host check:** verify the endpoint host again before each call.
- **Tool-list cache:** new key and TTL (see below).
- **Error classes:** add `429` and on-hold handling, and grant-specific renewal.
- **TLS:** verify TLS on MCP calls. Today's behaviour isn't known ❓.

### The two headers (agent profiles)

| Header | Answers | Comes from |
| --- | --- | --- |
| `Authorization: Bearer <access token>` | Whose data may I touch? | The Mediator's `/token` endpoint |
| `X-Agent-Authorization: Bearer <IdP agent token>` | Which agent is calling? | IdP, through an IdP library (Java, JS, Go, .NET, Python) or the Token Management Service. Lives about 30 minutes. Don't cache it across runs. |

For **banker in Chat** (`user_exchange_agent`), the banker's H2M token is exchanged for an agent token, using either the Token Management Service `/token/services/exchange/<agent id>` or an IdP library's `exchangeToken`. The banker's login scope must include the agent client ID (with `-agent`) and the Octo H2M client. **That exchanged token is only the agent identity.** One agent grant must still get the `Authorization` token from `$MCP_BASE/token`. For this to work, the banker's inbound token has to reach the orchestrator's header provider, and today it doesn't.

The Mediator verifies the agent token, uses it for roles, audit and per-agent limits, then **strips it**. The upstream server only receives `X-Agent-Identity` (and `X-Caller-ID`). Since `refresh_token` calls no longer need `X-Agent-Authorization`, an IdP agent token (about 30 min) is fetched fresh and never cached across runs.

### MCP session rules

1. Send `Accept: application/json, text/event-stream` on every call. Without both types you get a 406.
2. Call `initialize`, then `notifications/initialized`. `initialize` returns an `Mcp-Session-Id` header; send it back on every later call.
3. `tools/list` returns approved tools only. Make the protocol version configurable (2025-06-18 in the docs, 2026-07-28 in the release notes) ❓.
4. Refresh the access token while working, and revoke it at the end.
5. Requests above 16 MiB get `413 payload_too_large`.

### Tool-list cache and the Registry's own tool filter 🛠

- **Key:** `(environment, mediator_endpoint, identity_profile, agent_grant, effective principal)`. Today the key is per caller and the TTL is a fixed 3,600 s.
  - The **effective principal** is the caller for user tokens (`authorization_code`, `user_exchange_*`), the FID for the FID grant, the upstream client ID for `agent_authorization` and `machine_client`, and Registry service for `service_idp`.
- **TTL:** `min(ttlMs, Registry maximum)`. A `ttlMs` of zero or less means don't cache. A missing or bad `ttlMs` uses a short Registry default.
- **Sharing:** an entry is shared across callers only if `cacheScope` is a documented "shared" value **and** the principal is the same. A missing or unknown `cacheScope` counts as principal-specific. The allowed values aren't documented yet ❓.
- **Permission check on every hit:** today a cache hit skips the per-caller permission check, and that must change in `mediator` mode. Until it does, it is a **production security blocker**.
- **Registry filter:** a tool is listed or called only if it is in the binding's selected set **and** the Mediator lists it or permits it. The Mediator list never widens what the Registry exposes.
- **Invalidation:** drop the entry on a confirmed "tool not approved" error (code TBD ❓), on today's paths, or when the principal's credential changes. A tool missing from one `tools/list` reply is **not** proof it was removed, because only an admin removes tools.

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

client_tools = McpToolset(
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
| `401 token_expired`, or 401 on `/mcp` | Renew **once** through the bound profile's own path (refresh token, repeat the same grant, or re-exchange), then retry once. Never switch profile or grant. If renewal fails, refuse the step. |
| `401 token_invalid` / `token_missing` / `client_invalid`, `403 fid_not_authorized`, `403 client_credentials_not_authorized`, `400 invalid_grant` | Configuration, not a transient fault. Refuse (`McpRefused`), don't retry, and alert the binding owner. |
| **`403 mcp_server_on_hold`** (or a JSON-RPC on-hold error, code TBD ❓) | A new `server_on_hold` class: refuse, don't retry, mark the binding degraded and alert the owners. **Don't** fold it into caller refusal, which is how a generic 403 is handled today. |
| Tool not approved (code TBD ❓) | Blocked before the upstream. No retry, drop the cache entry once, no re-list loop, and no substitute tool. |
| `429` + `Retry-After` | Wait `Retry-After` (bounded by a Registry maximum), then retry once, for **`initialize` / `tools/list` only**. **Don't replay `tools/call`** unless the tool is declared idempotent or the Mediator is documented to reject before dispatch ❓. With no `Retry-After`, return `unavailable`. |
| `412`, `405`, `406`, `413` | Configuration or size error. No retry, and alert. |
| `500 server_error` (for example an unresolved FID secret) | Return `unavailable`. No `tools/call` replay. Alert the Mediator owners. |
| `502` / `504` | Return `unavailable` / `timeout`. Retry `initialize` / `tools/list` within the budget, but **never replay `tools/call`**, because the upstream may already have run it. |

**General rule:** at most one renewal and a bounded number of retries per call. Every retry uses the same profile, grant, endpoint and principal. A Mediator failure **never** falls back to the upstream URL.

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

# 4. call the first client tool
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
    S-->>M: primary data
    M-->>O: result
    O->>M: tools/call get_secondary_data (same path)
    M-->>O: secondary data
    O-->>B: formatted client summary
```

### Acceptance tests

| # | Test | Expected |
| --- | --- | --- |
| 1 | Banker asks for a client summary in Chat | Output is identical to today's direct call |
| 2 | `tools/list` through the Mediator | Exactly 2 tools. `multiply` is absent. |
| 3 | `tools/call multiply` | Blocked: "Tool is not approved for use" (403). The call never reaches the server. |
| 4 | Call without `X-Agent-Authorization` | `401 token_missing` |
| 5 | DEV agent token used against UAT | Rejected |
| 6 | More than 100 req/min from one caller | `429` with `Retry-After`. The agent backs off. |
| 7 | Mediator audit log | Every call is listed with agent, client and IP ❓ (who can read it) |
| 8 | Registry MCP server record | Shows the Mediator endpoint, 2 approved tools and `multiply` as prohibited |
| 9 | The Registry rejects a DEV endpoint saved in UAT | Validation error before maker-checker |
| 10 | Server owner changes `get_primary_data` | The tool becomes `changed`, is hidden in the Registry and the Mediator, and the agent reports a clear error |
| 11 | Latency | Added p95 latency within the agreed budget ❓ |
| 12 | Mediator down, or server on hold | The step fails with `unavailable` / `server_on_hold`. **No call reaches the upstream URL.** The binding is marked degraded. |
| 13 | Save a `mediator` binding whose endpoint equals the upstream URL, or whose host is off the allow-list | Rejected at save (E1). Discovery never ran, and no token was sent. |
| 14 | Custom-server **Validate** with a non-allow-listed URL | No request and no Registry token sent to that host |
| 15 | `429` during `tools/call` | `tools/call` is **not** replayed. The agent reports `unavailable`. |
| 16 | Two bankers with different tool lists | Each sees only their own cached list. The permission check runs on every cache hit. |

---

## 11. Environments, Limits and Troubleshooting

### Environment mapping

| Registry environment | Registry URL | Mediator environment | Mediator host |
| --- | --- | --- | --- |
| Local | localhost | DEV | `mediator-dev.example.internal` |
| Pre-dev / QA | `<registry-predev-host>` | DEV ❓ | `mediator-dev.example.internal` |
| Dev | `<registry-dev-host>` | DEV ❓ | `mediator-dev.example.internal` |
| UAT | `<registry-uat-host>` | UAT | `mediator-uat.example.internal` |
| PROD | `<registry-prod-host>` | PROD | `mediator.example.internal` |

In code, the Registry already maps **PREDEV, QA and DEV → enterprise registry DEV**, UAT → UAT and PROD → PROD. Mapping the Mediator the same way is the natural choice, but it hasn't been confirmed ❓.

> **Important:** a server onboarded in Mediator DEV is **not** automatically in UAT or PROD. Onboarding, callbacks, tool approvals, agent mode and tokens are all repeated per environment. Each environment also needs a CA bundle that trusts its Mediator chain. The release notes cover DEV and UAT, but the PROD chain isn't described ❓.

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
| `403 mcp_server_on_hold` | The server is no longer certified in the MCP Servers Registry for this environment | The server owner renews the listing. The Registry must **not** switch to the direct URL. |
| `UNSUPPORTED_AUTH` from the orchestrator | The `auth_config` shape, profile or grant isn't enabled, or the endpoint is missing or off the allow-list | Fix the binding. This is the fail-closed gate working as intended. |
| `400 invalid_grant` (agent mode not enabled) | The server isn't set up for agent grants | Ask Mediator Ops to turn on agent mode for this environment |
| `403 fid_not_authorized` | No matching FID role in the token, or the Vault secret is missing | Link the FID, and request the token with `<agent uuid>-agent` in scope |
| `403 client_credentials_not_authorized` | The same, for the service-client grant | Get the `CLIENT_CREDENTIALS` role, and check the Vault secret |
| `400 invalid_request` (client_secret required) | The FID grant was used with a public client registration | Register a confidential client |
| `401 token_missing` | `X-Agent-Authorization` is missing | Send both headers |
| `401` on an MCP call | The token expired, was revoked, or was issued for another server | Get a new token. Tokens don't work across servers. |
| `406` | `Accept` doesn't list both JSON and event-stream | Fix the header |
| `412 precondition_failed` | The server's upstream OAuth isn't fully configured | The server admin finishes setup |
| `429` | Rate limit hit | Wait for `Retry-After`, or ask for a higher limit |
| `502` / `504` | The Mediator can't reach the upstream | Retry `initialize` / `tools/list` only (never replay `tools/call`), then contact Mediator Ops. Never fall back to the direct URL. |
| Tool missing from `tools/list` | The tool is pending, prohibited or changed | Ask the server owner to approve it |
| Login stuck on "redirect URI mismatch" | One of the two callbacks isn't registered | Register both, or wait for the IdP workflow |
| Agent still calls the old URL | The registry cache or the orchestrator's local copy is stale | Registry **Settings → Tech Ops → Clear cache** (`POST /api/v1/cache/clear`, admin), then wait for the next `ETag` refresh (about a minute) |
| Agent change not searchable in Octo | The outbox row is `failed` (after 10 attempts) or still `pending` | Check **Tech Ops → Kafka outbox**. Use the event ID to trace it in the RAG ingestion table. A change to a tool or MCP server emits no event, so only the agents that use it show up. |

Still stuck? Collect the request (without tokens or secrets), the full response, the MCP ID and the environment, and send them to Mediator Ops.

---

## 12. Promote to DEV Environment and Beyond

Once the agent works locally against Mediator DEV, promote it to the shared Registry registry: `https://<registry-dev-host>/onboarding`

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
| Pre-dev → dev | The Registry **Promotion → New request** (maker-checker) | Same DEV setup ❓ |
| Dev → UAT | Promotion request with the approval chain | Onboard in **UAT**: callbacks, approvals, agent mode, UAT IdP agent client |
| UAT → PROD | Promotion request with the approval chain | Onboard in **PROD**: the same again |

### The seven gates, per environment 🛠

Each stage must be recorded for the **target** environment before the next stage starts. The Registry promotion check enforces stages 1–4.

| Stage | Owner | Gate |
| --- | --- | --- |
| 1. Register and certify in the Enterprise MCP Registry | Server owner + Registry Ops | Certified for this environment. A DEV-only entry can't be onboarded in UAT or PROD. |
| 2. Onboard in the Mediator Ops wizard | Registry-app admin | Callbacks live, endpoint published |
| 3. Mediator Ops settings (agent mode, redirect patterns, rate limits) | Mediator Ops | Only if an agent grant is chosen |
| 4. Approve tools in the Mediator | Server owner | At least one `approved` tool |
| 5. Registry registration (enterprise registry reference or custom record) with `auth_config` v2 | Domain team + registry service | E1 checks pass, TLS verified, discovery works under the named identity |
| 6. Readiness and a contract test against a non-production Mediator | Orchestrator + Mediator Ops | Profile and grant enabled by a recorded decision. Error codes confirmed. |
| 7. Registry promotion `DRAFT → REVIEW → DEV → UAT → PROD` | Domain team + Registry reviewers | Endpoint resolved from the mapping, not typed in. No `direct` promotion once a mandate exists. |

### Rollout plan

1. **Phase 0, now, independent of the Mediator:** fix the defects in [Section 5](#fix-first-existing-defects-independent-of-the-mediator-phase-0-) (Validate allow-list, TLS fail-closed, https-only UI, `auth_config` validation and README).
2. **Phase 1, contract:** add `access_mode`, `mediator_endpoint`, the E1/E2 no-fallback checks, the readiness gate and the direct-bindings report. Needs the OQ-01 branch and the environment mapping.
3. **Phase 2, identity:** add the header provider and per-binding credentials. Pick the first profile by recorded decision.
4. **Phase 3, discovery and cache:** add the cache key and TTL from `cacheScope` / `ttlMs`, plus the on-hold and 429 classes.
5. **Pilot:** `writeup_agent` + `client_data_mcp` in DEV. Approve the 2 client tools and prohibit `multiply`. Pass the acceptance tests in [Section 10](#10-testing-it-all-together), then go to UAT, then PROD.
6. Repeat one server at a time across the other active MCP servers, each with its own owner.
7. Once a mandate exists (open question), block promotion of `direct` bindings, migrate the rest, and then remove direct URLs from the Registry.

---

## 13. Code Changes in the Registry Repos

This is for Registry team. The 🛠 items above map to these files. Start each change with a spec under `spec-hub/local/specs/<date>-<jira>-<slug>/`, as `AGENTS.md` requires.

### `registry-service`

| File | Change |
| --- | --- |
| `src/app/models/enums.py` | Add an `AccessMode` enum (`direct`, `mediator`), an `IdentityProfile` enum, an `AgentGrant` enum and a `ToolApprovalStatus` enum (`pending`, `approved`, `prohibited`, `changed`) |
| `src/app/models/tool.py` | `auth_config` v2 model from [Section 5](#5-register-the-server-in-the-registry) in `ToolConfig`, `ToolConfigCreate` and `ToolConfigUpdate` (v1 `{"scope": str}` still accepted), plus `approval_status` on each discovered tool |
| `src/app/models/agent.py` | Add `agent_identity.idp_client_id` to `AgentConfig` (agent profiles only) |
| `src/app/db_models.py` + `migrations/` | `auth_config` is JSON, so add a column only for reporting (`access_mode`), in one Alembic revision. It runs automatically at startup. |
| `src/app/config.py` | Mediator host allow-list and the server-and-environment endpoint mapping, keyed by `DEPLOYMENT_ENV`. Never per request. |
| `src/app/services/mcp_registry_client.py`, `capabilities_service._ims_tool_detail` | Extend the enterprise registry lookup: check the server is certified for this environment, and resolve `mediator_endpoint` from the mapping (branch A). Fix the outdated docstring "the Registry no longer creates MCP tools itself", since the custom-record path still exists. |
| `src/app/routers/tools.py` (`GET /tools/mcp-discover`), `services/common_service.py` | **Phase 0:** check the allow-list before any request, attach no token to unlisted hosts, follow no off-list redirects, fail closed on TLS (no `verify=False`), and add `notifications/initialized` |
| `src/app/services/servicenow_service.py`, `refresh_notifier.py` | Same `verify=False` pattern. Raise it with the owners (outside this feature). |
| New `src/app/services/mediator_client.py` | Call the Mediator discovery URL (`/.well-known/oauth-protected-resource/mcp/<MCP_ID>`) and read tool approval status, if the Mediator exposes an API ❓ |
| `src/app/services/metadata_validator.py`, `registry_service.py` | The save-time checks from Section 5. Reject with `HTTP 400` before maker-checker. Validate `auth_config` against the same schema as the orchestrator readiness gate, because today any dict is stored and only `scope` is normalised. |
| `src/app/services/capabilities_service.py`, `routers/capabilities.py` | Put `invocation.endpoint`, `invocation.access_mode`, `policy.identity_profile` and `policy.agent_grant` in the A1/A2 descriptor. Leave out non-approved tools. Bump `registry_version` so the `ETag` changes. |
| `README.md` (auth_config section) | Remove or mark as unsupported the `oauth2_client_credentials` / `static_token` / `header_provider` types the runtime rejects |
| `src/app/routers/mcp_servers.py` | `POST /api/v1/mcp-servers/{id}/sync-tools`: pulls approval status from the Mediator, or accepts it from an admin ❓ |
| `src/app/routers/_promotion_helpers.py` | The dry-run and promotion checks from [Section 12](#12-promote-to-dev-environment-and-beyond): server onboarded and tools approved in the target Mediator environment |
| `tests/` | Unit tests for validation, the descriptor shape (no secrets, endpoint host matches `DEPLOYMENT_ENV`) and the migration |

**No change:** `kafka_publisher.py` and `kafka_outbox_repo.py`, because tools emit no outbox events, and `cache_backend.py`, because invalidation on write already covers the new fields.

### `registry-ui`

| Folder | Change |
| --- | --- |
| `src/app/mcp-servers/` | Detail page: **Connection mode** toggle, **Mediator server ID** input, read-only resolved endpoint, approval badge on each discovered tool, and IdP Scope hidden in `mediator` mode. Card list: a "via Mediator" chip. |
| `src/app/agents/`, `src/app/skills/` | Tools picker: tools that aren't approved are greyed out, with a tooltip giving the reason. Agent form: **IdP agent client ID**. |
| `src/app/promotions/` | Show the new connection fields in the current-vs-incoming diff |
| `src/app/settings/` (Tech Ops) | No change. Clear cache already exists. |
| `src/app/mcp-servers/mcp-server-form/` | https-only URL pattern (Phase 0). In `mediator` mode, require an allow-listed host, and add the `access_mode`, `identity_profile` and `agent_grant` fields. Save stays disabled until discovery succeeds for this endpoint and profile. |

### `orchestrator`

| File | Change |
| --- | --- |
| `contracts/capability.py` (`McpBinding`) | `auth` gains `mediator`. Add `access_mode`, `identity_profile`, `agent_grant` and the allow-list result. |
| `capabilities/projection.py`, `readiness.py` | Accept `auth_config` v2 behind the same fail-closed gate. An undecided profile or grant, a missing endpoint or a non-allow-listed host gives `UNSUPPORTED_AUTH`. Never downgrade to `direct`. |
| `integrations/mcp.py` (header builder) | Replace the fixed builder with a pluggable **identity/header provider**: one profile per binding, Vault secrets only, and a call-time host re-check. Add the `server_on_hold` and `429` classes, grant-specific renewal, and no `tools/call` replay. |
| `integrations/mcp_tools_cache.py`, `mcp_tool.py` | Key `(env, endpoint, profile, grant, effective principal)`, TTL `min(ttlMs, max)`, conservative handling of unknown `cacheScope`, and the permission check plus Registry tool filter on **every** hit |
| `idp_auth.py` | Today there is one shared IdP client for all scopes. Move to one credential set per binding. |
| `capabilities/executor.py`, `tool_policy.py` | Reuse unchanged (policy check, budgets, `McpRefused`), and map the new error classes |
| TLS for MCP calls | Confirm, and enforce, certificate verification with a per-environment CA bundle ❓ |

### `common-sdk`

| File | Change |
| --- | --- |
| `authentication/idp/token_client.py`, `create_idp_header_provider` | Today it only does `client_credentials` and returns `{"Authorization": "Bearer …"}`. Add a hook for `X-Agent-Authorization`, plus token exchange **only if** a `user_exchange_*` profile is approved. |

---

## Appendix A. Who Does What

| Party | Responsibilities |
| --- | --- |
| **Registry Ops** | Runs the Enterprise MCP Registry. Deploys internal MCP servers and onboards vendor servers. |
| **Mediator Ops** | Runs the Mediator. Handles vendor requests, turns on agent mode, sets redirect patterns and rate limits. |
| **MCP server owner** (domain team, by app ID) | Onboards the server through the wizard, approves tools, manages scopes, callbacks and CORS. Keeps the Registry server record correct. |
| **Agent owner** (domain team) | Sets up the IdP agent identity, configures the agent in the Registry, sends the expected TPS, handles errors |
| **Registry team** | Builds the 🛠 changes: new connection fields, tool approval sync, save validation, capability descriptor fields and promotion checks (see Section 13) |
| **Orchestrator team** | Changes the MCP client: the identity/header provider, readiness variants, call-time host check, cache key and TTL, error classes, and TLS verification |
| **Network + Security** | E3 egress policy (allow the Mediator, deny the upstreams of Mediator-bound servers), and CA trust for the Mediator chain per environment |
| **Vault owners** | Secret path convention, rotation and owner for per-binding client and agent secrets |
| **SOC** | Unauthorised FID grant attempts raise Critical events, so coordinate Registry test traffic |

## Appendix B. Open Questions

| # | Question | Owner |
| --- | --- | --- |
| 1 | One IdP agent identity for the orchestrator, or one per Registry agent? | Orchestrator + Mediator Ops |
| 2 | Which grant backs the banker's access token in Chat (H2M exchange vs `authorization_code`)? | Orchestrator + Mediator Ops |
| 3 | Do Registry pre-dev and dev both use Mediator DEV? | Registry team |
| 4 | Is the MCP ID the same in every Mediator environment? This decides whether `mediator_server_id` can be stored once. | Mediator Ops |
| 5 | Ca Registry read tool approval status from a Mediator API, or must it be entered manually? | Mediator Ops |
| 6 | Who can read the Mediator audit log, and can it join with Registry usage (sessions by capability and user)? | Mediator Ops |
| 7 | What latency budget does the extra hop get? | Platform |
| 8 | Rate limits for heavy agents (Feed and batch) | Agent owners + Mediator Ops |
| 9 | Do servers keep taking the employee ID as a tool argument, or read it from `X-Agent-Identity`? | Server owners |
| 10 | Are the starter kit's `tools.yaml` field names final? | Starter kit owners |
| 11 | Does the orchestrator already refresh from `GET /v1/capabilities` with an ETag, as the spec says, or does it still load a Redis catalogue at pod start? | Orchestrator team |
| 12 | The orchestrator API spec uses `/v1/capabilities…`, but the service serves `/api/v1/…`. Which path does the orchestrator call? | Registry team |
| 13 | Are the `invocation` / `policy` field names proposed in Section 5 acceptable in the capability descriptor? | Registry team + Orchestrator team |
| 14 | **Is the enterprise registry `url` the upstream URL or a Mediator URL, and is enterprise registry the "Enterprise MCP Registry"?** This picks branch A, B or C in Section 2. | Registry registry lead + Registry Ops |
| 15 | **Is there an approved mandate to route Registry MCP traffic through the Mediator?** No requirement or epic was found. | Registry product owner |
| 16 | **Which identity profile, and for agent profiles which grant?** Is an exception for Registry-held upstream secrets acceptable for `machine_client` / `user_exchange_server_client`? Does the Mediator accept today's Registry service IdP token at all? | Orchestrator lead + Mediator Ops + IdP |
| 17 | Mediator contract: protocol version, error codes (tool not approved, on-hold JSON-RPC code), header handling (`X-Caller-ID`) | Mediator Ops |
| 18 | What values can `cacheScope` take, and how does the Registry learn about approval changes beyond `ttlMs`? | Mediator Ops + server owners |
| 19 | Are `429`, token `401` and `502`/`504` returned **before** the request reaches the upstream? Are any Registry tools idempotent? This decides whether `tools/call` may ever be retried. | Mediator Ops + Orchestrator lead |
| 20 | Who owns custody, the Vault path convention and rotation for per-binding secrets? | Vault owners + Orchestrator lead |
| 21 | Is `verify=False` in registry discovery intentional? Does the orchestrator verify TLS on MCP calls? Who owns E3 egress control? | Registry lead + Security + Network |
| 22 | Does an exchanged agent token carry the `FID` / `CLIENT_CREDENTIALS` roles, and can a server-side Registry agent complete the browser-based `authorization_code` grant? | IdP + Mediator Ops |

**Blockers:** Q14, Q15, Q16, Q17, Q3 (environment mapping) and Q18 must be answered before the design can be approved. Q14, Q16, Q17, Q18, Q19, Q20 and Q21, plus the cache-hit permission gap, must be closed before any production use.
