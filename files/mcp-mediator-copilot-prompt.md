# Prompt: MCP Mediator for an agent platform (deck + technical document)

> Paste this whole file into Copilot. It contains everything needed; use only the facts below and do not invent new ones. Names in `code` are examples: swap in your real agent, server and tool names if you have them.

## Your task

Using only the facts in this file, produce two deliverables:

1. **Deck:** an 8-slide PowerPoint presentation called *MCP Mediator for Octo*.
2. **Technical document:** a Word document called *MCP Mediator for Octo: Technical Design*.

If you can't create files, output the deck slide by slide (title, subtitle, on-slide text, visual and speaker notes), then the document in Markdown.

## Context

- **Octo** is an AI platform for bankers. A banker asks a question in the Octo UI (Feed, Chat or Deals). The **Orchestrator** turns it into intents, finds the right agent with a **vector search** service and a **Redis** catalogue, and calls the agent.
- **Agents** are configured in YAML and call **MCP servers** (tools).
- Domain teams register agents and servers in an **agent registry**. The data path is registry → Postgres (config + outbox) → Kafka (outbox events) → vector search and Redis.
- There are many MCP servers, for example a client-data server, a wallet-analytics server, a loans server and a market-data vendor server.
- **Today**, every agent calls every server directly, using that server's own URL and credentials.

## Facts about the MCP Mediator

- **What it is:** an OAuth 2.1 authentication proxy (an MCP gateway) that sits in front of all MCP servers. It runs in DEV, UAT and PROD.
- **Endpoint:** each server gets one Mediator endpoint, and callers use that instead of the server's own URL.
- **Tokens:** the caller sends two.
  - A **user token** says whose data is being used.
  - An **agent token** says which agent is calling.
- **Upstream:** the Mediator verifies both tokens with the identity service and forwards a verified agent-identity header to the server. The server never sees raw tokens or secrets.
- **Jobs:**
  - log in for the caller
  - keep secrets in a vault
  - allow approved tools only
  - verify agent identity
  - apply rate limits
  - audit every call
- **Rate limits:** a default limit per server and per caller.
- **Errors:** 403 when the agent or tool is not allowed, 429 when the caller is over the limit.
- **Services it depends on:**
  - an **identity service** for agent and user identity;
  - a **secrets vault** for service passwords and secrets;
  - an **enterprise MCP registry** with the list of certified servers.
- **What changes:** only the agent → tool hop. The Octo UI, the Orchestrator and the MCP servers stay the same.
  - The agent registry stores each server's Mediator endpoint and approved tools, instead of a direct URL.
  - Agents send the two tokens and handle 403 and 429.

## Pilot scenario

- **Request:** a banker asks, "Write up the credit summary for client `<client-id>`."
- **Agent:** `writeup_agent`, a simple chat agent with no sub-agents. It collects the client ID and the banker's user ID.
- **Server:** `client_data_mcp`, reached by a direct URL today. It has 3 tools:
  - `get_primary_data`, called first;
  - `get_secondary_data`, called second;
  - `multiply`, a leftover test tool.
- **Output:** a formatted write-up in the standard template, returned in Chat.
- **The request through the Mediator, in 7 hops:**
  1. The banker asks.
  2. The Orchestrator picks `writeup_agent`, and Redis returns the **Mediator URL**.
  3. The agent sends `tools/call get_primary_data` with the 2 tokens.
  4. The Mediator verifies the agent and the banker with the identity service, then checks that the tool is approved and the caller is within its limit.
  5. The Mediator forwards the call to `client_data_mcp` with the verified agent identity.
  6. The data returns through the Mediator.
  7. The second call goes the same way, and the agent returns the write-up.
- **`multiply`** is not approved, so the Mediator hides it and blocks any call to it.

## Deliverable 1: the deck (8 slides)

**Style:**
- Clean corporate design: white background, navy titles, one accent colour (red only for risk).
- Each slide has a short title and a one-line subtitle. Keep text light: mostly shapes and arrows.
- A slide number on each slide. No footers, watermarks or source lines.
- Speaker notes: 2–4 sentences per slide.

**Slides:**
1. **Title: MCP Mediator for Octo.**
   - Subtitle: "Why we need it, where it sits, and how we roll it out one agent at a time."
   - Small motif: 3 agents → 3 tools.
2. **Wire agents straight to servers, and risk multiplies.**
   - Visual: 3 agents fully meshed to 4 servers, labelled "3 × 4 = 12 trust relationships".
   - Four risk cards:
     - credential sprawl;
     - unvetted tools (tool poisoning);
     - token passthrough (an MCP spec anti-pattern);
     - no shared view (no common limits, revocation or audit).
3. **The pattern: one governed front door.**
   - Visual: agents → one Mediator box listing its 6 jobs → servers, labelled "3 + 4 = 7 connections".
   - Two cards:
     - For the caller: one URL, no secrets, standard OAuth.
     - For the business: one place to approve, revoke, limit and audit.
4. **Today: Octo agents call each MCP server directly.**
   - Architecture: Banker → Octo UI → Orchestrator → Agents, with Redis and vector search beside them, and the registry path underneath.
   - Red arrows go from the agents straight to 4 servers, labelled "Direct calls: each URL + credentials".
5. **The Mediator sits on one hop: agent → tool.** It builds up on click:
   1. Octo (unchanged);
   2. the MCP servers (unchanged);
   3. the Mediator with its 4 questions: Who is calling? May they use this tool? Log in upstream for them. Write the audit line.
   4. the identity service, secrets vault and MCP registry underneath.
6. **Target architecture: Octo with the MCP Mediator.**
   - The slide 4 diagram with the direct arrows replaced by Agents → Mediator → Servers.
   - Identity, vault and registry are attached to the Mediator.
   - Callout: "Registry stores each server's Mediator endpoint and approved tools."
7. **The scenario.**
   - Flow: Banker → `writeup_agent` → `client_data_mcp` (2 ordered calls) → Write-up.
   - Two record cards below it: the agent and the server. Highlight `multiply` (test) and the direct URL.
8. **One request, hop by hop.**
   - A sequence diagram with lanes for Banker, Octo agent, MCP Mediator, identity service and `client_data_mcp`.
   - Show the 7 numbered hops above, revealed one per click.

## Deliverable 2: the technical document (4–6 pages)

**Sections:**
1. **Summary:** the proposal in 3 sentences.
2. **Problem:** today's direct connections and the 4 risks.
3. **Proposed solution:** what the Mediator is and its 6 jobs.
4. **Architecture:**
   - current and target;
   - the data path;
   - a table of what changes and what doesn't.
5. **Request flow:** the 7 hops as a numbered sequence. Add a Mermaid sequence diagram if supported.
6. **Security model:**
   - the two tokens;
   - verification by the identity service;
   - secrets kept in the vault;
   - approved tools only;
   - no token passthrough;
   - an audit record for every call.
7. **Integration changes:**
   - The registry stores the Mediator endpoint and the approved tools.
   - Agents send the two tokens and handle 403 and 429, backing off and retrying on 429.
   - Environments: DEV, UAT and PROD.
8. **Pilot plan:**
   - Pilot the one agent and its server in DEV, then UAT, then PROD.
   - Approve only the 2 real tools.
   - Then repeat for each agent, one at a time.
9. **Acceptance tests:**
   - The write-up is identical to today's.
   - `multiply` is hidden and blocked (403).
   - A missing or invalid token is rejected.
   - Going over the limit returns 429.
   - Every call appears in the audit log.
10. **Risks and open questions:**
    - added latency;
    - Mediator availability;
    - limits for heavy agents;
    - who approves tools;
    - identity-scope owners.

If something isn't covered by the facts above, mark it **"To confirm"** rather than guessing.
