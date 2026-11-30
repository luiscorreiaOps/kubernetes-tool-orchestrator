# KTO — Kubernetes Tool Orchestrator

[![CI](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/actions/workflows/ci.yaml/badge.svg?branch=main)](https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator/actions/workflows/ci.yaml)
[![Artifact Hub](https://img.shields.io/endpoint?url=https://artifacthub.io/badge/repository/kubernetes-tool-orchestrator)](https://artifacthub.io/packages/search?repo=kubernetes-tool-orchestrator)
[![Docker Pulls](https://img.shields.io/docker/pulls/rickdevops/kto)](https://hub.docker.com/r/rickdevops/kto)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue)](LICENSE)

KTO runs your AI agents' tools on Kubernetes. Your agent runtime keeps the
model, the conversation, and the agent logic; KTO finds the right tools, runs
them safely, and returns the results.

- **Small prompts.** The model sees two tools (search and execute) instead of
  your whole catalog. KTO sends only the schemas it needs.
- **Safe CLI.** Every command runs once in its own locked-down pod: no shell,
  no network, no credentials. Warm pods remove most of the startup wait.
- **No stuck agents.** Every call has a deadline and its own limits, so a slow
  tool never blocks other tools, agents, or users. Huge results arrive as a
  preview the model reads page by page instead of flooding its context.
- **Any tool.** HTTP services, MCP servers, CLI binaries, and web search.
- **Know what is up.** Optional Pulse tracks whether your models, providers,
  MCP servers, and tools are operational, degraded, or down, and recommends a
  fallback before the runtime makes a bad call.

## How it works

```mermaid
flowchart LR
  A[Agent runtime] -- search / execute --> K[KTO]
  K --> H[HTTP tools]
  K --> M[MCP servers]
  K --> C[CLI sessions]
  K --> W[Web search]
```

1. The model asks KTO to **search** for a tool. KTO returns only the tools this
   user and agent may use, with their input schemas.
2. The model **executes** one of them. KTO checks permissions again, calls the
   tool, and returns a trimmed result with secrets and personal data masked.

User identity always comes from your authentication, never from the model.

## Quickstart

Requires Go 1.26 and Python 3.

```bash
make build
export QUICKSTART_RUNTIME_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
python3 examples/quickstart/example_tool.py &
bin/tool-orchestrator examples/quickstart/config.json &
python3 examples/quickstart/runtime_client.py
```

Adding your own tool takes three entries in the config: where it runs
(`targets`), what it does (`registry.snapshot.tools`), and which agent may use it
(`registry.snapshot.agents`).

```json
"targets": { "weather": { "kind": "http", "url": "http://weather.tools.svc:8080/execute" } }
```

```json
{ "tenant_id": "tenant-1", "definition": {
  "tool_id": "get_weather", "name": "get_weather", "version": "1", "target": "weather",
  "remote_name": "get_weather", "effect": "read", "description": "Current weather for a city",
  "input_schema": { "type": "object", "properties": { "city": { "type": "string" } } } } }
```

```json
{ "tenant_id": "tenant-1", "agent_id": "assistant", "actors": ["user-1"], "revision": "1",
  "bindings": [ { "tool_id": "get_weather", "remote_name": "get_weather" } ] }
```

Step by step for HTTP, MCP, and CLI tools: [register a tool](docs/getting-started/register-a-tool.md).
Full walkthrough: [examples/quickstart](examples/quickstart/README.md) ·
all options: [configuration](docs/getting-started/configuration.md).

## Features

| | |
| --- | --- |
| Tool discovery | Search with per-user permissions; schemas loaded on demand. |
| HTTP and MCP | Calls existing services; credentials resolved per call, never shown to the model. |
| CLI sessions | Single-use pods with an approved image, seccomp, and hard deadlines. |
| Warm sessions | Idle pods ready per CLI tool for faster calls. |
| Large results | Big responses become a preview the model can page through or search. |
| Parallel calls | Many requests at once (up to 64 executions per replica, scaled by replicas); batches of up to 16 calls per request, each with its own result. |
| Sub-tasks | Nested tasks that can only narrow the parent's permissions and budget. |
| Web search | SearXNG or Brave search and safe page reading ([below](#web-search-and-page-reading)). |
| Pulse | Health of models, providers, MCP servers, and tools, with fallback recommendations ([Pulse](docs/features/pulse.md)). |
| GetVault | Agents use secrets from AWS Secrets Manager, Parameter Store, or Vault through single-use handles; the value goes only into an approved tool's request header, never to the model ([GetVault](docs/features/get-vault.md)). |
| Optional | Kubernetes Jobs, durable calls, CRDs, storage, corporate proxy. |

## Web search and page reading

KTO gives agents the Internet without giving them the network. Two tools,
`web_search` and `web_read`, run in their own worker pool, separate from your
private services:

- **Search** through a self-hosted [SearXNG](https://docs.searxng.org/) or the
  Brave Search API (as primary, or as an opt-in fallback when SearXNG fails).
- **Read** a page by the `source_id` returned by search, never by a URL the model
  invents. KTO fetches it, strips scripts, styles, hidden text, and trackers, and
  returns a focused plain-text excerpt (`focus` picks the relevant part).
- **Per-user policies**: allowed or blocked sites, open web or approved sites
  only, blocked content categories through your guardrail service, SafeSearch,
  and ready-made blocklists ([presets](deploy/internet-worker-pool/blocklist-presets.json))
  so nobody maintains thousands of domains by hand. Sub-agents can only narrow
  the parent's policy.
- **Safe by construction**: private, loopback, link-local, and cloud-metadata
  addresses are blocked in IPv4 and IPv6; DNS answers are pinned against
  rebinding; redirects, compressed bodies, and oversized pages are refused. Page
  requests carry no user token, cookie, or API key.
- **Bounded and cached**: limits on queries, pages, bytes, and time per user; an
  optional per-user cache that rechecks the policy on every hit.
- **Corporate proxy** support, or direct access when there is none.

Details: [Internet tools](docs/features/internet-tools.md).

## Deploy

```bash
kubectl apply -f deploy/resources.yaml
kubectl apply -k examples/kubernetes/api
```

Or install with Helm: the tool API, plus optional Internet tools, CLI
controller and durable coordinator ([chart README](charts/kubernetes-tool-orchestrator/README.md)):

```bash
helm install kto oci://registry-1.docker.io/rickdevops/kubernetes-tool-orchestrator -n kto -f my-values.yaml
```

See [installation](docs/deployment/installation.md) and
[cluster prerequisites](docs/deployment/cluster-prerequisites.md). CLI sessions
need nodes with the KTO seccomp profile; HTTP, MCP, and web tools run on any
cluster.

## Documentation

[docs/README.md](docs/README.md): configuration, integration, deployment,
security, and API reference.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Security reports: [SECURITY.md](SECURITY.md).

## License

[Apache 2.0](LICENSE) · maintained by [KTO](https://github.com/luiscorreiaOps)
