# KTO documentation

## Getting started

- [Quickstart: register one HTTP tool](../examples/quickstart/README.md)
- [Register a tool](getting-started/register-a-tool.md): HTTP, MCP, and CLI; config file, your registry, or CRDs
- [Configuration reference](getting-started/configuration.md)
- [What to fill in per environment](getting-started/environment.md): configuration blocks, mounted files, environment variables and manifest placeholders
- [Runtime integration](getting-started/integration.md): verified context, meta-tools, registration and removal
- [Adopt KTO without replacing an existing runtime](getting-started/runtime-migration.md)
- Agent runtimes: [Amazon Bedrock AgentCore](getting-started/agentcore.md), [Microsoft Foundry hosted agents](getting-started/foundry.md) ([examples](../examples/agent-runtimes/README.md))
- [Tool registry bridge](../examples/registry-bridge/README.md): provider for tools, bindings and access rules kept in Amazon DynamoDB or Azure Cosmos DB, executed through an MCP gateway, AWS Lambda, or Azure Functions

## Architecture

- [Overview](architecture/overview.md)
- Architecture decision records:
  [0001 CLI images](architecture/adr/0001-constrained-cli-images.md),
  [0002 session reservations](architecture/adr/0002-session-reservations-and-deadlines.md),
  [0003 bounded delegation](architecture/adr/0003-bounded-delegation.md),
  [0004 Kubernetes catalog](architecture/adr/0004-optional-kubernetes-catalog.md),
  [0005 Internet tools](architecture/adr/0005-isolated-internet-tools.md),
  [0006 Job boundary](architecture/adr/0006-job-execution-boundary.md),
  [0007 corporate egress](architecture/adr/0007-explicit-corporate-egress.md),
  [0008 mounted credentials](architecture/adr/0008-mounted-integration-credentials.md),
  [0009 runtime compatibility profiles](architecture/adr/0009-runtime-compatibility-profiles.md),
  [0010 keep Go for schema, parser and session runtime](architecture/adr/0010-keep-go-for-schema-parser-and-session-runtime.md),
  [0011 chat and replica identity](architecture/adr/0011-bind-chat-and-replica-identity.md)

## Deployment

- [Installation](deployment/installation.md)
- [Multiple environments](deployment/environments.md)
- [OIDC identity and role mappings](deployment/oidc.md)
- [Cluster prerequisites](deployment/cluster-prerequisites.md)
- [Session admission](deployment/session-admission.md)
- [CLI image security](deployment/cli-image-security.md)
- [Job execution installation](deployment/job-execution-installation.md)
- [Corporate proxy](deployment/corporate-proxy.md)
- [Service meshes](deployment/meshes.md)

## Features

Pages marked 🛠️ describe a tool the model calls.

- [Batch results by completion and authorized prefetch](features/batch-events.md)
- 🛠️ [Large results](features/large-results.md)
- 🛠️ [Pulse: health of models, MCP servers, and tools](features/pulse.md)
- 🛠️ [GetVault: secret use without secret disclosure](features/get-vault.md)
- 🛠️ [GetSchedule: reminders, scheduled instructions and scheduled task plans](features/get-schedule.md)
- 🛠️ [GetStandard: generated code that follows the company standard](features/get-standard.md)
- [Warm CLI sessions](features/warm-sessions.md)
- [Persistent command workspaces](features/workspaces.md)
- [Tool availability flags, rollout and operator history](features/tool-flags.md)
- [Final dispatch authorization](features/dispatch-authorization.md)
- [Bounded schema compilation reuse](features/schema-compilation.md)
- 🛠️ [Internet tools](features/internet-tools.md)
- [Job execution](features/job-execution.md) and [Job dispatch library](features/job-dispatch.md)
- [Durable invocations](features/durable-invocations.md)
- [Catalog administration](features/catalog-administration.md)
- [Storage and backups](features/storage.md)

## Operations

- [Runbook](operations/runbook.md)
- [Capacity and limits](operations/capacity.md)
- [Observability](operations/observability.md)
- [Dashboards: Datadog and Grafana](operations/dashboards.md)
- [Service level objectives](operations/slo.md)
- [Trace correlation privacy profile](operations/trace-context.md)
- [Execution reports](operations/reporting.md): audit event schema and Loki/Datadog report queries
- [Alerts and image verification](operations/alerts.md)

## Security

- [Security policy](../SECURITY.md)
- [Threat model](security/threat-model.md)
- [OWASP assessment](security/owasp.md)

## Reference

- [API and integration contracts](reference/contracts.md)
- [Task plans](reference/task-plans.md)
- [Result cache](reference/cache.md)
- [Prewarming profiles](reference/prewarming.md)
- [Durable invocations](reference/durable-invocations.md)
- [Job execution](reference/job-execution.md) and [Job admission](reference/job-execution-admission.md)
- [Job dispatch](reference/job-dispatch.md)
- [Catalog administration](reference/catalog-administration.md)
