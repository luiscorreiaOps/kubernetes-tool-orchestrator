# ADR 0006: Jobs require a separate dispatch boundary

Status: native externally managed CLI Jobs and a separate durable dispatch-claim
library are implemented. Live cluster validation remains required.

## Problem

A Kubernetes Job is a workload lifecycle controller, not an exactly-once dispatch
primitive. Kubernetes documents that a program can start twice even with a single
completion, parallelism of one, and a Never restart policy. A zero backoff limit
does not establish target-side idempotency or fencing.

Source: [Kubernetes Jobs](https://kubernetes.io/docs/concepts/workloads/controllers/job/).

## Decision

Keep the current CLI backend's deterministic Pod reservation and UID fencing.
An optional CLI backend may wrap that exact one-shot Pod in an externally
managed Job on Kubernetes 1.35 or newer. It creates a suspended Job, validates
its immutable external manager and API-assigned identity, activates with atomic
preconditions, and manually creates one UID-owned Pod. It never uses the built-in
Job controller for replacement execution. See the [execution contract](../../reference/job-execution.md).
Do not silently replace it with a Job or advertise Job-object counts as exact
per-user Pod counts. Do not enable Job execution by accepting an arbitrary Pod
template, image, credential, namespace, or service-account selection from a tool
or model.

The optional preparation Job runs only the fixed, identity-free health check.
Its operation tolerates repetition. It has a separate namespace budget and does
not receive user calls, credentials, workspaces, or tool results.

Before enabling ordinary retrying Jobs or independently networked workers, require an independently reviewed trusted
worker protocol that authorizes a scoped dispatch claim before executing the
operation. The target must enforce idempotency or fencing for external effects;
an uncertain execution must not be replayed automatically. Bind claims and
results to the verified tenant, actor, agent, chat, invocation, and immutable
profile revision. Count replacement pods against bounded shared capacity and
validate owner UIDs before reading any result or deleting resources.

The existing offline CLI image cannot participate in such a network protocol.
Changing its deny-all networking or injecting credentials would change the trust
boundary and requires its own implementation and isolation validation. A Job
must never become an implicit retry mechanism for a non-idempotent tool.

## Consequences

Ordinary tool calls retain the existing Pod/HTTP/MCP execution paths by default.
Automatic general placement, independently networked Job workers, and a
multi-use CLI worker pool remain pending (single-use warm session pods exist; see
[warm sessions](../../features/warm-sessions.md)). Optional CLI Jobs preserve offline isolation.
The durable invocation coordinator protects runtime retries at its own boundary;
its journal does not deduplicate execution attempts created inside a Job worker.

The optional `jobdispatch` library implements a bounded, single-writer claim
boundary with encrypted journal reuse, mandatory current authorization and
worker attestation, immutable argument/profile/Job bindings, one-time dispatch,
and crash-to-indeterminate recovery. It does not launch Jobs or supply an HTTP
worker identity protocol. See [the dispatch contract](../../reference/job-dispatch.md)
and [integration boundaries](../../features/job-dispatch.md). Its existence does not enable
networked Job worker execution or change the offline CLI's security boundary.
