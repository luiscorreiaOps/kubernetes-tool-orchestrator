# Threat model

## Assets and adversaries

Protect tenant isolation, agent/tool authorization, chat ownership, credentials,
target records, cluster/node access, execution budgets, and audit integrity.
Assume hostile model arguments and tool results, prompt injection, malicious
authenticated users, compromised downstream tools, concurrent revocation, and
resource-exhaustion attempts. A compromised controller is separately constrained
by namespace RBAC, session admission, network denial, and workload limits.

The identity provider, registry authoring service, admission administrators,
cluster control plane, node kernel/runtime, and approved image supply chain are
trusted boundaries. An attacker controlling those boundaries can invalidate
application guarantees. RuntimeClass names, prompts, or a clean image scan do not
establish trust by themselves.

| Attack | Application control | Independent boundary / remaining work |
| --- | --- | --- |
| Model supplies another owner | Strict call schema; server-authenticated Subject | Identity provider verifies actual agent/session ownership |
| Tool discovered for another agent | Scoped bindings and individual remote-tool checks | Target applies row/document authorization |
| Registry changes while queued | Recheck revision and tool version | Already dispatched work needs target revocation/cancellation |
| Prompt injection requests a write | Explicit effect classification and platform Policy | Runtime approval and target-side permissions |
| Caller supplies an SSRF route | Fixed operator-owned target allowlist | Restrict egress, DNS, mesh identity, and target redirects |
| Shell metacharacters or executable injection | Argv array; skill allowlist; one-executable reference image | Review every added binary and its argument escape paths |
| Controller creates an unauthorized pod | Independent approved-image and session admission policy | Restrict admission/parameter/namespace-label administrators |
| Session reaches node or cloud | User namespace, dropped capabilities, syscall filter, no identity | Patched kernel/runtime; reviewed VM boundary for hostile code |
| Session abuses resources | Atomic user slots, deadlines, cgroups, workspace and output bounds | Namespace/node/replica/billing ceilings and fairness policy |
| Crash leaves a downstream session | Independent cleanup when the process survives | Downstream MCP session cap and expiration are mandatory |
| Crash leaves a session pod object | Pod deadline; caller-independent cleanup | Authorized orphan reconciliation and cleanup monitoring |
| Sensitive output reaches model/logs | Field/pattern/literal masking (also JSON inside strings, on inline, paged and streamed results); per-tool `result_reveal` of personal-data categories only, never credentials; bounded result; payload-free logs | Classification, target filtering, collector/audit configuration |
| Target credential stored in config | Workload identity for `aws_sigv4` and `azure_entra` (federated token as client assertion); no static key or secret read | Scope the IAM role / Entra app registration to the targets' resources only |
| On-behalf-of token used beyond the user | User bearer sent only to the identity platform; tokens cached per user token and scope, never shared | Entra consent and conditional access; the target enforces the user's permissions |
| Dependency or image compromise | Pinned toolchain/digests, checksums, scans and release evidence | Review provenance/signatures, signing identities, and updates |

## Scope limits

The service does not sandbox the foundation model, validate every factual answer,
secure a third-party database, solve RAG document authorization, or prevent every
possible PII disclosure through arbitrary encodings. It does not replace the
runtime's agent-loop budget or its policy for handling untrusted tool results.

The reference image intentionally supports fixed built-in operations instead of
a general-purpose terminal. A new tool that loads plugins, invokes external
commands, reads arbitrary configuration, or accesses cloud credentials changes
this threat model and requires a new review and negative tests.

An application cannot prove the absence of unknown kernel/runtime escapes or
future vulnerabilities. Record the exact revision, image digest, environment,
scanner database, verified controls, and untested integrations. Security claims
must remain narrower than the evidence.
