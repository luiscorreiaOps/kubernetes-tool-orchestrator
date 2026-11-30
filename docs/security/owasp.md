# Security assessment and adversarial checks

This is an engineering assessment, the control
matrix below tracks 50 concrete checks relevant to this service. The risk
references are the [application 2025](https://top10.owasp.org/2025/),
[API 2023](https://api-security.owasp.org/editions/2023/en/0x11-t10/),
[LLM 2025](https://genai.owasp.org/llm-top-10/), and
[Kubernetes 2025](https://kubernetes-top10.owasp.org/) awareness lists.
These references do not make a whole deployment compliant or vulnerability-free.

The project owns execution boundaries. Identity verification, target-side record
authorization, semantic content classification, model reasoning, cluster/runtime
patching, and cloud policy also require independently validated platform controls.
Model training, vector-store integrity, and RAG retrieval are outside this service.

| Check | Expected rejection or protection | Verification location |
| --- | --- | --- |
| C01 | Missing/invalid runtime identity cannot execute | `pkg/orchestrator/server_test.go`, `pkg/adapters/adapters_test.go` |
| C02 | A requested tenant cannot replace the verified tenant | `pkg/orchestrator/context_test.go` |
| C03 | Actor substitution cannot access another user's tools | `pkg/adapters/adapters_test.go` |
| C04 | Agent/chat headers must match verified context | `pkg/orchestrator/context_test.go` |
| C05 | Unbound individual tools cannot execute | `pkg/orchestrator/orchestrator_test.go` |
| C06 | A whole MCP server binding does not implicitly authorize all its tools | `pkg/adapters/cli_binding_test.go`, binding tests |
| C07 | Discovery exposes no route or credential reference | `pkg/orchestrator/orchestrator_test.go` |
| C08 | Schema references cannot fetch attacker-controlled documents | `pkg/orchestrator/limits_test.go`, schema tests |
| C09 | Duplicate JSON members and excessive structure are rejected | `pkg/security/jsonlimit/decode_test.go` |
| C10 | Numeric length and exponent cannot cause unbounded parsing | `pkg/orchestrator/numbers_test.go` |
| C11 | Changed definitions fail before dispatch | `pkg/orchestrator/orchestrator_test.go` |
| C12 | Revocation while queued is rechecked | `pkg/orchestrator/overload_test.go` |
| C13 | Writes need independent explicit policy | `pkg/orchestrator/policy_test.go` |
| C14 | A credential is bound to the exact selected tool | `pkg/adapters/tool_credentials_test.go` |
| C15 | Original runtime proof reaches only private integrations | `pkg/orchestrator/runtime_authorization_test.go`, adapter policy tests |
| C16 | Proxy destination and session routing are fixed by configuration | `pkg/adapters/adapters_test.go` |
| C17 | Target redirects cannot leak credentials | `pkg/adapters/adapters_test.go` |
| C18 | Connection/request/queue limits reject saturation | `pkg/orchestrator/connections_test.go`, `pkg/orchestrator/overload_test.go` |
| C19 | A slow target has a separate capacity pool | `pkg/adapters/bulkhead_test.go` |
| C20 | Partial batch failure preserves siblings and call correlation | `pkg/orchestrator/batch_test.go` |
| C21 | Child tools are the parent/child permission intersection | `pkg/orchestrator/tasks_test.go` |
| C22 | Every ancestor's current permissions still apply | `pkg/orchestrator/task_security_test.go` |
| C23 | Delegated credentials cannot fall back to broader child access | `pkg/orchestrator/task_security_test.go` |
| C24 | Depth/count/call/time/worker budgets cannot be replenished by recursion | `pkg/orchestrator/tasks_test.go` |
| C25 | A non-cooperative child cannot indefinitely block result waiting | `pkg/orchestrator/tasks_test.go`, `pkg/orchestrator/task_plan_test.go` |
| C26 | Invalid delegation edges cause no partial side effects | `pkg/orchestrator/task_plan_test.go` |
| C27 | Python HTTP results preserve task/agent/call ownership | `pkg/orchestrator/python_integration_test.go`, `pkg/orchestrator/testdata/python_runtime.py` |
| C28 | Groups organize tools without granting new bindings | `pkg/orchestrator/groups_test.go`, `pkg/adapters/groups_test.go` |
| C29 | CLI input is argv, not a shell command | `pkg/adapters/cli_test.go` |
| C30 | A registry entry cannot replace the approved CLI image | `deploy/session-admission.yaml` (exercised with server dry runs on a live cluster) |
| C31 | Session manifests omit Kubernetes/cloud identity and secret environment | `pkg/adapters/cli_test.go`, live cluster test |
| C32 | Host access, elevation, extra capabilities and extra containers are denied | `deploy/session-admission.yaml` (exercised with server dry runs on a live cluster) |
| C33 | CPU/memory/workspace/process/output limits are finite | `pkg/execution/sandbox/sandbox_test.go`, session-runtime tests and live cluster test |
| C34 | Reference image has no shell/interpreter/cloud SDK | `deploy/session-runtime.Dockerfile` (scratch image with one static binary) |
| C35 | Absolute execution leases reject late starts | `cmd/session-runtime/lease_test.go` |
| C36 | Replicas share atomic per-user CLI reservations | `pkg/adapters/cli_reservations_test.go`, live cluster test |
| C37 | UID fencing prevents cleanup/read of replacement pods | `pkg/adapters/cli_reservations_test.go` |
| C38 | Bounded reconciliation reclaims only owned expired sessions | `pkg/adapters/cli_reconciler_test.go` |
| C39 | Required guardrail failure or uncertainty denies external disclosure | `pkg/execution/internet/executor_test.go` |
| C40 | Security denial never triggers paid-provider fallback | `pkg/execution/internet/executor_test.go` |
| C41 | URL schemes, ports, credentials and ambiguous hosts are rejected | `pkg/execution/internet/network_test.go` |
| C42 | Private, reserved and metadata IPv4/IPv6 destinations are denied | `pkg/execution/internet/network_test.go` |
| C43 | DNS rebinding cannot replace a validated numeric dial destination | `pkg/execution/internet/network_test.go` |
| C44 | Page redirects/compression/types/parser budgets cannot bypass fetch limits | `pkg/execution/internet/security_test.go` |
| C45 | Signed source references reject tampering, expiry and changed execution scope | `pkg/execution/internet/executor_test.go` |
| C46 | Page cache hits still require current policy/guardrail approval | `pkg/execution/internet/executor_test.go` |
| C47 | Generic cached results are scope-isolated, current-authorized public reads only | `pkg/orchestrator/cache_security_test.go`, `pkg/orchestrator/result_cache_test.go` |
| C48 | Audit queues are bounded and cannot stall execution; payloads are excluded | `pkg/orchestrator/audit_queue_test.go`, `pkg/orchestrator/audit_test.go` |
| C49 | Catalog authors cannot manufacture target/credential permission tuples | `pkg/catalog/operator/catalog_test.go`, live cluster test |
| C50 | Invalid catalog records are quarantined; API failure expires serving state | `pkg/catalog/operator/catalog_test.go` |

## Risk coverage and remaining deployment duties

Application/API access-control risks map to C01–C07, C11–C15, and C21–C28.
Injection and unsafe-output risks map to C08–C10, C29, and C39–C47. Resource abuse
and failure-handling risks map to C18–C20, C24–C25, C33, C35–C38, and C48–C50.
These are service-specific mitigations, not a declaration that every listed risk
has been eliminated. External text remains untrusted even after classification.
It never authorizes CLI/cloud/data actions independently of original user intent.

Image provenance, license inventory, dependency/CVE scans, independent admission,
actual network enforcement, mesh routing, node isolation, Pod Security, cloud
permissions, and operator access must be checked on the deployed configuration.
The CLI controller necessarily creates/deletes workloads in its session namespace.
That privilege is intentional and cannot be removed without removing execution;
independent admission, fixed images, namespace quotas, and separate session
identities are essential compensating boundaries. A scanner reporting this
privilege must be reviewed transparently, not silently suppressed.
