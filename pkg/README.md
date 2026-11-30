# Go packages

| Folder | Packages | What they do |
| --- | --- | --- |
| `orchestrator/` | `orchestrator` | The core: verified identity, discovery, authorization, dispatch, audit, the HTTP API and the MCP facade, and the model-facing side of every native tool. |
| `adapters/` | `adapters` | Integrations behind the core's ports: registries, identity, credentials, policies, and the HTTP, MCP and CLI executors. |
| `native-tools/` | `secrets`, `schedule`, `pulse`, `standard` | The engines of the native tools (`tool_orchestrator_*`). See [native-tools](native-tools/README.md). |
| `catalog/` | `operator`, `toolflags` | The Kubernetes tool catalog (CRDs) and tool availability flags. |
| `execution/` | `sandbox`, `workspace`, `jobdispatch`, `internet` | Where tools run: the CLI sandbox, persistent workspaces, Job dispatch claims, and the Internet tools worker. |
| `persistence/` | `storage`, `backup`, `inbox` | Private storage, catalog backups, and the encrypted journal used by durable invocations and GetSchedule. |
| `security/` | `protection`, `ratelimit`, `egress`, `jsonlimit` | Result masking, rate limits, the outbound (proxy and CA) policy, and strict bounded JSON decoding. |
| `cloud/` | `aws/awssig`, `azure/entra` | Cloud identity: AWS SigV4 signing and Microsoft Entra ID tokens from workload identity. |
