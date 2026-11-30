# Native tools

Native tools are the tools KTO itself offers to the model. Their names start
with `tool_orchestrator_`, a namespace no catalog tool can use. Each one is
off unless its configuration block is set, and every one except discovery and
execution can be paused at runtime for maintenance with a tool flag named like
the tool ([tool flags](../../docs/features/tool-flags.md#pause-a-native-tool-for-maintenance)).

| Tool | Feature | Turned on by | Model-facing side | Engine |
| --- | --- | --- | --- | --- |
| `tool_orchestrator_search_tools`, `tool_orchestrator_execute_tool` | Discovery and execution | always on | `orchestrator/server.go` | `orchestrator` |
| `tool_orchestrator_read_result` | [Large results](../../docs/features/large-results.md) | `large_results` | `orchestrator/large_results_http.go` | `orchestrator/large_results.go` |
| `tool_orchestrator_get_vault` | [GetVault](../../docs/features/get-vault.md) | `secrets` | `orchestrator/get_vault.go` | [`secrets/`](secrets) |
| `tool_orchestrator_get_schedule` | [GetSchedule](../../docs/features/get-schedule.md) | `schedules` | `orchestrator/get_schedule.go` | [`schedule/`](schedule) |
| `tool_orchestrator_pulse` | [Pulse](../../docs/features/pulse.md) | `pulse` | `orchestrator/pulse_http.go` | [`pulse/`](pulse) |
| `tool_orchestrator_get_standard` | [GetStandard](../../docs/features/get-standard.md) | `standards` | `orchestrator/get_standard.go` | [`standard/`](standard) |

The model-facing side (tool definition, arguments, authorization and audit)
lives in the core because it uses the verified subject and the core's checks.
The engine in this folder holds what the feature needs on its own: backends
and handles for GetVault, the encrypted journal and delivery for GetSchedule,
health state and probes for Pulse, profiles, guarded content and the
validator client for GetStandard.
