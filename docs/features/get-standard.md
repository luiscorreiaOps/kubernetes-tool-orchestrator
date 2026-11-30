# GetStandard: generated code that follows the company standard

<sub>🛠️ Model tool · <code>tool_orchestrator_get_standard</code> · native, on when <code>standards</code> is configured</sub>

Agents generate HTML, React components, CSS, scripts. Prompts and examples
(for example from a code RAG) make the right format more likely, but they do
not guarantee it. GetStandard turns the standard into **rules a program
checks**, the same way every time:

- The agent calls `tool_orchestrator_get_standard` with a **profile** (for
  example `frontend-react`) and the files it generated. It gets every
  violation with file, line, rule and message, fixes them, and checks again.
- A profile in **enforce** mode also guards the tools that take generated
  content out, for example writing a file or opening a pull request. KTO
  checks their content right before dispatch and refuses the call while it
  violates the profile, so a model that forgot to check cannot deliver
  non-conforming code.

The checks run in an isolated **validator service** with the tools your teams
already use. The operator owns the rules; the model only names a profile its
agent may use.

| Check | Files | What it covers |
| --- | --- | --- |
| `eslint` | `.js .jsx .mjs .cjs .ts .tsx` | JavaScript and TypeScript rules, framework plugins (React, hooks…) |
| `prettier` | code, styles, HTML, JSON, Markdown, YAML | Formatting |
| `html-validate` | `.html .htm` | HTML validity and conventions (inline styles, SRI…) |
| `stylelint` | `.css .scss .less` | CSS conventions |
| `semgrep` | every file | The company's own patterns: "use `<Button>` from the design system", "call APIs through `apiClient`", forbidden imports… |

A prompt or a RAG still helps the model write the right thing the first time;
GetStandard is what proves it. Rules that need judgment (naming, architecture)
are better left to a reviewer sub-agent in a [task plan](../reference/task-plans.md):
GetStandard covers what can be decided by a rule.

GetStandard is optional. Without a `standards` block nothing changes: no tool,
no route, no check before any tool.

To pause GetStandard for maintenance without a restart, use a [tool flag](tool-flags.md#pause-a-native-tool-for-maintenance) named like the tool.

## How it works

```mermaid
sequenceDiagram
    participant A as Agent
    participant K as KTO
    participant V as Validator (no network)
    A->>K: tool_orchestrator_get_standard {profile, files}
    K->>K: verified agent may use the profile, files bounded
    K->>V: profile, its checks, files (service token)
    V->>V: write files to a private temp dir, run each check with the profile rules
    V-->>K: violations
    K-->>A: passed, violations (file, line, rule, message)
    A->>K: execute repo.write_file {path, content}
    K->>K: authorization, policy, then the enforced profile of this tool
    K->>V: the content of the call
    V-->>K: violations
    K-->>A: refused with the violations to fix (nothing was written)
```

## The tool

`tool_orchestrator_get_standard` takes `profile` and `files` (1–50 files of at
most 128 KiB each and 192 KiB together; relative paths without `..`). The path
only decides which checks apply, by extension; nothing is written anywhere.

```json
{"ok": true, "profile": "frontend-react", "mode": "enforce", "passed": false,
 "checks": ["eslint", "prettier", "semgrep"],
 "violations": [
   {"file": "src/Login.tsx", "line": 12, "column": 7, "check": "semgrep", "rule": "use-design-system-button",
    "severity": "error", "message": "Use the design system <Button> from @company/ui instead of a raw <button>."},
   {"file": "src/Login.tsx", "line": 3, "column": 1, "check": "eslint", "rule": "no-var",
    "severity": "error", "message": "Unexpected var, use let or const instead."}]}
```

`passed` is false while there is any `error`; `warning` and `info` findings are
reported without failing. At most 200 violations are returned (`truncated`).
A profile the agent may not use is answered with `unknown_profile` and the
list of profiles it may use.

## Enforced profiles

```json
"standards": {
  "validator_url": "http://tool-orchestrator-standards.tool-orchestrator-system.svc:8080",
  "service_token_file": "/var/run/kto-standards/token",
  "profiles": {
    "frontend-react": {
      "description": "React and TypeScript front end",
      "checks": ["eslint", "prettier", "semgrep"],
      "mode": "enforce",
      "agents": ["frontend-assistant"],
      "enforce": [
        {"tool_id": "repo.write_file", "path_pointer": "/path", "content_pointer": "/content"},
        {"tool_id": "repo.open_pull_request", "files_pointer": "/changes"}
      ]
    },
    "html-email": {"checks": ["html-validate", "prettier"]}
  }
}
```

| Field | Description |
| --- | --- |
| `validator_url` | Base URL of the validator Service. |
| `service_token_file` | 32–4096 byte token the validator requires (`X-KTO-Standard-Token`); re-read on every call. |
| `profiles.<name>` | 1–32 profiles, lowercase names with dashes. |
| `checks` | The checks of the profile, from the table above. Their rules are the profile's folder in the validator. |
| `mode` | `advise` (default: the tool only reports) or `enforce` (also guards the tools in `enforce`). |
| `agents` | Optional: the only product agents that may use the profile with the tool. Enforcement applies to every caller of a guarded tool. |
| `enforce` | Tools guarded by this profile and where their content is, as RFC 6901 JSON pointers into the call arguments: `path_pointer` and `content_pointer` for one file, or `files_pointer` to an array of `{path, content}`. A tool is guarded by one profile at most. |

The check of a guarded call runs after authorization and policy, right before
dispatch. It refuses the call (`forbidden`, reason `standard_violation`) when:

- the content has an `error` violation: the message lists up to 10 of them
  with file, line, check, rule and message, and points to the tool for the
  full list;
- the content is not where the pointers say, or the files are invalid;
- the validator cannot answer (`unavailable`): unchecked content is never let
  through.

## Security and isolation

- The model chooses neither the rules nor the checks: only a profile its agent
  may use. The rules live in the validator image or in a mounted volume owned
  by the operator.
- The validator writes the files to a fresh private temporary directory, runs
  each tool without a shell, with a minimal environment (no credentials) and a
  timeout per check (default 30 s), and removes the directory. It never runs
  the files, and returns findings, never content. Run it without egress
  (NetworkPolicy), as non-root with a read-only root filesystem and an
  `emptyDir` at `/tmp`. It serves HTTPS when given a certificate
  (`STANDARDS_TLS_CERT_FILE`, `STANDARDS_TLS_KEY_FILE`); without one, use it
  only inside the cluster, where only the API reaches it, or behind a mesh
  with mTLS.
- Answers are checked: a finding must name a file that was sent and a check
  of the profile; messages are cut at 512 bytes.
- A requested check whose rules file is missing makes the validator answer
  500, so a misconfigured profile blocks guarded calls instead of passing them.
- Audit events (`get_standard`, operation `check` or `enforce`, the profile as
  `resource`, outcome `passed`, `violations`, `refused` or an error code, the
  number of violations) never carry file content.

## Observability

| Signal | What |
| --- | --- |
| Audit | `get_standard` events, above, with `environment` |
| Spans (OTLP) | `kto.get_standard.check` and `kto.get_standard.enforce`, with `kto.profile` and `kto.violations` |
| Metrics | `tool_orchestrator_standard_checks_total{operation="check|enforce",result="passed|violations|refused|error"}` |
| Pulse | resource `target:get-standard`: one sample per validator call (`tool_orchestrator_pulse` shows whether checks work) |
| Alert | `ToolOrchestratorStandardValidatorErrors` |

## The validator

[`examples/standards-validator`](../../examples/standards-validator/README.md)
holds the service (Python standard library), the image (`Dockerfile` with
pinned ESLint, typescript-eslint, React plugins, Prettier, html-validate,
stylelint and Semgrep) and an example `frontend-react` profile. Each profile
is a folder named like the profile with one rules file per check:
`eslint.config.mjs`, `.prettierrc.json`, `.htmlvalidate.json`,
`.stylelintrc.json`, `semgrep.yml`. Build the image with your rules (or mount
them at `/etc/kto-standards`) and publish it to your registry.
