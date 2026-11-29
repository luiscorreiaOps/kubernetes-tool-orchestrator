# Catalog backup, verification, and restore

`scripts/build.sh` builds `bin/catalog-admin` as a separate static executable.
It is not copied into the API/session images and is not a registered tool.
Run it under an administrative OS identity with access only to its tenant's
backup directory, input/output files, and encryption key. Backup, verify,
restore and flag commands make no network requests and need no cloud or
Kubernetes credentials; `contract-check` (below) calls the MCP server it checks.

Create a dedicated directory with 0700 permissions and a separate random 32-byte
key file with 0600 permissions. The plaintext catalog input must also be private.
Keep the key outside the backup directory and manage its recovery separately.
Use a different private directory for restored plaintext.

```json
{
  "directory": "/private/catalog-backups",
  "key_file": "/private/keys/catalog.key",
  "tenant": "tenant-a",
  "object": "catalog-2026-11-27.enc",
  "snapshot_file": "/private/input/catalog.json",
  "output_file": "/private/output/catalog-restored.json"
}
```

The input is a typed registry snapshot with `agents` and `tools`, not an entire
service configuration, chat export, or invocation journal.

```sh
bin/catalog-admin backup /private/catalog-admin.json
bin/catalog-admin verify /private/catalog-admin.json
bin/catalog-admin restore /private/catalog-admin.json
```

Success exits with status 0; failure exits with status 1 and a controlled error.
The command never prints key material or snapshot contents. Backup/restore do
not overwrite an existing output. Restore publishes a fully written, synced
0600 file using an exclusive hard link; unsupported filesystems fail instead
of silently degrading to an overwrite or partial-publication path.

An exclusive lock protects cooperating writers. The store's 32-entry limit
includes that lock, leaving at most 31 catalog objects in this command profile.
Use a dedicated volume byte quota; do not share the directory with tools or
another tenant. File and parent-directory synchronization must work on the
selected local filesystem. Unpublished temporary files left by a process crash
require bounded administrative cleanup before storage is exhausted.

Configuration is limited to 16 KiB, snapshots to 4 MiB plus structural/catalog
limits, and keys to exactly 32 bytes. The process uses a 128 MiB Go soft memory
target, at most 64 OS threads, and a 15-second operation context. These do not
replace cgroup memory/CPU/PID limits or platform handling of blocked filesystem
I/O. Apply those limits when packaging the administrative command as a Job.

After restore, review versions, bindings, revocations, and target references
before applying the snapshot through the platform's normal administrative flow.
The command never modifies a live registry, recreates a session, replays effects,
or restores runtime credentials. The supplied command uses local storage;
cloud-capability integration remains available through the separate Go library.

## Contract check before publishing a tool

Run `catalog-admin contract-check CHECK.json` in the publication pipeline
before a tool becomes selectable. It fails (non-zero exit) unless the MCP
server lists the tool with exactly the schema you are about to publish and,
when `call` is present, a test `tools/call` with the sample arguments succeeds
(no JSON-RPC error and no `isError` result).

```json
{
  "endpoint": "https://<mcp-server>/mcp",
  "tool": "report",
  "input_schema": {"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
  "credential_file": "/var/run/publisher/token",
  "credential_headers": ["Authorization"],
  "call": {"arguments": {"month": "2026-11"}}
}
```

- `input_schema` must be servable by KTO and equal (as JSON) to the listed
  `inputSchema`; the sample arguments must validate against it.
- The credential file must be private (mode 0600); it is sent like a target
  credential (`Authorization` as a bearer, other headers raw). `outbound`
  applies the same proxy/CA policy as targets.
- The listing uses the Pulse MCP probe limits (8 pages, 4 MiB, 4,096 tools).
- Only use `call` with a read-only tool or a test account: the call really runs.

The command prints `{"tool", "listed", "schema_matches", "call": "ok|skipped|failed"}`.
