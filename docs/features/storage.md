# Private storage and catalog backups

The execution service does not require a database. The default catalog lives in
trusted configuration or the existing registry; the optional controller reads
namespace-scoped CRDs. Ephemeral task plans and result caches are not durable
workflow state and are not backed up. The `storage` and `backup` Go packages are
separate administrative integration ports, not model-call endpoints. The main
HTTP service does not expose backup/restore or mount a backup encryption key.

## Local storage

`storage.NewLocal(directory)` requires an existing private directory, such as
one created with mode `0700`. Root-relative filesystem operations confine reads
and writes to that directory, including symlink traversal. Object names are
bounded ASCII basenames ending in `.enc`; directories, absolute paths, and path
traversal are rejected. Files use mode `0600`. A temporary file is synced and
atomically renamed; a failed write does not publish a partial replacement.

The store permits at most 32 retained objects and 4 MiB plus 128 bytes per object.
One additional temporary object may exist during replacement. Use a dedicated
filesystem/volume byte quota of at most 160 MiB for this profile, and one writer
per directory. Application checks are not a distributed filesystem quota. A crash
may leave an unpublished `.pending-` file, which counts against admission until
an authorized administrator removes it. Do not share this directory with tools,
CLI sessions, or another tenant. A CSI volume is an operator-owned mount, not a
capability that model arguments can select.

## S3-compatible, Azure, and Google object storage

`storage.NewObject` supports `s3`, `azure`, and `gcs` using exact-object expiring
HTTPS capabilities. This includes S3-compatible services that support presigned
GET/PUT. Native Azure Blob upload uses `BlockBlob`; Google uses signed-object
GET/PUT. These are provider protocol contracts, not emulated cloud APIs or a claim
that Azure/GCS are inherently S3-compatible.

The private platform's `CapabilitySource` reuses its existing narrowly scoped cloud
permissions to mint a capability. The orchestrator does not inherit that role or
receive a long-lived cloud access key. The supplied `adapters.Remote` port calls
`/storage-capability` and requires the original verified administrative runtime
proof in addition to service authentication. Durable workspace snapshots use
`/workspace-snapshot-capability` instead, with the service credential only (see
[workspaces](workspaces.md#durable-workspaces-optional)). The request carries `scope`, `key`,
`method`, `maximum_bytes`, and `maximum_objects`. The platform must independently
authorize the actor and bind the capability to its configured tenant/prefix.

The response includes `provider`, `scope`, `key`, `method`, `url`, `expires_at`,
and `bound: true`. Provider/scope/key/method must match exactly. Expiration cannot
exceed 30 seconds. Destination hosts are an exact operator allowlist of at most
eight hosts, with HTTPS on port 443. Redirects, URL credentials, environment
proxies, inherited user authorization, and compressed responses are rejected;
an explicit `outbound` proxy and CA policy applies when configured.
Only a provider's opaque signed query reaches the approved object endpoint.
There are two concurrent object operations; a third fails at once instead of
waiting, and there is no application retry loop.

The capability issuer and storage account must enforce aggregate object count,
byte/retention quotas, prefix restrictions, encryption-at-rest policy, deletion
protection, and bounded version history. A local counter cannot enforce those
rules across cloud clients or replicas. Prefer a dedicated tool/artifact account
or project, separate from infrastructure administration. Private endpoints are
allowed only as explicit trusted storage destinations; public-web tools use a
separate network policy and cannot call this private storage port.

## Encrypted catalog recovery

`backup.New(store, key, tenant)` takes a separate 32-byte encryption key owned by
an administrative process. It encrypts a typed `adapters.Snapshot` using
AES-256-GCM with generated random nonces. Authentication binds ciphertext to its
format, tenant, and object name. Copying a blob into another tenant/object or
changing its contents fails verification. Treat encryption-key backup/rotation
as a separate operator responsibility; losing the key prevents recovery.

Before backup and after decryption, the catalog must pass normal registry limits,
schema validation, relationship checks, and tenant scoping. Encoded plaintext is
also bounded to 4 MiB. Restore rejects malformed/ambiguous JSON and unknown fields.
It returns a validated snapshot; an administrator separately reviews and applies
it. Restoring data does not automatically restore an old authorization grant,
execute a tool, replay a task, or recreate a CLI workspace.

```go
store, err := storage.NewLocal(privateDirectory)
if err != nil { return err }
defer store.Close()

catalog, err := backup.New(store, separatelyLoadedKey, tenantID)
if err != nil { return err }
defer catalog.Close()

if err := catalog.Write(ctx, "catalog.enc", snapshot); err != nil {
    return err
}
restored, err := catalog.Read(ctx, "catalog.enc")
// Review restored versions and revocations before applying the snapshot.
```

The [administrative CLI](catalog-administration.md) also supports this local
backup/verify/restore workflow. No database adapter, automatic cloud account
provisioning, volume controller, or durable audit-log backend is implied.
The application can implement `Store`/`CapabilitySource`
without changing tool contracts. Credentials, conversations, result caches,
session workspaces, and external search content are outside catalog backup.

Keep structured operational logs in the existing collector pipeline. An object
port does not make logs immutable or approved for sensitive-content storage.
Configure access, retention/deletion, and audit on that pipeline independently.
