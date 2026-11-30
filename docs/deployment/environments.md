# Multiple environments

Run one KTO installation per environment. Each installation has its own Helm
release (or kustomize overlay), configuration, catalog, credentials, secret
backends and limits; nothing is shared between them: identities, GetVault
handles, large results, caches and rate limits are all per installation.

| Environment | Typical setup |
| --- | --- |
| `dev`, `hml` | One installation in the non-production cluster. Separate them with their own releases, or with tenants (`tenant_id`) in one release when sharing capacity is acceptable. |
| `prd` | Its own installation, ideally in its own cluster and cloud account, with its own registry, secrets and audit destination. |

## Name the environment

```yaml
# Helm values of the production release
environment: prd
```

or `"environment": "prd"` in `config.json`. The value is a lowercase name of
up to 32 characters (`dev`, `hml`, `prd`, `dev-2`...). With it:

- every audit event of every component carries `"environment": "prd"`, so
  events from several environments sent to one log destination stay apart;
- spans carry the OTLP resource attribute `deployment.environment.name`;
- every request to the registry and the other HTTP integrations (identity,
  credentials, policy, dispatch guard, tool flags) carries
  `X-KTO-Environment: prd`.

Without `environment`, none of these change.

## One catalog per environment

Point each installation at the catalog of its environment:

- **Kubernetes catalog:** each cluster has its own ToolDefinitions.
- **Config file:** each release has its own `registry.snapshot`.
- **Your registry:** give each installation its own registry endpoint, or use
  one registry that selects the catalog from `X-KTO-Environment`. The header
  comes from the operator's configuration, never from a caller, and is sent
  together with the service credential; still give each environment its own
  service credential so a non-production KTO can never read the production
  catalog.

[Tool flags](../features/tool-flags.md) have their own `environment` selector
for gradual rollouts inside one installation; set it to the same name.
