# Optional corporate proxy and certificate configuration

No proxy configuration is required. Omit `outbound` for direct connections. The
service does not infer a proxy from ambient `HTTP_PROXY`, `HTTPS_PROXY`, or
`NO_PROXY` variables; an unrelated environment setting must not silently change
the route used for credentials or public research. Existing direct profiles keep
their bounded transports and do not need a proxy service, credential, or CA file.

An operator can explicitly configure a corporate HTTP or HTTPS CONNECT proxy:

```json
{
  "outbound": {
    "proxy_url": "https://proxy.corp.example:8443",
    "authorization_file": "/var/run/tool-orchestrator/proxy-authorization",
    "ca_file": "/etc/tool-orchestrator/corporate-ca.pem",
    "bypass_hosts": ["localhost", "127.0.0.1", ".svc", ".svc.cluster.local"]
  }
}
```

The authorization and CA fields are optional. The authorization file contains
only a `Basic ...` or `Bearer ...` header value, not a URL, shell command, user
bearer, or cloud credential. Read it lazily for each new tunnel so mounted-secret
rotation does not require loading all tool credentials. Limit the proxy identity
to approved outbound access. The CA file contains public PEM certificates and is
loaded on startup; rotate it with a controlled rollout. TLS still verifies the
original destination hostname and sends its SNI. Certificate verification is
never disabled to accommodate TLS inspection.

For an HTTP proxy on an independently protected corporate network, explicitly
set `allow_plaintext_proxy: true`. The HTTPS destination remains TLS-protected,
but CONNECT metadata and proxy authentication travel over the configured proxy
transport. Prefer an HTTPS proxy when that transport must also be encrypted.
Credentials in a proxy URL are rejected rather than copied into configuration
logs or model input.

The top-level profile applies to fixed HTTP/MCP targets and private integration
ports. An individual provider's `outbound` profile or
`internet.outbound` completely overrides the inherited profile; it is not a
field-by-field merge. An explicit `{"direct": true}` profile opts a dependency
out of an inherited proxy. Contradictory direct/proxy settings fail startup.
Use `ObjectConfig.Outbound` for the separately integrated object-storage port.
Kubernetes API clients and isolated CLI sessions never inherit these proxy
credentials or settings.

## Public-web destination protection

Public research resolves the destination locally, validates every returned IP,
and issues CONNECT for a validated numeric IP on port 443. TLS checks the original
hostname inside that tunnel. Proxy-side DNS cannot replace the checked address.
Private, loopback, metadata, link-local, and reserved destinations remain denied.
Web traffic does not use the general fixed-service bypass list to evade this
boundary. No public request receives the runtime bearer or proxy authorization.

The corporate proxy must accept numeric CONNECT destinations and retain the
original hostname through TLS/SNI. A proxy requiring hostname-only CONNECT or
unsupported interactive authentication needs a reviewed corporate egress adapter;
there is no automatic insecure hostname/DNS bypass. Native authentication supports
mounted Basic/Bearer values, not an embedded NTLM/Kerberos client or an external
authentication command. These are explicit compatibility boundaries, not a claim
that every unknown appliance configuration has been tested.

Fixed service/tool/storage endpoints use their operator-approved routes and may
intentionally reach private infrastructure. Their bypass list supports exact
hosts and dot-prefixed DNS suffixes, with label-boundary matching. It is not an
unbounded wildcard/CIDR environment parser. Add the actual internal service suffixes
used by the deployment. Public content cannot change this list or choose a private
execution route. Apply independent cluster egress policy permitting only the
intended proxy and private integrations.

## Bounds and failures

Proxy URLs are limited to 2 KiB; bypass lists to 64 entries of 253 bytes; mounted
authorization to 4 KiB; corporate CA bundles to 256 KiB; CONNECT response headers
to 16 KiB. Establishment has a three-second deadline narrowed by the caller's
deadline. Ordinary request, TLS, connection, response, and execution bounds still
apply. The public transport holds a global reservation until connection close,
including pending/idle connections, with at most 32 connections shared by native
fetch and Brave in one worker.

Malformed responses, unexpected tunnel payloads, untrusted certificates, denied
destinations, missing/invalid credentials, and proxy outages fail with controlled
causes. They do not expose proxy URLs, credentials, or raw response bodies.
An authorization/security denial never triggers a paid-provider fallback.
A proxy outage never silently switches traffic to a direct route. Other explicitly
direct private dependencies retain their independent routes and capacity pools.

## Independently operated SearXNG

The orchestrator's connection to SearXNG and SearXNG's connections to search
engines are separate paths. Configure the independent service's outbound proxy
and CA policy as well. A minimal operator-owned SearXNG settings excerpt is:

```yaml
outgoing:
  request_timeout: 3.0
  max_request_timeout: 10.0
  pool_connections: 8
  retries: 0
  proxies:
    all://:
      - https://proxy.corp.example:8443
  verify: /etc/searxng/corporate-ca.pem
```

This does not install SearXNG or inject credentials into its configuration. Mount
any service-specific secrets through its own deployment, retain TLS verification,
restrict its egress, and avoid query/header/payload logging. The orchestrator has
no permission to modify that service or read its secrets. Clusters without a
proxy omit these optional settings in both deployments.

References: [Go HTTP transport](https://pkg.go.dev/net/http@go1.26.11#Transport),
[SearXNG outgoing settings](https://docs.searxng.org/admin/settings/settings_outgoing.html).
