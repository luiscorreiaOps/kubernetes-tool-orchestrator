# ADR 0007: Explicit optional corporate egress

Status: accepted; appliance-specific acceptance remains a deployment requirement.

Use a shared bounded proxy/CA profile for fixed service/tool/storage transports,
and a stricter numeric CONNECT path for public web requests. Proxy configuration
is operator-owned and optional. Direct mode remains the default, without ambient
environment inheritance or an additional service dependency. Explicit direct
profiles can override inherited proxy configuration.

Do not use a conventional hostname CONNECT implementation for untrusted public
URLs: a second DNS lookup at the proxy could substitute a private address after
the application validated a public result. Validate all public addresses locally,
tunnel to a selected numeric address, and preserve original-host TLS verification
and SNI. Do not silently relax this boundary for a restrictive appliance.

Keep proxy authentication in a bounded mounted file and send it only in CONNECT.
Keep original runtime authorization inside verified private integration requests,
never in public fetches or proxy headers. Custom corporate CA trust is explicit;
disabling certificate verification is not an alternative. The external SearXNG
deployment configures its own outbound path and remains outside the core license
and controller authority.

Bound pending/live public connections globally, not only per hostname, so canceled
requests to many different domains cannot accumulate unlimited tunnels. Release
reservations on connection close, including failure paths. Proxy failures retain
controlled diagnostic categories; denial does not trigger paid fallback, direct
fallback, credential expansion, or a change in session ownership.
