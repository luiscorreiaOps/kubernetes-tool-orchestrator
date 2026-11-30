# ADR 0011. Bind chat and replica identity to verified credentials

Status: implemented.

## Decision

Derive chat scope from a signed access-token claim in native OIDC and the
registry bridge. Compare the requested chat with that claim before using it
in a workspace, results reference, or session budget. Keep agent access in the
registry and on-behalf-of chat authorization in the issuer or token exchange.

Use a dedicated mutual-TLS listener for large-result and Pulse traffic among
replicas. Require a peer certificate issued by the configured CA with the
headless Service DNS name. Revalidate the caller's bearer and the original
tool grants for each paged result. Keep the regular API listener separate.

For function-mode bridge tickets, bind the credential to the finalized arguments
and invocation ID after dispatch authorization. Consume the invocation by a
conditional write to a shared store before calling the function.

## Consequences

OIDC deployments must issue chat-scoped tokens. Multi-replica results and Pulse
need a peer CA and certificates mounted on each replica. Ticket-mode deployments
need a conditional-write store scoped to replay protection. The linked
deployment and provider contracts describe the migration for each feature.
