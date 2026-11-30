# ADR 0011. Bind chat and replica identity to verified credentials

Status: implemented.

## Decision

Allow native OIDC and the registry bridge to derive chat scope from a signed
access-token claim (`chat_session_claim`, opt-in). When configured, the
requested chat must equal that claim before it is used in a workspace,
results reference, or session budget. Issuers that cannot put a chat in the
token keep the header-provided chat, scoped to the authenticated actor. Keep
agent access in the registry and on-behalf-of chat authorization in the
issuer or token exchange.

Use a dedicated mutual-TLS listener for large-result and Pulse traffic among
replicas. Require a peer certificate issued by the configured CA with the
headless Service DNS name. Revalidate the caller's bearer and the original
tool grants for each paged result. Keep the regular API listener separate.

For function-mode bridge tickets, bind the credential to the finalized arguments
and invocation ID after dispatch authorization. Consume the invocation by a
conditional write to a shared store before calling the function.

## Consequences

OIDC deployments that issue chat-scoped tokens should set `chat_session_claim`.
Multi-replica results and Pulse
need a peer CA and certificates mounted on each replica. Ticket-mode deployments
need a conditional-write store scoped to replay protection. The linked
deployment and provider contracts describe the migration for each feature.
