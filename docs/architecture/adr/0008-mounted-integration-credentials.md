# ADR 0008: Mounted credentials for private integrations

Status: implemented; production peer authentication remains platform-owned.

## Decision

Allow an operator to choose a mounted service-token file instead of an environment
variable for an existing private HTTP integration. Reject conflicting configured
sources. Read the file on each request so atomic mount updates take effect;
fail closed on missing, non-regular, permissive, oversized, or invalid contents.
Do not fall back to another credential source after failure.

Keep this token separate from runtime identity proofs and per-tool credentials.
The same existing endpoint/TLS/proxy controls apply. No model argument chooses
the file, endpoint, or credential. Kubernetes mounts and service configuration
remain trusted operator inputs. Read-only mounts and narrow namespace write
permissions protect that boundary; the application check alone does not.

## Consequences

The optional durable coordinator can authenticate private integrations without
placing service credentials in environment variables. Secret projection may
delay a rotation; revocation and overlap windows belong to the identity service.
Bounded file reads do not eliminate kernel/storage stalls. The mount must remain
an ordinary local Secret projection, not a network filesystem or executable hook.
