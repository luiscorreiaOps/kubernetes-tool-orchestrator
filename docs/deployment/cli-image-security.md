# CLI image security

The reference session image starts from `scratch` and copies one statically linked
Go executable plus non-executable license notices. It has no distribution packages, shell, interpreter, package
manager, cloud SDK, SSH client, or subprocess execution path. Its built-in commands
use fixed operations; command arguments are data, never shell source. This image
is a constrained reference executor, not a general-purpose terminal.

The controller checks a skill-specific command allowlist before creating a pod.
The executable independently rejects unsupported command names. The authenticated
caller cannot supply an image, service account, namespace, mount, environment,
credential, or runtime selection in a tool call. An operator-controlled digest
identifies the image contents; a digest alone does not establish who produced it.

Production installations must additionally enforce an approved image digest or
signature policy through admission. Restrict writes to skill configuration and
admission policy to separate trusted administrators. A compromised controller
service account must not be able to bypass session admission restrictions. Do not
run a mutable tag, an arbitrary user image, or an unrestricted interpreter as a
trusted built-in skill.

Layer image restrictions with user namespaces, non-root execution, a read-only
root filesystem, all capabilities dropped, no privilege escalation, no token or
cloud identity, syscall filtering, network denial, and bounded resources. Kernel
and runtime vulnerabilities remain a separate risk. Use a reviewed sandbox kernel
or VM boundary for hostile code, and validate its actual isolation behavior.

General-purpose tools may contain escape paths even without a shell: scripting
options, plugins, command execution, configuration loading, credential helpers,
or arbitrary output paths. Review each tool and its allowed arguments before
adding it. Avoid passing free-form flags to a privileged CLI. Cloud operations
should use a separate narrowly scoped broker and a tool-account identity, with
operation-specific authorization; never inject the platform's role into sessions.

Release evidence must include image filesystem inventory, static binary build
settings, an SBOM, an updated all-severity vulnerability scan, image provenance,
and live negative tests. A clean scan is time-bound evidence, not a guarantee
against unknown vulnerabilities.
