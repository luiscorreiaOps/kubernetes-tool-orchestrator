# ADR 0001: Constrained CLI images and independent session admission

Status: accepted design; release validation remains required.

## Context

An executable allowlist in a controller is insufficient if a model can select an
image or if a compromised controller can create a privileged pod. A general-purpose
CLI may also execute plugins, interpreters, credential helpers, or subprocesses.

## Decision

The reference image contains one static executable with fixed built-in commands.
The controller accepts argv arrays and selects the image from operator-managed
skill configuration. Tool-call bodies cannot select pod identity or capability.

A separate Kubernetes admission policy requires an independently approved image
digest and the session security profile. The controller cannot modify that policy
or its parameters. Namespace quotas, LimitRange, Pod Security, and network policy
remain independent controls. Missing admission parameters deny pod creation.

Image review is about behavior as well as package inventory. Introducing a new
binary requires an argument and escape-path review, an image scan, provenance,
and negative tests. A minimal image does not replace a sandbox runtime for hostile
code, and ordinary containers do not establish immunity to kernel escapes.

## Consequences

The reference image cannot execute arbitrary shell commands or arbitrary code.
Adding cloud administration CLIs is a separate integration with narrow operation
permissions and a tool-account identity. CLI sessions never inherit platform
credentials. The node-seccomp admission profile is not automatically applicable
to a VM sandbox profile with different Kubernetes field requirements.

Operators must secure the ability to change namespace labels, admission policies,
approved-image parameters, service accounts, node labels, and RuntimeClasses.
Cluster administrators remain outside this application's confinement boundary.
