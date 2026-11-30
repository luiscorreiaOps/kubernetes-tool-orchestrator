# Contributing

Thank you for helping. Keep the scope on tool orchestration for existing
multi-agent runtimes: routing, inference, chat storage, and agent memory stay in
the runtime. Use American English and descriptive technical names.

## Workflow

1. Open an issue describing the problem and the affected trust boundary.
2. For a behavior or security change, update the relevant document in
   `docs/reference/` and add an ADR in `docs/architecture/adr/` when a trust
   boundary changes.
3. Add tests for the expected behavior and for its rejection or failure path.
   Do not weaken a security control to make a test pass.
4. Run the checks below and open a pull request.

## Checks

```bash
make fmt-check   # gofmt
make vet         # go vet
make test        # race detector and per-package coverage
make cover       # fails unless total statement coverage is 100.0%
```

Install the hooks with `pre-commit install` (they run gofmt, go vet,
golangci-lint, and the tests). CI runs the same checks plus govulncheck and
gitleaks on every pull request.

Every package keeps 100% statement coverage. Production code uses no `unsafe`
and no CGO; release binaries are built with `CGO_ENABLED=0` (`make build`).
Changes to Kubernetes manifests, admission policies, or the session runtime
must also be exercised on a real cluster; describe the cluster version and node
runtime you used in the pull request.

## Publishing

Publication jobs use the protected GitHub environment named `release`. The
Docker Hub token must be scoped to that environment as
`DOCKERHUB_RELEASE_TOKEN`. Restrict it to protected `main` and version tags,
and require a reviewer. CI updates `latest` only from `main`. The release
workflow checks that the tagged commit belongs to `main` and runs the same
validation suite before publishing.

## Invariants

- Identity comes from a verified authenticator, never from model arguments.
- Models cannot select routes, images, namespaces, owners, or credentials.
- CLI sessions accept argv only and receive no token, cloud identity, or secrets.
- Every queue, retry, connection, deadline, and resource has a finite bound.
- Audit events and metrics never contain payloads or unbounded identifiers.
