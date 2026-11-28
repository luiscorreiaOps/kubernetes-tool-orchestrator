# Kubernetes example: API with your existing services

`api/` is a Kustomize overlay on top of `deploy/api` for a runtime that already
has an identity service, a tool registry, and a credential broker (see the HTTP
provider contracts in [contracts](../../docs/reference/contracts.md)).

1. Build and push the image (`make images`), then set its digest in
   `api/kustomization.yaml`.
2. Point `api/config.json` at your services and tool targets. Tools and agent
   bindings live in your registry, not in this file.
3. Create the credentials Secret with the service tokens and a metrics token:

   ```bash
   kubectl -n tool-orchestrator-system create secret generic tool-orchestrator-api-credentials \
     --from-file=identity-token --from-file=registry-token \
     --from-file=credentials-token --from-file=metrics-token
   ```

4. Adjust `api/network-allow.yaml` to your namespaces, then apply:

   ```bash
   kubectl apply -f deploy/resources.yaml
   kubectl apply -k examples/kubernetes/api
   ```

For isolated CLI tools, follow [cluster prerequisites](../../docs/deployment/cluster-prerequisites.md)
and [session admission](../../docs/deployment/session-admission.md), then deploy
`deploy/cli-controller` with a `cli-controller` configuration and route CLI tools
from the API with a `toolorchestrator` target (see the
[configuration reference](../../docs/getting-started/configuration.md)).
