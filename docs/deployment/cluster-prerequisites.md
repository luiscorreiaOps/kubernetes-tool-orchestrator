# Cluster prerequisites

The HTTP/MCP tool API runs on any conformant Kubernetes cluster. Isolated CLI
sessions depend on node and network features that manifests alone cannot
provide. Verify each item on the target cluster before enabling CLI tools; a
missing item must keep CLI disabled rather than weaken a control.

No cluster-specific IP address, CIDR, or hostname needs to be configured. The
session diagnostic probe reads the Kubernetes API address that the kubelet
injects into every container (`KUBERNETES_SERVICE_HOST`/`PORT`), and checks two
fixed destinations that must be unreachable everywhere: the link-local cloud
metadata address `169.254.169.254` and a public Internet address `1.1.1.1:443`.

| Requirement | Used by | How to verify |
| --- | --- | --- |
| NetworkPolicy enforcement by the CNI | API/controller isolation; second layer for sessions | Session network denial does not depend on the CNI: the session seccomp profile denies `socket`, so the `network_probe` diagnostic returns `false` for every destination even when NetworkPolicy is not enforced. The API, controller, and workers rely on NetworkPolicy alone; a CNI that accepts the objects without enforcing them leaves those pods unrestricted. |
| User namespaces (`hostUsers: false`) | Session pods | Kubernetes 1.33+ with the feature enabled, Linux 6.3+ for idmapped tmpfs, and containerd 2.0+ or CRI-O 1.25+. Pods fail to start when unsupported, which is the intended closed failure. |
| Localhost seccomp profile on nodes | Session pods | Install `deploy/seccomp/tool-orchestrator-session.json` under the kubelet seccomp root (default `/var/lib/kubelet/seccomp/`) through node provisioning, then label the node `tool-orchestrator.dev/session-profile-ready=true`. Sessions schedule only on labeled nodes. |
| ValidatingAdmissionPolicy | Independent session admission | Kubernetes 1.30+ (GA). Install `deploy/session-admission.yaml` and the approved-image ConfigMap before enabling CLI. |
| Resource metrics API | HPA in `deploy/api` and `deploy/cli-controller` | `kubectl top pods` returns data. |
| Optional RuntimeClass (gVisor, Kata) | Arbitrary or generated code | Required only for skills with `user_code`. A RuntimeClass name alone does not prove the boundary exists. |

Label nodes only after the profile file exists on them. Node labels applied by
hand disappear when autoscalers replace nodes; put both the file and the label
in node provisioning (launch template user data, node class, or machine
configuration) for persistent use.

## Amazon EKS notes

- **Amazon VPC CNI**: NetworkPolicy enforcement is disabled by default. Enable it
  with the add-on configuration `{"enableNetworkPolicy": "true"}`, which starts
  the network policy agent on each node. Without it, the deny-all policies in
  this project are accepted by the API server but have no effect on the API,
  controller, and worker pods. CLI sessions remain without network access
  through the seccomp profile.
- **Instance metadata**: also set the IMDSv2 hop limit to 1 on node launch
  templates as a second layer for the metadata address.
- **Self-managed node groups or Karpenter**: distribute the seccomp profile and
  the readiness label through node user data or the node class.
- **EKS Auto Mode**: managed nodes do not accept custom files on the host, so a
  Localhost seccomp profile cannot be installed. CLI sessions stay unschedulable
  (fail closed) on Auto Mode node pools. Use the HTTP/MCP API there, and run CLI
  sessions on a separately managed node group that meets the table above.
- Pod Identity or IRSA must not be associated with the session service account.
  The admission policy rejects session pods that request any other account.

## Service meshes

Disable sidecar injection for the session namespace (the session admission
policy forbids extra containers). For the API and controller, follow
[meshes](meshes.md).
