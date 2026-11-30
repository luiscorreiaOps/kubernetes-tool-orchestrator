{{/*
The manifests of one optional component (internet worker, CLI controller,
durable coordinator), with the same pod security as the kustomize bases.
Arguments: root, component (name suffix), values (the component's values),
config (rendered config.json), automountToken, strategy, extraVolumes,
extraMounts, initContainers.
*/}}
{{- define "kto.componentSelector" -}}
app.kubernetes.io/name: {{ include "kto.name" .root }}
app.kubernetes.io/instance: {{ .root.Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "kto.component" -}}
{{- $name := include "kto.componentName" . -}}
{{- $v := .values -}}
{{- $root := .root -}}
{{- $secret := default $root.Values.credentials.existingSecret (dig "credentials" "existingSecret" "" $v) -}}
{{- $secret = required (printf "%s needs credentials.existingSecret (shared) or %s.credentials.existingSecret" .component .component) $secret -}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: {{ $name }}-config
  labels: {{- include "kto.labels" $root | nindent 4 }}
data:
  config.json: {{ .config | quote }}
---
apiVersion: v1
kind: ServiceAccount
metadata:
  name: {{ $name }}
  labels: {{- include "kto.labels" $root | nindent 4 }}
  {{- with (dig "serviceAccount" "annotations" (dict) $v) }}
  annotations: {{- toYaml . | nindent 4 }}
  {{- end }}
automountServiceAccountToken: {{ .automountToken }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $name }}
  labels: {{- include "kto.labels" $root | nindent 4 }}
spec:
  {{- if not (dig "autoscaling" "enabled" false $v) }}
  replicas: {{ default 1 $v.replicaCount }}
  {{- end }}
  revisionHistoryLimit: 2
  progressDeadlineSeconds: 180
  minReadySeconds: 5
  strategy:
    {{- if eq .strategy "Recreate" }}
    type: Recreate
    {{- else }}
    type: RollingUpdate
    rollingUpdate: {maxSurge: 1, maxUnavailable: 0}
    {{- end }}
  selector:
    matchLabels: {{- include "kto.componentSelector" . | nindent 6 }}
  template:
    metadata:
      labels:
        {{- include "kto.componentSelector" . | nindent 8 }}
        sidecar.istio.io/inject: "false"
        kuma.io/sidecar-injection: disabled
        {{- with (dig "podLabels" (dict) $v) }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      annotations:
        sidecar.istio.io/inject: "false"
        checksum/config: {{ .config | sha256sum }}
        {{- with (dig "podAnnotations" (dict) $v) }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
    spec:
      serviceAccountName: {{ $name }}
      automountServiceAccountToken: {{ .automountToken }}
      enableServiceLinks: false
      terminationGracePeriodSeconds: 15
      {{- with $root.Values.imagePullSecrets }}
      imagePullSecrets: {{- toYaml . | nindent 8 }}
      {{- end }}
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        runAsGroup: 65532
        fsGroup: 65532
        fsGroupChangePolicy: OnRootMismatch
        seccompProfile: {type: RuntimeDefault}
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          whenUnsatisfiable: ScheduleAnyway
          labelSelector:
            matchLabels: {{- include "kto.componentSelector" . | nindent 14 }}
      {{- with .initContainers }}
      initContainers: {{- . | nindent 8 }}
      {{- end }}
      containers:
        - name: {{ .component }}
          image: {{ include "kto.image" $root | quote }}
          imagePullPolicy: {{ $root.Values.image.pullPolicy }}
          args: [/etc/tool-orchestrator/config.json]
          {{- with (dig "env" (list) $v) }}
          env: {{- toYaml . | nindent 12 }}
          {{- end }}
          ports:
            - {name: http, containerPort: 8080, protocol: TCP}
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {drop: [ALL]}
          resources: {{- toYaml $v.resources | nindent 12 }}
          startupProbe:
            httpGet: {path: /healthz, port: http}
            periodSeconds: 2
            timeoutSeconds: 1
            failureThreshold: 30
          readinessProbe:
            httpGet: {path: /readyz, port: http}
            periodSeconds: 2
            timeoutSeconds: 1
            failureThreshold: 2
          livenessProbe:
            httpGet: {path: /healthz, port: http}
            periodSeconds: 10
            timeoutSeconds: 1
            failureThreshold: 3
          volumeMounts:
            - {name: config, mountPath: /etc/tool-orchestrator, readOnly: true}
            - {name: credentials, mountPath: /var/run/tool-orchestrator, readOnly: true}
            {{- with .extraMounts }}
            {{- . | nindent 12 }}
            {{- end }}
      volumes:
        - name: config
          configMap: {name: {{ $name }}-config, optional: false}
        - name: credentials
          secret:
            secretName: {{ $secret }}
            optional: false
            defaultMode: 288
        {{- with .extraVolumes }}
        {{- . | nindent 8 }}
        {{- end }}
      {{- with (dig "nodeSelector" (dict) $v) }}
      nodeSelector: {{- toYaml . | nindent 8 }}
      {{- end }}
      {{- with (dig "tolerations" (list) $v) }}
      tolerations: {{- toYaml . | nindent 8 }}
      {{- end }}
---
apiVersion: v1
kind: Service
metadata:
  name: {{ $name }}
  labels: {{- include "kto.labels" $root | nindent 4 }}
spec:
  type: ClusterIP
  selector: {{- include "kto.componentSelector" . | nindent 4 }}
  ports:
    - {name: http, port: 8080, targetPort: http, protocol: TCP}
{{- if dig "autoscaling" "enabled" false $v }}
---
apiVersion: autoscaling/v2
kind: HorizontalPodAutoscaler
metadata:
  name: {{ $name }}
  labels: {{- include "kto.labels" $root | nindent 4 }}
spec:
  scaleTargetRef: {apiVersion: apps/v1, kind: Deployment, name: {{ $name }}}
  minReplicas: {{ $v.autoscaling.minReplicas }}
  maxReplicas: {{ $v.autoscaling.maxReplicas }}
  metrics:
    - type: Resource
      resource:
        name: cpu
        target: {type: Utilization, averageUtilization: {{ $v.autoscaling.targetCPUUtilizationPercentage }}}
{{- end }}
{{- if $root.Values.networkPolicy.enabled }}
---
apiVersion: networking.k8s.io/v1
kind: NetworkPolicy
metadata:
  name: {{ $name }}
  labels: {{- include "kto.labels" $root | nindent 4 }}
spec:
  podSelector:
    matchLabels: {{- include "kto.componentSelector" . | nindent 6 }}
  policyTypes: [Ingress, Egress]
  ingress:
    {{- range .callers }}
    # This release's {{ . }} calls this component.
    - from:
        - podSelector:
            matchLabels:
              {{- if eq . "api" }}
              {{- include "kto.selectorLabels" $root | nindent 14 }}
              {{- else }}
              {{- include "kto.componentSelector" (dict "root" $root "component" .) | nindent 14 }}
              {{- end }}
      ports: [{protocol: TCP, port: 8080}]
    {{- end }}
    {{- with (dig "networkPolicy" "ingress" (list) $v) }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
  egress:
    {{- if $root.Values.networkPolicy.dns }}
    {{- include "kto.dnsEgress" $root | nindent 4 }}
    {{- end }}
    {{- if $root.Values.proxy.cidr }}
    {{- include "kto.proxyEgress" $root | nindent 4 }}
    {{- end }}
    {{- range .calls }}
    # This component calls this release's {{ . }}.
    - to:
        - podSelector:
            matchLabels: {{- include "kto.componentSelector" (dict "root" $root "component" .) | nindent 14 }}
      ports: [{protocol: TCP, port: 8080}]
    {{- end }}
    {{- with (dig "networkPolicy" "egress" (list) $v) }}
    {{- toYaml . | nindent 4 }}
    {{- end }}
{{- end }}
{{- end -}}

{{- define "kto.proxyEgress" -}}
- to:
    - ipBlock: {cidr: {{ required "proxy.port is required with proxy.cidr" .Values.proxy.cidr | quote }}}
  ports:
    - {protocol: TCP, port: {{ required "proxy.port is required with proxy.cidr" .Values.proxy.port }}}
{{- end -}}

{{- define "kto.dnsEgress" -}}
- to:
    - namespaceSelector:
        matchLabels: {kubernetes.io/metadata.name: kube-system}
      podSelector:
        matchLabels: {k8s-app: kube-dns}
  ports:
    - {protocol: UDP, port: 53}
    - {protocol: TCP, port: 53}
{{- end -}}
