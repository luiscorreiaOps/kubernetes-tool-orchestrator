{{/*
Each component's config.json is built in layers, later layers winning:
  1. what the chart derives (mode, namespaces, wiring between components);
  2. common.config, shared by every component (auth, registry, outbound...);
  3. the component's own `config` value.
So a rule shared by all components is written once in common.config, and a
component only lists what is specific to it.
*/}}

{{- define "kto.componentName" -}}
{{- printf "%s-%s" (include "kto.fullname" .root) .component | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "kto.componentURL" -}}
{{- printf "http://%s.%s.svc:8080/v1/execute" (include "kto.componentName" .) .root.Release.Namespace -}}
{{- end -}}

{{/* The `proxy` value as the outbound policy every component uses. */}}
{{- define "kto.outbound" -}}
{{- $p := .Values.proxy -}}
{{- $o := dict -}}
{{- if $p.url -}}
{{- $_ := set $o "proxy_url" $p.url -}}
{{- if hasPrefix "http://" $p.url -}}{{- $_ := set $o "allow_plaintext_proxy" true -}}{{- end -}}
{{- end -}}
{{- with $p.caFile -}}{{- $_ := set $o "ca_file" . -}}{{- end -}}
{{- with $p.authorizationFile -}}{{- $_ := set $o "authorization_file" . -}}{{- end -}}
{{- with $p.bypassHosts -}}{{- $_ := set $o "bypass_hosts" . -}}{{- end -}}
{{- toJson $o -}}
{{- end -}}

{{- define "kto.layered" -}}
{{- $out := deepCopy .derived -}}
{{- $outbound := fromJson (include "kto.outbound" .root) -}}
{{- if $outbound -}}{{- $out = mergeOverwrite (dict "outbound" $outbound) $out -}}{{- end -}}
{{- with .root.Values.environment -}}{{- $out = mergeOverwrite (dict "environment" .) $out -}}{{- end -}}
{{- $out = mergeOverwrite $out (deepCopy (default (dict) .root.Values.common.config)) -}}
{{- $out = mergeOverwrite $out (deepCopy (default (dict) .own)) -}}
{{- toJson $out -}}
{{- end -}}

{{/* The API: tool-api, plus a target for every enabled component it routes to. */}}
{{- define "kto.apiConfig" -}}
{{- $targets := dict -}}
{{- if .Values.internet.enabled -}}
{{- $_ := set $targets "internet" (dict "kind" "toolorchestrator" "url" (include "kto.componentURL" (dict "root" . "component" "internet")) "forward_runtime_authorization" true) -}}
{{- end -}}
{{- if .Values.cli.enabled -}}
{{- $_ := set $targets "cli" (dict "kind" "toolorchestrator" "url" (include "kto.componentURL" (dict "root" . "component" "cli-controller")) "forward_runtime_authorization" true) -}}
{{- end -}}
{{- $derived := dict "mode" "tool-api" -}}
{{- if $targets -}}{{- $_ := set $derived "targets" $targets -}}{{- end -}}
{{- if .Values.standards.enabled -}}
{{- $profiles := .Values.standards.profiles -}}
{{- if not $profiles -}}{{- fail "standards.profiles is required: at least one profile (see docs/features/get-standard.md)" -}}{{- end -}}
{{- $_ := set $derived "standards" (dict "validator_url" (printf "http://%s.%s.svc:8080" (include "kto.componentName" (dict "root" . "component" "standards")) .Release.Namespace) "service_token_file" "/var/run/kto-standards/token" "profiles" $profiles) -}}
{{- end -}}
{{- if .Values.schedules.enabled -}}
{{- $s := dict "coordinator_url" (printf "http://%s.%s.svc:8080" (include "kto.componentName" (dict "root" . "component" "schedule")) .Release.Namespace) "service_token_file" "/var/run/kto-schedule/token" -}}
{{- with .Values.schedules.allowedAgents -}}{{- $_ := set $s "allowed_agents" . -}}{{- end -}}
{{- $_ := set $derived "schedules" $s -}}
{{- end -}}
{{- /* A command can take longer than the 5-second default call deadline. */ -}}
{{- if .Values.cli.enabled -}}{{- $_ := set $derived "timeout_seconds" 60 -}}{{- end -}}
{{- $api := include "kto.layered" (dict "root" . "derived" $derived "own" .Values.config) -}}
{{- /* An existingConfigMap carries its own registry (kind kubernetes). */ -}}
{{- if and .Values.catalog.enabled (not .Values.existingConfigMap) -}}
{{- $c := fromJson $api -}}
{{- $_ := set $c "registry" (fromJson (include "kto.catalogRegistry" (dict "root" . "registry" (default (dict) $c.registry)))) -}}
{{- $api = toJson $c -}}
{{- end -}}
{{- $api -}}
{{- end -}}

{{/*
With catalog.enabled the API's registry becomes kind kubernetes over the
configured registry (its upstream). A registry already of kind kubernetes is
kept, and must name the namespace the chart grants access to.
*/}}
{{- define "kto.catalogRegistry" -}}
{{- $c := .root.Values.catalog -}}
{{- $ns := required "catalog.namespace is required with catalog.enabled" $c.namespace -}}
{{- $r := .registry -}}
{{- if eq (toString (index $r "kind")) "kubernetes" -}}
{{- $configured := dig "catalog" "namespace" "" $r -}}
{{- if ne $configured $ns -}}
{{- fail (printf "registry.catalog.namespace (%q) must equal catalog.namespace (%q): the chart grants the API access to catalog.namespace only" $configured $ns) -}}
{{- end -}}
{{- toJson $r -}}
{{- else -}}
{{- if not (index $r "kind") -}}
{{- fail "catalog.enabled requires a registry in common.config or config: it becomes the catalog's upstream (agent bindings)" -}}
{{- end -}}
{{- $catalog := dict "namespace" $ns "tenant_id" (required "catalog.tenantId is required with catalog.enabled" $c.tenantId) "refresh_seconds" (int $c.refreshSeconds) "fetch_timeout_seconds" (int $c.fetchTimeoutSeconds) -}}
{{- toJson (dict "kind" "kubernetes" "catalog" $catalog "upstream" $r) -}}
{{- end -}}
{{- end -}}

{{- define "kto.internetConfig" -}}
{{- $internet := dict "enabled" true "concurrency" 4 -}}
{{- with .Values.internet.blockedDomains -}}{{- $_ := set $internet "protected_domains" . -}}{{- end -}}
{{- include "kto.layered" (dict "root" . "derived" (dict "mode" "internet-tools" "internet" $internet) "own" .Values.internet.config) -}}
{{- end -}}

{{/* The CLI controller: one-command session pods or chat workspaces. */}}
{{- define "kto.cliConfig" -}}
{{- $c := .Values.cli -}}
{{- $cli := dict "seccomp_profile" $c.session.seccompProfile -}}
{{- if eq $c.backend "workspace" -}}
{{- $w := $c.workspace -}}
{{- $cli = dict "execution_backend" "workspace" "namespace" "tool-orchestrator-workspaces" "service_account" "tool-orchestrator-workspace-sa" "runtime_class" (required "cli.workspace.runtimeClass is required: a reviewed sandbox RuntimeClass" $w.runtimeClass) -}}
{{- $ws := dict "idle_seconds" $w.idleSeconds "lifetime_seconds" $w.lifetimeSeconds "user_namespaces" $w.userNamespaces -}}
{{- with include "kto.workspaceProxy" . -}}{{- $_ := set $ws "proxy_url" . -}}{{- end -}}
{{- if $w.caFile -}}{{- $_ := set $ws "ca_file" $w.caFile -}}{{- end -}}
{{- if ne $w.storage "memory" -}}{{- $_ := set $ws "storage" $w.storage -}}{{- end -}}
{{- $_ := set $cli "workspace" $ws -}}
{{- else -}}
{{- $_ := set $cli "namespace" "tool-orchestrator-sessions" -}}
{{- $_ := set $cli "service_account" "tool-orchestrator-session-sa" -}}
{{- if $c.session.runtimeClass -}}{{- $_ := set $cli "runtime_class" $c.session.runtimeClass -}}{{- end -}}
{{- end -}}
{{- $_ := set $cli "max_pods_per_user" 2 -}}
{{- include "kto.layered" (dict "root" . "derived" (dict "mode" "cli-controller" "cli" $cli) "own" $c.config) -}}
{{- end -}}

{{/* The proxy workspace commands use: cli.workspace.proxyURL, else proxy.url. */}}
{{- define "kto.workspaceProxy" -}}
{{- default .Values.proxy.url .Values.cli.workspace.proxyURL -}}
{{- end -}}

{{/* The durable coordinator executes on the same targets as the API. */}}
{{- define "kto.durableConfig" -}}
{{- $api := fromJson (include "kto.apiConfig" .) -}}
{{- $derived := dict "mode" "durable-coordinator" "durable_inbox" (dict "directory" "/var/lib/tool-orchestrator/inbox" "key_file" "/var/run/tool-orchestrator/inbox/inbox.key" "capacity" 1024 "retention_seconds" 300) -}}
{{- if $api.targets -}}{{- $_ := set $derived "targets" $api.targets -}}{{- end -}}
{{- if .Values.cli.enabled -}}{{- $_ := set $derived "timeout_seconds" 60 -}}{{- end -}}
{{- include "kto.layered" (dict "root" . "derived" $derived "own" .Values.durable.config) -}}
{{- end -}}

{{/* The GetSchedule coordinator: the journal in the private directory the
init container prepares, credentials from the mounted Secret. */}}
{{- define "kto.scheduleConfig" -}}
{{- $s := .Values.schedules -}}
{{- $hub := dict "url" (required "schedules.hub.url is required: the agent-runtime endpoint that receives scheduled events" $s.hub.url) "key_file" "/var/run/kto-schedule/hub.key" -}}
{{- if $s.hub.allowHTTP -}}{{- $_ := set $hub "allow_http" true -}}{{- end -}}
{{- $block := dict "service_token_file" "/var/run/kto-schedule/token" "directory" "/var/lib/tool-orchestrator/inbox" "key_file" "/var/run/kto-schedule/journal.key" "hub" $hub "timezone" $s.timezone -}}
{{- with $s.allowedAgents -}}{{- $_ := set $block "allowed_agents" . -}}{{- end -}}
{{- include "kto.layered" (dict "root" . "derived" (dict "mode" "schedule-coordinator" "schedules" $block) "own" $s.config) -}}
{{- end -}}

{{/* Default port for direct HTTPS between API replicas. */}}
{{- define "kto.peerPort" -}}
{{- default 8443 (dig "large_results" "peer_port" 8443 (fromJson (include "kto.apiConfig" .))) | int -}}
{{- end -}}
