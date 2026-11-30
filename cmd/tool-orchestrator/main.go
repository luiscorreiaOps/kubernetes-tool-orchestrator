// Command tool-orchestrator runs a KTO component (API, CLI controller, Internet
// tools, or durable coordinator) from one JSON configuration file.
//
// Project: https://github.com/luiscorreiaOps/kubernetes-tool-orchestrator
package main

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/adapters"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/catalog/operator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/native-tools/secrets"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/egress"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "golang.org/x/crypto/x509roots/fallback"
)

type providerConfig struct {
	RequireWriteApproval bool                `json:"require_write_approval,omitempty"`
	RequireDurableAudit  bool                `json:"require_durable_audit,omitempty"`
	Kind                 string              `json:"kind"`
	Endpoint             string              `json:"endpoint"`
	TokenEnv             string              `json:"token_env"`
	TokenFile            string              `json:"token_file"`
	Snapshot             adapters.Snapshot   `json:"snapshot"`
	Identities           []adapters.Identity `json:"identities"`
	Variables            map[string]string   `json:"variables"`
	Catalog              operator.Config     `json:"catalog"`
	Upstream             json.RawMessage     `json:"upstream"`
	Outbound             egress.Config       `json:"outbound,omitempty"`
	// Environment is copied from the service config; it is never read from
	// a provider block.
	Environment string `json:"-"`
	// OIDCConfig is embedded so its fields survive the outbound re-encoding.
	adapters.OIDCConfig
}

func parse(raw json.RawMessage) (providerConfig, error) {
	var p providerConfig
	e := json.Unmarshal(raw, &p)
	return p, e
}
func remote(p providerConfig) (*adapters.Remote, error) {
	var r *adapters.Remote
	var e error
	switch {
	case p.TokenFile != "" && p.TokenEnv != "":
		return nil, fmt.Errorf("choose one integration credential source")
	case p.TokenFile != "":
		r, e = adapters.NewRemoteWithCredentialFile(p.Endpoint, p.TokenFile, p.Outbound)
	default:
		r, e = adapters.NewRemoteWithEgress(p.Endpoint, p.TokenEnv, p.Outbound)
	}
	if e == nil {
		r.Environment = serviceEnvironment
	}
	return r, e
}

// serviceEnvironment is the validated service environment, set once by build
// before any provider is configured.
var serviceEnvironment string

var newCLI = adapters.NewKubernetesCLI

var newCatalogSource = operator.NewInClusterSource

var newCatalog = func(config operator.Config, upstream orchestrator.Registry) (*operator.Catalog, error) {
	source, e := newCatalogSource(config.Namespace)
	if e != nil {
		return nil, e
	}
	return operator.New(config, source, upstream)
}

func baseRegistry(p providerConfig) (orchestrator.Registry, error) {
	switch p.Kind {
	case "memory":
		return adapters.NewMemoryRegistry(p.Snapshot)
	case "http":
		return remote(p)
	default:
		return nil, fmt.Errorf("upstream registry kind must be memory or http")
	}
}

func registryProvider(p providerConfig) (orchestrator.Registry, func(context.Context), func() bool, error) {
	if p.Kind != "kubernetes" {
		registry, e := baseRegistry(p)
		return registry, nil, nil, e
	}
	upstreamConfig, e := parse(p.Upstream)
	if e != nil {
		return nil, nil, nil, e
	}
	upstream, e := baseRegistry(upstreamConfig)
	if e != nil {
		return nil, nil, nil, e
	}
	catalog, e := newCatalog(p.Catalog, upstream)
	if e != nil {
		return nil, nil, nil, e
	}
	return catalog, catalog.Run, catalog.Ready, nil
}

func combineBackground(first, second func(context.Context)) func(context.Context) {
	if first == nil {
		return second
	}
	if second == nil {
		return first
	}
	return func(ctx context.Context) {
		var group sync.WaitGroup
		group.Go(func() { first(ctx) })
		group.Go(func() { second(ctx) })
		group.Wait()
	}
}

func build(c orchestrator.ServiceConfig) (http.Handler, error) {
	// Validate before inheritance re-encodes provider fields; unknown keys must
	// not disappear and silently disable an approval/audit requirement.
	if len(c.DispatchGuard) > 0 {
		if _, e := parseDispatchGuard(c.DispatchGuard); e != nil {
			return nil, e
		}
	}
	if !orchestrator.ValidEnvironment(c.Environment) {
		return nil, fmt.Errorf("environment must be a lowercase name of up to 32 characters, for example dev, hml or prd")
	}
	serviceEnvironment = c.Environment
	warnUnknownProviderFields(c, configWarnings)
	c = inheritOutbound(c)
	exporter, e := configuredOTLP(c)
	if e != nil {
		return nil, e
	}
	audit, _ := orchestrator.NewAuditQueue(256, auditSink(auditOutput(), exporter, c.Environment, c.DatadogLogs))
	registry, catalogBackground, catalogReady, e := configuredRegistry(c.Registry, audit)
	if e != nil {
		return nil, e
	}
	auth, e := configuredAuth(c.Auth)
	if e != nil {
		return nil, e
	}
	credentials, e := configuredCredentials(c.Credentials)
	if e != nil {
		return nil, e
	}
	executor, background, e := configuredExecutor(&c, audit)
	if e != nil {
		return nil, e
	}
	policy, cacheAuthorizer, cacheOptions, e := configuredPolicies(c)
	if e != nil {
		return nil, e
	}
	dispatchGuard, e := configuredDispatchGuard(c.DispatchGuard)
	if e != nil {
		return nil, e
	}
	largeOptions, e := configuredLargeResults(c, executor)
	if e != nil {
		return nil, e
	}
	resultReveal, e := configuredResultReveal(c.ResultReveal)
	if e != nil {
		return nil, e
	}
	broker, e := configuredSecrets(c, executor, largeOptions)
	if e != nil {
		return nil, e
	}
	var secretBroker orchestrator.SecretBroker
	metricComponents := []any{executor, registry}
	if broker != nil {
		secretBroker = broker
		metricComponents = append(metricComponents, broker)
	}
	schedules, e := configuredSchedules(c, audit)
	if e != nil {
		return nil, e
	}
	if schedules.service != nil {
		metricComponents = append(metricComponents, schedules.service)
	}
	standards, e := configuredStandards(c)
	if e != nil {
		return nil, e
	}
	var standardsPort orchestrator.Standards
	if standards != nil {
		standardsPort = standards
		metricComponents = append(metricComponents, standards)
	}
	pulseRegistry, e := configuredPulse(c)
	if e != nil {
		return nil, e
	}
	limits, e := orchestrator.NewRequestLimits(c.RateLimits, nil)
	if e != nil {
		return nil, e
	}
	schemaCache, e := configuredSchemaCache(c.SchemaCache)
	if e != nil {
		return nil, e
	}
	toolFlagSource, requiredFlagTools, e := configuredToolFlags(c)
	if e != nil {
		return nil, e
	}
	if c.AuditRequiredFor != "" && c.AuditRequiredFor != "all" && (c.AuditRequiredFor != "write" || !c.AuditRequired) {
		return nil, fmt.Errorf(`audit_required_for must be "all" or "write", with audit_required`)
	}
	core, e := orchestrator.New(orchestrator.Options{ToolFlags: toolFlagSource, RequiredFlagTools: requiredFlagTools, SchemaCache: schemaCache, TraceContext: c.TraceContext != nil && c.TraceContext.Enabled, Pulse: pulseRegistry, Registry: registry, Credentials: credentials, Executor: executor, Policy: policy, DispatchGuard: dispatchGuard, CacheAuthorizer: cacheAuthorizer, ResultCache: cacheOptions, Concurrency: c.Concurrency, QueueSize: c.QueueSize, PerActorConcurrency: c.PerActorConcurrency, LargeResults: largeOptions, ResultReveal: resultReveal, Secrets: secretBroker, Schedules: schedules.backend, ScheduleAgents: schedules.agents, Standards: standardsPort, BatchParallelism: c.BatchParallelism, AuditRequired: c.AuditRequired, AuditWritesOnly: c.AuditRequiredFor == "write", RankByOutcomes: c.SearchRankByOutcomes, SessionBudget: c.SessionBudget, RevocationCheck: time.Duration(c.RevocationCheckSeconds) * time.Second, Timeout: time.Duration(c.TimeoutSeconds) * time.Second, Observer: audit})
	if e != nil {
		if closer, ok := toolFlagSource.(interface{ Close() }); ok {
			closer.Close()
		}
		return nil, e
	}
	server := &orchestrator.Server{BatchEventsEnabled: c.BatchEventsEnabled, TraceContext: c.TraceContext, Core: core, Auth: auth, Background: combineBackground(audit.Run, combineBackground(core.RunRevocation, combineBackground(catalogBackground, combineBackground(background, pulseBackground(pulseRegistry))))), Ready: catalogReady, Limits: limits}
	server.ExtraMetrics = metricWriters(metricComponents...)
	if exporter != nil {
		server.ExtraMetrics = metricWriters(append(metricComponents, exporter)...)
		server.Background = combineBackground(server.Background, exporter.Run)
	}
	attachSchedules(schedules, server)
	if e = attachServerOptions(c, server); e != nil {
		core.Close()
		return nil, e
	}
	if largeOptions != nil && largeOptions.Peers != nil {
		return configurePeerHandler(c.LargeResults, server)
	}
	return server, nil
}

// auditOutput returns where the JSON audit lines go (standard output, read
// when the service is built); tests replace it.
var auditOutput = func() io.Writer { return os.Stdout }

// newSecretBroker builds the get_vault broker; tests replace it.
var newSecretBroker = secrets.New

// configuredSecrets validates the secrets block and builds its broker. Every
// alias target must be an http or mcp target that accepts its header; any
// other kind (CLI, workspace, internet, toolorchestrator) fails startup.
func configuredSecrets(c orchestrator.ServiceConfig, executor orchestrator.Executor, large *orchestrator.LargeResultOptions) (*secrets.Broker, error) {
	if len(c.Secrets) == 0 {
		return nil, nil
	}
	proxy, ok := executor.(*adapters.ProxyExecutor)
	if c.Mode != "tool-api" || !ok {
		return nil, fmt.Errorf("secrets (get_vault) is available only in tool-api mode")
	}
	config, e := secrets.ParseConfig(c.Secrets)
	if e != nil {
		return nil, e
	}
	for name, alias := range config.Aliases {
		for _, target := range alias.Targets {
			if e = proxy.AcceptsSecretHeader(target, alias.Inject.Header); e != nil {
				return nil, fmt.Errorf("secrets.aliases[%q] target %q: %w", name, target, e)
			}
		}
	}
	options := secrets.Options{Outbound: c.Outbound}
	if large != nil {
		// With peers, a handle names its replica so another one forwards it.
		options.Self = large.Self
	}
	return newSecretBroker(config, options)
}

// auditSink writes each audit event as one JSON line and, when configured,
// hands it to the span exporter (which never blocks).
var envName = regexp.MustCompile(`^[A-Z_][A-Z0-9_]{0,63}$`)

// otlpEndpoint puts the host named by endpoint_host_env (for example the node
// IP of a Datadog Agent) into the endpoint, keeping scheme, port and path.
func otlpEndpoint(config orchestrator.OTLPConfig) (string, error) {
	if config.EndpointHostEnv == "" {
		return config.Endpoint, nil
	}
	host := os.Getenv(config.EndpointHostEnv)
	u, e := url.Parse(config.Endpoint)
	if !envName.MatchString(config.EndpointHostEnv) || host == "" || strings.ContainsAny(host, "/@:?#[] ") || e != nil {
		return "", fmt.Errorf("otlp.endpoint_host_env must name a set environment variable holding a host name or IPv4 address")
	}
	if port := u.Port(); port != "" {
		host = net.JoinHostPort(host, port)
	}
	u.Host = host
	return u.String(), nil
}

func auditSink(output io.Writer, exporter *orchestrator.OTLPExporter, environment string, datadog *orchestrator.DatadogLogsConfig) orchestrator.ObserverFunc {
	return func(event orchestrator.Event) {
		event = orchestrator.FormatAuditEvent(event, environment, datadog)
		_ = json.NewEncoder(output).Encode(event)
		if exporter != nil {
			exporter.Observe(event)
		}
	}
}

// configuredOTLP builds the optional span exporter with the outbound policy.
func configuredOTLP(c orchestrator.ServiceConfig) (*orchestrator.OTLPExporter, error) {
	if c.OTLP == nil {
		return nil, nil
	}
	client, e := adapters.OutboundClient(c.Outbound, 10*time.Second)
	if e != nil {
		return nil, e
	}
	config := *c.OTLP
	config.Environment = c.Environment
	if config.Endpoint, e = otlpEndpoint(config); e != nil {
		return nil, e
	}
	return orchestrator.NewOTLPExporter(config, client)
}

// metricWriters combines the extra metric series of components that expose
// them (the CLI controller, the Kubernetes catalog); nil when none does.
// strictUnmarshal decodes one JSON document and rejects unknown keys, so a
// misspelled setting stops startup instead of silently using a default.
func strictUnmarshal(raw []byte, out any) error {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if e := decoder.Decode(out); e != nil {
		return e
	}
	if decoder.More() {
		return fmt.Errorf("trailing data after the configuration")
	}
	return nil
}

// combineMetrics keeps the writers already set and appends another.
func combineMetrics(first, second func(io.Writer)) func(io.Writer) {
	if first == nil {
		return second
	}
	return func(w io.Writer) {
		first(w)
		second(w)
	}
}

func metricWriters(components ...any) func(io.Writer) {
	var writers []func(io.Writer)
	for _, component := range components {
		if writer, ok := component.(interface{ WriteMetrics(io.Writer) }); ok {
			writers = append(writers, writer.WriteMetrics)
		}
	}
	if len(writers) == 0 {
		return nil
	}
	return func(w io.Writer) {
		for _, write := range writers {
			write(w)
		}
	}
}

// configuredRegistry resolves the registry provider and forwards catalog
// reconciliation events to the audit queue.
func configuredRegistry(raw json.RawMessage, audit *orchestrator.AuditQueue) (orchestrator.Registry, func(context.Context), func() bool, error) {
	rp, e := parse(raw)
	if e != nil {
		return nil, nil, nil, e
	}
	registry, catalogBackground, catalogReady, e := registryProvider(rp)
	if e != nil {
		return nil, nil, nil, e
	}
	if catalog, ok := registry.(*operator.Catalog); ok {
		catalog.Observe = func(event operator.Event) {
			for _, e := range catalogAuditEvents(event, time.Now().UTC()) {
				audit.Observe(e)
			}
		}
	}
	return registry, catalogBackground, catalogReady, nil
}

func configuredAuth(raw json.RawMessage) (orchestrator.Authenticator, error) {
	ap, e := parse(raw)
	if e != nil {
		return nil, e
	}
	switch ap.Kind {
	case "oidc":
		return adapters.NewOIDCAuth(ap.OIDCConfig, ap.Outbound)
	case "env":
		return adapters.NewEnvironmentAuth(ap.Identities)
	case "http":
		return remote(ap)
	default:
		return nil, fmt.Errorf("auth kind must be oidc, env or http")
	}
}

// configuredCredentials returns nil credentials when none are configured.
func configuredCredentials(raw json.RawMessage) (orchestrator.Credentials, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	p, e := parse(raw)
	if e != nil {
		return nil, e
	}
	switch p.Kind {
	case "env":
		return adapters.EnvironmentCredentials{Variables: p.Variables}, nil
	case "http":
		return remote(p)
	case "http_invocation":
		provider, err := remote(p)
		if err != nil {
			return nil, err
		}
		return adapters.InvocationRemote{Remote: provider}, nil
	default:
		return nil, fmt.Errorf("credential kind must be env, http or http_invocation")
	}
}

// configuredExecutor builds the executor for the configured mode. The
// cli-controller mode may fill in concurrency defaults on c.
func configuredExecutor(c *orchestrator.ServiceConfig, audit *orchestrator.AuditQueue) (orchestrator.Executor, func(context.Context), error) {
	switch c.Mode {
	case "internet-tools":
		worker, e := configuredInternet(*c, audit)
		if e != nil {
			return nil, nil, e
		}
		return worker, worker.Run, nil
	case "tool-api", "durable-coordinator":
		return proxyExecutor(*c)
	case "cli-controller":
		return cliExecutor(c, audit)
	case scheduleCoordinatorMode:
		return refusingExecutor{}, nil, nil
	default:
		return nil, nil, fmt.Errorf("mode must be tool-api, durable-coordinator, cli-controller, internet-tools, or schedule-coordinator")
	}
}

func proxyExecutor(c orchestrator.ServiceConfig) (orchestrator.Executor, func(context.Context), error) {
	if c.Mode == "durable-coordinator" && len(c.DurableInbox) == 0 {
		return nil, nil, fmt.Errorf("durable coordinator requires an explicit inbox configuration")
	}
	var targets map[string]adapters.Target
	if e := strictUnmarshal(c.Targets, &targets); e != nil {
		return nil, nil, fmt.Errorf("invalid targets: %w", e)
	}
	executor, e := adapters.NewProxyExecutorWithEgress(targets, c.Outbound)
	if e != nil {
		return nil, nil, e
	}
	return executor, nil, nil
}

func cliExecutor(c *orchestrator.ServiceConfig, audit *orchestrator.AuditQueue) (orchestrator.Executor, func(context.Context), error) {
	var config adapters.CLIConfig
	if e := json.Unmarshal(c.CLI, &config); e != nil {
		return nil, nil, e
	}
	cli, e := newCLI(config)
	if e != nil {
		return nil, nil, e
	}
	if c.BatchParallelism == 0 {
		c.BatchParallelism = config.MaxPodsPerUser
	}
	// The distributed per-user session limit is max_pods_per_user; the
	// per-replica actor share defaults to it rather than concurrency/4.
	if c.PerActorConcurrency == 0 {
		c.PerActorConcurrency = min(config.MaxPodsPerUser, cmp.Or(c.Concurrency, 8))
	}
	cli.Maintenance = func(event adapters.MaintenanceEvent) {
		audit.Observe(orchestrator.Event{Component: event.Component, Timestamp: time.Now().UTC(), Outcome: event.Outcome, ResourceCount: event.Reclaimed, DurationMS: event.DurationMS})
	}
	cli.Audit = func(event adapters.CLIEvent) { audit.Observe(cliAuditEvent(event)) }
	return cli, cli.Reconcile, nil
}

// attachServerOptions wires the optional task policy, metrics token, and
// durable inbox onto the server. The caller closes the core on error.
func attachServerOptions(c orchestrator.ServiceConfig, server *orchestrator.Server) error {
	if len(c.TaskPolicy) > 0 {
		p, err := parse(c.TaskPolicy)
		if err != nil || p.Kind != "http" {
			return fmt.Errorf("task policy must use a private HTTP integration")
		}
		policies, e := remote(p)
		if e != nil {
			return e
		}
		server.TaskPolicies = policies
	}
	if c.MetricsTokenFile != "" {
		server.MetricsToken = func() string {
			b, e := readMetricsFile(c.MetricsTokenFile)
			if e != nil || len(b) > 256 {
				return ""
			}
			return strings.TrimSpace(string(b))
		}
	}
	if len(c.DurableInbox) > 0 {
		return attachInbox(c, server)
	}
	return nil
}

var listenTCP = net.Listen

func serve(ctx context.Context, address string, h http.Handler) error {
	listener, e := listenTCP("tcp", address)
	if e != nil {
		return e
	}
	return serveListener(ctx, listener, h, nil)
}

func serveListener(ctx context.Context, listener net.Listener, h http.Handler, config *tls.Config) error {
	server := &http.Server{Handler: h, TLSConfig: config, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 125 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 16 << 10}
	server.BaseContext = func(net.Listener) context.Context { return ctx }
	defer func() { _ = server.Close() }()
	done := make(chan struct{})
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		select {
		case <-ctx.Done():
			shutdown, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = server.Shutdown(shutdown)
		case <-done:
		}
	}()
	listener = orchestrator.BoundListener(listener)
	var e error
	if config == nil {
		e = server.Serve(listener)
	} else {
		e = server.ServeTLS(listener, "", "")
	}
	close(done)
	<-stopped
	if e == http.ErrServerClosed {
		return nil
	}
	return e
}

var readConfig = boundedConfigFile
var readMetricsFile = func(path string) ([]byte, error) { return boundedFile(path, 256) }

func boundedConfigFile(path string) ([]byte, error) {
	return boundedFile(path, orchestrator.MaxConfigBytes)
}
func boundedFile(path string, limit int) ([]byte, error) {
	f, e := os.Open(path)
	if e != nil {
		return nil, e
	}
	defer func() { _ = f.Close() }()
	b, e := io.ReadAll(io.LimitReader(f, int64(limit+1)))
	if e != nil {
		return nil, e
	}
	if len(b) > limit {
		return nil, fmt.Errorf("configuration file exceeds envelope")
	}
	return b, nil
}

var healthClient = &http.Client{Timeout: time.Second, Transport: &http.Transport{Proxy: nil}, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func healthcheck(ctx context.Context) error {
	req, e := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:8080/readyz", nil)
	if e != nil {
		return e
	}
	response, e := healthClient.Do(req)
	if e != nil {
		return e
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		return fmt.Errorf("service is not ready")
	}
	return nil
}

func run(ctx context.Context, args []string) error {
	if len(args) == 1 && args[0] == "--initialize-inbox" {
		return prepareInbox("/var/lib/tool-orchestrator")
	}
	if len(args) == 1 && args[0] == "--healthcheck" {
		return healthcheck(ctx)
	}
	if len(args) != 1 {
		return fmt.Errorf("usage: tool-orchestrator CONFIG.json")
	}
	b, e := readConfig(args[0])
	if e != nil {
		return e
	}
	var config orchestrator.ServiceConfig
	if e = strictUnmarshal(b, &config); e != nil {
		return fmt.Errorf("invalid service configuration: %w", e)
	}
	target, e := memoryTarget(config)
	if e != nil {
		return e
	}
	previousMemory := debug.SetMemoryLimit(target)
	defer debug.SetMemoryLimit(previousMemory)
	previousThreads := debug.SetMaxThreads(128)
	defer debug.SetMaxThreads(previousThreads)
	handler, e := build(config)
	if e != nil {
		return e
	}
	if config.Listen == "" {
		config.Listen = ":8080"
	}
	return runService(ctx, config.Listen, handler)
}

var exitProcess = os.Exit

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()
	if e := run(ctx, os.Args[1:]); e != nil {
		fmt.Fprintln(os.Stderr, "toolorchestrator startup failed:", e)
		exitProcess(1)
	}
}

func runService(ctx context.Context, address string, handler http.Handler) error {
	peer, hasPeer := handler.(*peerHandler)
	if hasPeer {
		handler = peer.Server
	}
	if server, ok := handler.(*orchestrator.Server); ok && server.Core != nil {
		defer server.Core.Close()
	}
	if server, ok := handler.(*orchestrator.Server); ok && server.Cleanup != nil {
		defer server.Cleanup()
	}
	// Background work (audit delivery above all) outlives the signal until
	// the listeners have drained their in-flight requests, so their audit
	// events are delivered instead of dropped.
	work, cancel := context.WithCancel(context.WithoutCancel(ctx))
	var background sync.WaitGroup
	if server, ok := handler.(*orchestrator.Server); ok && server.Background != nil {
		background.Add(1)
		go func() { defer background.Done(); server.Background(work) }()
	}
	var e error
	if hasPeer {
		e = peer.serve(ctx, address)
	} else {
		e = serve(ctx, address, handler)
	}
	cancel()
	background.Wait()
	return e
}

var podIP = func() string { return os.Getenv("TOOL_ORCHESTRATOR_POD_IP") }

// configuredLargeResults enables paged large results for HTTP/MCP tools. With a
// peer service, reads that reach another replica are forwarded to the owner.
func configuredLargeResults(c orchestrator.ServiceConfig, executor orchestrator.Executor) (*orchestrator.LargeResultOptions, error) {
	proxy, ok := executor.(*adapters.ProxyExecutor)
	if c.LargeResults == nil || !ok {
		return nil, nil
	}
	l := c.LargeResults
	options := &orchestrator.LargeResultOptions{InlineBytes: l.InlineBytes, MaxBytes: l.MaxBytes, PageBytes: l.PageBytes, TTL: time.Duration(l.TTLSeconds) * time.Second, TotalBytes: l.TotalBytes, ActorBytes: l.ActorBytes, Entries: l.Entries}
	if e := proxy.AllowLargeResults(cmp.Or(l.MaxBytes, 4<<20)); e != nil {
		return nil, e
	}
	if l.PeerService == "" {
		return options, nil
	}
	peers, e := adapters.NewServicePeers(l.PeerService, peerPort(l))
	if e != nil || net.ParseIP(podIP()) == nil {
		return nil, fmt.Errorf("large result peers require a valid peer service and TOOL_ORCHESTRATOR_POD_IP")
	}
	if l.PeerTLS == nil {
		return nil, fmt.Errorf("large result peers require peer_tls")
	}
	options.Self, options.Peers = net.JoinHostPort(podIP(), strconv.Itoa(peers.Port)), peers
	return options, nil
}

// catalogAuditEvents reports applied definitions and, separately, definitions
// quarantined by the catalog, so a rejected ToolDefinition is visible.
func catalogAuditEvents(event operator.Event, now time.Time) []orchestrator.Event {
	events := []orchestrator.Event{{Component: event.Component, Timestamp: now, Outcome: event.Outcome, ResourceCount: event.Definitions}}
	if event.Rejected > 0 {
		events = append(events, orchestrator.Event{Component: event.Component, Timestamp: now, Outcome: "catalog_quarantined", ResourceCount: event.Rejected})
	}
	return events
}

// configuredResultReveal parses result_reveal: the personal-data categories
// each named tool returns unmasked. Unknown categories, including any attempt
// to reveal credentials, fail startup.
func configuredResultReveal(config map[string][]string) (map[string]protection.Reveal, error) {
	if len(config) == 0 {
		return nil, nil
	}
	reveal := make(map[string]protection.Reveal, len(config))
	for tool, categories := range config {
		if strings.TrimSpace(tool) == "" || len(categories) == 0 {
			return nil, fmt.Errorf("result_reveal: each entry needs a tool ID and at least one category")
		}
		r, e := protection.ParseReveal(categories)
		if e != nil {
			return nil, fmt.Errorf("result_reveal[%q]: %w", tool, e)
		}
		reveal[tool] = r
	}
	return reveal, nil
}

// configWarnings receives startup warnings about the configuration.
var configWarnings io.Writer = os.Stderr

// warnUnknownProviderFields reports provider settings the service does not
// know, such as a misspelled "required_groups", which would otherwise be
// ignored silently. It runs on the configuration as written, before outbound
// inheritance re-encodes (and drops) unknown fields. A later release will
// reject them; for now startup continues.
func warnUnknownProviderFields(c orchestrator.ServiceConfig, w io.Writer) {
	blocks := []struct {
		name string
		raw  json.RawMessage
	}{{"registry", c.Registry}, {"auth", c.Auth}, {"credentials", c.Credentials}, {"policy", c.Policy}, {"internet_policy", c.InternetPolicy}, {"task_policy", c.TaskPolicy}}
	if p, e := parse(c.Registry); e == nil && len(p.Upstream) > 0 {
		blocks = append(blocks, struct {
			name string
			raw  json.RawMessage
		}{"registry.upstream", p.Upstream})
	}
	for _, block := range blocks {
		if len(block.raw) == 0 {
			continue
		}
		var p providerConfig
		if e := strictUnmarshal(block.raw, &p); e != nil && strings.Contains(e.Error(), "unknown field") {
			_, _ = fmt.Fprintf(w, "toolorchestrator config warning: %s: %v (ignored; this will fail startup in a future release)\n", block.name, e)
		}
	}
}
