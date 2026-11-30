package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

const maxServiceAccountToken = 16 << 10

// vaultBackend reads one field of a KV v2 secret. It logs in with the
// Kubernetes auth method using the pod's projected service-account token and
// keeps the client token only in memory, until shortly before its TTL ends;
// a rejected read logs in again once. There is no static token option.
type vaultBackend struct {
	address   string
	namespace string
	mount     string
	role      string
	tokenFile string
	client    *client
	now       func() time.Time
	mu        sync.Mutex
	token     string
	expires   time.Time
}

func newVault(b BackendConfig, c *client) *vaultBackend {
	mount := b.KubernetesAuth.Mount
	if mount == "" {
		mount = "kubernetes"
	}
	return &vaultBackend{address: strings.TrimSuffix(b.Address, "/"), namespace: b.Namespace, mount: mount, role: b.KubernetesAuth.Role, tokenFile: b.KubernetesAuth.TokenFile, client: c, now: time.Now}
}

func (v *vaultBackend) request(ctx context.Context, method, path string, body []byte) *http.Request {
	request, _ := http.NewRequestWithContext(ctx, method, v.address+"/v1/"+path, bytes.NewReader(body))
	if v.namespace != "" {
		request.Header.Set("X-Vault-Namespace", v.namespace)
	}
	request.Header.Set("Content-Type", "application/json")
	return request
}

// serviceAccountToken reads the projected token on every login, so kubelet
// rotation applies.
func (v *vaultBackend) serviceAccountToken() (string, bool) {
	file, e := os.Open(v.tokenFile)
	if e != nil {
		return "", false
	}
	defer func() { _ = file.Close() }()
	content, e := io.ReadAll(io.LimitReader(file, maxServiceAccountToken+1))
	defer clear(content)
	token := strings.TrimSpace(string(content))
	return token, e == nil && token != "" && len(content) <= maxServiceAccountToken
}

// clientToken returns the cached token or logs in. The lock serializes
// logins so concurrent resolutions share one.
func (v *vaultBackend) clientToken(ctx context.Context) (string, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.token != "" && v.now().Before(v.expires) {
		return v.token, nil
	}
	v.token = ""
	jwt, ok := v.serviceAccountToken()
	if !ok {
		return "", orchestrator.SecretError("backend_auth_failed")
	}
	body, _ := json.Marshal(map[string]string{"role": v.role, "jwt": jwt})
	status, answer, e := v.client.do(ctx, v.request(ctx, http.MethodPost, "auth/"+v.mount+"/login", body))
	clear(body)
	defer clear(answer)
	if e != nil {
		return "", e
	}
	var login struct {
		Auth struct {
			ClientToken   string `json:"client_token"`
			LeaseDuration int64  `json:"lease_duration"`
		} `json:"auth"`
	}
	if status != http.StatusOK || json.Unmarshal(answer, &login) != nil || login.Auth.ClientToken == "" || strings.ContainsAny(login.Auth.ClientToken, "\r\n") || login.Auth.LeaseDuration <= 0 {
		return "", orchestrator.SecretError("backend_auth_failed")
	}
	// Renew before the TTL ends: at 90% of the lease.
	v.token = login.Auth.ClientToken
	v.expires = v.now().Add(time.Duration(login.Auth.LeaseDuration) * time.Second * 9 / 10)
	return v.token, nil
}

// forget drops token if it is still the cached one.
func (v *vaultBackend) forget(token string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.token == token {
		v.token = ""
	}
}

func (v *vaultBackend) read(ctx context.Context, alias AliasConfig, token string) (int, []byte, error) {
	path := alias.Mount + "/data/" + alias.Path
	if alias.Version > 0 {
		path += "?version=" + strconv.Itoa(alias.Version)
	}
	request := v.request(ctx, http.MethodGet, path, nil)
	request.Header.Set("X-Vault-Token", token)
	return v.client.do(ctx, request)
}

func (v *vaultBackend) fetch(ctx context.Context, alias AliasConfig) ([]byte, error) {
	token, e := v.clientToken(ctx)
	if e != nil {
		return nil, e
	}
	status, answer, e := v.read(ctx, alias, token)
	if e == nil && status == http.StatusForbidden {
		// The token may have been revoked before its TTL: log in once more.
		v.forget(token)
		if token, e = v.clientToken(ctx); e == nil {
			status, answer, e = v.read(ctx, alias, token)
		}
	}
	defer clear(answer)
	if e != nil {
		return nil, e
	}
	if status != http.StatusOK {
		return nil, orchestrator.SecretError("backend_rejected")
	}
	var secret struct {
		Data struct {
			Data map[string]json.RawMessage `json:"data"`
		} `json:"data"`
	}
	if json.Unmarshal(answer, &secret) != nil {
		return nil, orchestrator.SecretError("response_invalid")
	}
	var value string
	if json.Unmarshal(secret.Data.Data[alias.Field], &value) != nil {
		return nil, orchestrator.SecretError("value_type_mismatch")
	}
	return []byte(value), nil
}
