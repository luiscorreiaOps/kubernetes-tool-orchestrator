package adapters

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"golang.org/x/net/websocket"
)

// Kubernetes remotecommand v5 carries a channel byte before each binary frame.
// Only v5 is requested; no retry with an older protocol can repeat a command.
func (k *KubernetesCLI) execWorkspace(ctx context.Context, pod string, payload []byte) ([]byte, error) {
	origin, err := url.Parse(k.API)
	if err != nil || origin.Host == "" || origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" {
		return nil, fmt.Errorf("invalid workspace API")
	}
	copyURL := *origin
	endpoint := &copyURL
	endpoint.Path += "/api/v1/namespaces/" + k.Config.Namespace + "/pods/" + pod + "/exec"
	switch endpoint.Scheme {
	case "https":
		endpoint.Scheme = "wss"
	case "http":
		endpoint.Scheme = "ws"
	default:
		return nil, fmt.Errorf("unsupported workspace API")
	}
	query := endpoint.Query()
	query.Set("container", "workspace")
	query.Set("stdin", "true")
	query.Set("stdout", "true")
	query.Set("stderr", "true")
	query.Set("tty", "false")
	query.Add("command", "/workspace-runtime")
	query.Add("command", "--request")
	endpoint.RawQuery = query.Encode()
	config := &websocket.Config{Location: endpoint, Origin: origin, Version: websocket.ProtocolVersionHybi13, Header: make(http.Header)}
	config.Protocol = []string{"v5.channel.k8s.io"}
	config.Dialer = &net.Dialer{Timeout: 3 * time.Second}
	if transport, ok := k.Client.Transport.(*http.Transport); ok {
		config.TlsConfig = transport.TLSClientConfig
	}
	token, err := k.Token()
	if err != nil || strings.TrimSpace(token) == "" || strings.ContainsAny(token, "\r\n") {
		return nil, fmt.Errorf("workspace controller identity unavailable")
	}
	config.Header.Set("Authorization", "Bearer "+strings.TrimSpace(token))
	connection, err := config.DialContext(ctx)
	if err != nil {
		return nil, fmt.Errorf("workspace stream unavailable")
	}
	defer func() { _ = connection.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	connection.MaxPayloadBytes = orchestrator.MaxResultBytes + 1
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}
	if sendWorkspaceFrame(connection, append([]byte{0}, payload...)) != nil || sendWorkspaceFrame(connection, []byte{255, 0}) != nil {
		return nil, fmt.Errorf("workspace input unavailable")
	}
	var stdout []byte
	for {
		var frame []byte
		if websocket.Message.Receive(connection, &frame) != nil || len(frame) == 0 {
			return nil, fmt.Errorf("workspace result unavailable")
		}
		switch frame[0] {
		case 1:
			if len(stdout)+len(frame)-1 > orchestrator.MaxResultBytes {
				return nil, fmt.Errorf("workspace result too large")
			}
			stdout = append(stdout, frame[1:]...)
		case 2:
			// Runner diagnostics are not returned as potentially sensitive text.
			if len(frame) > 1 {
				return nil, fmt.Errorf("workspace runner failed")
			}
		case 3:
			var status struct {
				Status string `json:"status"`
			}
			if json.Unmarshal(frame[1:], &status) != nil || status.Status != "Success" {
				return nil, fmt.Errorf("workspace command failed")
			}
			return stdout, nil
		case 255:
			// Stream-close notifications may precede the final status.
		default:
			return nil, fmt.Errorf("unexpected workspace stream")
		}
	}
}

var sendWorkspaceFrame = websocket.Message.Send
