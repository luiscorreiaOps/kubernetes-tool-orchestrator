package adapters

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/execution/workspace"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"golang.org/x/net/websocket"
)

// Kubernetes remotecommand v5 carries a channel byte before each binary frame.
// Only v5 is requested; no retry with an older protocol can repeat a command.
func (k *KubernetesCLI) execWorkspace(ctx context.Context, pod string, payload []byte) ([]byte, error) {
	var stdout bytes.Buffer
	code, err := k.streamWorkspace(ctx, pod, []string{"--request"}, bytes.NewReader(payload), &stdout, orchestrator.MaxResultBytes)
	if err != nil {
		return nil, err
	}
	if code != 0 {
		return nil, fmt.Errorf("workspace command failed")
	}
	return stdout.Bytes(), nil
}

// workspaceStdinFrame is the largest stdin chunk per frame; a command request
// (at most workspace.MaxRequestBytes) always fits in one frame.
const workspaceStdinFrame = workspace.MaxRequestBytes

// streamWorkspace runs the workspace runtime with args, streams stdin to it,
// copies at most maxOut bytes of stdout to w, and returns the runtime's exit
// code from the final status frame.
func (k *KubernetesCLI) streamWorkspace(ctx context.Context, pod string, args []string, stdin io.Reader, w io.Writer, maxOut int64) (int, error) {
	connection, err := k.dialWorkspace(ctx, pod, args)
	if err != nil {
		return 0, err
	}
	defer func() { _ = connection.Close() }()
	stop := context.AfterFunc(ctx, func() { _ = connection.Close() })
	defer stop()
	connection.MaxPayloadBytes = orchestrator.MaxResultBytes + 1
	if deadline, ok := ctx.Deadline(); ok {
		_ = connection.SetDeadline(deadline)
	}
	if err = sendWorkspaceInput(connection, stdin); err != nil {
		return 0, err
	}
	var written int64
	for {
		var frame []byte
		if websocket.Message.Receive(connection, &frame) != nil || len(frame) == 0 {
			return 0, fmt.Errorf("workspace result unavailable")
		}
		switch frame[0] {
		case 1:
			if written+int64(len(frame)-1) > maxOut {
				return 0, fmt.Errorf("workspace result too large")
			}
			n, err := w.Write(frame[1:])
			if err != nil {
				return 0, fmt.Errorf("workspace output unavailable")
			}
			written += int64(n)
		case 2:
			// Runner diagnostics are not returned as potentially sensitive text.
			if len(frame) > 1 {
				return 0, fmt.Errorf("workspace runner failed")
			}
		case 3:
			return workspaceExitCode(frame[1:])
		case 255:
			// Stream-close notifications may precede the final status.
		default:
			return 0, fmt.Errorf("unexpected workspace stream")
		}
	}
}

func (k *KubernetesCLI) dialWorkspace(ctx context.Context, pod string, args []string) (*websocket.Conn, error) {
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
	for _, arg := range args {
		query.Add("command", arg)
	}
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
	return connection, nil
}

// sendWorkspaceInput streams stdin in frames and half-closes it. An input
// error (for example an upload over its declared size) aborts before the
// half-close, so the runtime never sees a clean end of a partial stream.
func sendWorkspaceInput(connection *websocket.Conn, stdin io.Reader) error {
	buffer := make([]byte, workspaceStdinFrame)
	for {
		n, err := stdin.Read(buffer)
		if n > 0 && sendWorkspaceFrame(connection, append([]byte{0}, buffer[:n]...)) != nil {
			return fmt.Errorf("workspace input unavailable")
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return &orchestrator.Error{Code: "invalid_arguments", Message: "workspace input interrupted or over its declared size"}
		}
	}
	if sendWorkspaceFrame(connection, []byte{255, 0}) != nil {
		return fmt.Errorf("workspace input unavailable")
	}
	return nil
}

// workspaceExitCode reads the remotecommand status frame: Success is 0; a
// NonZeroExitCode failure carries the code as its ExitCode cause.
func workspaceExitCode(raw []byte) (int, error) {
	var status struct {
		Status  string `json:"status"`
		Reason  string `json:"reason"`
		Details struct {
			Causes []struct {
				Reason  string `json:"reason"`
				Message string `json:"message"`
			} `json:"causes"`
		} `json:"details"`
	}
	if json.Unmarshal(raw, &status) != nil {
		return 0, fmt.Errorf("workspace command failed")
	}
	if status.Status == "Success" {
		return 0, nil
	}
	if status.Reason == "NonZeroExitCode" {
		for _, cause := range status.Details.Causes {
			if code, err := strconv.Atoi(cause.Message); cause.Reason == "ExitCode" && err == nil && code > 0 && code < 256 {
				return code, nil
			}
		}
	}
	return 0, fmt.Errorf("workspace command failed")
}

var sendWorkspaceFrame = websocket.Message.Send

// deadlinePassed reports whether ctx ended or its deadline has passed. The
// exec stream uses the same deadline on its socket, which can fail a moment
// before the context's own timer marks it done; that failure is still the
// deadline, not an interrupted stream.
func deadlinePassed(ctx context.Context) bool {
	deadline, ok := ctx.Deadline()
	return ctx.Err() != nil || (ok && !time.Now().Before(deadline))
}
