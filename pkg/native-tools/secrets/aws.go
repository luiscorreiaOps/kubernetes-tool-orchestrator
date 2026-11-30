package secrets

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/cloud/aws/awssig"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
)

// awsEnvironment is where workload identity is read; tests replace it.
var awsEnvironment = awssig.Environment{}

// awsBackend reads one value with GetSecretValue (Secrets Manager) or
// GetParameter WithDecryption (Parameter Store), signed with SigV4 using the
// pod's workload identity (IRSA or EKS Pod Identity). No other action exists.
type awsBackend struct {
	kind        string
	region      string
	service     string
	endpoint    string
	client      *client
	credentials *awssig.Provider
	now         func() time.Time
}

func newAWS(b BackendConfig, c *client) (*awsBackend, error) {
	service := "secretsmanager"
	if b.Kind == KindParameterStore {
		service = "ssm"
	}
	provider, e := awssig.FromEnvironment(c.http, b.Region, awsEnvironment)
	if e != nil {
		return nil, e
	}
	endpoint := b.Endpoint
	if endpoint == "" {
		endpoint = "https://" + service + "." + b.Region + ".amazonaws.com/"
	}
	if !strings.HasSuffix(endpoint, "/") {
		endpoint += "/"
	}
	return &awsBackend{kind: b.Kind, region: b.Region, service: service, endpoint: endpoint, client: c, credentials: provider, now: time.Now}, nil
}

// call sends one signed JSON 1.1 action and decodes its answer into output.
func (a *awsBackend) call(ctx context.Context, action string, input, output any) error {
	body, _ := json.Marshal(input)
	request, _ := http.NewRequestWithContext(ctx, http.MethodPost, a.endpoint, bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/x-amz-json-1.1")
	request.Header.Set("X-Amz-Target", action)
	credentials, e := a.credentials.Retrieve(ctx)
	if e != nil {
		return orchestrator.SecretError("backend_auth_failed")
	}
	_ = awssig.Sign(request, body, credentials, a.region, a.service, a.now())
	status, answer, e := a.client.do(ctx, request)
	defer clear(answer)
	if e != nil {
		return e
	}
	if status != http.StatusOK {
		return orchestrator.SecretError("backend_rejected")
	}
	if json.Unmarshal(answer, output) != nil {
		return orchestrator.SecretError("response_invalid")
	}
	return nil
}

func (a *awsBackend) fetch(ctx context.Context, alias AliasConfig) ([]byte, error) {
	if a.kind == KindParameterStore {
		return a.parameter(ctx, alias)
	}
	return a.secret(ctx, alias)
}

func (a *awsBackend) secret(ctx context.Context, alias AliasConfig) ([]byte, error) {
	input := map[string]string{"SecretId": alias.SecretID}
	if alias.VersionStage != "" {
		input["VersionStage"] = alias.VersionStage
	}
	if alias.VersionID != "" {
		input["VersionId"] = alias.VersionID
	}
	var output struct {
		SecretString *string `json:"SecretString"`
	}
	if e := a.call(ctx, "secretsmanager.GetSecretValue", input, &output); e != nil {
		return nil, e
	}
	if output.SecretString == nil {
		return nil, orchestrator.SecretError("value_type_mismatch")
	}
	if alias.JSONKey == "" {
		return []byte(*output.SecretString), nil
	}
	var document map[string]json.RawMessage
	var value string
	if json.Unmarshal([]byte(*output.SecretString), &document) != nil || json.Unmarshal(document[alias.JSONKey], &value) != nil {
		return nil, orchestrator.SecretError("value_type_mismatch")
	}
	return []byte(value), nil
}

func (a *awsBackend) parameter(ctx context.Context, alias AliasConfig) ([]byte, error) {
	parameter := alias.Parameter
	if alias.ParameterVersion > 0 {
		parameter += ":" + strconv.Itoa(alias.ParameterVersion)
	}
	if alias.ParameterLabel != "" {
		parameter += ":" + alias.ParameterLabel
	}
	var output struct {
		Parameter struct {
			Type  string  `json:"Type"`
			Value *string `json:"Value"`
		} `json:"Parameter"`
	}
	if e := a.call(ctx, "AmazonSSM.GetParameter", map[string]any{"Name": parameter, "WithDecryption": true}, &output); e != nil {
		return nil, e
	}
	expected := alias.ParameterType
	if expected == "" {
		expected = "SecureString"
	}
	if output.Parameter.Type != expected || output.Parameter.Value == nil {
		return nil, orchestrator.SecretError("value_type_mismatch")
	}
	return []byte(*output.Parameter.Value), nil
}
