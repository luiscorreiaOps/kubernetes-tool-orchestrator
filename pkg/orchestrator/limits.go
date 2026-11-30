package orchestrator

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/jsonlimit"
	"strconv"
	"strings"
	"unicode/utf8"
)

// Hard ceilings are part of the public contract. Operators can configure lower
// concurrency/queue/deadline values, never bypass these ceilings at runtime.
const (
	MaxIdentifierBytes           = 128
	MaxDescriptionBytes          = 1024
	MaxVersionBytes              = 64
	MaxSchemaBytes               = 16 << 10
	MaxSchemaDepth               = 16
	MaxSchemaNodes               = 2048
	MaxSchemaCollection          = 128
	MaxArgumentBytes             = 64 << 10
	MaxResultBytes               = 64 << 10
	MaxSearchBytes               = 48 << 10
	MaxConfigBytes               = 4 << 20
	MaxTools                     = 4096
	MaxToolsPerTenant            = 2048
	MaxGroupsPerTenant           = 128
	MaxGroupsPerTool             = 8
	MaxGroupBytes                = 64
	MaxAgents                    = 1024
	MaxAgentsPerTenant           = 128
	MaxTenants                   = 128
	MaxActorsPerAgent            = 64
	MaxBindingsPerAgent          = 128
	MaxTotalBindings             = 8192
	MaxIdentities                = 1024
	MaxTargets                   = 32
	MaxCredentialBytes           = 8192
	MaxRuntimeAuthorizationBytes = 8192
	MaxServiceCredentialBytes    = 2048
	MaxHTTPRequests              = 32
	MaxConnections               = 128
	MaxHeaderBytes               = 16 << 10
	MaxConcurrentExecutions      = 64
	MaxQueuedExecutions          = 256
	MaxTimeoutSeconds            = 120
	MaxNumberBytes               = 128
	MaxNumberExponent            = 1024
	MaxBatchCalls                = 16
	MaxBatchParallelism          = 8
	MaxBatchArgumentBytes        = 256 << 10
	// MaxRequestEnvelopeBytes bounds non-argument request fields (call IDs, tool
	// IDs, versions, plan nodes, JSON syntax) on top of the aggregate arguments.
	MaxRequestEnvelopeBytes = 64 << 10
	MaxRequestBodyBytes     = MaxBatchArgumentBytes + MaxRequestEnvelopeBytes
	MaxPerActorConcurrency  = 16
)

func ValidText(value string, limit int) bool {
	return len(value) > 0 && len(value) <= limit && utf8.ValidString(value) && !strings.ContainsRune(value, 0)
}
func ValidEntry(e Entry) bool {
	return ValidText(e.ID, MaxIdentifierBytes) && ValidText(e.Name, MaxIdentifierBytes) && ValidText(e.Description, MaxDescriptionBytes) && ValidText(e.Version, MaxVersionBytes)
}
func boundedJSON(value any, depth int, count *int, schema bool) bool {
	*count++
	maxDepth, maxNodes, maxCollection := 32, 4096, 512
	if schema {
		maxDepth, maxNodes, maxCollection = MaxSchemaDepth, MaxSchemaNodes, MaxSchemaCollection
	}
	if depth > maxDepth || *count > maxNodes {
		return false
	}
	switch v := value.(type) {
	case json.Number:
		return boundedNumber(v)
	case map[string]any:
		return boundedMap(v, depth, count, schema, maxCollection)
	case []any:
		return boundedSlice(v, depth, count, schema, maxCollection)
	}
	return true
}

func decodeDocument(raw []byte) (any, error) {
	return jsonlimit.Decode(raw, jsonlimit.Limits{Bytes: MaxArgumentBytes, Depth: 32, Nodes: 4096, Collection: 512, NumberBytes: MaxNumberBytes, Exponent: MaxNumberExponent})
}

func boundedNumber(number json.Number) bool {
	text := string(number)
	if len(text) > MaxNumberBytes {
		return false
	}
	if index := strings.IndexAny(text, "eE"); index >= 0 {
		exponent, e := strconv.ParseInt(text[index+1:], 10, 32)
		if e != nil || exponent < -MaxNumberExponent || exponent > MaxNumberExponent {
			return false
		}
	}
	return true
}
func boundedMap(v map[string]any, depth int, count *int, schema bool, limit int) bool {
	if len(v) > limit {
		return false
	}
	for key, item := range v {
		if schema && !supportedSchemaKeyword(key, item) {
			return false
		}
		if !boundedJSON(item, depth+1, count, schema) {
			return false
		}
	}
	return true
}

func supportedSchemaKeyword(key string, value any) bool {
	if key == "$schema" {
		dialect, ok := value.(string)
		return ok && (dialect == "http://json-schema.org/draft-07/schema#" || dialect == "https://json-schema.org/draft-07/schema#")
	}
	if strings.HasPrefix(key, "$") {
		return key == "$comment"
	}
	switch key {
	case "unevaluatedProperties", "unevaluatedItems", "dependentRequired", "dependentSchemas", "prefixItems", "minContains", "maxContains", "contentSchema":
		return false
	default:
		return true
	}
}
func boundedSlice(v []any, depth int, count *int, schema bool, limit int) bool {
	if len(v) > limit {
		return false
	}
	for _, item := range v {
		if !boundedJSON(item, depth+1, count, schema) {
			return false
		}
	}
	return true
}
