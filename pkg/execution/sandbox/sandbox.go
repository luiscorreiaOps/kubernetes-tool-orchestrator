// Package sandbox defines bounded session output. It never logs stdout/stderr.
package sandbox

import (
	"encoding/json"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/security/protection"
	"unicode/utf8"
)

const DeadlineFlag = "--deadline-unix-ms"

type Result struct {
	Stdout    string `json:"stdout"`
	Stderr    string `json:"stderr"`
	ExitCode  int    `json:"exit_code"`
	Truncated bool   `json:"truncated"`
}

func Mask(value string, literals []string) string { return protection.Text(value, literals) }
func truncate(s string, limit int) (string, bool) {
	if len(s) <= limit {
		return s, false
	}
	s = s[:limit]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s, true
}

// Encode fits in Kubernetes' 4 KiB container termination-message budget even
// for characters requiring JSON escaping. Result is masked before truncation.
func Encode(out, err string, code, limit int, literals []string) []byte {
	return Bound(Result{Stdout: out, Stderr: err, ExitCode: code}, limit, literals)
}
func Bound(result Result, limit int, literals []string) []byte {
	result.Truncated = result.Truncated || len(result.Stdout) > protection.MaxDocumentBytes || len(result.Stderr) > protection.MaxDocumentBytes
	if limit < 1 || limit > 1024 {
		limit = 1024
	}
	out := Mask(result.Stdout, literals)
	err := Mask(result.Stderr, literals)
	out, a := truncate(out, limit)
	err, b := truncate(err, limit)
	result.Stdout = out
	result.Stderr = err
	result.Truncated = result.Truncated || a || b
	for {
		encoded, _ := json.Marshal(result)
		if len(encoded) <= 3500 {
			return encoded
		}
		result.Truncated = true
		result.Stdout, _ = truncate(result.Stdout, len(result.Stdout)/2)
		result.Stderr, _ = truncate(result.Stderr, len(result.Stderr)/2)
	}
}
