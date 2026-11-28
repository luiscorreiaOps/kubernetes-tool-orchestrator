// Package storage provides bounded private artifact ports. It has no model-call
// endpoint and does not grant a tool access to the orchestrator's own artifacts.
package storage

import (
	"context"
	"fmt"
	"regexp"
)

const MaxObjectBytes = (4 << 20) + 128
const MaxObjects = 32

var objectName = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_-]{0,119}\.enc$`)

type Store interface {
	Put(context.Context, string, []byte) error
	Get(context.Context, string) ([]byte, error)
}

func ValidKey(key string) bool { return objectName.MatchString(key) }
func checkWrite(ctx context.Context, key string, body []byte) error {
	if ctx.Err() != nil || !ValidKey(key) || len(body) == 0 || len(body) > MaxObjectBytes {
		return fmt.Errorf("artifact operation outside configured envelope")
	}
	return nil
}
