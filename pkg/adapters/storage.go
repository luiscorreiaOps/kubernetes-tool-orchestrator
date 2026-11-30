package adapters

import (
	"context"
	"fmt"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/orchestrator"
	"github.com/luiscorreiaOps/kubernetes-tool-orchestrator/pkg/persistence/storage"
)

func (r *Remote) ResolveStorageCapability(ctx context.Context, scope, key, method string) (storage.Capability, error) {
	if orchestrator.RuntimeAuthorization(ctx) == "" {
		return storage.Capability{}, fmt.Errorf("verified artifact administration proof unavailable")
	}
	var out storage.Capability
	input := map[string]any{"scope": scope, "key": key, "method": method, "maximum_bytes": storage.MaxObjectBytes, "maximum_objects": storage.MaxObjects}
	if e := r.call(ctx, "/storage-capability", input, &out, ""); e != nil {
		return storage.Capability{}, fmt.Errorf("artifact capability unavailable")
	}
	return out, nil
}
