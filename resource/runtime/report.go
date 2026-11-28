// Package runtime runs function-runtime.sync — a runtime image pulled onto every node of the function cluster — and the
// cluster's runtime reconciler (titan-ops features/ovc-function/design.md#runtimes). Its pull loop is also how a
// function's deploy puts the function image on every node.
package runtime

import (
	"context"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// The fixed reasons of a give-up, one per cause an operator acts on differently; the raw error goes to the detail.
const (
	reasonNotPulled  = "The runtime image could not be pulled onto every node of the cluster."
	reasonRefused    = "The cluster's API server refused a request of the worker."
	reasonBadCommand = "The sync command is not one this worker can run."
)

// RequestEnd is the body of PATCH /internal/function-runtimes/{runtimeId}/clusters/{clusterId}/requests/{requestId}:
// the report that ends the sync request a command carries (titan-ops architecture/resource-lifecycle.md#callback-routes).
// No externalId: the runtime's image, pinned by digest, is its id on the cluster, and the control plane already has it.
type RequestEnd struct {
	Outcome string `json:"outcome"`
	Reason  string `json:"reason,omitempty"`
	Detail  string `json:"detail,omitempty"`
}

func done() RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeDone}
}

func failed(reason string, cause error) RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeFailed, Reason: reason, Detail: controlplane.Detail(cause)}
}

func endRequest(ctx context.Context, cp *controlplane.Client, runtimeId, clusterId, requestId string, end RequestEnd) error {
	return cp.Patch(ctx, controlplane.RequestPath(runtimeClusterPath(runtimeId, clusterId), requestId), end)
}

// ObservationBody is the body of PATCH /internal/function-runtimes/{runtimeId}/clusters/{clusterId}/observation:
// whether every Ready node of the cluster has the image.
type ObservationBody struct {
	Exists bool `json:"exists"`
}

func sendObservation(ctx context.Context, cp *controlplane.Client, runtimeId, clusterId string, body ObservationBody) error {
	return cp.Patch(ctx, controlplane.ObservationPath(runtimeClusterPath(runtimeId, clusterId)), body)
}

// runtimeClusterPath is the runtime in one cluster, the child resource a sync request belongs to.
func runtimeClusterPath(runtimeId, clusterId string) string {
	return "/internal/function-runtimes/" + url.PathEscape(runtimeId) + "/clusters/" + url.PathEscape(clusterId)
}
