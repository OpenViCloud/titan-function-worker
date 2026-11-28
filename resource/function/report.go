// Package function runs function.deploy — a version of a function made the one its Knative Service serves — and
// function.delete, and the cluster's function reconciler (titan-ops features/ovc-function/design.md#function-lifecycle).
package function

import (
	"context"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// The fixed reasons of a give-up, one per cause an operator acts on differently; the raw error goes to the detail.
const (
	reasonNotDeployed = "The function version could not be deployed onto the cluster."
	reasonNotReady    = "The function version's revision did not become ready."
	reasonNotDeleted  = "The function is still on the cluster."
	reasonRefused     = "The cluster's API server refused a request of the worker."
	reasonBadCommand  = "The function command is not one this worker can run."
)

// RequestEnd is the body of PATCH /internal/functions/{functionId}/requests/{requestId}: the report that ends the
// request a command carries (titan-ops architecture/resource-lifecycle.md#callback-routes). A deploy's Done carries the
// function's Knative Service name as externalId; a delete's Done carries none.
type RequestEnd struct {
	Outcome    string `json:"outcome"`
	ExternalId string `json:"externalId,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Detail     string `json:"detail,omitempty"`
}

func done(externalId string) RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeDone, ExternalId: externalId}
}

func failed(reason string, cause error) RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeFailed, Reason: reason, Detail: controlplane.Detail(cause)}
}

func endRequest(ctx context.Context, cp *controlplane.Client, functionId, requestId string, end RequestEnd) error {
	return cp.Patch(ctx, controlplane.RequestPath(functionPath(functionId), requestId), end)
}

// ObservationBody is the body of PATCH /internal/functions/{functionId}/observation: whether the function's Knative
// Service is in its tenant's namespace.
type ObservationBody struct {
	Exists bool `json:"exists"`
}

func sendObservation(ctx context.Context, cp *controlplane.Client, functionId string, body ObservationBody) error {
	return cp.Patch(ctx, controlplane.ObservationPath(functionPath(functionId)), body)
}

func functionPath(functionId string) string {
	return "/internal/functions/" + url.PathEscape(functionId)
}
