// Package function runs function.deploy — a version of a function made the one its Knative Service serves —,
// function.delete, function.suspend and function.resume, the cluster's function reconciler, the line in a function's
// log of each cron run stopped at its timeout, the count of the instance-minutes, and the sweep of what deleted functions
// left (titan-ops features/ovc-function/design.md#function-lifecycle).
package function

import (
	"context"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// The fixed reasons of a give-up, one per cause an operator acts on differently; the raw error goes to the detail.
const (
	reasonNotDeployed         = "The function version could not be deployed onto the cluster."
	reasonNotReady            = "The function version's revision did not become ready."
	reasonNotDeleted          = "The function is still on the cluster."
	reasonHostnamesNotDeleted = "A hostname of the function is still on the cluster or on Cloudflare."
	reasonNotSuspended        = "The function could not be taken off the public gateway, its schedule stopped or its kept instances scaled to zero."
	reasonNotResumed          = "The function could not be put back on the public gateway, its schedule resumed or its kept instances scaled up."
	reasonRefused             = "The cluster's API server refused a request of the worker."
	reasonBadCommand          = "The function command is not one this worker can run."
)

// RequestEnd is the body of PATCH /internal/functions/{functionId}/requests/{requestId}: the report that ends the
// request a command carries (titan-ops architecture/resource-lifecycle.md#callback-routes). A deploy's Done and Failed
// carry the function's Knative Service name as externalId, but for a command of another cluster; a
// delete's, a suspend's and a resume's Done carry none.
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

// ObservationBody is the body of PATCH /internal/functions/{functionId}/observation: whether the function is in its
// tenant's namespace as Titan made it: its Knative Service, and, when the control plane sent what it should be, its
// CronJob, its visibility, the revision the Service serves and that revision's min-scale.
type ObservationBody struct {
	Exists bool `json:"exists"`
}

func sendObservation(ctx context.Context, cp *controlplane.Client, functionId string, body ObservationBody) error {
	return cp.Patch(ctx, controlplane.ObservationPath(functionPath(functionId)), body)
}

func functionPath(functionId string) string {
	return "/internal/functions/" + url.PathEscape(functionId)
}
