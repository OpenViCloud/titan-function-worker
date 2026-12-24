package hostname

import (
	"context"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// The fixed reasons of a give-up, one per cause an operator acts on differently; the raw error goes to the detail.
const (
	reasonNotAdded   = "The hostname could not be claimed and mapped on the cluster, or added to Cloudflare."
	reasonNotDeleted = "The hostname is still on the cluster or on Cloudflare."
	reasonBadCommand = "The hostname command is not one this worker can run."
)

// Observed is what the worker read of the hostname: one of the three states.
type Observed struct {
	State string `json:"state"`
}

// RequestEnd is the body of PATCH /internal/functions/{functionId}/hostnames/{hostnameId}/requests/{requestId}: the
// report that ends the request a command carries (titan-ops architecture/resource-lifecycle.md#callback-routes), with
// the state the worker read when it read one.
type RequestEnd struct {
	Outcome  string    `json:"outcome"`
	Observed *Observed `json:"observed,omitempty"`
	Reason   string    `json:"reason,omitempty"`
	Detail   string    `json:"detail,omitempty"`
}

func done(observed *Observed) RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeDone, Observed: observed}
}

func failed(reason string, cause error, observed *Observed) RequestEnd {
	return RequestEnd{Outcome: controlplane.OutcomeFailed, Observed: observed, Reason: reason, Detail: controlplane.Detail(cause)}
}

func endRequest(ctx context.Context, cp *controlplane.Client, functionId, hostnameId, requestId string, end RequestEnd) error {
	return cp.Patch(ctx, controlplane.RequestPath(hostnamePath(functionId, hostnameId), requestId), end)
}

// ObservationBody is the body of PATCH /internal/functions/{functionId}/hostnames/{hostnameId}/observation: whether
// every part of the hostname is there, and its state when it is.
type ObservationBody struct {
	Exists   bool      `json:"exists"`
	Observed *Observed `json:"observed,omitempty"`
}

func sendObservation(ctx context.Context, cp *controlplane.Client, functionId, hostnameId string, body ObservationBody) error {
	return cp.Patch(ctx, controlplane.ObservationPath(hostnamePath(functionId, hostnameId)), body)
}

func hostnamePath(functionId, hostnameId string) string {
	return "/internal/functions/" + url.PathEscape(functionId) + "/hostnames/" + url.PathEscape(hostnameId)
}
