package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
)

// badCommandError: a command this worker cannot run as written, whatever the cluster does.
type badCommandError struct{ err error }

func (e badCommandError) Error() string   { return e.err.Error() }
func (e badCommandError) Unwrap() error   { return e.err }
func (e badCommandError) Permanent() bool { return true }

func badCommand(err error) error { return badCommandError{err: err} }

// syncPayload mirrors the control plane's function-runtime.sync payload.
type syncPayload struct {
	RuntimeId string `json:"runtimeId"`
	RequestId string `json:"requestId"`
	Name      string `json:"name"`
	Image     string `json:"image"`
}

// Sync pulls the runtime image onto every Ready node: one short kata-fc pod per node that lacks it, until each node's
// kubelet reports the image (or, once the node's pod pulled it, its digest or the one of the pod's imageID under any
// name), then the pods go and the request ends Done. No pod stays to hold the image: a node whose kubelet later
// removes it shows NotFound to the reconciler, and an admin syncs again
// (titan-ops features/ovc-function/design.md#runtimes).
type Sync struct {
	cp        *controlplane.Client
	cluster   PullCluster
	clusterId string
	pollEvery time.Duration
}

func NewSync(cp *controlplane.Client, cluster PullCluster, clusterId string, pollEvery time.Duration) *Sync {
	return &Sync{cp: cp, cluster: cluster, clusterId: clusterId, pollEvery: pollEvery}
}

func (s *Sync) payload(leased command.Leased) (syncPayload, error) {
	var payload syncPayload
	if err := command.DecodePayload(leased, &payload); err != nil {
		return payload, badCommand(err)
	}
	if payload.RuntimeId == "" || payload.RequestId == "" {
		return payload, badCommand(errors.New("function-runtime.sync without a runtime id or a request id"))
	}
	if !kube.IsPinned(payload.Image) {
		return payload, badCommand(fmt.Errorf("runtime image %q is not pinned by digest alone", payload.Image))
	}
	// The worker runs in one function cluster and reaches no other: a command for another cluster is not its to run.
	if leased.ClusterId != s.clusterId {
		return payload, badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q",
			leased.ClusterId, s.clusterId))
	}
	return payload, nil
}

func (s *Sync) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, err := s.payload(leased)
	if err != nil {
		return err
	}
	pull := runtimePull(payload, leased.Attempt)
	if err := PullOntoEveryNode(ctx, s.cluster, pull, s.pollEvery, logger); err != nil {
		return err
	}
	return endRequest(ctx, s.cp, payload.RuntimeId, leased.ClusterId, payload.RequestId, done())
}

// runtimePull is the pull of one attempt of a sync. Its pods run the image's own entrypoint.
func runtimePull(payload syncPayload, attempt int) kube.Pull {
	return kube.Pull{
		Owner:   map[string]string{kube.LabelRuntimeId: payload.RuntimeId},
		NameId:  payload.RuntimeId,
		Image:   payload.Image,
		Attempt: fmt.Sprintf("%s-%d", payload.RequestId, attempt),
	}
}

// GiveUp ends the request Failed with the reason of its cause; a command without a request id reports nothing.
func (s *Sync) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload syncPayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.RuntimeId == "" || payload.RequestId == "" {
		return nil
	}
	if leased.ClusterId == s.clusterId {
		if err := s.cluster.DeletePods(ctx, kube.SystemNamespace, runtimePull(payload, leased.Attempt).Selector()); err != nil {
			logger.Warn("deleting the pull pods failed; they end at their deadline", "error", err)
		}
	}
	reason := reasonNotPulled
	var bad badCommandError
	var refused *kube.HTTPError
	switch {
	case errors.As(cause, &bad):
		reason = reasonBadCommand
	case errors.As(cause, &refused) && refused.Permanent():
		reason = reasonRefused
	}
	return endRequest(ctx, s.cp, payload.RuntimeId, leased.ClusterId, payload.RequestId, failed(reason, cause))
}
