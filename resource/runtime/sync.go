package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
)

// Cluster is what a sync needs of the API server: the Ready nodes with their images, and the pull pods.
type Cluster interface {
	ReadyNodes(ctx context.Context) ([]kube.Node, error)
	Apply(ctx context.Context, object kube.Object) error
	Pod(ctx context.Context, namespace, name string) (kube.PodState, error)
	DeletePods(ctx context.Context, namespace, labelSelector string) error
}

// maxPullRounds: pull pods one node gets within one lease, a new one each time the last ended without the image (a
// refused pull past its 240 s deadline, an eviction, a pod deleted). Past it the lease fails, retryable, and the next lease starts again.
const maxPullRounds = 3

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
// kubelet reports the image, then the pods go and the request ends Done. No pod stays to hold the image: a node whose
// kubelet later removes it shows NotFound to the reconciler, and an admin syncs again
// (titan-ops features/ovc-function/design.md#runtimes).
type Sync struct {
	cp        *controlplane.Client
	cluster   Cluster
	clusterId string
	pollEvery time.Duration
}

func NewSync(cp *controlplane.Client, cluster Cluster, clusterId string, pollEvery time.Duration) *Sync {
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
	selector := kube.LabelRuntimeId + "=" + payload.RuntimeId
	// Pods an earlier attempt left go first: no name repeats, so nothing else removes them before their deadline.
	if err := s.cluster.DeletePods(ctx, kube.SystemNamespace, selector); err != nil {
		return fmt.Errorf("delete the pull pods of earlier attempts: %w", err)
	}
	request := fmt.Sprintf("%s/%d", payload.RequestId, leased.Attempt)
	rounds := map[string]int{}
	for {
		missing, err := s.nodesWithout(ctx, payload.Image)
		if err != nil {
			return err
		}
		if len(missing) == 0 {
			break
		}
		for _, node := range missing {
			if err := s.pullOnto(ctx, payload, node, request, rounds, logger); err != nil {
				return err
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the runtime image is not yet on nodes %s: %w", strings.Join(missing, ", "), ctx.Err())
		case <-time.After(s.pollEvery):
		}
	}
	if err := s.cluster.DeletePods(ctx, kube.SystemNamespace, selector); err != nil {
		// The image is on every node; a pull pod left behind ends at its own deadline.
		logger.Warn("deleting the pull pods failed; they end at their deadline", "error", err)
	}
	return endRequest(ctx, s.cp, payload.RuntimeId, leased.ClusterId, payload.RequestId, done())
}

// pullOnto starts the node's next pull pod unless its last one may still bring the image: one still running, or one
// that ended after pulling it (the kubelet reports the image a few seconds later). A node seen for the first time in
// this lease starts at round 1; one seen before goes on from its last pod.
func (s *Sync) pullOnto(ctx context.Context, payload syncPayload, node, request string, rounds map[string]int, logger *slog.Logger) error {
	if round := rounds[node]; round > 0 {
		name, err := kube.PullPodName(payload.RuntimeId, node, request, round)
		if err != nil {
			return badCommand(err)
		}
		state, err := s.cluster.Pod(ctx, kube.SystemNamespace, name)
		if err != nil {
			return fmt.Errorf("read the pull pod on node %s: %w", node, err)
		}
		endedWithoutTheImage := !state.Exists || (state.Phase == "Failed" && !state.ImagePulled)
		if !endedWithoutTheImage {
			return nil
		}
		if round >= maxPullRounds {
			return fmt.Errorf("%d pull pods on node %s ended without the image", round, node)
		}
	}
	rounds[node]++
	pod, err := kube.PullPod(payload.RuntimeId, payload.Image, node, request, rounds[node])
	if err != nil {
		return badCommand(err)
	}
	if err := s.cluster.Apply(ctx, pod); err != nil {
		return fmt.Errorf("start the pull pod on node %s: %w", node, err)
	}
	logger.Info("pulling the runtime image", "node", node, "image", payload.Image, "round", rounds[node])
	return nil
}

// nodesWithout: the Ready nodes whose kubelet does not report image, sorted. A cluster with no Ready node is an error
// worth another lease, not a sync done.
func (s *Sync) nodesWithout(ctx context.Context, image string) ([]string, error) {
	nodes, err := s.cluster.ReadyNodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the nodes: %w", err)
	}
	if len(nodes) == 0 {
		return nil, errors.New("the cluster has no Ready node")
	}
	missing := []string{}
	for _, node := range nodes {
		if !node.HasImage(image) {
			missing = append(missing, node.Name)
		}
	}
	sort.Strings(missing)
	return missing, nil
}

// GiveUp ends the request Failed with the reason of its cause; a command without a request id reports nothing.
func (s *Sync) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload syncPayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.RuntimeId == "" || payload.RequestId == "" {
		return nil
	}
	if leased.ClusterId == s.clusterId {
		if err := s.cluster.DeletePods(ctx, kube.SystemNamespace, kube.LabelRuntimeId+"="+payload.RuntimeId); err != nil {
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
