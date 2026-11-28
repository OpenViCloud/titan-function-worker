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
	DeletePods(ctx context.Context, namespace, labelSelector string) error
}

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
		return payload, err
	}
	if payload.RuntimeId == "" || payload.RequestId == "" {
		return payload, command.Permanent(errors.New("function-runtime.sync without a runtime id or a request id"))
	}
	if !strings.Contains(payload.Image, "@sha256:") {
		return payload, command.Permanent(fmt.Errorf("runtime image %q is not pinned by digest", payload.Image))
	}
	// The worker runs in one function cluster and reaches no other: a command for another cluster is not its to run.
	if leased.ClusterId != s.clusterId {
		return payload, command.Permanent(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q",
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
	// Pods of an earlier attempt go first: one left Failed (a pull refused, its deadline passed) would never pull again.
	if err := s.cluster.DeletePods(ctx, kube.SystemNamespace, selector); err != nil {
		return fmt.Errorf("delete the pull pods of earlier attempts: %w", err)
	}
	applied := map[string]bool{}
	for {
		missing, err := s.nodesWithout(ctx, payload.Image)
		if err != nil {
			return err
		}
		if len(missing) == 0 {
			break
		}
		for _, node := range missing {
			if applied[node] {
				continue
			}
			pod, err := kube.PullPod(payload.RuntimeId, payload.Image, node, leased.Attempt)
			if err != nil {
				return command.Permanent(err)
			}
			if err := s.cluster.Apply(ctx, pod); err != nil {
				return fmt.Errorf("start the pull pod on node %s: %w", node, err)
			}
			applied[node] = true
			logger.Info("pulling the runtime image", "node", node, "image", payload.Image)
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
	if !command.IsRetryable(cause) {
		reason = reasonBadCommand
	}
	return endRequest(ctx, s.cp, payload.RuntimeId, leased.ClusterId, payload.RequestId, failed(reason, cause))
}
