package runtime

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
)

// PullCluster is what a pull needs of the API server: the Ready nodes with their images, and the pull pods.
type PullCluster interface {
	ReadyNodes(ctx context.Context) ([]kube.Node, error)
	Apply(ctx context.Context, object kube.Object) error
	Pod(ctx context.Context, namespace, name string) (kube.PodState, error)
	DeletePods(ctx context.Context, namespace, labelSelector string) error
}

// maxPullRounds: pull pods one node gets within one lease, a new one each time the last ended without the image (a
// refused pull past its 240 s deadline, an eviction, a pod deleted). Past it the lease fails, retryable, and the next lease starts again.
const maxPullRounds = 3

// PullOntoEveryNode puts pull.Image on every Ready node: one short kata-fc pod per node that lacks it, until each
// node's kubelet reports the image, or the node's pod pulled it and the kubelet lists its digest, or the one of the
// pod's imageID, under any name; then this attempt's pods go. A runtime's sync and a function's deploy both pull this way
// (titan-ops features/ovc-function/design.md#runtimes, titan-ops features/ovc-function/design.md#code-delivery).
func PullOntoEveryNode(ctx context.Context, cluster PullCluster, pull kube.Pull, pollEvery time.Duration, logger *slog.Logger) error {
	if err := pull.Check(); err != nil {
		return badCommand(err)
	}
	// Pods an earlier attempt or an overlapping run left go first; at the end only this attempt's go, so a run that
	// ends does not take the pods of one still pulling.
	if err := cluster.DeletePods(ctx, kube.SystemNamespace, pull.OtherAttempts()); err != nil {
		return fmt.Errorf("delete the pull pods of other attempts: %w", err)
	}
	rounds := map[string]int{}
	for {
		missing, err := nodesWithout(ctx, cluster, pull.Image)
		if err != nil {
			return err
		}
		waiting := []string{}
		for _, node := range missing {
			done, err := pullOnto(ctx, cluster, pull, node, rounds, logger)
			if err != nil {
				return err
			}
			if !done {
				waiting = append(waiting, node.Name)
			}
		}
		if len(waiting) == 0 {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the image is not yet on nodes %s: %w", strings.Join(waiting, ", "), ctx.Err())
		case <-time.After(pollEvery):
		}
	}
	if err := cluster.DeletePods(ctx, kube.SystemNamespace, pull.ThisAttempt()); err != nil {
		// The image is on every node; a pull pod left behind ends at its own deadline.
		logger.Warn("deleting the pull pods failed; they end at their deadline", "error", err)
	}
	return nil
}

// pullOnto starts the node's next pull pod unless its last one may still bring the image: one still running, or one
// that ended after pulling it (the kubelet reports the image a few seconds later). It says the node is done when this
// attempt's pod pulled the image and the kubelet lists, under some name, its digest or the one of the pod's imageID:
// the kubelet lists at most five names per image id, so the name just pulled may never show, nor its digest when the
// node already has that image id under another. A node seen for the first time in this lease starts at round 1; one
// seen before goes on from its last pod.
func pullOnto(ctx context.Context, cluster PullCluster, pull kube.Pull, node kube.Node, rounds map[string]int, logger *slog.Logger) (bool, error) {
	if round := rounds[node.Name]; round > 0 {
		name, err := pull.PodName(node.Name, round)
		if err != nil {
			return false, badCommand(err)
		}
		state, err := cluster.Pod(ctx, kube.SystemNamespace, name)
		if err != nil {
			return false, fmt.Errorf("read the pull pod on node %s: %w", node.Name, err)
		}
		if state.ImagePulled() && (node.HasDigest(pull.Image) || node.HasDigest(state.ImageID)) {
			return true, nil
		}
		endedWithoutTheImage := !state.Exists || (state.Phase == "Failed" && !state.ImagePulled())
		if !endedWithoutTheImage {
			return false, nil
		}
		if round >= maxPullRounds {
			return false, fmt.Errorf("%d pull pods on node %s ended without the image", round, node.Name)
		}
	}
	rounds[node.Name]++
	pod, err := pull.Pod(node.Name, rounds[node.Name])
	if err != nil {
		return false, badCommand(err)
	}
	if err := cluster.Apply(ctx, pod); err != nil {
		return false, fmt.Errorf("start the pull pod on node %s: %w", node.Name, err)
	}
	logger.Info("pulling the image", "node", node.Name, "image", pull.Image, "round", rounds[node.Name])
	return false, nil
}

// nodesWithout: the Ready nodes whose kubelet does not report image, sorted by name. A cluster with no Ready node is
// an error worth another lease, not a pull done.
func nodesWithout(ctx context.Context, cluster PullCluster, image string) ([]kube.Node, error) {
	nodes, err := cluster.ReadyNodes(ctx)
	if err != nil {
		return nil, fmt.Errorf("list the nodes: %w", err)
	}
	if len(nodes) == 0 {
		return nil, errors.New("the cluster has no Ready node")
	}
	missing := []kube.Node{}
	for _, node := range nodes {
		if !node.HasImage(image) {
			missing = append(missing, node)
		}
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i].Name < missing[j].Name })
	return missing, nil
}
