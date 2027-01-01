package runtime

import (
	"context"
	"log/slog"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// ReconcilableRuntime mirrors one row of GET /internal/reconcile/function-runtimes?clusterId=.
type ReconcilableRuntime struct {
	Id               string `json:"id"`
	Image            string `json:"image"`
	CurrentExistence string `json:"currentExistence"`
}

// Reconcile reports, for each runtime the control plane knows in the cluster, whether every Ready node has its image,
// and only when that differs from what the control plane recorded. It never acts on the cluster and never ends a
// request.
func Reconcile(ctx context.Context, cp *controlplane.Client, cluster PullCluster, clusterId string, logger *slog.Logger) error {
	var rows []ReconcilableRuntime
	if err := cp.GetJSON(ctx, "/internal/reconcile/function-runtimes?clusterId="+url.QueryEscape(clusterId), &rows); err != nil {
		return err
	}
	if len(rows) == 0 {
		return nil
	}
	nodes, err := cluster.ReadyNodes(ctx)
	if err != nil {
		return err
	}
	// No Ready node says nothing about the images: report nothing rather than NotFound for every runtime.
	if len(nodes) == 0 {
		logger.Warn("reconcile: the cluster has no Ready node; reporting nothing this cycle")
		return nil
	}
	for _, row := range rows {
		exists := onEveryNode(nodes, row.Image)
		if (row.CurrentExistence == "Exists") == exists {
			continue
		}
		if err := sendObservation(ctx, cp, row.Id, clusterId, ObservationBody{Exists: exists}); err != nil {
			return err
		}
		logger.Info("reconcile report sent", "runtimeId", row.Id, "recordedExistence", row.CurrentExistence, "exists", exists)
	}
	return nil
}

// onEveryNode counts the digest under any name: the kubelet lists at most five names per image, so a runtime whose
// digest other images share may never show under its own (titan-ops features/ovc-function/design.md#runtimes).
// It has no pod to read an imageID from: a runtime the nodes list only under another digest of its image id counts as
// not there, though its sync ended Done.
func onEveryNode(nodes []kube.Node, image string) bool {
	for _, node := range nodes {
		if !node.HasDigest(image) {
			return false
		}
	}
	return true
}
