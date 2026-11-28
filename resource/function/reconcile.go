package function

import (
	"context"
	"log/slog"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// ReconcilableFunction mirrors one row of GET /internal/reconcile/functions?clusterId=.
type ReconcilableFunction struct {
	Id               string `json:"id"`
	TenantId         string `json:"tenantId"`
	CurrentExistence string `json:"currentExistence"`
}

// Reconcile reports, for each function the control plane knows in the cluster, whether its Knative Service is in its
// tenant's namespace, and only when that differs from what the control plane recorded. It never acts on the cluster
// and never ends a request.
func Reconcile(ctx context.Context, cp *controlplane.Client, cluster Cluster, clusterId string, logger *slog.Logger) error {
	var rows []ReconcilableFunction
	if err := cp.GetJSON(ctx, "/internal/reconcile/functions?clusterId="+url.QueryEscape(clusterId), &rows); err != nil {
		return err
	}
	for _, row := range rows {
		namespace, err := kube.NamespaceOf(row.TenantId)
		if err != nil {
			return err
		}
		function, err := kube.FunctionName(row.Id)
		if err != nil {
			return err
		}
		service, err := cluster.KnativeService(ctx, namespace, function)
		if err != nil {
			return err
		}
		if (row.CurrentExistence == "Exists") == service.Exists {
			continue
		}
		if err := sendObservation(ctx, cp, row.Id, ObservationBody{Exists: service.Exists}); err != nil {
			return err
		}
		logger.Info("reconcile report sent", "functionId", row.Id, "recordedExistence", row.CurrentExistence, "exists", service.Exists)
	}
	return nil
}
