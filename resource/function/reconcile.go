package function

import (
	"context"
	"log/slog"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// ReconcilableFunction mirrors one row of GET /internal/reconcile/functions?clusterId=. Desired is absent from a
// control plane that sends none, and while an operation waits on the function: the cluster is then on its way.
type ReconcilableFunction struct {
	Id               string           `json:"id"`
	TenantId         string           `json:"tenantId"`
	CurrentExistence string           `json:"currentExistence"`
	Desired          *DesiredFunction `json:"desired"`
}

// DesiredFunction is what the function should be on the cluster: the version it runs, that version's schedule ("" for
// none), and whether its tenant is suspended.
type DesiredFunction struct {
	VersionId string `json:"versionId"`
	Schedule  string `json:"schedule"`
	Suspended bool   `json:"suspended"`
}

// Reconcile reports, for each function the control plane knows in the cluster, whether it is in its tenant's namespace
// as Titan made it, and only when that differs from what the control plane recorded: its Knative Service, and, when the
// row has its desired state, its CronJob and its Service's visibility. A CronJob deleted or edited by hand, or a
// visibility changed by hand, is a function not found: deploying its running version again puts its CronJob back; the
// tenant's next suspend or resume puts the visibility back. It never acts on the cluster and never ends a request.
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
		exists, drift := service.Exists, ""
		if exists && row.Desired != nil {
			cron, err := cluster.CronJob(ctx, namespace, function)
			if err != nil {
				return err
			}
			drift = driftOf(*row.Desired, service, cron)
			exists = drift == ""
		}
		if (row.CurrentExistence == "Exists") == exists {
			continue
		}
		if err := sendObservation(ctx, cp, row.Id, ObservationBody{Exists: exists}); err != nil {
			return err
		}
		logger.Info("reconcile report sent", "functionId", row.Id, "recordedExistence", row.CurrentExistence, "exists", exists, "drift", drift)
	}
	return nil
}

// driftOf names what of the function differs from desired: "visibility", "cronJob", or "" when nothing does.
func driftOf(desired DesiredFunction, service kube.ServiceState, cron kube.CronJobState) string {
	if service.ClusterLocal != desired.Suspended {
		return "visibility"
	}
	if desired.Schedule == "" {
		if cron.Exists {
			return "cronJob"
		}
		return ""
	}
	if !cron.Exists || cron.Schedule != desired.Schedule || cron.VersionId != desired.VersionId || cron.Suspend != desired.Suspended {
		return "cronJob"
	}
	return ""
}
