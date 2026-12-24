package function

import (
	"context"
	"log/slog"
	"net/url"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/resource/hostname"
)

// ReconcilableFunction mirrors one row of GET /internal/reconcile/functions?clusterId=. Desired is absent from a
// control plane that sends none, and while an operation waits on the function: the cluster is then on its way.
type ReconcilableFunction struct {
	Id               string           `json:"id"`
	TenantId         string           `json:"tenantId"`
	CurrentExistence string           `json:"currentExistence"`
	Desired          *DesiredFunction `json:"desired"`
	// The function's own hostnames, read on the same pass (absent from a control plane that sends none).
	Hostnames []hostname.Reconcilable `json:"hostnames"`
}

// DesiredFunction is what the function should be on the cluster: the version it runs, that version's schedule ("" for
// none), whether its tenant is suspended, and the key generation the function holds (absent from a control plane that
// does not send it: the revision is then not compared).
type DesiredFunction struct {
	VersionId     string `json:"versionId"`
	Schedule      string `json:"schedule"`
	Suspended     bool   `json:"suspended"`
	KeyGeneration *int   `json:"keyGeneration"`
}

// Reconcile reports, for each function the control plane knows in the cluster, whether it is in its tenant's namespace
// as Titan made it, and only when that differs from what the control plane recorded: its Knative Service, and, when the
// row has its desired state, its CronJob, its Service's visibility, the revision the Service serves and that revision's
// min-scale. A CronJob deleted or edited by hand, a visibility changed by hand, a revision of another version or key
// generation that became Ready after its deploy gave up, or a serving revision whose min-scale a suspend or resume left
// behind, is a function not found. Then it observes the function's hostnames (hostname.Observe). It never acts on the
// cluster and never ends a request.
func Reconcile(ctx context.Context, cp *controlplane.Client, cluster Cluster, hostnames hostname.Parts, clusterId string, logger *slog.Logger) error {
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
			var revision kube.RevisionState
			if service.LatestReadyRevision != "" {
				if revision, err = cluster.Revision(ctx, namespace, service.LatestReadyRevision); err != nil {
					return err
				}
			}
			drift, err = driftOf(row.Id, *row.Desired, service, revision, cron)
			if err != nil {
				return err
			}
			exists = drift == ""
		}
		if (row.CurrentExistence == "Exists") != exists {
			if err := sendObservation(ctx, cp, row.Id, ObservationBody{Exists: exists}); err != nil {
				return err
			}
			logger.Info("reconcile report sent", "functionId", row.Id, "recordedExistence", row.CurrentExistence, "exists", exists, "drift", drift)
		}
		if err := hostname.Observe(ctx, cp, hostnames, row.Id, namespace, row.Hostnames, logger); err != nil {
			return err
		}
	}
	return nil
}

// driftOf names what of the function differs from desired: "visibility", "revision", "minScale", "cronJob", or "" when
// nothing does.
// The revision is the one Knative serves (latestReadyRevisionName, which stays on the old revision while a newer one is
// not Ready): its name carries the version and the key generation, and a generation's Secret is immutable, so the name
// says which key the URL holds (titan-ops features/ovc-function/design.md#function-url). A Service with no revision
// Ready, or a row without the generation, is not compared.
// The serving revision's min-scale is what a suspension and a resume leave on it: keeps no instance while the tenant is
// suspended, keeps instances when the template does while it is not. A suspension that gave up half way, or a resume that
// did, is drift; only keeping or not keeping is compared, not the number, so a revision that keeps instances while the
// tenant is not suspended and the template keeps none or fewer is not.
func driftOf(functionId string, desired DesiredFunction, service kube.ServiceState, revision kube.RevisionState, cron kube.CronJobState) (string, error) {
	if service.ClusterLocal != desired.Suspended {
		return "visibility", nil
	}
	if desired.KeyGeneration != nil && service.LatestReadyRevision != "" {
		want, err := kube.RevisionName(functionId, desired.VersionId, *desired.KeyGeneration)
		if err != nil {
			return "", err
		}
		if service.LatestReadyRevision != want {
			return "revision", nil
		}
	}
	if revision.Exists {
		if desired.Suspended && kube.KeepsInstances(revision.MinScale) {
			return "minScale", nil
		}
		if !desired.Suspended && kube.KeepsInstances(service.TemplateMinScale) && !kube.KeepsInstances(revision.MinScale) {
			return "minScale", nil
		}
	}
	if desired.Schedule == "" {
		if cron.Exists {
			return "cronJob", nil
		}
		return "", nil
	}
	if !cron.Exists || cron.Schedule != desired.Schedule || cron.VersionId != desired.VersionId || cron.Suspend != desired.Suspended {
		return "cronJob", nil
	}
	return "", nil
}
