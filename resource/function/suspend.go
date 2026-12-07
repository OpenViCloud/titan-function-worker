package function

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
)

// suspensionPayload mirrors the control plane's function.suspend and function.resume payload.
type suspensionPayload struct {
	FunctionId string `json:"functionId"`
	RequestId  string `json:"requestId"`
	TenantId   string `json:"tenantId"`
}

// Suspension runs function.suspend, a suspended tenant's function taken off the public gateway with its schedule
// stopped and no instance kept running, and function.resume, which puts all three back (titan-ops
// features/ovc-function/design.md#function-lifecycle). It writes as its own field manager, so a deploy that applies the
// function's templates again keeps them; a run of the CronJob already started goes on.
type Suspension struct {
	cp        *controlplane.Client
	cluster   Cluster
	clusterId string
	suspended bool
}

// NewSuspend: function.suspend. function.resume is the same handler with suspended false (resume.go).
func NewSuspend(cp *controlplane.Client, cluster Cluster, clusterId string) *Suspension {
	return &Suspension{cp: cp, cluster: cluster, clusterId: clusterId, suspended: true}
}

func (s *Suspension) kind() string {
	if s.suspended {
		return "function.suspend"
	}
	return "function.resume"
}

func (s *Suspension) payload(leased command.Leased) (payload suspensionPayload, namespace, function string, err error) {
	if err = command.DecodePayload(leased, &payload); err != nil {
		return payload, "", "", badCommand(err)
	}
	if payload.FunctionId == "" || payload.RequestId == "" || payload.TenantId == "" {
		return payload, "", "", badCommand(fmt.Errorf("%s without a function, request or tenant id", s.kind()))
	}
	if leased.ClusterId != s.clusterId {
		return payload, "", "", badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q", leased.ClusterId, s.clusterId))
	}
	if namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return payload, "", "", badCommand(err)
	}
	if function, err = kube.FunctionName(payload.FunctionId); err != nil {
		return payload, "", "", badCommand(err)
	}
	return payload, namespace, function, nil
}

// Run sets the suspension onto what the cluster has of the function and ends Done. Nothing is applied onto an object
// that is not there: a partial server-side apply would make one. A function not on the cluster has nothing to stop.
func (s *Suspension) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, namespace, function, err := s.payload(leased)
	if err != nil {
		return err
	}
	service, err := s.cluster.KnativeService(ctx, namespace, function)
	if err != nil {
		return fmt.Errorf("read the Knative Service %s: %w", function, err)
	}
	if service.Exists {
		if err := s.cluster.ApplyAs(ctx, kube.ServiceSuspension(namespace, function, s.suspended), kube.FieldManagerSuspension); err != nil {
			return fmt.Errorf("apply the Knative Service's visibility: %w", err)
		}
		// Instances kept running with no request (a min) are what a suspension must stop: the min stays on the
		// template, and the serving revision's min-scale goes to zero or back to it. The template is not always what
		// the serving revision keeps: a deploy that lowered the min and whose new revision never became Ready leaves a
		// template with the lower min on a revision still keeping the old one, so a suspension reads the revision too.
		// A Service with no revision serving yet has nothing to scale.
		if service.LatestReadyRevision != "" {
			keeps := kube.KeepsInstances(service.TemplateMinScale)
			if s.suspended && !keeps {
				revision, err := s.cluster.Revision(ctx, namespace, service.LatestReadyRevision)
				if err != nil {
					return fmt.Errorf("read the serving revision %s: %w", service.LatestReadyRevision, err)
				}
				keeps = kube.KeepsInstances(revision.MinScale)
			}
			if keeps {
				object := kube.RevisionSuspension(namespace, service.LatestReadyRevision, s.suspended, service.TemplateMinScale)
				if err := s.cluster.ApplyAs(ctx, object, kube.FieldManagerSuspension); err != nil {
					return fmt.Errorf("apply the serving revision's min-scale: %w", err)
				}
			}
		}
	}
	cron, err := s.cluster.CronJob(ctx, namespace, function)
	if err != nil {
		return fmt.Errorf("read the function's CronJob: %w", err)
	}
	if cron.Exists {
		if err := s.cluster.ApplyAs(ctx, kube.CronJobSuspension(namespace, function, s.suspended), kube.FieldManagerSuspension); err != nil {
			return fmt.Errorf("apply the CronJob's suspend: %w", err)
		}
	}
	logger.Info("function suspension applied", "suspended", s.suspended, "service", service.Exists, "cronJob", cron.Exists)
	return endRequest(ctx, s.cp, payload.FunctionId, payload.RequestId, done(""))
}

// GiveUp ends the request Failed with the reason of its cause; a command without a function or request id reports
// nothing.
func (s *Suspension) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload suspensionPayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.RequestId == "" {
		return nil
	}
	otherwise := reasonNotResumed
	if s.suspended {
		otherwise = reasonNotSuspended
	}
	return endRequest(ctx, s.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, otherwise), cause))
}
