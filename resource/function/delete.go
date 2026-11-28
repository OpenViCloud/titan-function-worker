package function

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

// deletePayload mirrors the control plane's function.delete payload.
type deletePayload struct {
	FunctionId string `json:"functionId"`
	RequestId  string `json:"requestId"`
	TenantId   string `json:"tenantId"`
}

// Delete takes a function off the cluster: its Knative Service (Knative removes the revisions with it), its CronJob
// with its runs, every version's Secret and any pull pod of its versions, then Done once the Service is gone. The
// tenant's namespace stays: the tenant's other functions live in it
// (titan-ops features/ovc-function/design.md#function-lifecycle).
type Delete struct {
	cp        *controlplane.Client
	cluster   Cluster
	clusterId string
	pollEvery time.Duration
}

func NewDelete(cp *controlplane.Client, cluster Cluster, clusterId string, pollEvery time.Duration) *Delete {
	return &Delete{cp: cp, cluster: cluster, clusterId: clusterId, pollEvery: pollEvery}
}

func (d *Delete) payload(leased command.Leased) (payload deletePayload, namespace, function string, err error) {
	if err = command.DecodePayload(leased, &payload); err != nil {
		return payload, "", "", badCommand(err)
	}
	if payload.FunctionId == "" || payload.RequestId == "" || payload.TenantId == "" {
		return payload, "", "", badCommand(errors.New("function.delete without a function, request or tenant id"))
	}
	if leased.ClusterId != d.clusterId {
		return payload, "", "", badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q", leased.ClusterId, d.clusterId))
	}
	if namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return payload, "", "", badCommand(err)
	}
	if function, err = kube.FunctionName(payload.FunctionId); err != nil {
		return payload, "", "", badCommand(err)
	}
	return payload, namespace, function, nil
}

func (d *Delete) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, namespace, function, err := d.payload(leased)
	if err != nil {
		return err
	}
	ofTheFunction := kube.LabelFunctionId + "=" + payload.FunctionId
	if err := d.cluster.Delete(ctx, kube.KnativeServicePath(namespace, function)); err != nil {
		return fmt.Errorf("delete the Knative Service %s: %w", function, err)
	}
	if err := d.cluster.Delete(ctx, cronJobDeletePath(namespace, function)); err != nil {
		return fmt.Errorf("delete the function's CronJob: %w", err)
	}
	if err := d.cluster.DeleteSecrets(ctx, namespace, ofTheFunction); err != nil {
		return fmt.Errorf("delete the versions' Secrets: %w", err)
	}
	if err := d.cluster.DeletePods(ctx, kube.SystemNamespace, ofTheFunction); err != nil {
		return fmt.Errorf("delete the pull pods: %w", err)
	}
	for {
		service, err := d.cluster.KnativeService(ctx, namespace, function)
		if err != nil {
			return fmt.Errorf("read the Knative Service %s: %w", function, err)
		}
		if !service.Exists {
			break
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the Knative Service %s is not gone yet: %w", function, ctx.Err())
		case <-time.After(d.pollEvery):
		}
	}
	logger.Info("function deleted", "service", function)
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, done(""))
}

// GiveUp reads the cluster once more: a delete is done when the cluster no longer has the function, whatever the last
// run met on the way, so a Service already gone ends Done. One still there, or that cannot be read, ends Failed.
func (d *Delete) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload deletePayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.RequestId == "" {
		return nil
	}
	_, namespace, function, err := d.payload(leased)
	if err != nil {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonBadCommand, cause))
	}
	service, err := d.cluster.KnativeService(ctx, namespace, function)
	if err == nil && !service.Exists {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, done(""))
	}
	if err != nil {
		logger.Warn("reading the Knative Service at give-up failed", "error", err)
	}
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, reasonNotDeleted), cause))
}
