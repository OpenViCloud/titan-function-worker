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
	"github.com/OpenViCloud/titan-function-worker/resource/hostname"
)

// deletePayload mirrors the control plane's function.delete payload. Hostnames are the customer's own hostnames still
// routed to the function, absent from a control plane that sends none.
type deletePayload struct {
	FunctionId string   `json:"functionId"`
	RequestId  string   `json:"requestId"`
	TenantId   string   `json:"tenantId"`
	Hostnames  []string `json:"hostnames"`
}

// Delete takes a function off the cluster: first its own hostnames (their mappings, claims and custom hostnames, before
// the Service they route to), then its Knative Service and its CronJob, any pull pod of its versions, and whatever
// else carries its label of the kinds kube.FunctionObjects reads, then Done once it reads none. The tenant's namespace
// stays: the tenant's other functions live in it (titan-ops features/ovc-function/design.md#function-lifecycle).
type Delete struct {
	cp        *controlplane.Client
	cluster   Cluster
	hostnames hostname.Parts
	clusterId string
	pollEvery time.Duration
}

func NewDelete(cp *controlplane.Client, cluster Cluster, hostnames hostname.Parts, clusterId string, pollEvery time.Duration) *Delete {
	return &Delete{cp: cp, cluster: cluster, hostnames: hostnames, clusterId: clusterId, pollEvery: pollEvery}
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
	if err := hostname.RemoveAll(ctx, d.hostnames, namespace, payload.Hostnames); err != nil {
		return fmt.Errorf("remove the function's hostnames: %w", err)
	}
	ofTheFunction := kube.LabelFunctionId + "=" + payload.FunctionId
	if err := d.cluster.Delete(ctx, kube.KnativeServicePath(namespace, function)); err != nil {
		return fmt.Errorf("delete the Knative Service %s: %w", function, err)
	}
	if err := d.cluster.Delete(ctx, cronJobDeletePath(namespace, function)); err != nil {
		return fmt.Errorf("delete the function's CronJob: %w", err)
	}
	if err := d.cluster.DeletePods(ctx, kube.SystemNamespace, ofTheFunction); err != nil {
		return fmt.Errorf("delete the pull pods: %w", err)
	}
	for {
		left, err := d.cluster.FunctionObjects(ctx, payload.FunctionId)
		if err != nil {
			return err
		}
		if len(left) == 0 {
			break
		}
		for _, object := range left {
			if object.Deleting {
				continue
			}
			if _, err := d.cluster.DeleteFunctionObject(ctx, object); err != nil {
				return fmt.Errorf("delete %s %s: %w", object.Kind, object.Name, err)
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%d objects of the function are not gone yet, the first %s %s: %w", len(left), left[0].Kind, left[0].Name, ctx.Err())
		case <-time.After(d.pollEvery):
		}
	}
	logger.Info("function deleted", "service", function)
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, done(""))
}

// GiveUp reads the cluster once more: a delete is done when the cluster no longer has anything of the function, whatever
// the last run met on the way, so a function kube.FunctionObjects finds nothing of, and no part of its hostnames, ends Done. One
// that has, or that cannot be read, ends Failed.
func (d *Delete) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload deletePayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.RequestId == "" {
		return nil
	}
	_, namespace, _, err := d.payload(leased)
	if err != nil {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonBadCommand, cause))
	}
	left, err := d.cluster.FunctionObjects(ctx, payload.FunctionId)
	if err != nil {
		logger.Warn("reading the function's objects at give-up failed", "error", err)
		return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, reasonNotDeleted), cause))
	}
	aHostnameIsLeft := false
	for _, object := range left {
		if !object.IsOfAHostname() {
			logger.Warn("an object of the function is left at give-up", "objectKind", object.Kind, "name", object.Name)
			return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, reasonNotDeleted), cause))
		}
		aHostnameIsLeft = true
	}
	gone, err := hostname.AllGone(ctx, d.hostnames, namespace, payload.Hostnames)
	if err != nil {
		logger.Warn("reading the function's hostnames at give-up failed", "error", err)
	}
	if err != nil || !gone || aHostnameIsLeft {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, failed(reasonOf(cause, reasonHostnamesNotDeleted), cause))
	}
	return endRequest(ctx, d.cp, payload.FunctionId, payload.RequestId, done(""))
}
