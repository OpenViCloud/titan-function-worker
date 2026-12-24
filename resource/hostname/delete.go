package hostname

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
)

// deletePayload mirrors the control plane's function.hostname-delete payload.
type deletePayload struct {
	FunctionId string `json:"functionId"`
	HostnameId string `json:"hostnameId"`
	RequestId  string `json:"requestId"`
	TenantId   string `json:"tenantId"`
	Hostname   string `json:"hostname"`
}

// Delete removes the hostname's mapping, its claim and its custom hostname, skipping what is not there (an add that
// gave up may have made only a part), and ends Done.
type Delete struct {
	cp        *controlplane.Client
	parts     Parts
	clusterId string
}

func NewDelete(cp *controlplane.Client, parts Parts, clusterId string) *Delete {
	return &Delete{cp: cp, parts: parts, clusterId: clusterId}
}

func (d *Delete) payload(leased command.Leased) (payload deletePayload, namespace string, err error) {
	if err = command.DecodePayload(leased, &payload); err != nil {
		return payload, "", badCommand(err)
	}
	if payload.FunctionId == "" || payload.HostnameId == "" || payload.RequestId == "" || payload.TenantId == "" {
		return payload, "", badCommand(errors.New("function.hostname-delete without a function, hostname, request or tenant id"))
	}
	if leased.ClusterId != d.clusterId {
		return payload, "", badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q", leased.ClusterId, d.clusterId))
	}
	if err = checkHostname(payload.Hostname); err != nil {
		return payload, "", err
	}
	if namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return payload, "", badCommand(err)
	}
	return payload, namespace, nil
}

func (d *Delete) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, namespace, err := d.payload(leased)
	if err != nil {
		return err
	}
	if err := remove(ctx, d.parts, namespace, payload.Hostname); err != nil {
		return err
	}
	logger.Info("hostname deleted", "hostname", payload.Hostname)
	return endRequest(ctx, d.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, done(nil))
}

// GiveUp reads the hostname once more: a delete is done when no part is left. Some part still there ends Failed, with
// the state when every part is there; a read that fails ends Failed without one.
func (d *Delete) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload deletePayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.HostnameId == "" || payload.RequestId == "" {
		return nil
	}
	_, namespace, err := d.payload(leased)
	if err != nil {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, failed(reasonBadCommand, cause, nil))
	}
	seen, err := read(ctx, d.parts, namespace, payload.Hostname)
	if err != nil {
		logger.Warn("reading the hostname at give-up failed", "error", err)
		return endRequest(ctx, d.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, failed(reasonNotDeleted, cause, nil))
	}
	if !seen.anyLeft() {
		return endRequest(ctx, d.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, done(nil))
	}
	var observed *Observed
	if seen.exists() {
		observed = &Observed{State: seen.state()}
	}
	return endRequest(ctx, d.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, failed(reasonNotDeleted, cause, observed))
}
