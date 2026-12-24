package hostname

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

// createPayload mirrors the control plane's function.hostname-create payload. Service is the function's Knative
// Service, which the mapping points at.
type createPayload struct {
	FunctionId string `json:"functionId"`
	HostnameId string `json:"hostnameId"`
	RequestId  string `json:"requestId"`
	TenantId   string `json:"tenantId"`
	Hostname   string `json:"hostname"`
	Service    string `json:"service"`
}

// Create claims the hostname for the tenant's namespace, maps it to the function's Knative Service, waits for the
// mapping to be Ready, then adds the custom hostname to Cloudflare (or finds the one an earlier run added), and ends
// Done with the state Cloudflare gives (Active without Cloudflare): the customer's CNAME and the certificate come after,
// which the reconciler reads.
type Create struct {
	cp        *controlplane.Client
	parts     Parts
	clusterId string
	pollEvery time.Duration
}

func NewCreate(cp *controlplane.Client, parts Parts, clusterId string, pollEvery time.Duration) *Create {
	return &Create{cp: cp, parts: parts, clusterId: clusterId, pollEvery: pollEvery}
}

func (c *Create) payload(leased command.Leased) (payload createPayload, namespace string, err error) {
	if err = command.DecodePayload(leased, &payload); err != nil {
		return payload, "", badCommand(err)
	}
	if payload.FunctionId == "" || payload.HostnameId == "" || payload.RequestId == "" || payload.TenantId == "" || payload.Service == "" {
		return payload, "", badCommand(errors.New("function.hostname-create without a function, hostname, request or tenant id, or a service"))
	}
	if leased.ClusterId != c.clusterId {
		return payload, "", badCommand(fmt.Errorf("a command for cluster %q; this worker runs in cluster %q", leased.ClusterId, c.clusterId))
	}
	if err = checkHostname(payload.Hostname); err != nil {
		return payload, "", err
	}
	if namespace, err = kube.NamespaceOf(payload.TenantId); err != nil {
		return payload, "", badCommand(err)
	}
	return payload, namespace, nil
}

func (c *Create) Run(ctx context.Context, leased command.Leased, logger *slog.Logger) error {
	payload, namespace, err := c.payload(leased)
	if err != nil {
		return err
	}
	claim, err := c.parts.Cluster.ReadDomainClaim(ctx, payload.Hostname)
	if err != nil {
		return fmt.Errorf("read the claim of %s: %w", payload.Hostname, err)
	}
	if claim.Exists && claim.Namespace != namespace {
		return claimTakenError{hostname: payload.Hostname, namespace: claim.Namespace}
	}
	if err := c.parts.Cluster.Apply(ctx, kube.DomainClaim(payload.Hostname, namespace, payload.FunctionId)); err != nil {
		return fmt.Errorf("claim %s: %w", payload.Hostname, err)
	}
	if err := c.parts.Cluster.Apply(ctx, kube.DomainMapping(payload.Hostname, namespace, payload.FunctionId, payload.Service)); err != nil {
		return fmt.Errorf("map %s: %w", payload.Hostname, err)
	}
	if err := c.waitForTheMapping(ctx, namespace, payload.Hostname); err != nil {
		return err
	}
	observed := &Observed{State: StateActive}
	if c.parts.Edge != nil {
		custom, err := c.parts.Edge.Find(ctx, payload.Hostname)
		if err != nil {
			return fmt.Errorf("read the custom hostname %s: %w", payload.Hostname, err)
		}
		if custom == nil {
			created, err := c.parts.Edge.Create(ctx, payload.Hostname)
			if err != nil {
				return fmt.Errorf("add the custom hostname %s: %w", payload.Hostname, err)
			}
			custom = &created
		}
		observed.State = stateOf(custom)
	}
	logger.Info("hostname added", "hostname", payload.Hostname, "state", observed.State)
	return endRequest(ctx, c.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, done(observed))
}

// waitForTheMapping reads the mapping until Knative says it is Ready. Not Ready by the run's end is a retry: Knative
// may still be reconciling the claim the run just applied.
func (c *Create) waitForTheMapping(ctx context.Context, namespace, hostname string) error {
	for {
		mapping, err := c.parts.Cluster.ReadDomainMapping(ctx, namespace, hostname)
		if err != nil {
			return fmt.Errorf("read the mapping of %s: %w", hostname, err)
		}
		if mapping.Ready == "True" {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("the mapping of %s is not Ready (%s %s): %w", hostname, mapping.Reason, mapping.Message, ctx.Err())
		case <-time.After(c.pollEvery):
		}
	}
}

// GiveUp reads the hostname once more: an add is done when every part is there, whatever the last run met on the way,
// so it ends Done with the state it reads. Anything less, or a read that fails, ends Failed without a state: the
// customer deletes the hostname, and the delete removes the parts that were made.
func (c *Create) GiveUp(ctx context.Context, leased command.Leased, cause error, logger *slog.Logger) error {
	var payload createPayload
	if err := command.DecodePayload(leased, &payload); err != nil || payload.FunctionId == "" || payload.HostnameId == "" || payload.RequestId == "" {
		return nil
	}
	_, namespace, err := c.payload(leased)
	if err != nil {
		return endRequest(ctx, c.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, failed(reasonBadCommand, cause, nil))
	}
	seen, err := read(ctx, c.parts, namespace, payload.Hostname)
	if err == nil && seen.exists() {
		return endRequest(ctx, c.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, done(&Observed{State: seen.state()}))
	}
	if err != nil {
		logger.Warn("reading the hostname at give-up failed", "error", err)
	}
	return endRequest(ctx, c.cp, payload.FunctionId, payload.HostnameId, payload.RequestId, failed(reasonNotAdded, cause, nil))
}
