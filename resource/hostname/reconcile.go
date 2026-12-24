package hostname

import (
	"context"
	"log/slog"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// Reconcilable mirrors one hostname of a row of GET /internal/reconcile/functions?clusterId=: CurrentState is the
// state the control plane last knew, nil when it knows none.
type Reconcilable struct {
	Id           string  `json:"id"`
	Hostname     string  `json:"hostname"`
	CurrentState *string `json:"currentState"`
}

// Observe reports, for each hostname of one function, whether every part of it is there and its state, and only when
// that differs from what the control plane recorded. A hostname not there is reported only when the control plane
// recorded a state; it records none for one not found already, one Unknown, or one whose operation waits, so an Unknown
// hostname that is gone stays Unknown. It never acts on the cluster or on Cloudflare and never ends a request.
func Observe(ctx context.Context, cp *controlplane.Client, parts Parts, functionId, namespace string, rows []Reconcilable, logger *slog.Logger) error {
	for _, row := range rows {
		if err := checkHostname(row.Hostname); err != nil {
			return err
		}
		seen, err := read(ctx, parts, namespace, row.Hostname)
		if err != nil {
			return err
		}
		recorded := ""
		if row.CurrentState != nil {
			recorded = *row.CurrentState
		}
		body := ObservationBody{Exists: seen.exists()}
		if body.Exists {
			body.Observed = &Observed{State: seen.state()}
			if body.Observed.State == recorded {
				continue
			}
		} else if recorded == "" {
			continue
		}
		if err := sendObservation(ctx, cp, functionId, row.Id, body); err != nil {
			return err
		}
		state := ""
		if body.Observed != nil {
			state = body.Observed.State
		}
		logger.Info("reconcile report sent", "functionId", functionId, "hostnameId", row.Id, "recordedState", recorded, "exists", body.Exists, "state", state)
	}
	return nil
}
