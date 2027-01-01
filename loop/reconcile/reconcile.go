// Package reconcile is the reconciler loop: every interval, each kind in the function cluster the worker runs in
// (titan-ops architecture/provider-and-worker.md#reconciler-is-a-worker-ticker). main.go also runs on a Runner of its own
// the count of the instance-minutes, the sweep of what deleted functions left, and, with a log store set, the pass over
// the CronJobs' runs, which writes into the log store rather than to the control plane. The worker runs inside its
// cluster, so the loop has one cluster, named by FUNCTION_CLUSTER_ID, and no connection to look up. An error skips that
// kind for the cycle; the loop never exits on one.
package reconcile

import (
	"context"
	"log/slog"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
)

// Kind is one resource's reconciler, or another pass over the cluster on an interval. main.go registers them, so this loop
// knows no resource.
type Kind struct {
	Name      string
	Reconcile func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error
}

type Runner struct {
	cp        *controlplane.Client
	clusterId string
	interval  time.Duration
	logger    *slog.Logger
	// kinds run in this order.
	kinds []Kind
}

func NewRunner(cp *controlplane.Client, clusterId string, kinds []Kind, interval time.Duration, logger *slog.Logger) *Runner {
	return &Runner{cp: cp, clusterId: clusterId, interval: interval, logger: logger, kinds: kinds}
}

// Run reconciles at once, then every interval, until ctx ends.
func (r *Runner) Run(ctx context.Context) {
	ticker := time.NewTicker(r.interval)
	defer ticker.Stop()
	for {
		r.Cycle(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// Cycle runs every kind once, then logs one line saying how long each kind took: a kind stuck on a slow read of the
// API server shows there.
func (r *Runner) Cycle(ctx context.Context) {
	startedAt := time.Now()
	durations := []any{}
	for _, kind := range r.kinds {
		if ctx.Err() != nil {
			return
		}
		kindLogger := r.logger.With("kind", kind.Name, "clusterId", r.clusterId)
		kindStartedAt := time.Now()
		err := kind.Reconcile(ctx, r.cp, r.clusterId, kindLogger)
		durations = append(durations, slog.Int64(kind.Name, time.Since(kindStartedAt).Milliseconds()))
		if err != nil && ctx.Err() == nil {
			kindLogger.Warn("reconcile failed; skipping it this cycle", "error", err)
		}
	}
	r.logger.Info("reconcile cluster done", "clusterId", r.clusterId, "totalMs", time.Since(startedAt).Milliseconds(),
		slog.Group("durationsMs", durations...))
}
