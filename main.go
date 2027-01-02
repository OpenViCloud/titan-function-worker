// function-worker leases the function service's provider commands from the control plane and runs them on the function
// cluster it runs in, the one component that writes that cluster's Kubernetes API
// (titan-ops features/ovc-function/design.md#components). The Incus worker runs every other kind: each kind belongs to
// exactly one worker (titan-ops architecture/provider-commands.md#provider-command-table).
package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/OpenViCloud/titan-function-worker/cloudflare"
	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/loop/reconcile"
	"github.com/OpenViCloud/titan-function-worker/resource/function"
	"github.com/OpenViCloud/titan-function-worker/resource/hostname"
	"github.com/OpenViCloud/titan-function-worker/resource/runtime"
	"github.com/OpenViCloud/titan-function-worker/victorialogs"
)

const (
	// A pull of a runtime image onto every node: up to three pull pods per node, each ending at its 240 s deadline.
	runtimeSyncTimeout = 15 * time.Minute
	// The same pull of the function image, then the wait for its revision: three rounds of 240 s alone pass 10 min.
	functionDeployTimeout = 15 * time.Minute
	// A handful of deletes, then the wait for Knative and the garbage collector to remove what those objects own.
	functionDeleteTimeout = 2 * time.Minute
	// A suspend or a resume is two reads and up to three applies.
	functionSuspensionTimeout = 2 * time.Minute
	// An add is two applies, the wait for the mapping (Ready under 2 s when measured on prd) and two calls to Cloudflare;
	// a delete is up to five calls.
	hostnameTimeout = 3 * time.Minute
	// How often a sync, a deploy or a delete reads the cluster while it waits.
	pollEvery = 2 * time.Second
	// One count is one minute of each instance, and the minutes of the cron runs that ended, to the control plane's meter, so this is not a setting
	// (titan-ops features/ovc-function/design.md#function-billing).
	usageEvery = time.Minute
	// What is left of a deleted function holds no request and no customer: a pass every ten minutes, and one at the start.
	sweepEvery = 10 * time.Minute
)

// runner is one loop the process runs until it is told to stop.
type runner interface {
	Run(ctx context.Context)
}

func main() {
	logger := slog.New(slog.NewTextHandler(os.Stdout, nil)).With("worker", hostnameOrUnknown())
	loaded, err := loadConfig(os.Getenv)
	if err != nil {
		logger.Error("function-worker cannot start", "error", err)
		os.Exit(1)
	}
	cluster, err := kube.InCluster()
	if err != nil {
		logger.Error("function-worker cannot start", "error", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()

	cp := controlplane.New(loaded.cpBaseUrl, loaded.cpInternalToken)
	running := []runner{
		commandLoop(cp, cluster, loaded, logger),
		reconcile.NewRunner(cp, loaded.clusterId, reconcilers(cluster, hostnameParts(cluster, loaded)), loaded.reconcileInterval, logger),
	}
	// The instance-minutes (instances alive, cron runs that ended), counted every minute for the meter; the same loop as the reconciler, a pass of its own.
	running = append(running, reconcile.NewRunner(cp, loaded.clusterId, usageCounters(cluster), usageEvery, logger))
	// What is left of the functions the control plane records as Deleted: the one pass that deletes without a command.
	running = append(running, reconcile.NewRunner(cp, loaded.clusterId, sweepers(cluster), sweepEvery, logger))
	// Its own interval: a run's Job goes 300 s after it ended at the latest (template 3 keeps five runs of each kind).
	if loaded.logs != nil {
		store := victorialogs.New(loaded.logs.url, loaded.logs.username, loaded.logs.password, &http.Client{Timeout: 30 * time.Second})
		running = append(running, reconcile.NewRunner(cp, loaded.clusterId, runLoggers(cluster, store), loaded.runsInterval, logger))
	}
	health := healthServer(loaded.healthAddr)

	var stopped sync.WaitGroup
	for _, loop := range running {
		stopped.Go(func() { loop.Run(ctx) })
	}
	go func() {
		err := health.ListenAndServe()
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			logger.Error("health server stopped", "error", err)
			stop()
		}
	}()
	logger.Info("function-worker started", "controlPlane", loaded.cpBaseUrl, "clusterId", loaded.clusterId,
		"pollInterval", loaded.pollInterval, "commandSlots", loaded.commandSlots, "reconcileInterval", loaded.reconcileInterval, "logsRuns", loaded.logs != nil,
		"cloudflare", loaded.cloudflare != nil)

	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = health.Shutdown(shutdownCtx)
	stopped.Wait()
}

// commandLoop runs every kind on a pool of command slots.
func commandLoop(cp *controlplane.Client, cluster *kube.Client, loaded config, logger *slog.Logger) runner {
	return command.NewPool(cp, routes(cp, cluster, loaded), loaded.pollInterval, loaded.commandSlots, logger)
}

// routes: every kind this worker runs, each with the longest it may take. A nil client or cluster builds the table for
// the tests that read only its kinds and timeouts.
func routes(cp *controlplane.Client, cluster *kube.Client, loaded config) map[string]command.Route {
	hostnames := hostnameParts(cluster, loaded)
	return map[string]command.Route{
		"function-runtime.sync":    {Handler: runtime.NewSync(cp, cluster, loaded.clusterId, pollEvery), Timeout: runtimeSyncTimeout},
		"function.deploy":          {Handler: function.NewDeploy(cp, cluster, loaded.clusterId, loaded.network, pollEvery), Timeout: functionDeployTimeout},
		"function.delete":          {Handler: function.NewDelete(cp, cluster, hostnames, loaded.clusterId, pollEvery), Timeout: functionDeleteTimeout},
		"function.suspend":         {Handler: function.NewSuspend(cp, cluster, loaded.clusterId), Timeout: functionSuspensionTimeout},
		"function.resume":          {Handler: function.NewResume(cp, cluster, loaded.clusterId), Timeout: functionSuspensionTimeout},
		"function.hostname-create": {Handler: hostname.NewCreate(cp, hostnames, loaded.clusterId, pollEvery), Timeout: hostnameTimeout},
		"function.hostname-delete": {Handler: hostname.NewDelete(cp, hostnames, loaded.clusterId), Timeout: hostnameTimeout},
	}
}

// hostnameParts: the cluster, and Cloudflare only when it is configured.
func hostnameParts(cluster *kube.Client, loaded config) hostname.Parts {
	parts := hostname.Parts{Cluster: cluster}
	if loaded.cloudflare != nil {
		parts.Edge = cloudflare.New(cloudflare.ApiUrl, loaded.cloudflare.token, loaded.cloudflare.zoneId, &http.Client{Timeout: 30 * time.Second})
	}
	return parts
}

// runLoggers: the one kind of the runs' runner, which writes into the log store, not to the control plane.
func runLoggers(cluster *kube.Client, store *victorialogs.Client) []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "function-runs", Reconcile: func(ctx context.Context, _ *controlplane.Client, _ string, logger *slog.Logger) error {
			return function.LogRuns(ctx, cluster, store, logger)
		}},
	}
}

// sweepers: the one kind of the sweep's runner, which deletes what is left of deleted functions.
func sweepers(cluster *kube.Client) []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "function-leftovers", Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			return function.Sweep(ctx, cp, cluster, clusterId, logger)
		}},
	}
}

// usageCounters: the one kind of the usage runner, which sends the control plane the count of the instance-minutes.
func usageCounters(cluster *kube.Client) []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "function-usage", Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			return function.ReportUsage(ctx, cp, cluster, clusterId, time.Now, logger)
		}},
	}
}

func reconcilers(cluster *kube.Client, hostnames hostname.Parts) []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "function-runtimes", Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			return runtime.Reconcile(ctx, cp, cluster, clusterId, logger)
		}},
		{Name: "functions", Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			return function.Reconcile(ctx, cp, cluster, hostnames, clusterId, logger)
		}},
	}
}

func healthServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, "ok")
	})
	return &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
}
