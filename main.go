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

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/loop/reconcile"
	"github.com/OpenViCloud/titan-function-worker/resource/runtime"
)

const (
	// A pull of a runtime image onto every node: up to three pull pods per node, each ending at its 240 s deadline.
	runtimeSyncTimeout = 15 * time.Minute
	// How often a sync reads the nodes' images while the pull pods run.
	runtimeSyncPollEvery = 2 * time.Second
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
		command.NewLoop(cp, routes(cp, cluster, loaded.clusterId), loaded.pollInterval, logger),
		reconcile.NewRunner(cp, loaded.clusterId, reconcilers(cluster), loaded.reconcileInterval, logger),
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
		"pollInterval", loaded.pollInterval, "reconcileInterval", loaded.reconcileInterval)

	<-ctx.Done()
	logger.Info("shutting down")
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = health.Shutdown(shutdownCtx)
	stopped.Wait()
}

// routes: every kind this worker runs, each with the longest it may take. A nil client or cluster builds the table for
// the tests that read only its kinds and timeouts.
func routes(cp *controlplane.Client, cluster runtime.Cluster, clusterId string) map[string]command.Route {
	return map[string]command.Route{
		"function-runtime.sync": {Handler: runtime.NewSync(cp, cluster, clusterId, runtimeSyncPollEvery), Timeout: runtimeSyncTimeout},
	}
}

func reconcilers(cluster runtime.Cluster) []reconcile.Kind {
	return []reconcile.Kind{
		{Name: "function-runtimes", Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			return runtime.Reconcile(ctx, cp, cluster, clusterId, logger)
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
