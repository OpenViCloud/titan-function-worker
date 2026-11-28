package main

import (
	"errors"
	"fmt"
	"os"
	"time"
)

type config struct {
	cpBaseUrl         string
	cpInternalToken   string
	clusterId         string
	healthAddr        string
	pollInterval      time.Duration
	reconcileInterval time.Duration
}

// loadConfig reads the environment through lookup. The control plane and the cluster the worker runs in are required:
// the worker does nothing useful without either, so it stops at boot rather than run blind.
func loadConfig(lookup func(string) string) (config, error) {
	loaded := config{
		cpBaseUrl:       lookup("CP_BASE_URL"),
		cpInternalToken: lookup("CP_INTERNAL_TOKEN"),
		clusterId:       lookup("FUNCTION_CLUSTER_ID"),
		healthAddr:      valueOr(lookup("HEALTH_ADDR"), ":8080"),
	}
	if loaded.cpBaseUrl == "" || loaded.cpInternalToken == "" {
		return config{}, errors.New("CP_BASE_URL and CP_INTERNAL_TOKEN are required")
	}
	// The id of this function cluster in the control plane's FunctionClusters (titan-ops features/ovc-function/design.md#function-cluster-ops).
	if loaded.clusterId == "" {
		return config{}, errors.New("FUNCTION_CLUSTER_ID is required: the id of the function cluster the worker runs in")
	}
	var err error
	if loaded.pollInterval, err = durationOr(lookup, "POLL_INTERVAL", 2*time.Second); err != nil {
		return config{}, err
	}
	if loaded.reconcileInterval, err = durationOr(lookup, "RECONCILE_INTERVAL", 2*time.Minute); err != nil {
		return config{}, err
	}
	return loaded, nil
}

func valueOr(value string, fallback string) string {
	if value == "" {
		return fallback
	}
	return value
}

func durationOr(lookup func(string) string, key string, fallback time.Duration) (time.Duration, error) {
	raw := lookup(key)
	if raw == "" {
		return fallback, nil
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("%s: %w", key, err)
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be positive, got %s", key, raw)
	}
	return parsed, nil
}

func hostnameOrUnknown() string {
	name, err := os.Hostname()
	if err != nil {
		return "unknown"
	}
	return name
}
