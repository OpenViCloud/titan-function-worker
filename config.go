package main

import (
	"errors"
	"fmt"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
)

type config struct {
	cpBaseUrl       string
	cpInternalToken string
	clusterId       string
	healthAddr      string
	pollInterval    time.Duration
	// How many commands run at once (titan-ops features/provider/design.md#tenant-lane says which may).
	commandSlots      int
	reconcileInterval time.Duration
	runsInterval      time.Duration
	network           kube.ClusterNetwork
	// The function cluster's log store; nil when the worker writes no run's stop.
	logs *logStore
	// The Cloudflare zone of the function domain; nil when the worker adds no custom hostname to Cloudflare, as on dev
	// (titan-ops features/ovc-function/design.md#function-custom-domain).
	cloudflare *cloudflareZone
}

type logStore struct {
	url, username, password string
}

type cloudflareZone struct {
	token, zoneId string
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
	if loaded.commandSlots, err = positiveIntOr(lookup, "COMMAND_SLOTS", 4); err != nil {
		return config{}, err
	}
	if loaded.reconcileInterval, err = durationOr(lookup, "RECONCILE_INTERVAL", 2*time.Minute); err != nil {
		return config{}, err
	}
	if loaded.runsInterval, err = durationOr(lookup, "RUNS_INTERVAL", 30*time.Second); err != nil {
		return config{}, err
	}
	if loaded.network, err = clusterNetwork(lookup); err != nil {
		return config{}, err
	}
	if loaded.logs, err = logStoreOf(lookup); err != nil {
		return config{}, err
	}
	if loaded.cloudflare, err = cloudflareZoneOf(lookup); err != nil {
		return config{}, err
	}
	return loaded, nil
}

// cloudflareZoneOf reads the zone and its token, both or neither: a token without its zone, or the reverse, would leave
// every hostname without its custom hostname without a word.
func cloudflareZoneOf(lookup func(string) string) (*cloudflareZone, error) {
	zone := cloudflareZone{token: lookup("CLOUDFLARE_API_TOKEN"), zoneId: lookup("CLOUDFLARE_ZONE_ID")}
	if zone == (cloudflareZone{}) {
		return nil, nil
	}
	if zone.token == "" || zone.zoneId == "" {
		return nil, errors.New("CLOUDFLARE_API_TOKEN and CLOUDFLARE_ZONE_ID go together: set both, or neither")
	}
	return &zone, nil
}

// logStoreOf reads the log store, all three variables or none: half of it would leave the lines unwritten without a
// word.
func logStoreOf(lookup func(string) string) (*logStore, error) {
	store := logStore{url: lookup("VICTORIALOGS_URL"), username: lookup("VICTORIALOGS_USERNAME"), password: lookup("VICTORIALOGS_PASSWORD")}
	if store == (logStore{}) {
		return nil, nil
	}
	if store.url == "" || store.username == "" || store.password == "" {
		return nil, errors.New("VICTORIALOGS_URL, VICTORIALOGS_USERNAME and VICTORIALOGS_PASSWORD go together: set all three, or none")
	}
	return &store, nil
}

// clusterNetwork reads the ranges a tenant's pod may not reach (titan-ops features/ovc-function/design.md#k8s-templates).
// A tenant's namespace made without them would leave the cluster open to its pods, so a missing or wrong range stops
// the worker at boot, checked as every deploy's namespace checks it, rather than fail each deploy.
func clusterNetwork(lookup func(string) string) (kube.ClusterNetwork, error) {
	network := kube.ClusterNetwork{}
	for _, field := range []struct {
		key    string
		target *[]string
	}{{"POD_CIDRS", &network.PodCidrs}, {"SERVICE_CIDRS", &network.ServiceCidrs}, {"NODE_CIDRS", &network.NodeCidrs}} {
		raw := lookup(field.key)
		if strings.TrimSpace(raw) == "" {
			return kube.ClusterNetwork{}, fmt.Errorf("%s is required: the cluster's ranges, comma-separated, that a tenant's pod may not reach", field.key)
		}
		for _, cidr := range strings.Split(raw, ",") {
			cidr = strings.TrimSpace(cidr)
			if _, err := netip.ParsePrefix(cidr); err != nil {
				return kube.ClusterNetwork{}, fmt.Errorf("%s: %w", field.key, err)
			}
			*field.target = append(*field.target, cidr)
		}
	}
	if _, err := kube.TenantNamespace("00000000-0000-0000-0000-000000000000", kube.TenantQuota{}, kube.ContainerLimits{}, network); err != nil {
		return kube.ClusterNetwork{}, fmt.Errorf("POD_CIDRS, SERVICE_CIDRS, NODE_CIDRS: %w", err)
	}
	return network, nil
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

func positiveIntOr(lookup func(string) string, key string, fallback int) (int, error) {
	raw := lookup(key)
	if raw == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(raw)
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
