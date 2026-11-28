package main

import (
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

func lookupFrom(values map[string]string) func(string) string {
	return func(key string) string { return values[key] }
}

func TestLoadConfig_WithoutTheControlPlaneOrTheCluster_DoesNotStart(t *testing.T) {
	for _, values := range []map[string]string{
		{"CP_INTERNAL_TOKEN": "t", "FUNCTION_CLUSTER_ID": "fn-local"},
		{"CP_BASE_URL": "http://cp", "FUNCTION_CLUSTER_ID": "fn-local"},
		{"CP_BASE_URL": "http://cp", "CP_INTERNAL_TOKEN": "t"},
	} {
		if _, err := loadConfig(lookupFrom(values)); err == nil {
			t.Errorf("%v: started", values)
		}
	}
}

func TestLoadConfig_ReadsTheClusterAndTheIntervals(t *testing.T) {
	loaded, err := loadConfig(lookupFrom(map[string]string{
		"CP_BASE_URL": "http://cp", "CP_INTERNAL_TOKEN": "t", "FUNCTION_CLUSTER_ID": "fn-local",
		"POLL_INTERVAL": "5s", "HEALTH_ADDR": "127.0.0.1:10380",
	}))

	if err != nil || loaded.clusterId != "fn-local" || loaded.pollInterval != 5*time.Second ||
		loaded.reconcileInterval != 2*time.Minute || loaded.healthAddr != "127.0.0.1:10380" {
		t.Fatalf("err %v, config %+v", err, loaded)
	}
}

func TestLoadConfig_ABadInterval_DoesNotStart(t *testing.T) {
	for _, raw := range []string{"soon", "0s", "-1m"} {
		values := map[string]string{"CP_BASE_URL": "http://cp", "CP_INTERNAL_TOKEN": "t", "FUNCTION_CLUSTER_ID": "x", "RECONCILE_INTERVAL": raw}
		if _, err := loadConfig(lookupFrom(values)); err == nil {
			t.Errorf("RECONCILE_INTERVAL=%s: started", raw)
		}
	}
}

// The control plane's kinds, read from its C# source as copied by scripts/sync-kinds.sh rather than retyped: a kind of
// the function service added there and not routed here would stay Pending forever
// (titan-ops architecture/provider-commands.md#provider-command-table).
const providerCommandKindsSource = "contract/ProviderCommandKinds.cs"

var kindConstant = regexp.MustCompile(`public const string \w+ = "([^"]+)";`)

func controlPlaneKinds(t *testing.T) []string {
	t.Helper()
	source, err := os.ReadFile(providerCommandKindsSource)
	if err != nil {
		t.Fatalf("read %s: %v", providerCommandKindsSource, err)
	}
	kinds := []string{}
	for _, match := range kindConstant.FindAllStringSubmatch(string(source), -1) {
		kinds = append(kinds, match[1])
	}
	if len(kinds) == 0 {
		t.Fatalf("no kind constant found in %s", providerCommandKindsSource)
	}
	return kinds
}

// isFunctionKind: the kinds of the function service, which this worker leases and the Incus worker never asks for.
func isFunctionKind(kind string) bool {
	return strings.HasPrefix(kind, "function.") || strings.HasPrefix(kind, "function-runtime.")
}

// A route with no kind yet is allowed: the worker ships a new kind before the control plane enqueues it
// (titan-ops architecture/provider-and-worker.md#contract-changes). The control plane change that adds the first
// function kind also makes its CI job worker-kinds run this test against this repository's main with its own kinds.
func TestRoutes_CoverTheFunctionKinds(t *testing.T) {
	routes := routes(nil, nil, "")

	for _, kind := range controlPlaneKinds(t) {
		if !isFunctionKind(kind) {
			continue
		}
		if route, found := routes[kind]; !found || route.Timeout <= 0 {
			t.Errorf("%s: no route, or a route without a timeout", kind)
		}
	}
}

// Each kind belongs to exactly one worker: a route here for a kind of the Incus worker would lease its commands too.
func TestRoutes_RouteOnlyTheFunctionKinds(t *testing.T) {
	routes := routes(nil, nil, "")
	if len(routes) == 0 {
		t.Fatal("no route at all")
	}
	for kind := range routes {
		if !isFunctionKind(kind) {
			t.Errorf("%s: not a kind of the function service", kind)
		}
	}
}

func TestIsFunctionKind_IsThePrefixOfTheFunctionService(t *testing.T) {
	for kind, want := range map[string]bool{
		"function.deploy": true, "function-runtime.sync": true,
		"functions.deploy": false, "function-secret.create": false, "vm.create": false, "template.sync": false,
	} {
		if got := isFunctionKind(kind); got != want {
			t.Errorf("%s: %v, want %v", kind, got, want)
		}
	}
}
