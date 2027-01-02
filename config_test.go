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

// required: every variable without a default, set.
func required() map[string]string {
	return map[string]string{
		"CP_BASE_URL": "http://cp", "CP_INTERNAL_TOKEN": "t", "FUNCTION_CLUSTER_ID": "fn-local",
		"POD_CIDRS": "10.42.0.0/16", "SERVICE_CIDRS": "10.43.0.0/16", "NODE_CIDRS": "192.168.0.0/24",
	}
}

func TestLoadConfig_WithoutAnyRequiredVariable_DoesNotStart(t *testing.T) {
	for key := range required() {
		values := required()
		delete(values, key)
		if _, err := loadConfig(lookupFrom(values)); err == nil {
			t.Errorf("without %s: started", key)
		}
	}
}

func TestLoadConfig_ReadsTheClusterTheIntervalsAndTheRanges(t *testing.T) {
	values := required()
	values["POLL_INTERVAL"], values["HEALTH_ADDR"] = "5s", "127.0.0.1:10380"
	values["POD_CIDRS"], values["SERVICE_CIDRS"], values["NODE_CIDRS"] = "10.42.0.0/16, fd42:42::/56", "10.43.0.0/16,fd43::/112", "192.168.0.0/24,fd00:1::/64"

	loaded, err := loadConfig(lookupFrom(values))

	if err != nil || loaded.clusterId != "fn-local" || loaded.pollInterval != 5*time.Second ||
		loaded.reconcileInterval != 2*time.Minute || loaded.healthAddr != "127.0.0.1:10380" {
		t.Fatalf("err %v, config %+v", err, loaded)
	}
	if strings.Join(loaded.network.PodCidrs, " ") != "10.42.0.0/16 fd42:42::/56" || strings.Join(loaded.network.ServiceCidrs, " ") != "10.43.0.0/16 fd43::/112" ||
		strings.Join(loaded.network.NodeCidrs, " ") != "192.168.0.0/24 fd00:1::/64" {
		t.Fatalf("network %+v", loaded.network)
	}
}

func TestLoadConfig_ABadInterval_DoesNotStart(t *testing.T) {
	for _, raw := range []string{"soon", "0s", "-1m"} {
		values := required()
		values["RECONCILE_INTERVAL"] = raw
		if _, err := loadConfig(lookupFrom(values)); err == nil {
			t.Errorf("RECONCILE_INTERVAL=%s: started", raw)
		}
	}
}

// A tenant's pod would reach the cluster's own ranges: the error names the variable to fix.
func TestLoadConfig_ARangeThatIsNoRange_OrAFamilyMissingItsRanges_DoesNotStart(t *testing.T) {
	for key, raw := range map[string]string{
		"POD_CIDRS":     "10.42.0.0/16,",
		"SERVICE_CIDRS": "10.43.0.0",
		"NODE_CIDRS":    " , ",
	} {
		values := required()
		values[key] = raw
		if _, err := loadConfig(lookupFrom(values)); err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("%s=%q: err %v", key, raw, err)
		}
	}
	values := required()
	values["POD_CIDRS"] = "10.42.0.0/16,fd42:42::/56"
	if _, err := loadConfig(lookupFrom(values)); err == nil || !strings.Contains(err.Error(), "POD_CIDRS") {
		t.Errorf("IPv6 pods without an IPv6 service or node range: err %v", err)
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
	routes := routes(nil, nil, config{})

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
	routes := routes(nil, nil, config{})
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

// The log store is optional: without it the worker runs every command and writes no run's stop. Half of it set is a
// mistake that would leave the lines unwritten without a word, so it stops the worker.
func TestLoadConfig_TheLogStore_IsAllOrNothing(t *testing.T) {
	loaded, err := loadConfig(lookupFrom(required()))
	if err != nil || loaded.logs != nil {
		t.Fatalf("without a store: err %v, logs %+v", err, loaded.logs)
	}

	values := required()
	values["VICTORIALOGS_URL"], values["VICTORIALOGS_USERNAME"], values["VICTORIALOGS_PASSWORD"] = "http://127.0.0.1:9428", "titan", "p"
	values["RUNS_INTERVAL"] = "10s"
	loaded, err = loadConfig(lookupFrom(values))
	if err != nil || loaded.logs == nil || *loaded.logs != (logStore{url: "http://127.0.0.1:9428", username: "titan", password: "p"}) ||
		loaded.runsInterval != 10*time.Second {
		t.Fatalf("err %v, config %+v", err, loaded)
	}
	if loaded, _ := loadConfig(lookupFrom(required())); loaded.runsInterval != 30*time.Second {
		t.Fatalf("runs interval %s", loaded.runsInterval)
	}

	for _, missing := range []string{"VICTORIALOGS_URL", "VICTORIALOGS_USERNAME", "VICTORIALOGS_PASSWORD"} {
		partial := map[string]string{}
		for key, value := range values {
			partial[key] = value
		}
		delete(partial, missing)
		if _, err := loadConfig(lookupFrom(partial)); err == nil || !strings.Contains(err.Error(), "VICTORIALOGS_") || strings.Contains(err.Error(), "p\"") {
			t.Errorf("without %s: err %v", missing, err)
		}
	}
}

func TestRoutes_SuspendAndResume_AreRoutedWithATimeout(t *testing.T) {
	routes := routes(nil, nil, config{})
	for _, kind := range []string{"function.suspend", "function.resume"} {
		if route, found := routes[kind]; !found || route.Timeout <= 0 {
			t.Errorf("%s: %+v", kind, route)
		}
	}
}

func TestLoadConfig_Cloudflare_IsAllOrNothing_AndNeverSaysTheToken(t *testing.T) {
	loaded, err := loadConfig(lookupFrom(required()))
	if err != nil || loaded.cloudflare != nil {
		t.Fatalf("without Cloudflare: err %v, cloudflare %+v", err, loaded.cloudflare)
	}

	values := required()
	values["CLOUDFLARE_API_TOKEN"], values["CLOUDFLARE_ZONE_ID"] = "cf-secret", "zone123"
	loaded, err = loadConfig(lookupFrom(values))
	if err != nil || loaded.cloudflare == nil || *loaded.cloudflare != (cloudflareZone{token: "cf-secret", zoneId: "zone123"}) {
		t.Fatalf("err %v, cloudflare %+v", err, loaded.cloudflare)
	}

	for _, missing := range []string{"CLOUDFLARE_API_TOKEN", "CLOUDFLARE_ZONE_ID"} {
		partial := map[string]string{}
		for key, value := range values {
			partial[key] = value
		}
		delete(partial, missing)
		if _, err := loadConfig(lookupFrom(partial)); err == nil || !strings.Contains(err.Error(), "CLOUDFLARE_") || strings.Contains(err.Error(), "cf-secret") {
			t.Errorf("without %s: err %v", missing, err)
		}
	}
}

func TestRoutes_TheHostnameKinds_AreRoutedWithATimeout(t *testing.T) {
	routes := routes(nil, nil, config{})
	for _, kind := range []string{"function.hostname-create", "function.hostname-delete"} {
		if route, found := routes[kind]; !found || route.Timeout <= 0 {
			t.Errorf("%s: %+v", kind, route)
		}
	}
}

func TestHostnameParts_HaveCloudflareOnlyWhenItIsConfigured(t *testing.T) {
	if parts := hostnameParts(nil, config{}); parts.Edge != nil {
		t.Errorf("without Cloudflare: %+v", parts)
	}
	if parts := hostnameParts(nil, config{cloudflare: &cloudflareZone{token: "t", zoneId: "z"}}); parts.Edge == nil {
		t.Errorf("with Cloudflare: %+v", parts)
	}
}

func TestLoadConfig_ReadsTheCommandSlots(t *testing.T) {
	for raw, want := range map[string]int{"": 4, "1": 1, "7": 7} {
		values := required()
		values["COMMAND_SLOTS"] = raw
		if loaded, err := loadConfig(lookupFrom(values)); err != nil || loaded.commandSlots != want {
			t.Errorf("COMMAND_SLOTS=%q: err %v, slots %d, want %d", raw, err, loaded.commandSlots, want)
		}
	}
	for _, raw := range []string{"0", "-1", "four"} {
		values := required()
		values["COMMAND_SLOTS"] = raw
		if _, err := loadConfig(lookupFrom(values)); err == nil || !strings.Contains(err.Error(), "COMMAND_SLOTS") {
			t.Errorf("COMMAND_SLOTS=%q: err %v", raw, err)
		}
	}
}
