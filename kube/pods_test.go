package kube

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const podList = `{"items":[
 {"metadata":{"namespace":"t-1","name":"fn-a-00001-deployment-x","labels":{"titan/tenant-id":"T1","titan/function-id":"F1","titan/version-id":"V1"}},
  "status":{"phase":"Running"},
  "spec":{"containers":[{"name":"user-container","resources":{"limits":{"memory":"128Mi","cpu":"125m"}}},{"name":"queue-proxy","resources":{"requests":{"cpu":"25m"},"limits":{"memory":"512Mi"}}}]}},
 {"metadata":{"namespace":"t-1","name":"fn-a-00002-deployment-y","deletionTimestamp":"2026-11-30T09:00:00Z","labels":{"titan/tenant-id":"T1","titan/function-id":"F1","titan/version-id":"V2"}},
  "status":{"phase":"Running"},
  "spec":{"containers":[{"name":"user-container","resources":{"limits":{"memory":"1Gi"}}},{"name":"queue-proxy","resources":{}}]}},
 {"metadata":{"namespace":"t-2","name":"fn-c-function-container-only","labels":{"titan/tenant-id":"T2","titan/function-id":"F2","titan/version-id":"V3"}},
  "status":{"phase":"Running"},
  "spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"2Gi"}}}]}},
 {"metadata":{"namespace":"t-3","name":"no-limit","labels":{"titan/tenant-id":"T3","titan/function-id":"F3","titan/version-id":"V4"}},
  "status":{"phase":"Running"},
  "spec":{"containers":[{"name":"user-container","resources":{}}]}}
]}`

func TestFunctionPods_AsksForTheRunningPodsOfFunctionsLessThePullPodsAndTheCronRuns_AndReadsTheMemoryOfTheFunctionsContainer(t *testing.T) {
	var query string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/pods" {
			t.Errorf("path %s", r.URL.Path)
		}
		query = r.URL.RawQuery
		w.Write([]byte(podList))
	}))
	defer server.Close()
	client := New(server.URL, server.Client(), func() (string, error) { return "token", nil })

	pods, err := client.FunctionPods(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// The API server does the selecting: a function's pods have the id label, a pull pod (which carries it too) the
	// pull-attempt label, a pod of a cron run (which carries it too) the job-name label (a run is counted when it ends:
	// FinishedRuns), and a pod that is not Running holds no sandbox.
	for _, want := range []string{"titan%2Ffunction-id", "%21titan%2Fpull-attempt", "%21batch.kubernetes.io%2Fjob-name", "status.phase%3DRunning"} {
		if !strings.Contains(query, want) {
			t.Errorf("query %q lacks %q", query, want)
		}
	}
	// The memory is the function's container's, not a sidecar's (the queue-proxy of the first pod has a limit of its own).
	// A pod with no memory limit is left out: it cannot be priced, and the LimitRange gives every container one. So is a pod
	// whose only container is named "function": the cron template names its container so, and a cron run is billed when it
	// ends (FinishedRuns), not as an instance.
	if len(pods) != 2 {
		t.Fatalf("pods = %+v", pods)
	}
	byName := map[string]PodUsage{}
	for _, p := range pods {
		byName[p.Name] = p
	}
	if p := byName["fn-a-00001-deployment-x"]; p.MemoryMiB != 128 || p.FunctionId != "F1" || p.TenantId != "T1" || p.VersionId != "V1" {
		t.Errorf("the first pod = %+v", p)
	}
	// A pod being deleted is still Running: its microVM is held until it is gone.
	if p := byName["fn-a-00002-deployment-y"]; p.MemoryMiB != 1024 {
		t.Errorf("the terminating pod = %+v", p)
	}
}

func TestMemoryMiB_ReadsWhatTheAPIServerWrites(t *testing.T) {
	cases := map[string]int{"128Mi": 128, "1Gi": 1024, "2Gi": 2048, "256Mi": 256, "134217728": 128, "131072Ki": 128}
	for text, want := range cases {
		got, ok := memoryMiB(text)
		if !ok || got != want {
			t.Errorf("memoryMiB(%q) = %d, %v; want %d", text, got, ok, want)
		}
	}
	for _, text := range []string{"", "abc", "1.5Gi", "128M", "-1Mi"} {
		if _, ok := memoryMiB(text); ok {
			t.Errorf("memoryMiB(%q) should not parse", text)
		}
	}
}
