package kube

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type seen struct {
	method, path, query, contentType, auth, body string
}

// apiServer answers every request with status and body, and records what it was sent.
func apiServer(t *testing.T, status int, body string) (*Client, *[]seen) {
	t.Helper()
	requests := []seen{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		requests = append(requests, seen{r.Method, r.URL.Path, r.URL.RawQuery, r.Header.Get("Content-Type"), r.Header.Get("Authorization"), string(raw)})
		w.WriteHeader(status)
		io.WriteString(w, body)
	}))
	t.Cleanup(server.Close)
	tokens := 0
	return New(server.URL+"/", server.Client(), func() (string, error) {
		tokens++
		return "token-" + strings.Repeat("x", tokens), nil
	}), &requests
}

func TestApply_IsAServerSideApply_ByTheWorker_WithAFreshToken(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{}`)
	pod := Object{"apiVersion": "v1", "kind": "Pod", "metadata": map[string]any{"name": "p", "namespace": "n"}}

	if err := client.Apply(context.Background(), pod); err != nil {
		t.Fatal(err)
	}
	if err := client.Apply(context.Background(), pod); err != nil {
		t.Fatal(err)
	}

	first := (*requests)[0]
	if first.method != http.MethodPatch || first.path != "/api/v1/namespaces/n/pods/p" ||
		first.contentType != "application/apply-patch+yaml" || first.query != "fieldManager=titan-function-worker&force=true" {
		t.Fatalf("request %+v", first)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(first.body), &sent); err != nil || sent["kind"] != "Pod" {
		t.Fatalf("body %q", first.body)
	}
	if first.auth != "Bearer token-x" || (*requests)[1].auth != "Bearer token-xx" {
		t.Fatalf("the token is read once per request: %q, %q", first.auth, (*requests)[1].auth)
	}
}

func TestPathOf_EachKindTheWorkerWrites(t *testing.T) {
	object := func(apiVersion, kind, namespace string) Object {
		metadata := map[string]any{"name": "x"}
		if namespace != "" {
			metadata["namespace"] = namespace
		}
		return Object{"apiVersion": apiVersion, "kind": kind, "metadata": metadata}
	}
	for want, given := range map[string]Object{
		"/api/v1/namespaces/x":                                      object("v1", "Namespace", ""),
		"/api/v1/namespaces/t/serviceaccounts/x":                    object("v1", "ServiceAccount", "t"),
		"/api/v1/namespaces/t/resourcequotas/x":                     object("v1", "ResourceQuota", "t"),
		"/api/v1/namespaces/t/limitranges/x":                        object("v1", "LimitRange", "t"),
		"/api/v1/namespaces/t/secrets/x":                            object("v1", "Secret", "t"),
		"/apis/networking.k8s.io/v1/namespaces/t/networkpolicies/x": object("networking.k8s.io/v1", "NetworkPolicy", "t"),
		"/apis/batch/v1/namespaces/t/cronjobs/x":                    object("batch/v1", "CronJob", "t"),
		"/apis/serving.knative.dev/v1/namespaces/t/services/x":      object("serving.knative.dev/v1", "Service", "t"),
		"/apis/serving.knative.dev/v1/namespaces/t/revisions/x":     object("serving.knative.dev/v1", "Revision", "t"),
	} {
		if got, err := PathOf(given); err != nil || got != want {
			t.Errorf("%v: %q %v, want %q", given, got, err, want)
		}
	}
	for _, bad := range []Object{
		object("apps/v1", "Deployment", "t"),
		object("v1", "Pod", ""),
		{"apiVersion": "v1", "kind": "Namespace", "metadata": map[string]any{}},
	} {
		if _, err := PathOf(bad); err == nil {
			t.Errorf("%v: no error", bad)
		}
	}
}

func TestHTTPError_A4xxIsPermanent_ButAConflictOrThrottleAndA5xxAreNot(t *testing.T) {
	for status, permanent := range map[int]bool{400: true, 403: true, 404: true, 422: true, 409: false, 429: false, 500: false, 503: false} {
		if got := (&HTTPError{StatusCode: status}).Permanent(); got != permanent {
			t.Errorf("%d: permanent %v, want %v", status, got, permanent)
		}
	}
}

func TestDelete_OfAnObjectAlreadyGone_IsNoError_ButAnotherRefusalIs(t *testing.T) {
	gone, _ := apiServer(t, http.StatusNotFound, `{"reason":"NotFound"}`)
	if err := gone.Delete(context.Background(), "/api/v1/namespaces/n/pods/p"); err != nil {
		t.Fatalf("404: %v", err)
	}
	refused, _ := apiServer(t, http.StatusForbidden, `{"reason":"Forbidden"}`)
	err := refused.Delete(context.Background(), "/api/v1/namespaces/n/pods/p")
	var httpErr *HTTPError
	if !errors.As(err, &httpErr) || httpErr.StatusCode != http.StatusForbidden || !httpErr.Permanent() {
		t.Fatalf("403: %v", err)
	}
}

func TestDeletePods_DeletesTheCollectionOfTheLabel(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{}`)

	if err := client.DeletePods(context.Background(), "titan-function-system", "titan/runtime-id=r1"); err != nil {
		t.Fatal(err)
	}

	request := (*requests)[0]
	if request.method != http.MethodDelete || request.path != "/api/v1/namespaces/titan-function-system/pods" ||
		request.query != "labelSelector=titan%2Fruntime-id%3Dr1" {
		t.Fatalf("request %+v", request)
	}
}

const nodesAnswer = `{"items":[
 {"metadata":{"name":"a"},"status":{"conditions":[{"type":"MemoryPressure","status":"False"},{"type":"Ready","status":"True"}],
  "images":[{"names":["ghcr.io/x/go@sha256:aa","ghcr.io/x/go:1"]},{"names":["localhost:5100/runtime/python@sha256:bb"]}]}},
 {"metadata":{"name":"b"},"status":{"conditions":[{"type":"Ready","status":"False"}],"images":[{"names":["ghcr.io/x/go@sha256:aa"]}]}},
 {"metadata":{"name":"c"},"status":{"conditions":[{"type":"Ready","status":"Unknown"}]}},
 {"metadata":{"name":"d"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`

func TestReadyNodes_AreTheReadyOnes_WithEveryNameOfEveryImage(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, nodesAnswer)

	nodes, err := client.ReadyNodes(context.Background())

	if err != nil || len(nodes) != 2 || nodes[0].Name != "a" || nodes[1].Name != "d" {
		t.Fatalf("nodes %+v, err %v", nodes, err)
	}
	if !nodes[0].HasImage("ghcr.io/x/go@sha256:aa") || !nodes[0].HasImage("localhost:5100/runtime/python@sha256:bb") ||
		nodes[0].HasImage("ghcr.io/x/go@sha256:cc") || nodes[1].HasImage("ghcr.io/x/go@sha256:aa") {
		t.Fatalf("images %+v", nodes)
	}
	if (*requests)[0].path != "/api/v1/nodes" {
		t.Fatalf("read %s", (*requests)[0].path)
	}
}

func TestPod_ReadsThePhaseAndWhetherTheImageWasPulled_AndAPodNotThereIsNoError(t *testing.T) {
	pulled, requests := apiServer(t, http.StatusOK, `{"status":{"phase":"Failed","containerStatuses":[{"imageID":"ghcr.io/x/go@sha256:aa"}]}}`)
	state, err := pulled.Pod(context.Background(), "titan-function-system", "p")
	if err != nil || state != (PodState{Exists: true, Phase: "Failed", ImageID: "ghcr.io/x/go@sha256:aa"}) || (*requests)[0].path != "/api/v1/namespaces/titan-function-system/pods/p" {
		t.Fatalf("%+v %v %v", state, err, *requests)
	}
	pending, _ := apiServer(t, http.StatusOK, `{"status":{"phase":"Pending","containerStatuses":[{"imageID":""}]}}`)
	if state, err := pending.Pod(context.Background(), "n", "p"); err != nil || state != (PodState{Exists: true, Phase: "Pending"}) {
		t.Fatalf("%+v %v", state, err)
	}
	gone, _ := apiServer(t, http.StatusNotFound, `{}`)
	if state, err := gone.Pod(context.Background(), "n", "p"); err != nil || state.Exists {
		t.Fatalf("%+v %v", state, err)
	}
	broken, _ := apiServer(t, http.StatusInternalServerError, `{}`)
	if _, err := broken.Pod(context.Background(), "n", "p"); err == nil {
		t.Fatal("a 500 is an error")
	}
}

func TestInCluster_OutsideACluster_SaysWhy(t *testing.T) {
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	if _, err := InCluster(); err == nil || !strings.Contains(err.Error(), "KUBERNETES_SERVICE_HOST") {
		t.Fatalf("err %v", err)
	}
}

func TestDeleteSecrets_DeletesTheCollectionOfTheLabel(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{}`)

	if err := client.DeleteSecrets(context.Background(), "t-1", "titan/function-id=f1"); err != nil {
		t.Fatal(err)
	}

	request := (*requests)[0]
	if request.method != http.MethodDelete || request.path != "/api/v1/namespaces/t-1/secrets" ||
		request.query != "labelSelector=titan%2Ffunction-id%3Df1" {
		t.Fatalf("request %+v", request)
	}
}

func TestKnativeService_ReadsItsTemplateAndLatestRevisions_AndOneNotThereIsNoError(t *testing.T) {
	found, requests := apiServer(t, http.StatusOK, `{"spec":{"template":{"metadata":{"name":"fn-c"}}},"status":{"latestReadyRevisionName":"fn-a","latestCreatedRevisionName":"fn-b"}}`)
	state, err := found.KnativeService(context.Background(), "t-1", "fn1")
	if err != nil || state != (ServiceState{Exists: true, TemplateRevision: "fn-c", LatestReadyRevision: "fn-a", LatestCreatedRevision: "fn-b"}) ||
		(*requests)[0].method != http.MethodGet || (*requests)[0].path != "/apis/serving.knative.dev/v1/namespaces/t-1/services/fn1" {
		t.Fatalf("%+v %v %v", state, err, *requests)
	}
	gone, _ := apiServer(t, http.StatusNotFound, `{}`)
	if state, err := gone.KnativeService(context.Background(), "t-1", "fn1"); err != nil || state.Exists {
		t.Fatalf("%+v %v", state, err)
	}
	broken, _ := apiServer(t, http.StatusForbidden, `{}`)
	if _, err := broken.KnativeService(context.Background(), "t-1", "fn1"); err == nil {
		t.Fatal("a 403 is an error")
	}
}

func TestRevision_ReadsItsReadyCondition_AndOneNotThereIsNoError(t *testing.T) {
	failed, requests := apiServer(t, http.StatusOK, `{"status":{"conditions":[
		{"type":"Active","status":"Unknown","reason":"Deploying"},
		{"type":"Ready","status":"False","reason":"ExitCode1","message":"Container failed with: boom"}]}}`)
	state, err := failed.Revision(context.Background(), "t-1", "fn1-v1")
	if err != nil || state != (RevisionState{Exists: true, Ready: "False", Reason: "ExitCode1", Message: "Container failed with: boom"}) ||
		(*requests)[0].path != "/apis/serving.knative.dev/v1/namespaces/t-1/revisions/fn1-v1" {
		t.Fatalf("%+v %v %v", state, err, *requests)
	}
	fresh, _ := apiServer(t, http.StatusOK, `{"status":{}}`)
	if state, err := fresh.Revision(context.Background(), "t-1", "fn1-v1"); err != nil || state != (RevisionState{Exists: true}) {
		t.Fatalf("%+v %v", state, err)
	}
	gone, _ := apiServer(t, http.StatusNotFound, `{}`)
	if state, err := gone.Revision(context.Background(), "t-1", "fn1-v1"); err != nil || state.Exists {
		t.Fatalf("%+v %v", state, err)
	}
	broken, _ := apiServer(t, http.StatusInternalServerError, `{}`)
	if _, err := broken.Revision(context.Background(), "t-1", "fn1-v1"); err == nil {
		t.Fatal("a 500 is an error")
	}
}

func TestKnativeServicePath_IsThePathApplyWrites(t *testing.T) {
	service := Object{"apiVersion": "serving.knative.dev/v1", "kind": "Service", "metadata": map[string]any{"name": "fn1", "namespace": "t-1"}}
	if path, err := PathOf(service); err != nil || path != KnativeServicePath("t-1", "fn1") {
		t.Fatalf("%q %v, want %q", path, err, KnativeServicePath("t-1", "fn1"))
	}
}

func TestRevision_ReadsTheMinScaleItKeeps_AndNoneWhenItNamesNone(t *testing.T) {
	kept, _ := apiServer(t, http.StatusOK, `{"metadata":{"annotations":{"autoscaling.knative.dev/min-scale":"3"}},"status":{}}`)
	if state, err := kept.Revision(context.Background(), "t-1", "fn1-v1"); err != nil || state.MinScale != "3" || !KeepsInstances(state.MinScale) {
		t.Fatalf("%+v %v", state, err)
	}
	none, _ := apiServer(t, http.StatusOK, `{"metadata":{"annotations":{}},"status":{}}`)
	if state, err := none.Revision(context.Background(), "t-1", "fn1-v1"); err != nil || state.MinScale != "" || KeepsInstances(state.MinScale) {
		t.Fatalf("%+v %v", state, err)
	}
	for minScale, want := range map[string]bool{"": false, "0": false, "1": true, "10": true} {
		if KeepsInstances(minScale) != want {
			t.Errorf("KeepsInstances(%q) = %v", minScale, !want)
		}
	}
}

func TestNode_HasDigest_UnderAnyName_ButNotAnotherDigest_NorATag(t *testing.T) {
	node := Node{Name: "a", Images: map[string]bool{"localhost:5100/fn/t/f1@sha256:aa": true, "localhost:5100/fn/t/f2:1": true}}

	if !node.HasDigest("localhost:5100/fn/t/f9@sha256:aa") || node.HasDigest("localhost:5100/fn/t/f1@sha256:bb") ||
		node.HasDigest("localhost:5100/fn/t/f2:1") || node.HasDigest("localhost:5100/fn/t/f2") {
		t.Fatalf("images %+v", node.Images)
	}
}
