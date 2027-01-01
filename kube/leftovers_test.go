package kube

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const tenantNamespace = "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90"

// metadataServer answers each list with the items of its path, and records the requests with their Accept.
func metadataServer(t *testing.T, items map[string]string, deleteStatus int) (*Client, *[]string, *[]string) {
	t.Helper()
	requests, accepts := []string{}, []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		requests = append(requests, strings.TrimSpace(r.Method+" "+r.URL.RequestURI()+" "+string(raw)))
		accepts = append(accepts, r.Header.Get("Accept"))
		if r.Method == http.MethodDelete {
			w.WriteHeader(deleteStatus)
			return
		}
		io.WriteString(w, `{"items":[`+items[r.URL.Path]+`]}`)
	}))
	t.Cleanup(server.Close)
	return New(server.URL, server.Client(), func() (string, error) { return "token", nil }), &requests, &accepts
}

func item(namespace, name, more string) string {
	return `{"metadata":{"namespace":"` + namespace + `","name":"` + name + `","uid":"u-` + name + `","resourceVersion":"7","labels":{"titan/function-id":"f1"}` + more + `}}`
}

func TestFunctionObjects_AsksForMetadataAlone_OfEveryKind(t *testing.T) {
	client, requests, accepts := metadataServer(t, nil, http.StatusOK)

	if _, err := client.FunctionObjects(context.Background(), "f1"); err != nil {
		t.Fatal(err)
	}

	want := []string{
		"GET /apis/serving.knative.dev/v1beta1/domainmappings", "GET /apis/networking.internal.knative.dev/v1alpha1/clusterdomainclaims",
		"GET /apis/serving.knative.dev/v1/services", "GET /apis/serving.knative.dev/v1/revisions",
		"GET /apis/batch/v1/cronjobs", "GET /apis/batch/v1/jobs", "GET /api/v1/secrets",
	}
	if len(*requests) != len(want) {
		t.Fatalf("requests %v", *requests)
	}
	for i, request := range *requests {
		if request != want[i]+"?labelSelector=titan%2Ffunction-id%3Df1" {
			t.Errorf("request %s, want %s of the function", request, want[i])
		}
		// A Secret's values must not reach the worker: nothing but the metadata is acceptable.
		if (*accepts)[i] != "application/json;as=PartialObjectMetadataList;g=meta.k8s.io;v=v1" {
			t.Errorf("%s accepts %q", request, (*accepts)[i])
		}
	}
}

func TestFunctionObjects_LeavesOutWhatIsNotInATenantsNamespace(t *testing.T) {
	client, _, _ := metadataServer(t, map[string]string{
		"/api/v1/secrets": item(tenantNamespace, "kept", "") + "," + item("titan-function-system", "ours", "") + "," +
			item("t-short", "short", "") + "," + item("t-"+strings.Repeat("g", 32), "not-hex", ""),
		"/apis/networking.internal.knative.dev/v1alpha1/clusterdomainclaims": item("", "api.example.com", `,"deletionTimestamp":"2027-01-01T00:00:00Z"`),
	}, http.StatusOK)

	objects, err := client.FunctionObjects(context.Background(), "")

	if err != nil || len(objects) != 2 {
		t.Fatalf("err %v, objects %+v", err, objects)
	}
	if objects[0].Kind != "ClusterDomainClaim" || !objects[0].Deleting || objects[1].Name != "kept" || objects[1].Deleting || objects[1].FunctionId != "f1" {
		t.Fatalf("objects %+v", objects)
	}
}

func TestFunctionObjects_AKindThatCannotBeListed_IsAnError(t *testing.T) {
	client, _ := apiServer(t, http.StatusForbidden, `{}`)

	if objects, err := client.FunctionObjects(context.Background(), ""); err == nil {
		t.Fatalf("objects %v: a list that failed is not an empty one", objects)
	}
}

func TestDeleteFunctionObject_DeletesOnlyTheObjectItRead(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusNotFound, http.StatusConflict} {
		client, requests, _ := metadataServer(t, map[string]string{"/apis/batch/v1/jobs": item(tenantNamespace, "run", "")}, status)
		objects, err := client.FunctionObjects(context.Background(), "")
		if err != nil || len(objects) != 1 {
			t.Fatalf("err %v, objects %v", err, objects)
		}

		isAsked, err := client.DeleteFunctionObject(context.Background(), objects[0])
		if err != nil || isAsked != (status == http.StatusOK) {
			t.Fatalf("%d: asked %v, err %v", status, isAsked, err)
		}

		sent := (*requests)[len(*requests)-1]
		path, body, _ := strings.Cut(strings.TrimPrefix(sent, "DELETE "), " ")
		var options struct {
			PropagationPolicy string `json:"propagationPolicy"`
			Preconditions     struct{ Uid, ResourceVersion string }
		}
		if path != "/apis/batch/v1/namespaces/"+tenantNamespace+"/jobs/run" || json.Unmarshal([]byte(body), &options) != nil ||
			options.PropagationPolicy != "Background" || options.Preconditions.Uid != "u-run" || options.Preconditions.ResourceVersion != "7" {
			t.Fatalf("sent %s", sent)
		}
	}
}

func TestDeleteFunctionObject_ARefusal_IsAnError(t *testing.T) {
	client, _, _ := metadataServer(t, map[string]string{"/apis/batch/v1/jobs": item(tenantNamespace, "run", "")}, http.StatusForbidden)
	objects, _ := client.FunctionObjects(context.Background(), "")

	if isAsked, err := client.DeleteFunctionObject(context.Background(), objects[0]); err == nil || isAsked {
		t.Fatal("a 403 passed as deleted")
	}
}
