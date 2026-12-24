package kube

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

const (
	domainHostname = "api.example.com"
	domainTenant   = "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90"
	domainFunction = "5f0e6b2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
)

func TestDomainClaim_IsClusterScoped_NamedByTheHostname_AndGivesItToTheTenantsNamespace(t *testing.T) {
	claim := DomainClaim(domainHostname, domainTenant, domainFunction)

	path, err := PathOf(claim)
	if err != nil {
		t.Fatal(err)
	}
	if path != "/apis/networking.internal.knative.dev/v1alpha1/clusterdomainclaims/api.example.com" || path != DomainClaimPath(domainHostname) {
		t.Errorf("path = %s", path)
	}
	if got := claim["spec"].(map[string]any)["namespace"]; got != domainTenant {
		t.Errorf("spec.namespace = %v", got)
	}
	labels := claim["metadata"].(map[string]any)["labels"].(map[string]string)
	if labels[LabelFunctionId] != domainFunction || labels[LabelManagedBy] != FieldManager {
		t.Errorf("labels = %v", labels)
	}
}

func TestDomainMapping_InTheTenantsNamespace_NamedByTheHostname_PointsAtTheKnativeService(t *testing.T) {
	mapping := DomainMapping(domainHostname, domainTenant, domainFunction, "fn-abc")

	path, err := PathOf(mapping)
	if err != nil {
		t.Fatal(err)
	}
	if path != "/apis/serving.knative.dev/v1beta1/namespaces/"+domainTenant+"/domainmappings/api.example.com" ||
		path != DomainMappingPath(domainTenant, domainHostname) {
		t.Errorf("path = %s", path)
	}
	ref := mapping["spec"].(map[string]any)["ref"].(map[string]any)
	if ref["name"] != "fn-abc" || ref["kind"] != "Service" || ref["apiVersion"] != "serving.knative.dev/v1" {
		t.Errorf("ref = %v", ref)
	}
	labels := mapping["metadata"].(map[string]any)["labels"].(map[string]string)
	if labels[LabelFunctionId] != domainFunction || labels[LabelManagedBy] != FieldManager {
		t.Errorf("labels = %v", labels)
	}
}

func domainServer(t *testing.T, answers map[string]string) *Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, found := answers[r.URL.Path]
		if !found {
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`{"kind":"Status","code":404}`))
			return
		}
		w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return New(server.URL, server.Client(), func() (string, error) { return "token", nil })
}

func TestReadDomainClaim_ReadsTheNamespaceItGivesTheName_AndOneNotThereIsNoError(t *testing.T) {
	client := domainServer(t, map[string]string{
		DomainClaimPath(domainHostname): `{"metadata":{"name":"api.example.com"},"spec":{"namespace":"` + domainTenant + `"}}`,
	})

	claim, err := client.ReadDomainClaim(context.Background(), domainHostname)
	if err != nil || claim != (ClaimState{Exists: true, Namespace: domainTenant}) {
		t.Errorf("claim = %+v, %v", claim, err)
	}
	missing, err := client.ReadDomainClaim(context.Background(), "other.example.com")
	if err != nil || missing.Exists {
		t.Errorf("missing = %+v, %v", missing, err)
	}
}

func TestReadDomainMapping_ReadsItsReadyCondition_AndOneNotThereIsNoError(t *testing.T) {
	client := domainServer(t, map[string]string{
		DomainMappingPath(domainTenant, domainHostname): `{"status":{"conditions":[
			{"type":"CertificateProvisioned","status":"True"},
			{"type":"Ready","status":"False","reason":"DomainAlreadyClaimed","message":"The domain name is already in use by another DomainMapping"}]}}`,
	})

	mapping, err := client.ReadDomainMapping(context.Background(), domainTenant, domainHostname)
	want := MappingState{Exists: true, Ready: "False", Reason: "DomainAlreadyClaimed", Message: "The domain name is already in use by another DomainMapping"}
	if err != nil || mapping != want {
		t.Errorf("mapping = %+v, %v", mapping, err)
	}
	missing, err := client.ReadDomainMapping(context.Background(), domainTenant, "other.example.com")
	if err != nil || missing.Exists {
		t.Errorf("missing = %+v, %v", missing, err)
	}
}
