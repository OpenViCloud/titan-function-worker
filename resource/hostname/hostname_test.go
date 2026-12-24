package hostname

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/cloudflare"
	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

const (
	tenantId   = "0b6f4a7e-6c1d-4f2a-9e3b-2d5c8a1f7e90"
	functionId = "5f0e6b2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
	hostnameId = "7c1d2e3f-4a5b-4c6d-8e7f-9a0b1c2d3e4f"
	requestId  = "1e2d3c4b-5a69-4788-9a0b-c1d2e3f40516"
	clusterId  = "fn-local"
	namespace  = "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90"
	service    = "fn-abc"
	name       = "api.example.com"
)

// fakeCluster: claims by hostname, mappings by "namespace/hostname". A mapping applied is Ready at once unless
// mappingReady says otherwise.
type fakeCluster struct {
	claims       map[string]kube.ClaimState
	mappings     map[string]kube.MappingState
	mappingReady string
	readErr      error
	applyErr     error
	applied      []kube.Object
	deletes      []string
}

func newFakeCluster() *fakeCluster {
	return &fakeCluster{claims: map[string]kube.ClaimState{}, mappings: map[string]kube.MappingState{}, mappingReady: "True"}
}

func (c *fakeCluster) Apply(ctx context.Context, object kube.Object) error {
	if c.applyErr != nil {
		return c.applyErr
	}
	c.applied = append(c.applied, object)
	metadata := object["metadata"].(map[string]any)
	switch object["kind"] {
	case "ClusterDomainClaim":
		c.claims[metadata["name"].(string)] = kube.ClaimState{Exists: true, Namespace: object["spec"].(map[string]any)["namespace"].(string)}
	case "DomainMapping":
		c.mappings[metadata["namespace"].(string)+"/"+metadata["name"].(string)] = kube.MappingState{Exists: true, Ready: c.mappingReady}
	}
	return nil
}

func (c *fakeCluster) Delete(ctx context.Context, path string) error {
	c.deletes = append(c.deletes, path)
	for key := range c.claims {
		if kube.DomainClaimPath(key) == path {
			delete(c.claims, key)
		}
	}
	for key := range c.mappings {
		ns, host, _ := strings.Cut(key, "/")
		if kube.DomainMappingPath(ns, host) == path {
			delete(c.mappings, key)
		}
	}
	return nil
}

func (c *fakeCluster) ReadDomainClaim(ctx context.Context, hostname string) (kube.ClaimState, error) {
	if c.readErr != nil {
		return kube.ClaimState{}, c.readErr
	}
	return c.claims[hostname], nil
}

func (c *fakeCluster) ReadDomainMapping(ctx context.Context, ns, hostname string) (kube.MappingState, error) {
	if c.readErr != nil {
		return kube.MappingState{}, c.readErr
	}
	return c.mappings[ns+"/"+hostname], nil
}

func (c *fakeCluster) placed() {
	c.claims[name] = kube.ClaimState{Exists: true, Namespace: namespace}
	c.mappings[namespace+"/"+name] = kube.MappingState{Exists: true, Ready: "True"}
}

// fakeEdge: Cloudflare's custom hostnames by name.
type fakeEdge struct {
	hostnames map[string]cloudflare.CustomHostname
	onCreate  cloudflare.CustomHostname
	err       error
	creates   int
	deleted   []string
}

func newFakeEdge() *fakeEdge {
	return &fakeEdge{hostnames: map[string]cloudflare.CustomHostname{}, onCreate: cloudflare.CustomHostname{Status: "pending", SslStatus: "initializing"}}
}

func (e *fakeEdge) Find(ctx context.Context, hostname string) (*cloudflare.CustomHostname, error) {
	if e.err != nil {
		return nil, e.err
	}
	found, ok := e.hostnames[hostname]
	if !ok {
		return nil, nil
	}
	return &found, nil
}

func (e *fakeEdge) Create(ctx context.Context, hostname string) (cloudflare.CustomHostname, error) {
	if e.err != nil {
		return cloudflare.CustomHostname{}, e.err
	}
	e.creates++
	created := e.onCreate
	created.Id, created.Hostname = "cf-"+hostname, hostname
	e.hostnames[hostname] = created
	return created, nil
}

func (e *fakeEdge) Delete(ctx context.Context, id string) error {
	if e.err != nil {
		return e.err
	}
	e.deleted = append(e.deleted, id)
	for key, h := range e.hostnames {
		if h.Id == id {
			delete(e.hostnames, key)
		}
	}
	return nil
}

func (e *fakeEdge) placed(status, ssl string) {
	e.hostnames[name] = cloudflare.CustomHostname{Id: "cf-" + name, Hostname: name, Status: status, SslStatus: ssl}
}

func leased(kind string, payload map[string]any) command.Leased {
	raw, _ := json.Marshal(payload)
	return command.Leased{Id: "c1", Kind: kind, ClusterId: clusterId, Payload: raw, Attempt: 1, MaxAttempts: 5}
}

func aCreatePayload() map[string]any {
	return map[string]any{"functionId": functionId, "hostnameId": hostnameId, "requestId": requestId, "tenantId": tenantId,
		"hostname": name, "service": service}
}

func aDeletePayload() map[string]any {
	return map[string]any{"functionId": functionId, "hostnameId": hostnameId, "requestId": requestId, "tenantId": tenantId,
		"hostname": name}
}

const requestPath = "/internal/functions/" + functionId + "/hostnames/" + hostnameId + "/requests/" + requestId

func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func reportOf(t *testing.T, cp *testsupport.ControlPlane, path string) RequestEnd {
	t.Helper()
	requests := cp.RequestsTo("PATCH " + path)
	if len(requests) != 1 {
		t.Fatalf("requests to %s: %+v", path, cp.Requests())
	}
	var end RequestEnd
	if err := json.Unmarshal([]byte(requests[0].Body), &end); err != nil {
		t.Fatal(err)
	}
	return end
}

func state(s string) *Observed { return &Observed{State: s} }

// ---- the state

func TestStateOf_TheCnameFirst_ThenTheCertificate(t *testing.T) {
	for want, h := range map[string]cloudflare.CustomHostname{
		StateWaitingForDns:         {Status: "pending", SslStatus: "pending_validation"},
		StateWaitingForCertificate: {Status: "active", SslStatus: "pending_validation"},
		StateActive:                {Status: "active", SslStatus: "active"},
	} {
		if got := stateOf(&h); got != want {
			t.Errorf("%+v: %s, want %s", h, got, want)
		}
	}
	if got := stateOf(nil); got != StateActive {
		t.Errorf("no Cloudflare: %s", got)
	}
}

// ---- function.hostname-create

func TestCreate_ClaimsTheName_MapsItToTheService_AddsItToCloudflare_AndEndsDoneWithTheStateCloudflareGives(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()

	err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).Run(bounded(t), leased("function.hostname-create", aCreatePayload()), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	if len(cluster.applied) != 2 || cluster.applied[0]["kind"] != "ClusterDomainClaim" || cluster.applied[1]["kind"] != "DomainMapping" {
		t.Fatalf("applied = %v", cluster.applied)
	}
	if got := cluster.applied[1]["spec"].(map[string]any)["ref"].(map[string]any)["name"]; got != service {
		t.Errorf("ref = %v", got)
	}
	if edge.creates != 1 {
		t.Errorf("creates = %d", edge.creates)
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Done" || *end.Observed != *state(StateWaitingForDns) {
		t.Errorf("end = %+v", end)
	}
}

func TestCreate_Again_FindsTheCustomHostnameItMade_AndAddsNoSecond(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()
	edge.placed("active", "active")

	if err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).Run(bounded(t), leased("function.hostname-create", aCreatePayload()), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if edge.creates != 0 {
		t.Errorf("creates = %d", edge.creates)
	}
	if end := reportOf(t, cp, requestPath); *end.Observed != *state(StateActive) {
		t.Errorf("end = %+v", end)
	}
}

func TestCreate_WithoutCloudflare_DoesTheClusterPart_AndEndsDoneActive(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster()

	if err := NewCreate(cp.Client(), Parts{Cluster: cluster}, clusterId, time.Millisecond).Run(bounded(t), leased("function.hostname-create", aCreatePayload()), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if len(cluster.applied) != 2 {
		t.Errorf("applied = %v", cluster.applied)
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Done" || *end.Observed != *state(StateActive) {
		t.Errorf("end = %+v", end)
	}
}

func TestCreate_ANameClaimedForAnotherNamespace_FailsForGood_AndTouchesNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()
	cluster.claims[name] = kube.ClaimState{Exists: true, Namespace: "t-someoneelse"}

	err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).Run(bounded(t), leased("function.hostname-create", aCreatePayload()), testsupport.DiscardLogger())

	if !isPermanent(err) {
		t.Fatalf("err = %v", err)
	}
	if len(cluster.applied) != 0 || edge.creates != 0 || len(cp.Requests()) != 0 {
		t.Errorf("applied = %v, creates = %d, requests = %+v", cluster.applied, edge.creates, cp.Requests())
	}
}

func TestCreate_AMappingNotReady_IsRetryable_AndAddsNothingToCloudflareYet(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()
	cluster.mappingReady = "False"
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).Run(ctx, leased("function.hostname-create", aCreatePayload()), testsupport.DiscardLogger())

	if err == nil || isPermanent(err) {
		t.Fatalf("err = %v", err)
	}
	if edge.creates != 0 || len(cp.Requests()) != 0 {
		t.Errorf("creates = %d, requests = %+v", edge.creates, cp.Requests())
	}
}

func TestCreate_ACommandItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	for label, change := range map[string]func(map[string]any){
		"no hostname id":    func(p map[string]any) { delete(p, "hostnameId") },
		"no service":        func(p map[string]any) { delete(p, "service") },
		"a wildcard":        func(p map[string]any) { p["hostname"] = "*.example.com" },
		"one label":         func(p map[string]any) { p["hostname"] = "localhost" },
		"upper case":        func(p map[string]any) { p["hostname"] = "API.example.com" },
		"a tenant id wrong": func(p map[string]any) { p["tenantId"] = "nope" },
	} {
		cp := testsupport.NewControlPlane(t)
		cluster, edge := newFakeCluster(), newFakeEdge()
		payload := aCreatePayload()
		change(payload)

		err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).Run(bounded(t), leased("function.hostname-create", payload), testsupport.DiscardLogger())

		if !isPermanent(err) || len(cluster.applied) != 0 || edge.creates != 0 {
			t.Errorf("%s: err = %v, applied = %v", label, err, cluster.applied)
		}
	}
	cp := testsupport.NewControlPlane(t)
	other := leased("function.hostname-create", aCreatePayload())
	other.ClusterId = "fn-other"
	if err := NewCreate(cp.Client(), Parts{Cluster: newFakeCluster()}, clusterId, time.Millisecond).Run(bounded(t), other, testsupport.DiscardLogger()); !isPermanent(err) {
		t.Errorf("another cluster: err = %v", err)
	}
}

func TestCreate_GiveUp_EndsDoneWhenEveryPartIsThere_ElseFailedWithTheReason(t *testing.T) {
	cause := errors.New("Cloudflare GET: 503")
	for label, tc := range map[string]struct {
		arrange func(*fakeCluster, *fakeEdge)
		want    RequestEnd
	}{
		"every part": {func(c *fakeCluster, e *fakeEdge) { c.placed(); e.placed("active", "pending_validation") },
			RequestEnd{Outcome: "Done", Observed: state(StateWaitingForCertificate)}},
		"no custom hostname": {func(c *fakeCluster, e *fakeEdge) { c.placed() },
			RequestEnd{Outcome: "Failed", Reason: reasonNotAdded, Detail: cause.Error()}},
		"no mapping": {func(c *fakeCluster, e *fakeEdge) {
			c.claims[name] = kube.ClaimState{Exists: true, Namespace: namespace}
		},
			RequestEnd{Outcome: "Failed", Reason: reasonNotAdded, Detail: cause.Error()}},
		"cannot read": {func(c *fakeCluster, e *fakeEdge) { c.placed(); e.err = errors.New("Cloudflare down") },
			RequestEnd{Outcome: "Failed", Reason: reasonNotAdded, Detail: cause.Error()}},
	} {
		cp := testsupport.NewControlPlane(t)
		cluster, edge := newFakeCluster(), newFakeEdge()
		tc.arrange(cluster, edge)

		if err := NewCreate(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId, time.Millisecond).GiveUp(bounded(t), leased("function.hostname-create", aCreatePayload()), cause, testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		got := reportOf(t, cp, requestPath)
		if fmt.Sprint(got.Outcome, got.Reason, got.Detail, got.Observed) != fmt.Sprint(tc.want.Outcome, tc.want.Reason, tc.want.Detail, tc.want.Observed) ||
			(got.Observed != nil && *got.Observed != *tc.want.Observed) {
			t.Errorf("%s: end = %+v, want %+v", label, got, tc.want)
		}
	}
}

func TestCreate_GiveUp_OfACommandItCannotRun_EndsFailed_WithTheBadCommandReason(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	payload := aCreatePayload()
	payload["hostname"] = "*.example.com"

	if err := NewCreate(cp.Client(), Parts{Cluster: newFakeCluster()}, clusterId, time.Millisecond).GiveUp(bounded(t), leased("function.hostname-create", payload), errors.New("bad"), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Failed" || end.Reason != reasonBadCommand {
		t.Errorf("end = %+v", end)
	}
}

func TestCreate_GiveUp_WithoutARequest_ReportsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	payload := aCreatePayload()
	delete(payload, "requestId")

	if err := NewCreate(cp.Client(), Parts{Cluster: newFakeCluster()}, clusterId, time.Millisecond).GiveUp(bounded(t), leased("function.hostname-create", payload), errors.New("bad"), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if len(cp.Requests()) != 0 {
		t.Errorf("requests = %+v", cp.Requests())
	}
}

// ---- function.hostname-delete

func TestDelete_RemovesTheMappingTheClaimAndTheCustomHostname_AndEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()
	cluster.placed()
	edge.placed("active", "active")

	if err := NewDelete(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId).Run(bounded(t), leased("function.hostname-delete", aDeletePayload()), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if len(cluster.claims) != 0 || len(cluster.mappings) != 0 || len(edge.hostnames) != 0 {
		t.Errorf("left: claims %v, mappings %v, edge %v", cluster.claims, cluster.mappings, edge.hostnames)
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Done" || end.Observed != nil {
		t.Errorf("end = %+v", end)
	}
}

func TestDelete_LeavesAClaimOfAnotherNamespace(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster()
	cluster.claims[name] = kube.ClaimState{Exists: true, Namespace: "t-someoneelse"}

	if err := NewDelete(cp.Client(), Parts{Cluster: cluster}, clusterId).Run(bounded(t), leased("function.hostname-delete", aDeletePayload()), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if !cluster.claims[name].Exists {
		t.Error("another namespace's claim was deleted")
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Done" {
		t.Errorf("end = %+v", end)
	}
}

func TestDelete_NothingThere_EndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)

	if err := NewDelete(cp.Client(), Parts{Cluster: newFakeCluster(), Edge: newFakeEdge()}, clusterId).Run(bounded(t), leased("function.hostname-delete", aDeletePayload()), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if end := reportOf(t, cp, requestPath); end.Outcome != "Done" {
		t.Errorf("end = %+v", end)
	}
}

func TestDelete_CloudflareDown_IsRetryable_AndEndsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster, edge := newFakeCluster(), newFakeEdge()
	cluster.placed()
	edge.err = &cloudflare.HTTPError{StatusCode: http.StatusServiceUnavailable}

	err := NewDelete(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId).Run(bounded(t), leased("function.hostname-delete", aDeletePayload()), testsupport.DiscardLogger())

	if err == nil || isPermanent(err) || len(cp.Requests()) != 0 {
		t.Errorf("err = %v, requests = %+v", err, cp.Requests())
	}
}

func TestDelete_GiveUp_EndsDoneWhenNothingIsLeft_ElseFailedWithTheStateItReads(t *testing.T) {
	cause := errors.New("timeout")
	for label, tc := range map[string]struct {
		arrange func(*fakeCluster, *fakeEdge)
		want    RequestEnd
	}{
		"nothing left": {func(c *fakeCluster, e *fakeEdge) {}, RequestEnd{Outcome: "Done"}},
		"still there": {func(c *fakeCluster, e *fakeEdge) { c.placed(); e.placed("active", "active") },
			RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error(), Observed: state(StateActive)}},
		"only the custom hostname": {func(c *fakeCluster, e *fakeEdge) { e.placed("active", "active") },
			RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
		"cannot read": {func(c *fakeCluster, e *fakeEdge) { c.readErr = errors.New("503") },
			RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
	} {
		cp := testsupport.NewControlPlane(t)
		cluster, edge := newFakeCluster(), newFakeEdge()
		tc.arrange(cluster, edge)

		if err := NewDelete(cp.Client(), Parts{Cluster: cluster, Edge: edge}, clusterId).GiveUp(bounded(t), leased("function.hostname-delete", aDeletePayload()), cause, testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		got := reportOf(t, cp, requestPath)
		if got.Outcome != tc.want.Outcome || got.Reason != tc.want.Reason || got.Detail != tc.want.Detail ||
			(got.Observed == nil) != (tc.want.Observed == nil) || (got.Observed != nil && *got.Observed != *tc.want.Observed) {
			t.Errorf("%s: end = %+v, want %+v", label, got, tc.want)
		}
	}
}

// ---- Remove, for the function's delete

func TestRemoveAll_RemovesEveryHostnameOfTheFunction(t *testing.T) {
	cluster, edge := newFakeCluster(), newFakeEdge()
	cluster.placed()
	edge.placed("active", "active")
	cluster.claims["b.example.com"] = kube.ClaimState{Exists: true, Namespace: namespace}

	if err := RemoveAll(context.Background(), Parts{Cluster: cluster, Edge: edge}, namespace, []string{name, "b.example.com"}); err != nil {
		t.Fatal(err)
	}
	if len(cluster.claims) != 0 || len(cluster.mappings) != 0 || len(edge.hostnames) != 0 {
		t.Errorf("left: claims %v, mappings %v, edge %v", cluster.claims, cluster.mappings, edge.hostnames)
	}
	gone, err := AllGone(context.Background(), Parts{Cluster: cluster, Edge: edge}, namespace, []string{name, "b.example.com"})
	if err != nil || !gone {
		t.Errorf("gone = %v, %v", gone, err)
	}
	cluster.placed()
	if gone, _ := AllGone(context.Background(), Parts{Cluster: cluster, Edge: edge}, namespace, []string{"b.example.com", name}); gone {
		t.Error("a hostname still there reads gone")
	}
}

// ---- the reconciler

func TestObserve_ReportsOnlyWhatDiffersFromTheRecord(t *testing.T) {
	missing, waiting, active, unknown := "a.example.com", "b.example.com", "c.example.com", "d.example.com"
	cluster, edge := newFakeCluster(), newFakeEdge()
	for _, h := range []string{waiting, active, unknown} {
		cluster.claims[h] = kube.ClaimState{Exists: true, Namespace: namespace}
		cluster.mappings[namespace+"/"+h] = kube.MappingState{Exists: true, Ready: "True"}
		edge.hostnames[h] = cloudflare.CustomHostname{Id: "cf-" + h, Hostname: h, Status: "active", SslStatus: "active"}
	}
	edge.hostnames[waiting] = cloudflare.CustomHostname{Id: "cf-b", Hostname: waiting, Status: "pending"}
	recorded := func(s string) *string { return &s }
	rows := []Reconcilable{
		{Id: "h-missing", Hostname: missing, CurrentState: recorded(StateActive)},              // gone: reported
		{Id: "h-missing-known", Hostname: missing},                                             // gone, none recorded: not reported
		{Id: "h-waiting", Hostname: waiting, CurrentState: recorded(StateWaitingForDns)},       // the same: not reported
		{Id: "h-active", Hostname: active, CurrentState: recorded(StateWaitingForCertificate)}, // moved on: reported
		{Id: "h-unknown", Hostname: unknown},                                                   // there, none recorded: reported
	}
	cp := testsupport.NewControlPlane(t)
	logger, logs := testsupport.NewLogCapture(t)

	if err := Observe(context.Background(), cp.Client(), Parts{Cluster: cluster, Edge: edge}, functionId, namespace, rows, logger); err != nil {
		t.Fatal(err)
	}

	base := "/internal/functions/" + functionId + "/hostnames/"
	got := map[string]string{}
	for _, r := range cp.Requests() {
		got[strings.TrimSuffix(strings.TrimPrefix(r.Path, base), "/observation")] = string(r.Body)
	}
	want := map[string]string{
		"h-missing": `{"exists":false}`,
		"h-active":  `{"exists":true,"observed":{"state":"Active"}}`,
		"h-unknown": `{"exists":true,"observed":{"state":"Active"}}`,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("reports = %v, want %v", got, want)
	}
	if len(logs.Records("reconcile report sent")) != 3 {
		t.Errorf("logs = %v", logs.All())
	}
}

func TestObserve_AHostnameThatCannotBeRead_ReportsNothing_AndFailsTheCycle(t *testing.T) {
	cluster := newFakeCluster()
	cluster.readErr = errors.New("503")
	cp := testsupport.NewControlPlane(t)

	err := Observe(context.Background(), cp.Client(), Parts{Cluster: cluster}, functionId, namespace, []Reconcilable{{Id: "h", Hostname: name}}, testsupport.DiscardLogger())

	if err == nil || len(cp.Requests()) != 0 {
		t.Errorf("err = %v, requests = %+v", err, cp.Requests())
	}
}

func TestObserve_TheClusterPartAloneWithoutCloudflare_IsActive_AndAClaimOfAnotherNamespaceIsNotThisHostname(t *testing.T) {
	cluster := newFakeCluster()
	cluster.placed()
	cluster.claims["b.example.com"] = kube.ClaimState{Exists: true, Namespace: "t-someoneelse"}
	cluster.mappings[namespace+"/b.example.com"] = kube.MappingState{Exists: true}
	cp := testsupport.NewControlPlane(t)
	active := StateActive
	rows := []Reconcilable{{Id: "h-a", Hostname: name}, {Id: "h-b", Hostname: "b.example.com", CurrentState: &active}}

	if err := Observe(context.Background(), cp.Client(), Parts{Cluster: cluster}, functionId, namespace, rows, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	base := "/internal/functions/" + functionId + "/hostnames/"
	if a := cp.RequestsTo("PATCH " + base + "h-a/"); len(a) != 1 || string(a[0].Body) != `{"exists":true,"observed":{"state":"Active"}}` {
		t.Errorf("h-a: %+v", a)
	}
	if b := cp.RequestsTo("PATCH " + base + "h-b/"); len(b) != 1 || string(b[0].Body) != `{"exists":false}` {
		t.Errorf("h-b: %+v", b)
	}
}

func isPermanent(err error) bool { return err != nil && !command.IsRetryable(err) }
