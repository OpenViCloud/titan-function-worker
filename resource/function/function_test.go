package function

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/resource/hostname"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

const (
	tenantId   = "0b6f4a7e-6c1d-4f2a-9e3b-2d5c8a1f7e90"
	functionId = "5f0e6b2a-1c3d-4e5f-8a9b-0c1d2e3f4a5b"
	versionId  = "a1b2c3d4-e5f6-4789-8abc-def012345678"
	olderId    = "b2c3d4e5-f6a7-4890-9bcd-ef0123456789"
	requestId  = "1e2d3c4b-5a69-4788-9a0b-c1d2e3f40516"
	clusterId  = "fn-local"
	namespace  = "t-0b6f4a7e6c1d4f2a9e3b2d5c8a1f7e90"
	image      = "localhost:5100/fn/" + tenantId + "/" + functionId + "@sha256:f253fc8f929cefbfdf899cdf8804374c0eb78e23d650f552840ea9e334d116dd"
)

var network = kube.ClusterNetwork{PodCidrs: []string{"10.42.0.0/16"}, ServiceCidrs: []string{"10.43.0.0/16"}, NodeCidrs: []string{"192.168.0.0/24"}}

// fakeCluster: nodes and their images, as runtime's fake; a pull pod applied on a node puts the image there. A
// Knative Service applied makes its template's revision revisionOnApply, and when that is Ready, the Service's latest
// ready revision. A Service deleted is gone after goneAfter more reads, unless it stays.
type fakeCluster struct {
	nodes           []kube.Node
	pods            map[string]kube.PodState
	services        map[string]kube.ServiceState // by "namespace/name"
	crons           map[string]kube.CronJobState // by "namespace/function"
	cronErr         error
	revisionErr     error    // the read of a Revision fails
	managers        []string // the field manager of each apply, in order
	revisions       map[string]kube.RevisionState
	revisionOnApply kube.RevisionState
	serviceErr      error
	stays           bool
	goneAfter       int
	deleted         map[string]int // a deleted Service's reads since
	applied         []kube.Object
	revisionMin     map[string]string // by "namespace/revision": the min-scale a suspension left on the Revision
	applyErr        map[string]error  // by kind: the API server refuses that kind
	deletes         []string
	listCalls       int
	others          []kube.FunctionObject // objects of functions beside the Services and CronJobs above
	objectsErr      error
	changedSince    string // the name of the object that changed since it was read
	refuses         string // the name of the object whose delete the API server refuses
}

func newFakeCluster(names ...string) *fakeCluster {
	cluster := &fakeCluster{
		pods: map[string]kube.PodState{}, services: map[string]kube.ServiceState{}, crons: map[string]kube.CronJobState{},
		revisions: map[string]kube.RevisionState{}, revisionMin: map[string]string{},
		revisionOnApply: kube.RevisionState{Exists: true, Ready: "True"}, deleted: map[string]int{},
	}
	for _, name := range names {
		cluster.nodes = append(cluster.nodes, kube.Node{Name: name, Images: map[string]bool{}})
	}
	return cluster
}

func (c *fakeCluster) ReadyNodes(ctx context.Context) ([]kube.Node, error) {
	c.listCalls++
	return c.nodes, nil
}

func (c *fakeCluster) Apply(ctx context.Context, object kube.Object) error {
	return c.ApplyAs(ctx, object, kube.FieldManager)
}

// ApplyAs as the suspension sets only what it owns: the Service's visibility, the CronJob's suspend, a Revision's min-scale.
func (c *fakeCluster) ApplyAs(ctx context.Context, object kube.Object, manager string) error {
	if err := c.applyErr[object["kind"].(string)]; err != nil {
		return err
	}
	if err := c.refusedByKnative(object, manager); err != nil {
		return err
	}
	c.applied = append(c.applied, object)
	c.managers = append(c.managers, manager)
	metadata := object["metadata"].(map[string]any)
	spec, _ := object["spec"].(map[string]any)
	if manager == kube.FieldManagerSuspension {
		name := metadata["name"].(string)
		switch object["kind"] {
		case "Service":
			key := metadata["namespace"].(string) + "/" + name
			service := c.services[key]
			labels, _ := metadata["labels"].(map[string]any)
			service.ClusterLocal = labels[kube.LabelVisibility] == kube.VisibilityClusterLocal
			c.services[key] = service
		case "CronJob":
			key := metadata["namespace"].(string) + "/" + strings.TrimSuffix(name, "-cron")
			cron := c.crons[key]
			cron.Suspend = spec["suspend"].(bool)
			c.crons[key] = cron
		case "Revision":
			annotations, _ := metadata["annotations"].(map[string]any)
			c.revisionMin[metadata["namespace"].(string)+"/"+name] = annotations["autoscaling.knative.dev/min-scale"].(string)
		}
		return nil
	}
	switch object["kind"] {
	case "CronJob":
		key := metadata["namespace"].(string) + "/" + strings.TrimSuffix(metadata["name"].(string), "-cron")
		cron := c.crons[key]
		labels := spec["jobTemplate"].(map[string]any)["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["labels"].(map[string]any)
		cron.Exists, cron.Schedule, cron.VersionId = true, spec["schedule"].(string), labels[kube.LabelVersionId].(string)
		c.crons[key] = cron
	case "Pod":
		node := spec["nodeName"].(string)
		image := spec["containers"].([]any)[0].(map[string]any)["image"].(string)
		for _, n := range c.nodes {
			if n.Name == node {
				n.Images[image] = true
			}
		}
		c.pods[metadata["name"].(string)] = kube.PodState{Exists: true, Phase: "Failed", ImageID: image}
	case "Service":
		key := metadata["namespace"].(string) + "/" + metadata["name"].(string)
		revision := spec["template"].(map[string]any)["metadata"].(map[string]any)["name"].(string)
		service := c.services[key]
		c.revisions[metadata["namespace"].(string)+"/"+revision] = c.revisionOnApply
		service.TemplateMinScale, _ = spec["template"].(map[string]any)["metadata"].(map[string]any)["annotations"].(map[string]any)["autoscaling.knative.dev/min-scale"].(string)
		service.Exists, service.TemplateRevision, service.LatestCreatedRevision = true, revision, revision
		if c.revisionOnApply.Ready == "True" {
			service.LatestReadyRevision = revision
		}
		c.services[key] = service
	}
	return nil
}

// refusedByKnative: as Knative's webhook, a Service's template that keeps its name is fixed, and an apply of it again
// differs from the one Knative defaulted.
func (c *fakeCluster) refusedByKnative(object kube.Object, manager string) error {
	if object["kind"] != "Service" || manager != kube.FieldManager {
		return nil
	}
	metadata := object["metadata"].(map[string]any)
	key := metadata["namespace"].(string) + "/" + metadata["name"].(string)
	revision := object["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["name"].(string)
	if service := c.services[key]; service.Exists && service.TemplateRevision == revision {
		return &kube.HTTPError{Method: "PATCH", Path: kube.KnativeServicePath(metadata["namespace"].(string), metadata["name"].(string)),
			StatusCode: 400, Body: `admission webhook "validation.webhook.serving.knative.dev" denied the request: Saw the following changes without a name change`}
	}
	return nil
}

func (c *fakeCluster) Pod(ctx context.Context, namespace, name string) (kube.PodState, error) {
	return c.pods[name], nil
}

func (c *fakeCluster) DeletePods(ctx context.Context, namespace, labelSelector string) error {
	c.deletes = append(c.deletes, "pods "+namespace+" "+labelSelector)
	return nil
}

// FunctionObjects: the Services and CronJobs there are, a deleted Service for goneAfter more reads, and others, of which one
// being deleted is gone at the next read.
func (c *fakeCluster) FunctionObjects(ctx context.Context, id string) ([]kube.FunctionObject, error) {
	if c.objectsErr != nil {
		return nil, c.objectsErr
	}
	objects := []kube.FunctionObject{}
	for key := range c.services {
		ns, name, _ := strings.Cut(key, "/")
		_, isDeleted := c.deleted[key]
		if service, _ := c.KnativeService(ctx, ns, name); service.Exists {
			objects = append(objects, kube.FunctionObject{Kind: "Service", Namespace: ns, Name: name, FunctionId: functionId, Deleting: isDeleted})
		}
	}
	for key := range c.crons {
		ns, name, _ := strings.Cut(key, "/")
		objects = append(objects, kube.FunctionObject{Kind: "CronJob", Namespace: ns, Name: name + "-cron", FunctionId: functionId})
	}
	for _, object := range c.others {
		if id == "" || object.FunctionId == id {
			objects = append(objects, object)
		}
	}
	c.others = slices.DeleteFunc(c.others, func(o kube.FunctionObject) bool { return o.Deleting })
	return objects, nil
}

func (c *fakeCluster) DeleteFunctionObject(ctx context.Context, object kube.FunctionObject) (bool, error) {
	if c.refuses == object.Name {
		return false, &kube.HTTPError{StatusCode: 403}
	}
	if c.changedSince == object.Name {
		return false, nil
	}
	c.deletes = append(c.deletes, "object "+object.Kind+" "+object.Name)
	c.others = slices.DeleteFunc(c.others, func(o kube.FunctionObject) bool { return o == object })
	return true, nil
}

func (c *fakeCluster) CronJob(ctx context.Context, namespace, function string) (kube.CronJobState, error) {
	if c.cronErr != nil {
		return kube.CronJobState{}, c.cronErr
	}
	return c.crons[namespace+"/"+function], nil
}

func (c *fakeCluster) Delete(ctx context.Context, path string) error {
	c.deletes = append(c.deletes, "delete "+path)
	for key := range c.crons {
		namespace, function, _ := strings.Cut(key, "/")
		if strings.HasPrefix(path, kube.CronJobPath(namespace, function)) {
			delete(c.crons, key)
		}
	}
	for key := range c.services {
		namespace, name, _ := strings.Cut(key, "/")
		if kube.KnativeServicePath(namespace, name) == path && !c.stays {
			c.deleted[key] = 0
		}
	}
	return nil
}

func (c *fakeCluster) KnativeService(ctx context.Context, namespace, name string) (kube.ServiceState, error) {
	if c.serviceErr != nil {
		return kube.ServiceState{}, c.serviceErr
	}
	key := namespace + "/" + name
	if reads, isDeleted := c.deleted[key]; isDeleted {
		if reads >= c.goneAfter {
			delete(c.services, key)
		}
		c.deleted[key] = reads + 1
	}
	return c.services[key], nil
}

func (c *fakeCluster) Revision(ctx context.Context, namespace, name string) (kube.RevisionState, error) {
	if c.revisionErr != nil {
		return kube.RevisionState{}, c.revisionErr
	}
	return c.revisions[namespace+"/"+name], nil
}

func (c *fakeCluster) appliedKinds() string {
	kinds := []string{}
	for _, object := range c.applied {
		kind := object["kind"].(string)
		if kind == "Pod" {
			kind += "@" + object["spec"].(map[string]any)["nodeName"].(string)
		}
		kinds = append(kinds, kind)
	}
	return strings.Join(kinds, " ")
}

func (c *fakeCluster) appliedOf(kind string) []kube.Object {
	objects := []kube.Object{}
	for _, object := range c.applied {
		if object["kind"] == kind {
			objects = append(objects, object)
		}
	}
	return objects
}

func leased(kind string, payload map[string]any, attempt int) command.Leased {
	raw, _ := json.Marshal(payload)
	return command.Leased{Id: "c1", Kind: kind, ClusterId: clusterId, Payload: raw, Attempt: attempt, MaxAttempts: 5}
}

func deployPayloadOf(version string) map[string]any {
	return map[string]any{
		"functionId": functionId, "requestId": requestId, "tenantId": tenantId, "versionId": version, "image": image,
		"handler": "main.handler", "memoryMiB": 256, "cpu": "250m", "timeoutSeconds": 30, "maxInstances": 10, "concurrency": 1,
		"tenantQuota":     map[string]any{"memoryMiB": 43520, "pods": 20, "services": 20, "cronJobs": 20},
		"containerLimits": map[string]any{"defaultMemoryMiB": 128, "maxMemoryMiB": 2048, "defaultCpu": "125m", "maxCpu": "2000m"},
	}
}

func deletePayloadOf() map[string]any {
	return map[string]any{"functionId": functionId, "requestId": requestId, "tenantId": tenantId}
}

func names(t *testing.T, version string) (function, revision string) {
	t.Helper()
	function, _ = kube.FunctionName(functionId)
	revision, err := kube.RevisionName(functionId, version, 0)
	if err != nil {
		t.Fatal(err)
	}
	return function, revision
}

const requestPath = "/internal/functions/" + functionId + "/requests/" + requestId

func deploy(cp *testsupport.ControlPlane, cluster Cluster) *Deploy {
	return NewDeploy(cp.Client(), cluster, clusterId, network, time.Millisecond)
}

// bounded: a run that never ends (a wait whose condition a bug made unreachable) fails its test in seconds, not at
// go test's ten-minute timeout.
func bounded(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestDeploy_AppliesTheNamespace_PullsOntoNodesWithoutTheImage_ThenTheSecretAndTheService_AndEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a", "b", "c")
	cluster.nodes[1].Images[image] = true
	logger, logs := testsupport.NewLogCapture(t)

	err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", deployPayloadOf(versionId), 2), logger)

	if err != nil {
		t.Fatal(err)
	}
	want := "Namespace NetworkPolicy NetworkPolicy ResourceQuota LimitRange ServiceAccount Pod@a Pod@c Secret Service"
	if got := cluster.appliedKinds(); got != want {
		t.Fatalf("applied %s, want %s", got, want)
	}
	pod := cluster.appliedOf("Pod")[0]
	container := pod["spec"].(map[string]any)["containers"].([]any)[0].(map[string]any)
	labels := pod["metadata"].(map[string]any)["labels"].(map[string]any)
	if command, _ := json.Marshal(container["command"]); string(command) != `["/titan-pull-only"]` || container["image"] != image ||
		labels[kube.LabelFunctionId] != functionId || labels[kube.LabelVersionId] != versionId || labels[kube.LabelPullAttempt] != requestId+"-2" {
		t.Fatalf("pull pod %v", pod)
	}
	owner := kube.SystemNamespace + " titan/function-id=" + functionId + ",titan/version-id=" + versionId
	function, revision := names(t, versionId)
	if strings.Join(cluster.deletes, "|") != "pods "+owner+",titan/pull-attempt!="+requestId+"-2|pods "+owner+",titan/pull-attempt="+requestId+"-2|"+
		cronJobDelete(function) {
		t.Fatalf("deletes %v: the other attempts' pull pods before, this one's after, then the CronJob of a version without a schedule", cluster.deletes)
	}
	if name := cluster.appliedOf("Secret")[0]["metadata"].(map[string]any)["name"]; name != revision {
		t.Fatalf("secret %v, want the revision's name", name)
	}
	ends := cp.RequestsTo("PATCH " + requestPath)
	if len(ends) != 1 || ends[0].Body != `{"outcome":"Done","externalId":"`+function+`"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
	if pulling := logs.Records("pulling the image"); len(pulling) != 2 || pulling[0]["node"] != "a" || pulling[1]["node"] != "c" {
		t.Fatalf("log %v", pulling)
	}
}

// Rolling back is deploying the older version: its template names its own revision, and Knative goes back to it.
func TestDeploy_OfAnOlderVersion_AppliesThatVersionsRevision_AndEndsDoneOnceTheServiceIsBackOnIt(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	function, newer := names(t, versionId)
	_, older := names(t, olderId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, LatestReadyRevision: newer, LatestCreatedRevision: newer}

	err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", deployPayloadOf(olderId), 1), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	service := cluster.appliedOf("Service")[0]
	if name := service["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["name"]; name != older {
		t.Fatalf("template %v, want the older version's revision %s", name, older)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || !strings.Contains(ends[0].Body, `"Done"`) {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

// A revision Unknown, or Ready while the Service still serves the version before: the deploy waits, and a lease that
// runs out first is worth another.
func TestDeploy_ARevisionNotReadyYet_OrNotYetTheServicesLatestReady_IsRetryable_AndEndsNothing(t *testing.T) {
	for name, revision := range map[string]kube.RevisionState{
		"not ready yet": {Exists: true, Ready: "Unknown"},
		"not yet made":  {},
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		cluster.revisionOnApply = revision
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)

		err := deploy(cp, cluster).Run(ctx, leased("function.deploy", deployPayloadOf(versionId), 1), testsupport.DiscardLogger())
		cancel()

		if err == nil || !command.IsRetryable(err) || !strings.Contains(err.Error(), "not ready yet") || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, requests %v", name, err, cp.Requests())
		}
	}

	cp := testsupport.NewControlPlane(t)
	cluster := &staleService{fakeCluster: newFakeCluster("a")}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	err := deploy(cp, cluster).Run(ctx, leased("function.deploy", deployPayloadOf(versionId), 1), testsupport.DiscardLogger())
	if err == nil || !command.IsRetryable(err) || len(cp.Requests()) != 0 {
		t.Fatalf("Ready revision the Service does not serve yet: err %v, requests %v", err, cp.Requests())
	}
}

// staleService: the revision is Ready, but the Service still reports the version before it as its latest ready.
type staleService struct{ *fakeCluster }

func (s *staleService) KnativeService(ctx context.Context, namespace, name string) (kube.ServiceState, error) {
	return kube.ServiceState{Exists: true, LatestReadyRevision: "fn-before"}, nil
}

func TestDeploy_ARevisionKnativeSaysIsNotReady_FailsForGood_AndGiveUpSendsKnativesMessage(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.revisionOnApply = kube.RevisionState{Exists: true, Ready: "False", Reason: "ExitCode1", Message: "Container failed with: boom"}
	handler := deploy(cp, cluster)
	given := leased("function.deploy", deployPayloadOf(versionId), 1)

	err := handler.Run(bounded(t), given, testsupport.DiscardLogger())

	if err == nil || command.IsRetryable(err) || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
	if err := handler.GiveUp(context.Background(), given, err, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	function, _ := names(t, versionId)
	var body RequestEnd
	ends := cp.RequestsTo("PATCH " + requestPath)
	if len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil || body.Outcome != "Failed" ||
		body.Reason != reasonNotReady || !strings.Contains(body.Detail, "Container failed with: boom") || body.ExternalId != function {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

func TestDeploy_ACommandItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	with := func(key string, value any) map[string]any { p := deployPayloadOf(versionId); p[key] = value; return p }
	without := func(key string) map[string]any { p := deployPayloadOf(versionId); delete(p, key); return p }
	otherCluster := leased("function.deploy", deployPayloadOf(versionId), 1)
	otherCluster.ClusterId = "fn-elsewhere"
	cases := map[string]command.Leased{
		"another cluster":  otherCluster,
		"payload not JSON": {Kind: "function.deploy", ClusterId: clusterId, Payload: json.RawMessage(`[`)},
		"image by tag":     leased("function.deploy", with("image", "localhost:5100/fn/t/f:latest"), 1),
		"tenant not an id": leased("function.deploy", with("tenantId", "acme"), 1),
		"no quota":         leased("function.deploy", without("tenantQuota"), 1),
		"no limits":        leased("function.deploy", without("containerLimits"), 1),
	}
	for _, key := range []string{"functionId", "requestId", "tenantId", "versionId", "memoryMiB", "cpu", "timeoutSeconds", "maxInstances", "concurrency"} {
		cases["no "+key] = leased("function.deploy", without(key), 1)
	}
	for name, given := range cases {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		err := deploy(cp, cluster).Run(bounded(t), given, testsupport.DiscardLogger())
		if err == nil || command.IsRetryable(err) || len(cluster.applied) != 0 || len(cluster.deletes) != 0 || cluster.listCalls != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, applied %d, deletes %v, requests %v", name, err, len(cluster.applied), cluster.deletes, cp.Requests())
		}
	}
}

func TestDeploy_AGoFunction_NeedsNoHandler(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	payload := deployPayloadOf(versionId)
	delete(payload, "handler")

	if err := deploy(cp, newFakeCluster("a")).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
}

func TestDeploy_GiveUp_EndsTheRequestFailed_WithTheReasonOfItsCause_AndRemovesTheVersionsPullPods(t *testing.T) {
	for cause, reason := range map[error]string{
		errors.New("the image is not yet on nodes b"):                                                 reasonNotDeployed,
		badCommand(errors.New("image by tag")):                                                        reasonBadCommand,
		notReadyError{revision: "r", reason: "ExitCode1", message: "boom"}:                            reasonNotReady,
		fmt.Errorf("apply the Service: %w", &kube.HTTPError{StatusCode: 422, Body: "quota exceeded"}): reasonRefused,
		fmt.Errorf("apply the Service: %w", &kube.HTTPError{StatusCode: 409}):                         reasonNotDeployed,
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")

		err := deploy(cp, cluster).GiveUp(context.Background(), leased("function.deploy", deployPayloadOf(versionId), 5), cause, testsupport.DiscardLogger())

		var body RequestEnd
		ends := cp.RequestsTo("PATCH " + requestPath)
		if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil {
			t.Fatalf("err %v, requests %v", err, cp.Requests())
		}
		owner := "pods " + kube.SystemNamespace + " titan/function-id=" + functionId + ",titan/version-id=" + versionId
		// The Service is named though none is there: the Secret is applied first, and only a delete takes it off.
		function, _ := names(t, versionId)
		if body.Outcome != "Failed" || body.Reason != reason || body.Detail != cause.Error() || body.ExternalId != function || strings.Join(cluster.deletes, "|") != owner {
			t.Errorf("%v: body %+v, deletes %v", cause, body, cluster.deletes)
		}
	}
}

func TestDeploy_GiveUp_WithoutARequest_ReportsNothing(t *testing.T) {
	for _, key := range []string{"functionId", "requestId"} {
		cp := testsupport.NewControlPlane(t)
		payload := deployPayloadOf(versionId)
		delete(payload, key)

		err := deploy(cp, newFakeCluster("a")).GiveUp(context.Background(), leased("function.deploy", payload, 5), errors.New("x"), testsupport.DiscardLogger())

		if err != nil || len(cp.Requests()) != 0 {
			t.Errorf("no %s: err %v, requests %v", key, err, cp.Requests())
		}
	}
}

func TestDeploy_GiveUp_OfACommandForAnotherCluster_TouchesNoPod(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	given := leased("function.deploy", deployPayloadOf(versionId), 1)
	given.ClusterId = "fn-elsewhere"

	err := deploy(cp, cluster).GiveUp(context.Background(), given, badCommand(errors.New("another cluster")), testsupport.DiscardLogger())

	if err != nil || len(cluster.deletes) != 0 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 ||
		strings.Contains(cp.Requests()[0].Body, "externalId") {
		t.Fatalf("err %v, deletes %v, requests %v", err, cluster.deletes, cp.Requests())
	}
}

func withService(cluster *fakeCluster) *fakeCluster {
	function, _ := kube.FunctionName(functionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true}
	return cluster
}

func TestDelete_DeletesEveryObjectOfTheFunction_AndEndsDoneOnceNoneIsLeft(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := withService(newFakeCluster("a"))
	cluster.goneAfter = 2
	secret := kube.FunctionObject{Kind: "Secret", Namespace: namespace, Name: "its-secret", FunctionId: functionId}
	anothers := kube.FunctionObject{Kind: "Secret", Namespace: namespace, Name: "anothers", FunctionId: olderId}
	owned := kube.FunctionObject{Kind: "Revision", Namespace: namespace, Name: "going", FunctionId: functionId, Deleting: true}
	cluster.others = []kube.FunctionObject{secret, anothers, owned}

	err := NewDelete(cp.Client(), cluster, hostname.Parts{}, clusterId, time.Millisecond).Run(bounded(t), leased("function.delete", deletePayloadOf(), 1), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	function, _ := kube.FunctionName(functionId)
	want := "delete " + kube.KnativeServicePath(namespace, function) + "|" + cronJobDelete(function) +
		"|pods " + kube.SystemNamespace + " titan/function-id=" + functionId + "|object Secret its-secret"
	if got := strings.Join(cluster.deletes, "|"); got != want {
		t.Fatalf("deletes %s, want %s", got, want)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
	if cluster.deleted[namespace+"/"+function] < 3 {
		t.Fatal("Done before the Service was gone")
	}
}

func TestDelete_AServiceThatStays_IsRetryable_AndEndsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := withService(newFakeCluster("a"))
	cluster.stays = true
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()

	err := NewDelete(cp.Client(), cluster, hostname.Parts{}, clusterId, time.Millisecond).Run(ctx, leased("function.delete", deletePayloadOf(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

func TestDelete_ACommandItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	without := func(key string) map[string]any { p := deletePayloadOf(); delete(p, key); return p }
	otherCluster := leased("function.delete", deletePayloadOf(), 1)
	otherCluster.ClusterId = "fn-elsewhere"
	for name, given := range map[string]command.Leased{
		"another cluster": otherCluster,
		"no function id":  leased("function.delete", without("functionId"), 1),
		"no request id":   leased("function.delete", without("requestId"), 1),
		"no tenant id":    leased("function.delete", without("tenantId"), 1),
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := withService(newFakeCluster("a"))
		err := NewDelete(cp.Client(), cluster, hostname.Parts{}, clusterId, time.Millisecond).Run(bounded(t), given, testsupport.DiscardLogger())
		if err == nil || command.IsRetryable(err) || len(cluster.deletes) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, deletes %v, requests %v", name, err, cluster.deletes, cp.Requests())
		}
	}
}

// A delete is done when the cluster no longer has the function, whatever the last run met on the way.
func TestDelete_GiveUp_EndsDoneOnlyWhenNothingOfTheFunctionIsLeft(t *testing.T) {
	cause := errors.New("the Knative Service is not gone yet")
	with := func(kind string) *fakeCluster {
		c := newFakeCluster("a")
		c.others = []kube.FunctionObject{{Kind: kind, Namespace: namespace, Name: "left", FunctionId: functionId}}
		return c
	}
	unreadable := func(err error) *fakeCluster { c := newFakeCluster("a"); c.objectsErr = err; return c }
	for name, tc := range map[string]struct {
		cluster *fakeCluster
		want    RequestEnd
	}{
		"gone":           {newFakeCluster("a"), RequestEnd{Outcome: "Done"}},
		"still there":    {withService(newFakeCluster("a")), RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
		"a CronJob left": {with("CronJob"), RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
		"a Secret left":  {with("Secret"), RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
		"a mapping left": {with("DomainMapping"), RequestEnd{Outcome: "Failed", Reason: reasonHostnamesNotDeleted, Detail: cause.Error()}},
		"cannot read":    {unreadable(errors.New("503")), RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
		"refused read":   {unreadable(&kube.HTTPError{StatusCode: 403}), RequestEnd{Outcome: "Failed", Reason: reasonNotDeleted, Detail: cause.Error()}},
	} {
		cp := testsupport.NewControlPlane(t)

		err := NewDelete(cp.Client(), tc.cluster, hostname.Parts{}, clusterId, time.Millisecond).GiveUp(context.Background(), leased("function.delete", deletePayloadOf(), 5), cause, testsupport.DiscardLogger())

		var body RequestEnd
		ends := cp.RequestsTo("PATCH " + requestPath)
		if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil || body != tc.want {
			t.Errorf("%s: err %v, requests %v", name, err, cp.Requests())
		}
	}
}

func TestDelete_GiveUp_OfACommandForAnotherCluster_EndsFailed_WithoutReadingTheCluster(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.objectsErr = errors.New("must not be read")
	given := leased("function.delete", deletePayloadOf(), 1)
	given.ClusterId = "fn-elsewhere"

	err := NewDelete(cp.Client(), cluster, hostname.Parts{}, clusterId, time.Millisecond).GiveUp(context.Background(), given, badCommand(errors.New("another cluster")), testsupport.DiscardLogger())

	var body RequestEnd
	ends := cp.RequestsTo("PATCH " + requestPath)
	if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil || body.Outcome != "Failed" || body.Reason != reasonBadCommand {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

const reconcilePath = "/internal/reconcile/functions?clusterId=" + clusterId

func TestReconcile_ReportsOnlyWhatDiffersFromTheRecord(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	present := map[string]string{"kept": "11111111-1111-4111-8111-111111111111", "appeared": "33333333-3333-4333-8333-333333333333"}
	gone := "22222222-2222-4222-8222-222222222222"
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[
		{"id":"`+present["kept"]+`","tenantId":"`+tenantId+`","currentExistence":"Exists"},
		{"id":"`+gone+`","tenantId":"`+tenantId+`","currentExistence":"Exists"},
		{"id":"`+present["appeared"]+`","tenantId":"`+tenantId+`","currentExistence":"NotFound"}]`)
	cluster := newFakeCluster("a")
	for _, id := range present {
		name, _ := kube.FunctionName(id)
		cluster.services[namespace+"/"+name] = kube.ServiceState{Exists: true}
	}
	logger, logs := testsupport.NewLogCapture(t)

	if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, logger); err != nil {
		t.Fatal(err)
	}

	sent := cp.RequestsTo("PATCH /internal/functions/")
	if len(sent) != 2 || sent[0].Path != "/internal/functions/"+gone+"/observation" || sent[0].Body != `{"exists":false}` ||
		sent[1].Path != "/internal/functions/"+present["appeared"]+"/observation" || sent[1].Body != `{"exists":true}` {
		t.Fatalf("sent %v", sent)
	}
	if lines := logs.Records("reconcile report sent"); len(lines) != 2 || lines[0]["functionId"] != gone || lines[0]["recordedExistence"] != "Exists" {
		t.Fatalf("log %v", lines)
	}
}

func TestReconcile_AServiceThatCannotBeRead_ReportsNothing_AndFailsTheCycle(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"Exists"}]`)
	cluster := newFakeCluster("a")
	cluster.serviceErr = errors.New("503")

	if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, testsupport.DiscardLogger()); err == nil {
		t.Fatal("a read error says nothing about the function: no error")
	}
	if sent := cp.RequestsTo("PATCH /internal/functions/"); len(sent) != 0 {
		t.Fatalf("sent %v", sent)
	}
}

func TestReconcile_AServingRevisionThatCannotBeRead_ReportsNothing_AndFailsTheCycle(t *testing.T) {
	function, _ := names(t, versionId)
	cp := testsupport.NewControlPlane(t)
	// Recorded as not found: a read error that was swallowed would read as an unread Revision, the function as present, and
	// send {"exists":true}.
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK,
		`[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"NotFound","desired":{"versionId":"`+versionId+`","schedule":"","suspended":false}}]`)
	cluster := newFakeCluster("a")
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, LatestReadyRevision: revisionNamed(t, versionId, 0), TemplateMinScale: "3"}
	cluster.revisionErr = errors.New("503")

	if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, testsupport.DiscardLogger()); err == nil {
		t.Fatal("a read error says nothing about the revision: no error")
	}
	if sent := cp.RequestsTo("PATCH /internal/functions/"); len(sent) != 0 {
		t.Fatalf("sent %v", sent)
	}
}

// cronJobDelete is the delete of the function's CronJob with its Jobs and their pods, in the background.
func cronJobDelete(function string) string {
	return "delete " + kube.CronJobPath(namespace, function) + "?propagationPolicy=Background"
}

const secretValuesPath = "/internal/functions/" + functionId + "/versions/" + versionId + "/secret-values"

func withConfig(payload map[string]any, env map[string]any, secrets []any, schedule string) map[string]any {
	payload["env"], payload["secrets"], payload["schedule"] = env, secrets, schedule
	return payload
}

func secretData(t *testing.T, cluster *fakeCluster) map[string]any {
	t.Helper()
	secrets := cluster.appliedOf("Secret")
	if len(secrets) != 1 {
		t.Fatalf("secrets applied %v", secrets)
	}
	data, _ := secrets[0]["stringData"].(map[string]any)
	return data
}

func TestDeploy_TheVersionsEnvironmentAndSecretValues_GoIntoItsSecret_AndNoValueIntoTheLog(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond("GET", secretValuesPath, http.StatusOK, `{"values":{"DB_PASSWORD":"s3cr3t-value","OTHER":"not-asked"}}`)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	logger, logs := testsupport.NewLogCapture(t)
	payload := withConfig(deployPayloadOf(versionId), map[string]any{"LOG_LEVEL": "info"},
		[]any{map[string]any{"envName": "DB_PASSWORD", "secretId": "7c1f0b6e-2a3d-4e5f-8a9b-0c1d2e3f4a5c", "version": 2}}, "")

	err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), logger)

	if err != nil {
		t.Fatal(err)
	}
	data := secretData(t, cluster)
	if len(data) != 2 || data["LOG_LEVEL"] != "info" || data["DB_PASSWORD"] != "s3cr3t-value" {
		t.Fatalf("secret data %v: the environment and the asked secrets, nothing else", data)
	}
	if asks := cp.RequestsTo("GET " + secretValuesPath); len(asks) != 1 {
		t.Fatalf("asks %v", cp.Requests())
	}
	for _, record := range logs.All() {
		if line, _ := json.Marshal(record); strings.Contains(string(line), "s3cr3t-value") {
			t.Fatalf("a secret value in the log: %s", line)
		}
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || !strings.Contains(ends[0].Body, `"Done"`) {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

func TestDeploy_AVersionWithoutSecrets_AsksTheControlPlaneForNoValue(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	payload := withConfig(deployPayloadOf(versionId), map[string]any{"LOG_LEVEL": "info"}, nil, "")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if asks := cp.RequestsTo("GET /internal/functions/"); len(asks) != 0 {
		t.Fatalf("asks %v", asks)
	}
	if data := secretData(t, cluster); len(data) != 1 || data["LOG_LEVEL"] != "info" {
		t.Fatalf("secret data %v", data)
	}
}

// The control plane answers what the version points at; an answer without a variable's value cannot deploy the
// version, and another lease would read the same answer.
func TestDeploy_AnAnswerWithoutAVariablesValue_FailsForGood_NamingTheVariable_AndAppliesNoSecret(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond("GET", secretValuesPath, http.StatusOK, `{"values":{"OTHER":"s3cr3t-value"}}`)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	payload := withConfig(deployPayloadOf(versionId), nil,
		[]any{map[string]any{"envName": "DB_PASSWORD", "secretId": "7c1f0b6e-2a3d-4e5f-8a9b-0c1d2e3f4a5c", "version": 2}}, "")

	err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger())

	var permanent interface{ Permanent() bool }
	if err == nil || !errors.As(err, &permanent) || !permanent.Permanent() || !strings.Contains(err.Error(), "DB_PASSWORD") ||
		strings.Contains(err.Error(), "s3cr3t-value") {
		t.Fatalf("err %v", err)
	}
	if len(cluster.appliedOf("Secret")) != 0 || len(cluster.appliedOf("Service")) != 0 {
		t.Fatalf("applied %s", cluster.appliedKinds())
	}
}

// The API server's answer can quote the object; a Secret's carries values, so the error keeps the status, not the body.
func TestDeploy_ASecretTheApiServerRefuses_FailsWithoutItsAnswer_AndGiveUpSaysTheServerRefused(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond("GET", secretValuesPath, http.StatusOK, `{"values":{"DB_PASSWORD":"s3cr3t-value"}}`)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	cluster.applyErr = map[string]error{"Secret": &kube.HTTPError{Method: "PATCH", Path: "/api/v1/namespaces/x/secrets/y", StatusCode: 422,
		Body: `{"message":"Secret is invalid: stringData[DB_PASSWORD]: s3cr3t-value"}`}}
	payload := withConfig(deployPayloadOf(versionId), nil,
		[]any{map[string]any{"envName": "DB_PASSWORD", "secretId": "7c1f0b6e-2a3d-4e5f-8a9b-0c1d2e3f4a5c", "version": 2}}, "")
	work := leased("function.deploy", payload, 5)

	err := deploy(cp, cluster).Run(bounded(t), work, testsupport.DiscardLogger())

	var refused *kube.HTTPError
	if err == nil || strings.Contains(err.Error(), "s3cr3t-value") || !errors.As(err, &refused) || !refused.Permanent() {
		t.Fatalf("err %v", err)
	}
	if err := deploy(cp, cluster).GiveUp(bounded(t), work, err, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	ends := cp.RequestsTo("PATCH " + requestPath)
	if len(ends) != 1 || strings.Contains(ends[0].Body, "s3cr3t-value") || !strings.Contains(ends[0].Body, reasonRefused) {
		t.Fatalf("request ends %v", ends)
	}
}

func TestDeploy_AVersionWithASchedule_AppliesItsCronJob_OnceTheRevisionIsReady(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if got := cluster.appliedKinds(); !strings.HasSuffix(got, "Secret Service CronJob") {
		t.Fatalf("applied %s: the CronJob after the Service", got)
	}
	cron := cluster.appliedOf("CronJob")[0]
	if cron["spec"].(map[string]any)["schedule"] != "*/5 * * * *" {
		t.Fatalf("cron %v", cron)
	}
	for _, removal := range cluster.deletes {
		if strings.HasPrefix(removal, "delete ") {
			t.Fatalf("deletes %v: nothing to delete when the version has a schedule", cluster.deletes)
		}
	}
}

// A control plane that sends a cron timeout: the CronJob's runs stop at it; one that sends none (the expand step of
// titan-ops architecture/provider-and-worker.md#contract-changes) leaves the CronJob on the version's timeout.
func TestDeploy_AVersionWithACronTimeout_AppliesItsCronJobWithIt_AndWithoutOneKeepsTheVersionsTimeout(t *testing.T) {
	for name, given := range map[string]struct {
		cronTimeout any
		deadline    int
	}{"sent": {120, 120}, "not sent": {nil, 30}, "zero": {0, 30}} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		cluster.nodes[0].Images[image] = true
		payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")
		if given.cronTimeout != nil {
			payload["cronTimeoutSeconds"] = given.cronTimeout
		}
		if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		cron := cluster.appliedOf("CronJob")[0]
		job := cron["spec"].(map[string]any)["jobTemplate"].(map[string]any)["spec"].(map[string]any)
		if job["activeDeadlineSeconds"] != given.deadline {
			t.Errorf("%s: the runs stop at %v, want %d", name, job["activeDeadlineSeconds"], given.deadline)
		}
	}
}

func TestDeploy_AVersionWithANegativeCronTimeout_IsABadCommand_WithOrWithoutASchedule(t *testing.T) {
	for _, schedule := range []string{"*/5 * * * *", ""} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		payload := withConfig(deployPayloadOf(versionId), nil, nil, schedule)
		payload["cronTimeoutSeconds"] = -1
		err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger())
		if err == nil || command.IsRetryable(err) || len(cluster.applied) != 0 {
			t.Fatalf("schedule %q: err %v, applied %d", schedule, err, len(cluster.applied))
		}
	}
}

// The Service already serves the version (a deploy again of the running version, after a CronJob was deleted by hand,
// or a lease again after the Service was applied): the deploy applies no Service, and goes on to the CronJob.
func TestDeploy_AVersionTheServiceAlreadyServes_AppliesNoService_AndAppliesItsCronJob(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	function, revision := names(t, versionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, TemplateRevision: revision, LatestReadyRevision: revision, LatestCreatedRevision: revision}
	cluster.revisions[namespace+"/"+revision] = kube.RevisionState{Exists: true, Ready: "True"}
	payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if got := cluster.appliedKinds(); len(cluster.appliedOf("Service")) != 0 || !strings.HasSuffix(got, "Secret CronJob") {
		t.Fatalf("applied %s: no Service, then the CronJob", got)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || !strings.Contains(ends[0].Body, `"Done"`) {
		t.Fatalf("request ends %v", ends)
	}
}

func TestDeploy_ARevisionThatIsNotReady_AppliesNoCronJob(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	cluster.revisionOnApply = kube.RevisionState{Exists: true, Ready: "False", Reason: "ExitCode1", Message: "boom"}
	payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err == nil {
		t.Fatal("a revision Knative says is not ready fails the deploy")
	}
	if len(cluster.appliedOf("CronJob")) != 0 {
		t.Fatalf("applied %s", cluster.appliedKinds())
	}
}

func TestDeploy_ASecretEntryWithoutItsVariableSecretOrVersion_OrAVariableInBoth_FailsForGood_AndTouchesNothing(t *testing.T) {
	secret := func(envName, secretId string, version int) []any {
		return []any{map[string]any{"envName": envName, "secretId": secretId, "version": version}}
	}
	for name, payload := range map[string]map[string]any{
		"no variable": withConfig(deployPayloadOf(versionId), nil, secret("", "s", 1), ""),
		"no secret":   withConfig(deployPayloadOf(versionId), nil, secret("DB", "", 1), ""),
		"no version":  withConfig(deployPayloadOf(versionId), nil, secret("DB", "s", 0), ""),
		"in both":     withConfig(deployPayloadOf(versionId), map[string]any{"DB": "x"}, secret("DB", "s", 1), ""),
		"bad cron":    withConfig(deployPayloadOf(versionId), nil, nil, "* * *"),
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger())
		var bad badCommandError
		if !errors.As(err, &bad) || len(cluster.applied) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, applied %s, requests %v", name, err, cluster.appliedKinds(), cp.Requests())
		}
	}
}

// A row with what the function should be on the cluster: its CronJob and its Service's visibility must match it, or the
// function is not there as Titan made it, and the control plane is told it is not found.
func TestReconcile_ARowWithItsDesiredState_ReportsTheFunctionNotFound_WhenItsCronJobOrVisibilityDrifted(t *testing.T) {
	desired := func(schedule string, suspended bool) string {
		raw, _ := json.Marshal(map[string]any{"versionId": versionId, "schedule": schedule, "suspended": suspended})
		return string(raw)
	}
	function, _ := names(t, versionId)
	cron := kube.CronJobState{Exists: true, Schedule: "*/5 * * * *", VersionId: versionId}
	for name, test := range map[string]struct {
		recorded string
		desired  string
		cron     kube.CronJobState
		local    bool
		sent     string // "" when nothing is sent
		drift    string
	}{
		"as made":                 {"Exists", desired("*/5 * * * *", false), cron, false, "", ""},
		"no schedule, no cron":    {"Exists", desired("", false), kube.CronJobState{}, false, "", ""},
		"cron deleted":            {"Exists", desired("*/5 * * * *", false), kube.CronJobState{}, false, `{"exists":false}`, "cronJob"},
		"schedule edited":         {"Exists", desired("*/5 * * * *", false), kube.CronJobState{Exists: true, Schedule: "* * * * *", VersionId: versionId}, false, `{"exists":false}`, "cronJob"},
		"another version":         {"Exists", desired("*/5 * * * *", false), kube.CronJobState{Exists: true, Schedule: "*/5 * * * *", VersionId: olderId}, false, `{"exists":false}`, "cronJob"},
		"cron resumed by hand":    {"Exists", desired("*/5 * * * *", true), cron, true, `{"exists":false}`, "cronJob"},
		"a cron with no schedule": {"Exists", desired("", false), cron, false, `{"exists":false}`, "cronJob"},
		"made public by hand":     {"Exists", desired("", true), kube.CronJobState{}, false, `{"exists":false}`, "visibility"},
		"suspended, as made":      {"Exists", desired("*/5 * * * *", true), kube.CronJobState{Exists: true, Schedule: "*/5 * * * *", VersionId: versionId, Suspend: true}, true, "", ""},
		"repaired":                {"NotFound", desired("*/5 * * * *", false), cron, false, `{"exists":true}`, ""},
		"service deleted":         {"Exists", desired("*/5 * * * *", false), cron, false, `{"exists":false}`, ""},
	} {
		cp := testsupport.NewControlPlane(t)
		cp.Respond(http.MethodGet, reconcilePath, http.StatusOK,
			`[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"`+test.recorded+`","desired":`+test.desired+`}]`)
		cluster := newFakeCluster("a")
		if name != "service deleted" {
			cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: test.local}
		}
		cluster.crons[namespace+"/"+function] = test.cron
		logger, logs := testsupport.NewLogCapture(t)

		if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, logger); err != nil {
			t.Fatal(err)
		}

		sent := cp.RequestsTo("PATCH /internal/functions/")
		if test.sent == "" {
			if len(sent) != 0 {
				t.Errorf("%s: sent %v", name, sent)
			}
			continue
		}
		if len(sent) != 1 || sent[0].Body != test.sent {
			t.Errorf("%s: sent %v, want %s", name, sent, test.sent)
			continue
		}
		if records := logs.Records("reconcile report sent"); len(records) != 1 || (test.drift != "" && records[0]["drift"] != test.drift) {
			t.Errorf("%s: log %v", name, records)
		}
	}
}

// A row with the key generation of the running version: the revision the Service serves (latestReadyRevisionName) must be
// the one named for that version and generation, or a key change or deploy that gave up has become Ready later and the
// URL's lock state is not the one the control plane records.
func TestReconcile_ARowWithItsKeyGeneration_ReportsTheFunctionNotFound_WhenTheServiceServesAnotherRevision(t *testing.T) {
	desired := func(generation string) string {
		return `{"versionId":"` + versionId + `","schedule":"","suspended":false` + generation + `}`
	}
	gen := func(n int) string { return `,"keyGeneration":` + strconv.Itoa(n) }
	function, _ := names(t, versionId)
	for name, test := range map[string]struct {
		recorded string
		desired  string
		served   string // latestReadyRevisionName of the Service
		sent     string // "" when nothing is sent
	}{
		"as made":                              {"Exists", desired(gen(2)), revisionNamed(t, versionId, 2), ""},
		"a removal that gave up, Ready later":  {"Exists", desired(gen(2)), revisionNamed(t, versionId, 3), `{"exists":false}`},
		"a rotation that gave up, Ready later": {"Exists", desired(gen(2)), revisionNamed(t, versionId, 4), `{"exists":false}`},
		"a key set that gave up, Ready later":  {"Exists", desired(gen(0)), revisionNamed(t, versionId, 1), `{"exists":false}`},
		"never keyed":                          {"Exists", desired(gen(0)), revisionNamed(t, versionId, 0), ""},
		"another version served":               {"Exists", desired(gen(2)), revisionNamed(t, olderId, 2), `{"exists":false}`},
		"nothing Ready yet":                    {"Exists", desired(gen(2)), "", ""},
		"a control plane without the field":    {"Exists", desired(""), revisionNamed(t, versionId, 3), ""},
		"repaired":                             {"NotFound", desired(gen(2)), revisionNamed(t, versionId, 2), `{"exists":true}`},
	} {
		cp := testsupport.NewControlPlane(t)
		cp.Respond(http.MethodGet, reconcilePath, http.StatusOK,
			`[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"`+test.recorded+`","desired":`+test.desired+`}]`)
		cluster := newFakeCluster("a")
		cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, LatestReadyRevision: test.served,
			TemplateRevision: revisionNamed(t, versionId, 3)}
		logger, logs := testsupport.NewLogCapture(t)

		if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, logger); err != nil {
			t.Fatal(err)
		}

		sent := cp.RequestsTo("PATCH /internal/functions/")
		if test.sent == "" {
			if len(sent) != 0 {
				t.Errorf("%s: sent %v", name, sent)
			}
			continue
		}
		if len(sent) != 1 || sent[0].Body != test.sent {
			t.Errorf("%s: sent %v, want %s", name, sent, test.sent)
			continue
		}
		if records := logs.Records("reconcile report sent"); len(records) != 1 || (test.sent == `{"exists":false}` && records[0]["drift"] != "revision") {
			t.Errorf("%s: log %v", name, records)
		}
	}
}

// Without the desired state (a control plane before it, or an operation that waits on the function) the reconciler
// reads the Service alone: a CronJob the operation is changing is not drift.
func TestReconcile_ARowWithoutItsDesiredState_ReadsNoCronJob(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"Exists"}]`)
	cluster := newFakeCluster("a")
	function, _ := names(t, versionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true}
	cluster.cronErr = errors.New("a read of the CronJob")

	if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if sent := cp.RequestsTo("PATCH /internal/functions/"); len(sent) != 0 {
		t.Fatalf("sent %v", sent)
	}
}

func withKey(payload map[string]any, generation int, sha256 string) map[string]any {
	payload["key"] = map[string]any{"generation": generation, "sha256": sha256}
	return payload
}

var keySha = strings.Repeat("cd", 32)

func revisionNamed(t *testing.T, version string, generation int) string {
	t.Helper()
	revision, err := kube.RevisionName(functionId, version, generation)
	if err != nil {
		t.Fatal(err)
	}
	return revision
}

func TestDeploy_AKeyedVersion_AppliesTheKeyedRevisionAndItsSecretWithTheHash_AndEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	payload := withKey(deployPayloadOf(versionId), 2, keySha)

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	revision := revisionNamed(t, versionId, 2)
	secret := cluster.appliedOf("Secret")[0]
	if secret["metadata"].(map[string]any)["name"] != revision || secret["stringData"].(map[string]any)["TITAN_KEY_SHA256"] != keySha {
		t.Fatalf("secret %v", secret)
	}
	service := cluster.appliedOf("Service")[0]
	if name := service["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["name"]; name != revision {
		t.Fatalf("template %v, want %s", name, revision)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || !strings.Contains(ends[0].Body, `"Done"`) {
		t.Fatalf("request ends %v", ends)
	}
}

// Rotation: the version the Service serves, asked again with another key, is a new revision and is applied.
func TestDeploy_TheRunningVersionWithANewKey_AppliesTheNewRevision_NotNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	function, _ := names(t, versionId)
	old := revisionNamed(t, versionId, 1)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, TemplateRevision: old, LatestReadyRevision: old, LatestCreatedRevision: old}

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", withKey(deployPayloadOf(versionId), 2, keySha), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	service := cluster.appliedOf("Service")
	if len(service) != 1 || service[0]["spec"].(map[string]any)["template"].(map[string]any)["metadata"].(map[string]any)["name"] != revisionNamed(t, versionId, 2) {
		t.Fatalf("applied %s", cluster.appliedKinds())
	}
}

func TestDeploy_ARemovedKey_AppliesTheNewRevisionWithoutTheHash(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", withKey(deployPayloadOf(versionId), 3, ""), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	secret := cluster.appliedOf("Secret")[0]
	if secret["metadata"].(map[string]any)["name"] != revisionNamed(t, versionId, 3) {
		t.Fatalf("secret %v", secret)
	}
	if _, has := secret["stringData"]; has {
		t.Fatalf("no key, no hash: %v", secret)
	}
}

func TestDeploy_APayloadWithoutAKey_IsAPublicFunction_OnTheRevisionWithoutASuffix(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	for _, payload := range []map[string]any{deployPayloadOf(versionId), withKey(deployPayloadOf(versionId), 0, "")} {
		cluster.applied = nil
		if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		if name := cluster.appliedOf("Secret")[0]["metadata"].(map[string]any)["name"]; name != revisionNamed(t, versionId, 0) {
			t.Fatalf("secret %v", name)
		}
	}
}

func TestDeploy_AKeyItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	cases := map[string]map[string]any{
		"a hash without a generation": withKey(deployPayloadOf(versionId), 0, keySha),
		"a negative generation":       withKey(deployPayloadOf(versionId), -1, ""),
		"a generation over 999":       withKey(deployPayloadOf(versionId), 1000, keySha),
		"a short hash":                withKey(deployPayloadOf(versionId), 1, "abc"),
		"an upper-case hash":          withKey(deployPayloadOf(versionId), 1, strings.Repeat("AB", 32)),
	}
	for name, payload := range cases {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger())
		if err == nil || command.IsRetryable(err) || len(cluster.applied) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, applied %d, requests %v", name, err, len(cluster.applied), cp.Requests())
		}
	}
}

func TestDeploy_TheKeyHash_IsNotInTheLog(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	logger, logs := testsupport.NewLogCapture(t)

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", withKey(deployPayloadOf(versionId), 1, keySha), 1), logger); err != nil {
		t.Fatal(err)
	}
	if len(logs.All()) == 0 {
		t.Fatal("no log line captured: the test would pass for nothing")
	}
	for _, record := range logs.All() {
		if line, _ := json.Marshal(record); strings.Contains(string(line), keySha) {
			t.Fatalf("log line %s", line)
		}
	}
}

// A row with its desired state: the Revision the Service serves keeps no instance while the tenant is suspended, and keeps
// some when the template does while it is not (what a suspension or a resume leaves on it). A suspend or resume that gave
// up half way is a function not found. Only keeping or not keeping is compared: a Revision that keeps instances while the
// tenant is not suspended and the template keeps none or fewer is not.
func TestReconcile_ARowWithItsDesiredState_ReportsTheFunctionNotFound_WhenTheServingRevisionKeepsOrLacksInstancesAgainstTheTenantsState(t *testing.T) {
	function, _ := names(t, versionId)
	served := revisionNamed(t, versionId, 0)
	for name, test := range map[string]struct {
		suspended   bool
		templateMin string
		revisionMin string
		noRevision  bool // the Revision is not on the cluster
		sent        string
	}{
		"suspended, as made":                       {true, "3", "0", false, ""},
		"suspended, the revision keeps instances":  {true, "3", "3", false, `{"exists":false}`},
		"suspended, the template no longer keeps":  {true, "0", "3", false, `{"exists":false}`},
		"suspended, no annotation on the revision": {true, "3", "", false, ""},
		"running, as made":                         {false, "3", "3", false, ""},
		"running, a resume that stopped half way":  {false, "3", "0", false, `{"exists":false}`},
		"running, no min on the template":          {false, "0", "0", false, ""},
		"running, a deploy lowered the min":        {false, "2", "3", false, ""},
		"running, a deploy dropped the min":        {false, "0", "3", false, ""},
		"suspended, the revision is gone":          {true, "3", "3", true, ""},
		"running, the revision is gone":            {false, "3", "", true, ""},
	} {
		cp := testsupport.NewControlPlane(t)
		cp.Respond(http.MethodGet, reconcilePath, http.StatusOK,
			`[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"Exists","desired":{"versionId":"`+versionId+`","schedule":"","suspended":`+strconv.FormatBool(test.suspended)+`}}]`)
		cluster := newFakeCluster("a")
		cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: test.suspended,
			LatestReadyRevision: served, TemplateMinScale: test.templateMin}
		if !test.noRevision {
			cluster.revisions[namespace+"/"+served] = kube.RevisionState{Exists: true, Ready: "True", MinScale: test.revisionMin}
		}
		logger, logs := testsupport.NewLogCapture(t)

		if err := Reconcile(context.Background(), cp.Client(), cluster, hostname.Parts{}, clusterId, logger); err != nil {
			t.Fatal(err)
		}

		sent := cp.RequestsTo("PATCH /internal/functions/")
		if test.sent == "" {
			if len(sent) != 0 {
				t.Errorf("%s: sent %v", name, sent)
			}
			continue
		}
		if len(sent) != 1 || sent[0].Body != test.sent {
			t.Errorf("%s: sent %v, want %s", name, sent, test.sent)
			continue
		}
		if records := logs.Records("reconcile report sent"); len(records) != 1 || records[0]["drift"] != "minScale" {
			t.Errorf("%s: log %v", name, records)
		}
	}
}

// fakeDomains: the claims and mappings of hostnames on the cluster, for the function's delete and reconciler.
type fakeDomains struct {
	claims   map[string]kube.ClaimState
	mappings map[string]kube.MappingState
	deletes  []string
	readErr  error
}

func newFakeDomains(hostnames ...string) *fakeDomains {
	d := &fakeDomains{claims: map[string]kube.ClaimState{}, mappings: map[string]kube.MappingState{}}
	for _, h := range hostnames {
		d.claims[h] = kube.ClaimState{Exists: true, Namespace: namespace}
		d.mappings[namespace+"/"+h] = kube.MappingState{Exists: true, Ready: "True"}
	}
	return d
}

func (d *fakeDomains) Apply(ctx context.Context, object kube.Object) error {
	return errors.New("not in these tests")
}

func (d *fakeDomains) Delete(ctx context.Context, path string) error {
	d.deletes = append(d.deletes, path)
	for h := range d.claims {
		if kube.DomainClaimPath(h) == path {
			delete(d.claims, h)
		}
	}
	for key := range d.mappings {
		ns, h, _ := strings.Cut(key, "/")
		if kube.DomainMappingPath(ns, h) == path {
			delete(d.mappings, key)
		}
	}
	return nil
}

func (d *fakeDomains) ReadDomainClaim(ctx context.Context, h string) (kube.ClaimState, error) {
	return d.claims[h], d.readErr
}

func (d *fakeDomains) ReadDomainMapping(ctx context.Context, ns, h string) (kube.MappingState, error) {
	return d.mappings[ns+"/"+h], d.readErr
}

func TestDelete_RemovesTheFunctionsHostnamesBeforeItsService(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := withService(newFakeCluster("a"))
	domains := newFakeDomains("a.example.com", "b.example.com")
	payload := deletePayloadOf()
	payload["hostnames"] = []string{"a.example.com", "b.example.com"}

	err := NewDelete(cp.Client(), cluster, hostname.Parts{Cluster: domains}, clusterId, time.Millisecond).Run(bounded(t), leased("function.delete", payload, 1), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	if len(domains.claims) != 0 || len(domains.mappings) != 0 {
		t.Fatalf("left: %v %v", domains.claims, domains.mappings)
	}
	function, _ := kube.FunctionName(functionId)
	if cluster.deletes[0] != "delete "+kube.KnativeServicePath(namespace, function) {
		t.Fatalf("deletes %v", cluster.deletes)
	}
}

func TestDelete_AHostnameThatCannotBeRemoved_IsRetryable_AndLeavesTheService(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := withService(newFakeCluster("a"))
	domains := newFakeDomains("a.example.com")
	domains.readErr = errors.New("503")
	payload := deletePayloadOf()
	payload["hostnames"] = []string{"a.example.com"}

	err := NewDelete(cp.Client(), cluster, hostname.Parts{Cluster: domains}, clusterId, time.Millisecond).Run(bounded(t), leased("function.delete", payload, 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cluster.deletes) != 0 || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, deletes %v, requests %v", err, cluster.deletes, cp.Requests())
	}
}

func TestDelete_GiveUp_AServiceGoneButAHostnameLeft_EndsFailed_SayingAHostnameIsLeft(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	payload := deletePayloadOf()
	payload["hostnames"] = []string{"a.example.com"}

	err := NewDelete(cp.Client(), newFakeCluster("a"), hostname.Parts{Cluster: newFakeDomains("a.example.com")}, clusterId, time.Millisecond).GiveUp(context.Background(), leased("function.delete", payload, 5), errors.New("x"), testsupport.DiscardLogger())

	var body RequestEnd
	ends := cp.RequestsTo("PATCH " + requestPath)
	if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil || body.Outcome != "Failed" || body.Reason != reasonHostnamesNotDeleted {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

func TestReconcile_ObservesTheHostnamesOfEachFunction_EvenOneWhoseServiceIsGone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[{"id":"`+functionId+`","tenantId":"`+tenantId+`","currentExistence":"NotFound",
		"hostnames":[{"id":"h1","hostname":"a.example.com","currentState":null},{"id":"h2","hostname":"b.example.com","currentState":"Active"}]}]`)

	if err := Reconcile(context.Background(), cp.Client(), newFakeCluster("a"), hostname.Parts{Cluster: newFakeDomains("a.example.com")}, clusterId, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	base := "PATCH /internal/functions/" + functionId + "/hostnames/"
	if h1 := cp.RequestsTo(base + "h1/observation"); len(h1) != 1 || h1[0].Body != `{"exists":true,"observed":{"state":"Active"}}` {
		t.Errorf("h1: %v", cp.Requests())
	}
	if h2 := cp.RequestsTo(base + "h2/observation"); len(h2) != 1 || h2[0].Body != `{"exists":false}` {
		t.Errorf("h2: %v", cp.Requests())
	}
}
