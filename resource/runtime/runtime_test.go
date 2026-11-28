package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

const (
	runtimeId = "7d3c2b1a-0f9e-4d8c-b7a6-958473625140"
	requestId = "1e2d3c4b-5a69-4788-9a0b-c1d2e3f40516"
	clusterId = "fn-local"
	image     = "ghcr.io/openvicloud/titan-function-runtimes/go@sha256:f253fc8f929cefbfdf899cdf8804374c0eb78e23d650f552840ea9e334d116dd"
)

// fakeCluster: nodes and their images; a pull pod applied on a node puts the image there, as the kubelet does,
// unless the node is in refuses.
type fakeCluster struct {
	nodes     []kube.Node
	refuses   map[string]bool
	applied   []kube.Object
	deletes   []string
	listErr   error
	applyErr  error
	listCalls int
}

func newFakeCluster(names ...string) *fakeCluster {
	cluster := &fakeCluster{refuses: map[string]bool{}}
	for _, name := range names {
		cluster.nodes = append(cluster.nodes, kube.Node{Name: name, Images: map[string]bool{}})
	}
	return cluster
}

func (c *fakeCluster) ReadyNodes(ctx context.Context) ([]kube.Node, error) {
	c.listCalls++
	return c.nodes, c.listErr
}

func (c *fakeCluster) Apply(ctx context.Context, object kube.Object) error {
	if c.applyErr != nil {
		return c.applyErr
	}
	c.applied = append(c.applied, object)
	spec := object["spec"].(map[string]any)
	node := spec["nodeName"].(string)
	image := spec["containers"].([]any)[0].(map[string]any)["image"].(string)
	for _, n := range c.nodes {
		if n.Name == node && !c.refuses[node] {
			n.Images[image] = true
		}
	}
	return nil
}

func (c *fakeCluster) DeletePods(ctx context.Context, namespace, labelSelector string) error {
	c.deletes = append(c.deletes, namespace+" "+labelSelector)
	return nil
}

func (c *fakeCluster) appliedNodes() []string {
	nodes := []string{}
	for _, object := range c.applied {
		nodes = append(nodes, object["spec"].(map[string]any)["nodeName"].(string))
	}
	return nodes
}

func leasedSync(payload map[string]any, attempt int) command.Leased {
	raw, _ := json.Marshal(payload)
	return command.Leased{Id: "c1", Kind: "function-runtime.sync", ClusterId: clusterId, Payload: raw, Attempt: attempt, MaxAttempts: 5}
}

func goodPayload() map[string]any {
	return map[string]any{"runtimeId": runtimeId, "requestId": requestId, "name": "go", "image": image}
}

const requestPath = "/internal/function-runtimes/" + runtimeId + "/clusters/" + clusterId + "/requests/" + requestId

func TestSync_PullsOntoEachNodeWithoutTheImage_Only_ThenEndsTheRequestDone_AndRemovesThePods(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a", "b", "c")
	cluster.nodes[1].Images[image] = true
	logger, logs := testsupport.NewLogCapture(t)

	err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leasedSync(goodPayload(), 2), logger)

	if err != nil {
		t.Fatal(err)
	}
	if nodes := cluster.appliedNodes(); strings.Join(nodes, ",") != "a,c" {
		t.Fatalf("pulled on %v, want a,c", nodes)
	}
	pod := cluster.applied[0]
	if pod["spec"].(map[string]any)["runtimeClassName"] != "kata-fc" || !strings.HasSuffix(pod["metadata"].(map[string]any)["name"].(string), "-2") {
		t.Fatalf("pod %v", pod)
	}
	want := kube.SystemNamespace + " titan/runtime-id=" + runtimeId
	if len(cluster.deletes) != 2 || cluster.deletes[0] != want || cluster.deletes[1] != want {
		t.Fatalf("deletes %v: the earlier attempts' pods before, this one's after", cluster.deletes)
	}
	ends := cp.RequestsTo("PATCH "+requestPath)
	if len(ends) != 1 || ends[0].Method != http.MethodPatch || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
	if pulling := logs.Records("pulling the runtime image"); len(pulling) != 2 || pulling[0]["node"] != "a" {
		t.Fatalf("log %v", pulling)
	}
}

func TestSync_EveryNodeAlreadyHasTheImage_StartsNoPod_AndEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true

	err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err != nil || len(cluster.applied) != 0 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 {
		t.Fatalf("err %v, applied %v, requests %v", err, cluster.applied, cp.Requests())
	}
}

func TestSync_ANodeThatNeverGetsTheImage_IsRetryable_NamesTheNode_AndEndsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a", "b")
	cluster.refuses["b"] = true
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || !strings.Contains(err.Error(), "b") {
		t.Fatalf("err %v", err)
	}
	if nodes := cluster.appliedNodes(); strings.Join(nodes, ",") != "a,b" {
		t.Fatalf("a node's pod was applied again on each read: %v", nodes)
	}
	if len(cp.RequestsTo("PATCH /internal/")) != 0 {
		t.Fatalf("reported %v", cp.Requests())
	}
}

func TestSync_NoReadyNode_OrAnApiServerThatSaysNo_IsRetryable(t *testing.T) {
	for name, cluster := range map[string]*fakeCluster{
		"no node":         newFakeCluster(),
		"list refused":    func() *fakeCluster { c := newFakeCluster("a"); c.listErr = errors.New("503"); return c }(),
		"pod not created": func() *fakeCluster { c := newFakeCluster("a"); c.applyErr = errors.New("500"); return c }(),
	} {
		cp := testsupport.NewControlPlane(t)
		err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leasedSync(goodPayload(), 1), testsupport.DiscardLogger())
		if err == nil || !command.IsRetryable(err) || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, requests %v", name, err, cp.Requests())
		}
	}
}

func TestSync_ACommandItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	withImage := func(value string) map[string]any { p := goodPayload(); p["image"] = value; return p }
	without := func(key string) map[string]any { p := goodPayload(); delete(p, key); return p }
	otherCluster := leasedSync(goodPayload(), 1)
	otherCluster.ClusterId = "fn-elsewhere"
	for name, leased := range map[string]command.Leased{
		"no runtime id":    leasedSync(without("runtimeId"), 1),
		"no request id":    leasedSync(without("requestId"), 1),
		"image by tag":     leasedSync(withImage("ghcr.io/openvicloud/titan-function-runtimes/go:latest"), 1),
		"another cluster":  otherCluster,
		"payload not JSON": {Kind: "function-runtime.sync", ClusterId: clusterId, Payload: json.RawMessage(`[`)},
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leased, testsupport.DiscardLogger())
		if err == nil || command.IsRetryable(err) || cluster.listCalls != 0 || len(cluster.deletes) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, cluster %+v, requests %v", name, err, cluster, cp.Requests())
		}
	}
}

func TestGiveUp_EndsTheRequestFailed_WithTheReasonOfItsCause_AndRemovesThePods(t *testing.T) {
	for cause, reason := range map[error]string{
		errors.New("the runtime image is not yet on nodes b"): reasonNotPulled,
		command.Permanent(errors.New("image by tag")):         reasonBadCommand,
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")

		err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).GiveUp(context.Background(), leasedSync(goodPayload(), 5), cause, testsupport.DiscardLogger())

		ends := cp.RequestsTo("PATCH "+requestPath)
		var body RequestEnd
		if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil {
			t.Fatalf("err %v, requests %v", err, cp.Requests())
		}
		if body.Outcome != "Failed" || body.Reason != reason || body.Detail != cause.Error() || len(cluster.deletes) != 1 {
			t.Errorf("%v: body %+v, deletes %v", cause, body, cluster.deletes)
		}
	}
}

func TestGiveUp_WithoutARequest_ReportsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	payload := goodPayload()
	delete(payload, "requestId")

	err := NewSync(cp.Client(), newFakeCluster("a"), clusterId, time.Millisecond).GiveUp(context.Background(), leasedSync(payload, 5), errors.New("x"), testsupport.DiscardLogger())

	if err != nil || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

const reconcilePath = "/internal/reconcile/function-runtimes?clusterId=" + clusterId

func TestReconcile_ReportsOnlyWhatDiffersFromTheRecord_ExistingMeaningOnEveryReadyNode(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	other := "ghcr.io/openvicloud/titan-function-runtimes/python3.15@sha256:" + strings.Repeat("c2", 32)
	third := "ghcr.io/openvicloud/titan-function-runtimes/nodejs26@sha256:" + strings.Repeat("3f", 32)
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[
		{"id":"go","image":"`+image+`","currentExistence":"NotFound"},
		{"id":"python","image":"`+other+`","currentExistence":"Exists"},
		{"id":"node","image":"`+third+`","currentExistence":"Exists"}]`)
	cluster := newFakeCluster("a", "b")
	for _, node := range cluster.nodes {
		node.Images[image] = true
		node.Images[third] = true
	}
	cluster.nodes[0].Images[other] = true // python only on one of two nodes
	logger, logs := testsupport.NewLogCapture(t)

	if err := Reconcile(context.Background(), cp.Client(), cluster, clusterId, logger); err != nil {
		t.Fatal(err)
	}

	sent := cp.RequestsTo("PATCH /internal/function-runtimes/")
	if len(sent) != 2 || sent[0].Path != "/internal/function-runtimes/go/clusters/fn-local/observation" || sent[0].Body != `{"exists":true}` ||
		sent[1].Path != "/internal/function-runtimes/python/clusters/fn-local/observation" || sent[1].Body != `{"exists":false}` {
		t.Fatalf("sent %v", sent)
	}
	if lines := logs.Records("reconcile report sent"); len(lines) != 2 || lines[0]["recordedExistence"] != "NotFound" {
		t.Fatalf("log %v", lines)
	}
}

func TestReconcile_NoReadyNode_ReportsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	// Recorded NotFound and Exists both: no node is neither "on every node" nor "missing on one".
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[{"id":"go","image":"`+image+`","currentExistence":"Exists"},
		{"id":"python","image":"`+image+`","currentExistence":"NotFound"}]`)

	if err := Reconcile(context.Background(), cp.Client(), newFakeCluster(), clusterId, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if sent := cp.RequestsTo("PATCH /internal/function-runtimes/"); len(sent) != 0 {
		t.Fatalf("sent %v", sent)
	}
}

func TestReconcile_NoRow_ReadsNoNode(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")

	if err := Reconcile(context.Background(), cp.Client(), cluster, clusterId, testsupport.DiscardLogger()); err != nil || cluster.listCalls != 0 {
		t.Fatalf("err %v, node reads %d", err, cluster.listCalls)
	}
}
