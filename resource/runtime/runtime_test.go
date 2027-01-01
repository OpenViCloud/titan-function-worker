package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	refuses   map[string]bool          // a node whose pull pod fails without the image
	stuck     map[string]kube.PodState // a node whose pull pod stays in this state and pulls nothing
	imageID   string                   // the imageID of a pod that pulled; the image itself when empty
	podErr    error
	pods      map[string]kube.PodState // by name
	applied   []kube.Object
	deletes   []string
	listErr   error
	applyErr  error
	listCalls int
}

func newFakeCluster(names ...string) *fakeCluster {
	cluster := &fakeCluster{refuses: map[string]bool{}, stuck: map[string]kube.PodState{}, pods: map[string]kube.PodState{}}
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
	name := object["metadata"].(map[string]any)["name"].(string)
	spec := object["spec"].(map[string]any)
	node := spec["nodeName"].(string)
	image := spec["containers"].([]any)[0].(map[string]any)["image"].(string)
	if state, isStuck := c.stuck[node]; isStuck {
		c.pods[name] = state
		return nil
	}
	for _, n := range c.nodes {
		if n.Name == node && !c.refuses[node] {
			n.Images[image] = true
		}
	}
	state := kube.PodState{Exists: true, Phase: "Failed"}
	if !c.refuses[node] {
		state.ImageID = image
		if c.imageID != "" {
			state.ImageID = c.imageID
		}
	}
	c.pods[name] = state
	return nil
}

func (c *fakeCluster) Pod(ctx context.Context, namespace, name string) (kube.PodState, error) {
	return c.pods[name], c.podErr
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
	if pod["spec"].(map[string]any)["runtimeClassName"] != "kata-fc" || !strings.HasPrefix(pod["metadata"].(map[string]any)["name"].(string), "pull-") {
		t.Fatalf("pod %v", pod)
	}
	before := kube.SystemNamespace + " titan/runtime-id=" + runtimeId + ",titan/pull-attempt!=" + requestId + "-2"
	after := kube.SystemNamespace + " titan/runtime-id=" + runtimeId + ",titan/pull-attempt=" + requestId + "-2"
	if len(cluster.deletes) != 2 || cluster.deletes[0] != before || cluster.deletes[1] != after {
		t.Fatalf("deletes %v: the other attempts' pods before, this one's after", cluster.deletes)
	}
	ends := cp.RequestsTo("PATCH " + requestPath)
	if len(ends) != 1 || ends[0].Method != http.MethodPatch || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
	if pulling := logs.Records("pulling the image"); len(pulling) != 2 || pulling[0]["node"] != "a" || pulling[0]["image"] != image {
		t.Fatalf("log %v", pulling)
	}
}

// Two runs of one runtime may overlap (a lease that ran out, a second request): the one that ends first must not take
// the pods of the other, which is still pulling.
func TestSync_AtTheEnd_DeletesOnlyThePodsOfItsOwnAttempt(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	other := "2e2d3c4b-5a69-4788-9a0b-c1d2e3f40516"
	payload := goodPayload()
	payload["requestId"] = other

	if err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leasedSync(payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	last := cluster.deletes[len(cluster.deletes)-1]
	if last != kube.SystemNamespace+" titan/runtime-id="+runtimeId+",titan/pull-attempt="+other+"-1" {
		t.Fatalf("deleted %q at the end: only this attempt's pods may go", last)
	}
	pod := cluster.applied[0]["metadata"].(map[string]any)
	if pod["labels"].(map[string]any)[kube.LabelPullAttempt] != other+"-1" {
		t.Fatalf("pod %v does not carry its attempt", pod)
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
	if nodes := cluster.appliedNodes(); strings.Join(nodes, ",") != "a,b,b,b" {
		t.Fatalf("pull pods %v: b's pod ends Failed without the image, so b gets a new one, %d in all", nodes, maxPullRounds)
	}
	if len(cp.RequestsTo("PATCH /internal/")) != 0 {
		t.Fatalf("reported %v", cp.Requests())
	}
}

func TestSync_APullPodThatEndedAfterPullingTheImage_IsNotReplaced_WhileTheKubeletCatchesUp(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	late := &lateKubelet{fakeCluster: cluster, reportAfter: 3}

	err := NewSync(cp.Client(), late, clusterId, time.Millisecond).Run(context.Background(), leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err != nil || len(cluster.applied) != 1 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

// lateKubelet: the pull pod has pulled the image, but the node reports it only after reportAfter reads.
type lateKubelet struct {
	*fakeCluster
	reportAfter int
	reads       int
}

func (l *lateKubelet) ReadyNodes(ctx context.Context) ([]kube.Node, error) {
	l.reads++
	if l.reads <= l.reportAfter {
		return []kube.Node{{Name: "a", Images: map[string]bool{}}}, nil
	}
	return l.fakeCluster.ReadyNodes(ctx)
}

func TestSync_APullPodStillPendingOrRunning_IsLeftToFinish_AndAPodThatIsGoneIsReplaced(t *testing.T) {
	for state, wantPods := range map[kube.PodState]int{
		{Exists: true, Phase: "Pending"}: 1,
		{Exists: true, Phase: "Running"}: 1,
		{}:                               maxPullRounds,
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		cluster.stuck["a"] = state
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)

		err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())
		cancel()

		if err == nil || !command.IsRetryable(err) || len(cluster.applied) != wantPods {
			t.Errorf("%+v: err %v, %d pods, want %d", state, err, len(cluster.applied), wantPods)
		}
	}
}

func TestSync_APullPodThatCannotBeRead_FailsTheLease_Retryable(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.stuck["a"] = kube.PodState{Exists: true, Phase: "Pending"}
	cluster.podErr = &kube.HTTPError{StatusCode: 503}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || errors.Is(err, context.DeadlineExceeded) || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

func TestSync_EachRequestAndAttempt_NamesItsPodsAfresh(t *testing.T) {
	names := map[string]bool{}
	for _, request := range []string{requestId, "2e2d3c4b-5a69-4788-9a0b-c1d2e3f40516"} {
		for _, attempt := range []int{1, 2} {
			cp := testsupport.NewControlPlane(t)
			cluster := newFakeCluster("a")
			payload := goodPayload()
			payload["requestId"] = request
			if err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).Run(context.Background(), leasedSync(payload, attempt), testsupport.DiscardLogger()); err != nil {
				t.Fatal(err)
			}
			name := cluster.applied[0]["metadata"].(map[string]any)["name"].(string)
			if names[name] {
				t.Fatalf("%s reused: a pod of an earlier request or attempt may still be terminating", name)
			}
			names[name] = true
		}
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
		errors.New("the image is not yet on nodes b"):                                             reasonNotPulled,
		badCommand(errors.New("image by tag")):                                                    reasonBadCommand,
		fmt.Errorf("start the pull pod: %w", &kube.HTTPError{StatusCode: 403, Body: "forbidden"}): reasonRefused,
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")

		err := NewSync(cp.Client(), cluster, clusterId, time.Millisecond).GiveUp(context.Background(), leasedSync(goodPayload(), 5), cause, testsupport.DiscardLogger())

		ends := cp.RequestsTo("PATCH " + requestPath)
		var body RequestEnd
		if err != nil || len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil {
			t.Fatalf("err %v, requests %v", err, cp.Requests())
		}
		if body.Outcome != "Failed" || body.Reason != reason || body.Detail != cause.Error() ||
			len(cluster.deletes) != 1 || cluster.deletes[0] != kube.SystemNamespace+" titan/runtime-id="+runtimeId {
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

// truncatingKubelet: the node holds the image, but its kubelet lists only five names per image (the kubelet's
// MaxNamesPerImageInNodeStatus), here five other repositories with the same digest, never the name pulled. With
// digest set, the kubelet lists only names of that other digest.
type truncatingKubelet struct {
	*fakeCluster
	digest string
}

func (t *truncatingKubelet) ReadyNodes(ctx context.Context) ([]kube.Node, error) {
	digest := image[strings.LastIndex(image, "@"):]
	if t.digest != "" {
		digest = t.digest
	}
	names := map[string]bool{}
	for i := 1; i <= 5; i++ {
		names[fmt.Sprintf("localhost:5100/fn/t/f%d%s", i, digest)] = true
	}
	return []kube.Node{{Name: "a", Images: names}}, nil
}

func TestSync_ANodeListingTheDigestOnlyUnderOtherNames_GetsItsPullPod_AndIsDoneOnceThePodPulledTheImage(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	truncated := &truncatingKubelet{fakeCluster: cluster}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := NewSync(cp.Client(), truncated, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err != nil || len(cluster.applied) != 1 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 {
		t.Fatalf("err %v, pods %d, requests %v: the pod pulls the image under its own name, the kubelet lists the digest under others",
			err, len(cluster.applied), cp.Requests())
	}
}

func TestSync_ANodeListingTheDigestOnlyUnderOtherNames_WhosePullPodNeverPulls_IsNotDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.refuses["a"] = true
	truncated := &truncatingKubelet{fakeCluster: cluster}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewSync(cp.Client(), truncated, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cluster.applied) != maxPullRounds || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

func TestSync_APullPodThatPulledTheImage_IsNotEnough_WhileTheKubeletListsNoNameWithItsDigest(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	late := &lateKubelet{fakeCluster: cluster, reportAfter: 1 << 30}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewSync(cp.Client(), late, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cluster.applied) != 1 || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

func TestSync_APullPodThatPulledTheImage_IsNotEnough_WhileTheKubeletListsOnlyDigestsOfOtherImages(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	others := &truncatingKubelet{fakeCluster: cluster, digest: "@sha256:" + strings.Repeat("dd", 32)}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewSync(cp.Client(), others, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cluster.applied) != 1 || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

// Two manifests of one image config (the same code compressed to other bytes) are one image to containerd: the pod's
// imageID and the five names the kubelet lists can all carry another digest than the one pulled.
func TestSync_AnImageWhoseImageIdIsOnTheNodeUnderAnotherDigest_IsDoneOnceThePodPulledIt(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	older := "@sha256:" + strings.Repeat("dd", 32)
	cluster.imageID = "localhost:5100/fn/t/f1" + older
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := NewSync(cp.Client(), &truncatingKubelet{fakeCluster: cluster, digest: older}, clusterId, time.Millisecond).
		Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err != nil || len(cluster.applied) != 1 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 {
		t.Fatalf("err %v, pods %d, requests %v: the pod pulled the image, the node lists its image id under the older digest",
			err, len(cluster.applied), cp.Requests())
	}
}

func TestSync_AnImageTheKubeletListsUnderItsOwnDigest_WhosePodNamesAnotherDigest_IsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.imageID = "localhost:5100/fn/t/f1@sha256:" + strings.Repeat("dd", 32)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := NewSync(cp.Client(), &truncatingKubelet{fakeCluster: cluster}, clusterId, time.Millisecond).
		Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err != nil || len(cluster.applied) != 1 || len(cp.RequestsTo("PATCH "+requestPath)) != 1 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

func TestSync_AnImageIdTheKubeletListsUnderNoDigestOfThePod_IsNotDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.imageID = "localhost:5100/fn/t/f1@sha256:" + strings.Repeat("ee", 32)
	others := &truncatingKubelet{fakeCluster: cluster, digest: "@sha256:" + strings.Repeat("dd", 32)}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	err := NewSync(cp.Client(), others, clusterId, time.Millisecond).Run(ctx, leasedSync(goodPayload(), 1), testsupport.DiscardLogger())

	if err == nil || !command.IsRetryable(err) || len(cluster.applied) != 1 || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, pods %d, requests %v", err, len(cluster.applied), cp.Requests())
	}
}

func TestReconcile_ARuntimeWhoseDigestTheKubeletListsOnlyUnderOtherNames_Exists(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, reconcilePath, http.StatusOK, `[{"id":"go","image":"`+image+`","currentExistence":"NotFound"}]`)
	truncated := &truncatingKubelet{fakeCluster: newFakeCluster("a")}

	if err := Reconcile(context.Background(), cp.Client(), truncated, clusterId, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if sent := cp.RequestsTo("PATCH /internal/function-runtimes/"); len(sent) != 1 || sent[0].Body != `{"exists":true}` {
		t.Fatalf("sent %v", sent)
	}
}
