package function

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

const (
	liveId    = "11111111-1111-4111-8111-111111111111"
	unknownId = "22222222-2222-4222-8222-222222222222"
)

func statesPath(ids ...string) string {
	return "/internal/reconcile/functions/states?" + url.Values{"clusterId": {clusterId}, "ids": {strings.Join(ids, ",")}}.Encode()
}

func left(kind, name, id string) kube.FunctionObject {
	return kube.FunctionObject{Kind: kind, Namespace: namespace, Name: name, FunctionId: id}
}

func TestSweep_DeletesWhatIsLeftOfDeletedFunctions_AndNothingElse(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, statesPath(functionId, liveId, unknownId), http.StatusOK,
		`[{"id":"`+functionId+`","status":"Deleted"},{"id":"`+liveId+`","status":"Active"}]`)
	cluster := newFakeCluster("a")
	going := left("Revision", "going", functionId)
	going.Deleting = true
	cluster.others = []kube.FunctionObject{
		left("Service", "gone-service", functionId), going, left("Secret", "gone-secret", functionId),
		left("Service", "live", liveId), left("Service", "unknown", unknownId), left("Secret", "odd", "not-an-id"),
	}
	logger, logs := testsupport.NewLogCapture(t)

	if err := Sweep(context.Background(), cp.Client(), cluster, clusterId, logger); err != nil {
		t.Fatal(err)
	}

	if want := []string{"object Service gone-service", "object Secret gone-secret"}; !slices.Equal(cluster.deletes, want) {
		t.Fatalf("deletes %v, want %v", cluster.deletes, want)
	}
	if lines := logs.Records("deleted what was left of a deleted function"); len(lines) != 2 || lines[0]["functionId"] != functionId {
		t.Fatalf("log %v", lines)
	}
	if lines := logs.Records("a function the control plane does not know is left on the cluster"); len(lines) != 1 || lines[0]["functionId"] != unknownId {
		t.Fatalf("log %v", lines)
	}
}

// Every status but Deleted keeps the function: Deleting too, whose own command removes it and reports.
func TestSweep_LeavesAFunctionInAnyOtherState(t *testing.T) {
	for _, status := range []string{"Inactive", "Deploying", "Active", "Deleting", "NotFound", ""} {
		cp := testsupport.NewControlPlane(t)
		cp.Respond(http.MethodGet, statesPath(functionId), http.StatusOK, `[{"id":"`+functionId+`","status":"`+status+`"}]`)
		cluster := newFakeCluster("a")
		cluster.others = []kube.FunctionObject{left("Service", "s", functionId)}

		if err := Sweep(context.Background(), cp.Client(), cluster, clusterId, testsupport.DiscardLogger()); err != nil || len(cluster.deletes) != 0 {
			t.Errorf("%q: err %v, deletes %v", status, err, cluster.deletes)
		}
	}
}

func TestSweep_WithoutAnAnswerOfTheControlPlane_DeletesNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, statesPath(functionId), http.StatusNotFound, "")
	cluster := newFakeCluster("a")
	cluster.others = []kube.FunctionObject{left("Service", "s", functionId)}

	if err := Sweep(context.Background(), cp.Client(), cluster, clusterId, testsupport.DiscardLogger()); err == nil || len(cluster.deletes) != 0 {
		t.Fatalf("err %v, deletes %v", err, cluster.deletes)
	}
}

func TestSweep_AnObjectThatCannotBeDeleted_DoesNotStopTheOthers_AndFailsThePass(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, statesPath(functionId), http.StatusOK, `[{"id":"`+functionId+`","status":"Deleted"}]`)
	cluster := newFakeCluster("a")
	cluster.refuses = "refused"
	cluster.others = []kube.FunctionObject{left("Service", "refused", functionId), left("Secret", "s", functionId)}

	err := Sweep(context.Background(), cp.Client(), cluster, clusterId, testsupport.DiscardLogger())

	if err == nil || !slices.Equal(cluster.deletes, []string{"object Secret s"}) {
		t.Fatalf("err %v, deletes %v", err, cluster.deletes)
	}
}

func TestSweep_AnObjectChangedSinceItWasRead_IsNotLoggedAsDeleted(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond(http.MethodGet, statesPath(functionId), http.StatusOK, `[{"id":"`+functionId+`","status":"Deleted"}]`)
	cluster := newFakeCluster("a")
	cluster.changedSince = "s"
	cluster.others = []kube.FunctionObject{left("Service", "s", functionId)}
	logger, logs := testsupport.NewLogCapture(t)

	if err := Sweep(context.Background(), cp.Client(), cluster, clusterId, logger); err != nil {
		t.Fatal(err)
	}

	if lines := logs.Records("deleted what was left of a deleted function"); len(lines) != 0 {
		t.Fatalf("log %v", lines)
	}
}

func TestSweep_AsksInBatches(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	for i := range statesPerRequest + 1 {
		cluster.others = append(cluster.others, left("Secret", "s", fmt.Sprintf("11111111-1111-4111-8111-%012d", i)))
	}

	if err := Sweep(context.Background(), cp.Client(), cluster, clusterId, testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	if asked := cp.RequestsTo("GET /internal/reconcile/functions/states"); len(asked) != 2 {
		t.Fatalf("asked %d times, want 2", len(asked))
	}
}
