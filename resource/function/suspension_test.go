package function

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/loop/command"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

func suspensionPayloadOf() map[string]any {
	return map[string]any{"functionId": functionId, "requestId": requestId, "tenantId": tenantId}
}

func withFunctionOnTheCluster(t *testing.T, cluster *fakeCluster, clusterLocal, suspended bool) string {
	t.Helper()
	function, _ := names(t, versionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: clusterLocal}
	cluster.crons[namespace+"/"+function] = kube.CronJobState{Exists: true, Schedule: "*/5 * * * *", VersionId: versionId, Suspend: suspended}
	return function
}

func TestSuspend_TakesTheServiceOffThePublicGateway_AndSuspendsTheCronJob_AsTheSuspension_ThenEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, false, false)

	err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	if got := cluster.appliedKinds(); got != "Service CronJob" {
		t.Fatalf("applied %s", got)
	}
	for _, manager := range cluster.managers {
		if manager != kube.FieldManagerSuspension {
			t.Fatalf("managers %v: a deploy's apply must not take the suspension off", cluster.managers)
		}
	}
	if !cluster.services[namespace+"/"+function].ClusterLocal || !cluster.crons[namespace+"/"+function].Suspend {
		t.Fatalf("service %+v, cron %+v", cluster.services, cluster.crons)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

func TestResume_PutsTheServiceBackOnThePublicGateway_AndResumesTheCronJob_ThenEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, true, true)

	err := NewResume(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.resume", suspensionPayloadOf(), 1), testsupport.DiscardLogger())

	if err != nil {
		t.Fatal(err)
	}
	if cluster.services[namespace+"/"+function].ClusterLocal || cluster.crons[namespace+"/"+function].Suspend {
		t.Fatalf("service %+v, cron %+v", cluster.services, cluster.crons)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

// A partial server-side apply onto an object that is not there would make one: what is missing stays missing. A
// CronJob without its Service still stops: a suspended tenant's schedule never runs.
func TestSuspend_AppliesOnlyToWhatTheClusterHas_AndEndsDone(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")

	if err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if len(cluster.applied) != 0 {
		t.Fatalf("applied %s onto a cluster without the function", cluster.appliedKinds())
	}

	function, _ := names(t, versionId)
	cluster.crons[namespace+"/"+function] = kube.CronJobState{Exists: true, Schedule: "* * * * *"}
	if err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if got := cluster.appliedKinds(); got != "CronJob" || !cluster.crons[namespace+"/"+function].Suspend {
		t.Fatalf("applied %s, cron %+v", got, cluster.crons)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 2 || ends[1].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

func TestSuspension_ACommandItCannotRun_FailsForGood_AndTouchesNothing(t *testing.T) {
	without := func(key string) map[string]any { p := suspensionPayloadOf(); delete(p, key); return p }
	otherCluster := leased("function.suspend", suspensionPayloadOf(), 1)
	otherCluster.ClusterId = "fn-elsewhere"
	for name, given := range map[string]command.Leased{
		"no function":   leased("function.suspend", without("functionId"), 1),
		"no request":    leased("function.suspend", without("requestId"), 1),
		"no tenant":     leased("function.suspend", without("tenantId"), 1),
		"other cluster": otherCluster,
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		withFunctionOnTheCluster(t, cluster, false, false)
		err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), given, testsupport.DiscardLogger())
		var bad badCommandError
		if !errors.As(err, &bad) || len(cluster.applied) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, applied %s, requests %v", name, err, cluster.appliedKinds(), cp.Requests())
		}
	}
}

func TestSuspension_AClusterItCannotRead_IsRetryable_AndEndsNothing(t *testing.T) {
	for name, broken := range map[string]func(*fakeCluster){
		"service": func(c *fakeCluster) { c.serviceErr = errors.New("503") },
		"cron":    func(c *fakeCluster) { c.cronErr = errors.New("503") },
	} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		withFunctionOnTheCluster(t, cluster, false, false)
		broken(cluster)
		err := NewResume(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.resume", suspensionPayloadOf(), 1), testsupport.DiscardLogger())
		if err == nil || !command.IsRetryable(err) || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, requests %v", name, err, cp.Requests())
		}
	}
}

func TestSuspension_GiveUp_EndsTheRequestFailed_WithTheReasonOfItsCause(t *testing.T) {
	for name, test := range map[string]struct {
		handler *Suspension
		kind    string
		cause   error
		reason  string
	}{
		"suspend":     {NewSuspend(nil, nil, clusterId), "function.suspend", errors.New("timeout"), reasonNotSuspended},
		"resume":      {NewResume(nil, nil, clusterId), "function.resume", errors.New("timeout"), reasonNotResumed},
		"refused":     {NewSuspend(nil, nil, clusterId), "function.suspend", &kube.HTTPError{StatusCode: 403}, reasonRefused},
		"bad command": {NewSuspend(nil, nil, clusterId), "function.suspend", badCommand(errors.New("x")), reasonBadCommand},
	} {
		cp := testsupport.NewControlPlane(t)
		test.handler.cp = cp.Client()
		if err := test.handler.GiveUp(context.Background(), leased(test.kind, suspensionPayloadOf(), 5), test.cause, testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		var body RequestEnd
		ends := cp.RequestsTo("PATCH " + requestPath)
		if len(ends) != 1 || json.Unmarshal([]byte(ends[0].Body), &body) != nil || body.Outcome != "Failed" || body.Reason != test.reason {
			t.Errorf("%s: request ends %v", name, cp.Requests())
		}
	}

	cp := testsupport.NewControlPlane(t)
	if err := NewSuspend(cp.Client(), nil, clusterId).GiveUp(context.Background(), leased("function.suspend", map[string]any{}, 5), errors.New("x"), testsupport.DiscardLogger()); err != nil ||
		len(cp.Requests()) != 0 {
		t.Fatalf("a command without a request reports nothing: %v %v", err, cp.Requests())
	}
}

func TestDeploy_OfASuspendedFunction_KeepsItsServiceOffThePublicGateway_AndSuspendsTheCronJobItApplies(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	function, _ := names(t, versionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: true}
	payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	if got := cluster.appliedKinds(); !strings.HasSuffix(got, "Service CronJob CronJob") {
		t.Fatalf("applied %s: the CronJob, then its suspension", got)
	}
	if last := cluster.managers[len(cluster.managers)-1]; last != kube.FieldManagerSuspension {
		t.Fatalf("managers %v", cluster.managers)
	}
	if !cluster.services[namespace+"/"+function].ClusterLocal || !cluster.crons[namespace+"/"+function].Suspend {
		t.Fatalf("service %+v, cron %+v", cluster.services, cluster.crons)
	}
}

func TestDeploy_OfAFunctionNotSuspended_AppliesNoSuspension(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	payload := withConfig(deployPayloadOf(versionId), nil, nil, "*/5 * * * *")

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}
	for _, manager := range cluster.managers {
		if manager != kube.FieldManager {
			t.Fatalf("managers %v", cluster.managers)
		}
	}
}
