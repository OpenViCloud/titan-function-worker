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

// withMin: the function on the cluster as a deploy of a version with a min left it, serving revisionName.
func withMin(cluster *fakeCluster, function, revisionName, min string) {
	service := cluster.services[namespace+"/"+function]
	service.TemplateMinScale, service.LatestReadyRevision = min, revisionName
	cluster.services[namespace+"/"+function] = service
}

func TestSuspend_OfAFunctionWithAMin_ScalesTheServingRevisionToZero_AsTheSuspension(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, false, false)
	withMin(cluster, function, "fnx-r1", "3")

	if err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	if got := cluster.appliedKinds(); got != "Service Revision CronJob" {
		t.Fatalf("applied %s", got)
	}
	for _, manager := range cluster.managers {
		if manager != kube.FieldManagerSuspension {
			t.Fatalf("managers %v: a deploy's apply must not take the suspension off", cluster.managers)
		}
	}
	if got := cluster.revisionMin[namespace+"/fnx-r1"]; got != "0" {
		t.Fatalf("the revision's min-scale is %q, want 0", got)
	}
}

func TestResume_OfAFunctionWithAMin_PutsTheMinOfTheTemplateBackOnTheServingRevision(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, true, true)
	withMin(cluster, function, "fnx-r1", "3")
	cluster.revisionMin[namespace+"/fnx-r1"] = "0"

	if err := NewResume(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.resume", suspensionPayloadOf(), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	if got := cluster.revisionMin[namespace+"/fnx-r1"]; got != "3" {
		t.Fatalf("the revision's min-scale is %q, want 3", got)
	}
	if ends := cp.RequestsTo("PATCH " + requestPath); len(ends) != 1 || ends[0].Body != `{"outcome":"Done"}` {
		t.Fatalf("request ends %v", cp.Requests())
	}
}

func TestSuspension_OfAFunctionWithNoMin_OrNoRevisionServingYet_TouchesNoRevision(t *testing.T) {
	for name, given := range map[string]struct{ min, revision string }{
		"no annotation":     {"", "fnx-r1"},
		"min zero":          {"0", "fnx-r1"},
		"no revision ready": {"3", ""},
	} {
		for _, handler := range []string{"suspend", "resume"} {
			cp := testsupport.NewControlPlane(t)
			cluster := newFakeCluster("a")
			function := withFunctionOnTheCluster(t, cluster, handler == "resume", handler == "resume")
			withMin(cluster, function, given.revision, given.min)
			var err error
			if handler == "suspend" {
				err = NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger())
			} else {
				err = NewResume(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.resume", suspensionPayloadOf(), 1), testsupport.DiscardLogger())
			}
			if err != nil || len(cluster.appliedOf("Revision")) != 0 {
				t.Errorf("%s %s: err %v, applied %s", name, handler, err, cluster.appliedKinds())
			}
		}
	}
}

func TestSuspension_ARevisionTheAPIServerRefuses_IsAnError_AndEndsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, false, false)
	withMin(cluster, function, "fnx-r1", "3")
	cluster.applyErr = map[string]error{"Revision": &kube.HTTPError{StatusCode: 403}}

	err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger())

	if err == nil || len(cp.Requests()) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}

func TestDeploy_OfASuspendedFunctionWithAMin_ScalesTheNewRevisionToZero_AsTheSuspension(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	cluster.nodes[0].Images[image] = true
	function, revision := names(t, versionId)
	cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: true}
	payload := deployPayloadOf(versionId)
	payload["minInstances"] = 2

	if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	if got := cluster.revisionMin[namespace+"/"+revision]; got != "0" {
		t.Fatalf("the new revision's min-scale is %q, want 0 while the tenant is suspended", got)
	}
	if got := cluster.services[namespace+"/"+function].TemplateMinScale; got != "2" {
		t.Fatalf("the template's min-scale is %q: resume reads the real min there", got)
	}
	if last := cluster.managers[len(cluster.managers)-1]; last != kube.FieldManagerSuspension {
		t.Fatalf("managers %v", cluster.managers)
	}
}

func TestDeploy_OfAFunctionNotSuspended_OrWithNoMin_AppliesNoRevisionLock(t *testing.T) {
	for name, given := range map[string]struct {
		clusterLocal bool
		min          int
	}{"not suspended, min 2": {false, 2}, "suspended, min 0": {true, 0}} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		cluster.nodes[0].Images[image] = true
		function, _ := names(t, versionId)
		cluster.services[namespace+"/"+function] = kube.ServiceState{Exists: true, ClusterLocal: given.clusterLocal}
		payload := deployPayloadOf(versionId)
		payload["minInstances"] = given.min

		if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		if len(cluster.appliedOf("Revision")) != 0 {
			t.Errorf("%s: applied %s", name, cluster.appliedKinds())
		}
	}
}

func TestDeploy_TheMinOfThePayload_IsTheTemplatesMinScale_AndAPayloadWithoutOneIsZero(t *testing.T) {
	for name, given := range map[string]struct {
		min  any
		want string
	}{"two": {2, "2"}, "absent": {nil, "0"}} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		cluster.nodes[0].Images[image] = true
		function, _ := names(t, versionId)
		payload := deployPayloadOf(versionId)
		if given.min != nil {
			payload["minInstances"] = given.min
		}

		if err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger()); err != nil {
			t.Fatal(err)
		}
		if got := cluster.services[namespace+"/"+function].TemplateMinScale; got != given.want {
			t.Errorf("%s: template min-scale %q, want %q", name, got, given.want)
		}
	}
}

func TestDeploy_AMinNotBelowTheMax_OrBelowZero_FailsForGood_AndTouchesNothing(t *testing.T) {
	for name, min := range map[string]int{"equal to max": 10, "above max": 11, "negative": -1} {
		cp := testsupport.NewControlPlane(t)
		cluster := newFakeCluster("a")
		payload := deployPayloadOf(versionId)
		payload["minInstances"] = min

		err := deploy(cp, cluster).Run(bounded(t), leased("function.deploy", payload, 1), testsupport.DiscardLogger())

		var bad badCommandError
		if !errors.As(err, &bad) || len(cluster.applied) != 0 || len(cp.Requests()) != 0 {
			t.Errorf("%s: err %v, applied %s, requests %v", name, err, cluster.appliedKinds(), cp.Requests())
		}
	}
}

// A deploy that lowered the min to 0 and whose new revision never became Ready leaves the template with no min while the
// revision that serves still keeps instances: a suspension reads the serving Revision as well as the template.
func TestSuspend_OfAFunctionWhoseTemplateKeepsNoInstance_ButWhoseServingRevisionDoes_ScalesTheRevisionToZero(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, false, false)
	withMin(cluster, function, "fnx-r1", "0")
	cluster.revisions[namespace+"/fnx-r1"] = kube.RevisionState{Exists: true, Ready: "True", MinScale: "3"}

	if err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger()); err != nil {
		t.Fatal(err)
	}

	if got := cluster.revisionMin[namespace+"/fnx-r1"]; got != "0" {
		t.Fatalf("the revision's min-scale is %q, want 0", got)
	}
}

func TestSuspend_OfAServingRevisionThatCannotBeRead_IsAnError_AndEndsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := newFakeCluster("a")
	function := withFunctionOnTheCluster(t, cluster, false, false)
	withMin(cluster, function, "fnx-r1", "0")
	cluster.revisionErr = errors.New("a read of the Revision")

	err := NewSuspend(cp.Client(), cluster, clusterId).Run(bounded(t), leased("function.suspend", suspensionPayloadOf(), 1), testsupport.DiscardLogger())

	if err == nil || len(cp.RequestsTo("PATCH "+requestPath)) != 0 {
		t.Fatalf("err %v, requests %v", err, cp.Requests())
	}
}
