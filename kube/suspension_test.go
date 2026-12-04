package kube

import (
	"context"
	"encoding/json"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestApplyAs_IsAServerSideApply_UnderTheFieldManagerItNames(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{}`)

	if err := client.ApplyAs(context.Background(), ServiceSuspension("t-n", "fnx", true), FieldManagerSuspension); err != nil {
		t.Fatal(err)
	}

	sent := (*requests)[0]
	if sent.method != http.MethodPatch || sent.path != "/apis/serving.knative.dev/v1/namespaces/t-n/services/fnx" ||
		sent.contentType != "application/apply-patch+yaml" || sent.query != "fieldManager=titan-function-worker-suspension&force=true" {
		t.Fatalf("request %+v", sent)
	}
}

// A suspension owns one label of the Service and one field of the CronJob, under its own field manager: a deploy's
// apply as titan-function-worker leaves them, and a resume applies the same objects without the label and with suspend
// false.
func TestSuspensionObjects_HoldOnlyWhatASuspensionOwns(t *testing.T) {
	for name, test := range map[string]struct {
		got  Object
		want string
	}{
		"service suspended": {ServiceSuspension("t-n", "fnx", true),
			`{"apiVersion":"serving.knative.dev/v1","kind":"Service","metadata":{"labels":{"networking.knative.dev/visibility":"cluster-local"},"name":"fnx","namespace":"t-n"}}`},
		"service resumed": {ServiceSuspension("t-n", "fnx", false),
			`{"apiVersion":"serving.knative.dev/v1","kind":"Service","metadata":{"name":"fnx","namespace":"t-n"}}`},
		"cron suspended": {CronJobSuspension("t-n", "fnx", true),
			`{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"fnx-cron","namespace":"t-n"},"spec":{"suspend":true}}`},
		"cron resumed": {CronJobSuspension("t-n", "fnx", false),
			`{"apiVersion":"batch/v1","kind":"CronJob","metadata":{"name":"fnx-cron","namespace":"t-n"},"spec":{"suspend":false}}`},
		"revision suspended": {RevisionSuspension("t-n", "fnx-v1", true, "3"),
			`{"apiVersion":"serving.knative.dev/v1","kind":"Revision","metadata":{"annotations":{"autoscaling.knative.dev/min-scale":"0"},"name":"fnx-v1","namespace":"t-n"}}`},
		"revision resumed": {RevisionSuspension("t-n", "fnx-v1", false, "3"),
			`{"apiVersion":"serving.knative.dev/v1","kind":"Revision","metadata":{"annotations":{"autoscaling.knative.dev/min-scale":"3"},"name":"fnx-v1","namespace":"t-n"}}`},
	} {
		raw, _ := json.Marshal(test.got)
		if string(raw) != test.want {
			t.Errorf("%s: %s\nwant %s", name, raw, test.want)
		}
	}
}

func TestKnativeService_ReadsWhetherTheServiceIsClusterLocal(t *testing.T) {
	for labels, want := range map[string]bool{
		`{"networking.knative.dev/visibility":"cluster-local"}`: true,
		`{"titan/function-id":"f"}`:                             false,
		`null`:                                                  false,
	} {
		client, _ := apiServer(t, http.StatusOK, `{"metadata":{"labels":`+labels+`},"status":{"latestReadyRevisionName":"r"}}`)
		service, err := client.KnativeService(context.Background(), "t-n", "fnx")
		if err != nil || !service.Exists || service.ClusterLocal != want || service.LatestReadyRevision != "r" {
			t.Errorf("labels %s: %+v %v", labels, service, err)
		}
	}
}

func TestCronJob_ReadsItsScheduleSuspensionAndVersion_AndOneNotThereIsNoError(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{"spec":{"schedule":"*/5 * * * *","suspend":true,
		"jobTemplate":{"spec":{"template":{"metadata":{"labels":{"titan/version-id":"v1"}}}}}}}`)

	cron, err := client.CronJob(context.Background(), "t-n", "fnx")

	if err != nil || cron != (CronJobState{Exists: true, Schedule: "*/5 * * * *", Suspend: true, VersionId: "v1"}) {
		t.Fatalf("%+v %v", cron, err)
	}
	if (*requests)[0].path != "/apis/batch/v1/namespaces/t-n/cronjobs/fnx-cron" {
		t.Fatalf("path %s", (*requests)[0].path)
	}

	gone, _ := apiServer(t, http.StatusNotFound, `{}`)
	if cron, err := gone.CronJob(context.Background(), "t-n", "fnx"); err != nil || cron.Exists {
		t.Fatalf("%+v %v", cron, err)
	}
	broken, _ := apiServer(t, http.StatusInternalServerError, `{}`)
	if _, err := broken.CronJob(context.Background(), "t-n", "fnx"); err == nil {
		t.Fatal("a 500 says nothing about the CronJob: an error")
	}
}

func TestWorkerJobs_ListsTheJobsOfTheWorkersCronJobs_InEveryNamespace_WithWhenTheirDeadlinePassed(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{"items":[
		{"metadata":{"namespace":"t-a","name":"fnx-cron-29384","labels":{"titan/tenant-id":"ta","titan/function-id":"fa","titan/version-id":"va"}},
		 "spec":{"activeDeadlineSeconds":30},
		 "status":{"conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-11-29T02:00:31Z"},
		                         {"type":"FailureTarget","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-11-29T02:00:29Z"}]}},
		{"metadata":{"namespace":"t-a","name":"fnx-cron-29385","labels":{"titan/function-id":"fa"},"annotations":{"titan/run-logged":"true"}},
		 "spec":{"activeDeadlineSeconds":30},
		 "status":{"conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-11-29T02:01:31Z"}]}},
		{"metadata":{"namespace":"t-b","name":"fny-cron-29384","labels":{"titan/function-id":"fb"}},
		 "spec":{"activeDeadlineSeconds":60},
		 "status":{"conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-11-29T02:00:05Z"}]}},
		{"metadata":{"namespace":"t-b","name":"fny-cron-29386","labels":{"titan/function-id":"fb"}},"spec":{"activeDeadlineSeconds":60},"status":{}}]}`)

	jobs, err := client.WorkerJobs(context.Background())

	if err != nil {
		t.Fatal(err)
	}
	sent := (*requests)[0]
	if sent.method != http.MethodGet || sent.path != "/apis/batch/v1/jobs" || sent.query != "labelSelector=app.kubernetes.io%2Fmanaged-by%3Dtitan-function-worker" {
		t.Fatalf("request %+v", sent)
	}
	want := []JobState{
		{Namespace: "t-a", Name: "fnx-cron-29384", TenantId: "ta", FunctionId: "fa", VersionId: "va", DeadlineSeconds: 30,
			DeadlineExceededAt: time.Date(2026, 11, 29, 2, 0, 31, 0, time.UTC)},
		{Namespace: "t-a", Name: "fnx-cron-29385", FunctionId: "fa", DeadlineSeconds: 30,
			DeadlineExceededAt: time.Date(2026, 11, 29, 2, 1, 31, 0, time.UTC), Logged: true},
		{Namespace: "t-b", Name: "fny-cron-29384", FunctionId: "fb", DeadlineSeconds: 60},
		{Namespace: "t-b", Name: "fny-cron-29386", FunctionId: "fb", DeadlineSeconds: 60},
	}
	if !reflect.DeepEqual(jobs, want) {
		t.Fatalf("jobs %+v\nwant %+v", jobs, want)
	}
}

func TestMarkRunLogged_IsAMergePatchOfTheJobsAnnotation(t *testing.T) {
	client, requests := apiServer(t, http.StatusOK, `{}`)

	if err := client.MarkRunLogged(context.Background(), "t-a", "fnx-cron-29384"); err != nil {
		t.Fatal(err)
	}

	sent := (*requests)[0]
	if sent.method != http.MethodPatch || sent.path != "/apis/batch/v1/namespaces/t-a/jobs/fnx-cron-29384" ||
		sent.contentType != "application/merge-patch+json" || sent.body != `{"metadata":{"annotations":{"titan/run-logged":"true"}}}` {
		t.Fatalf("request %+v", sent)
	}
}

func TestKnativeService_ReadsTheMinScaleOfItsTemplate_AndNoAnnotationIsEmpty(t *testing.T) {
	for annotations, want := range map[string]string{
		`{"autoscaling.knative.dev/min-scale":"3","autoscaling.knative.dev/max-scale":"10"}`: "3",
		`{"autoscaling.knative.dev/max-scale":"10"}`:                                         "",
		`null`: "",
	} {
		client, _ := apiServer(t, http.StatusOK, `{"spec":{"template":{"metadata":{"name":"r","annotations":`+annotations+`}}}}`)
		service, err := client.KnativeService(context.Background(), "t-n", "fnx")
		if err != nil || !service.Exists || service.TemplateMinScale != want {
			t.Errorf("annotations %s: %+v %v", annotations, service, err)
		}
	}
}
