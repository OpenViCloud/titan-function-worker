package kube

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Jobs and pods in the shapes the API server wrote on the dev function cluster on 2026-12-02 (a run's Job ends with a Complete
// or Failed condition, its pod keeps the container's terminated state, the pod of a run that hit its deadline may be gone),
// plus edge cases made up for these tests: the lost, running, ending, nolimit, nofunction, nocontainer, dpod, dstart, dnostatus,
// multi, backwards, nodeadline and falsecond Jobs, the sidecar container and the pod of the other namespace.
const runJobs = `{"items":[
 {"metadata":{"namespace":"t-1","name":"ok-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T1","titan/function-id":"F1","titan/version-id":"V1"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T14:21:23Z","conditions":[{"type":"SuccessCriteriaMet","status":"True","lastTransitionTime":"2026-12-02T14:21:36Z"},{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T14:21:36Z"}]}},
 {"metadata":{"namespace":"t-1","name":"err-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T1","titan/function-id":"F1","titan/version-id":"V1"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"256Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"FailureTarget","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-12-02T15:37:10Z"},{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-12-02T15:37:10Z"}]}},
 {"metadata":{"namespace":"t-2","name":"deadline-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T2","titan/function-id":"F2","titan/version-id":"V3"}},
  "spec":{"activeDeadlineSeconds":20,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"512Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T14:21:23Z","conditions":[{"type":"FailureTarget","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T14:21:43Z"},{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T14:21:46Z"}]}},
 {"metadata":{"namespace":"t-2","name":"lost-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T2","titan/function-id":"F2","titan/version-id":"V3"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"512Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T14:21:23Z","conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-12-02T14:22:00Z"}]}},
 {"metadata":{"namespace":"t-3","name":"nostart-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T3","titan/function-id":"F3","titan/version-id":"V4"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"1Gi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"Failed","status":"True","reason":"BackoffLimitExceeded","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-3","name":"zero-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T3","titan/function-id":"F3","titan/version-id":"V4"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"sidecar","resources":{"limits":{"memory":"64Mi"}}},{"name":"function","resources":{"limits":{"memory":"2Gi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-3","name":"nocontainer-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T3","titan/function-id":"F3","titan/version-id":"V4"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-4","name":"running-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T4","titan/function-id":"F4","titan/version-id":"V5"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","active":1}},
 {"metadata":{"namespace":"t-4","name":"ending-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T4","titan/function-id":"F4","titan/version-id":"V5"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"FailureTarget","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-4","name":"nolimit-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T4","titan/function-id":"F4","titan/version-id":"V5"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-4","name":"nofunction-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:36:59Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:37:06Z"}]}},
 {"metadata":{"namespace":"t-5","name":"dpod-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":20,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T15:00:25Z"}]}},
 {"metadata":{"namespace":"t-5","name":"multi-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:00:25Z"}]}},
 {"metadata":{"namespace":"t-5","name":"backwards-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Complete","status":"True","lastTransitionTime":"2026-12-02T15:00:25Z"}]}},
 {"metadata":{"namespace":"t-5","name":"nodeadline-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":0,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T15:00:25Z"}]}},
 {"metadata":{"namespace":"t-5","name":"falsecond-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":60,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Complete","status":"False","lastTransitionTime":"2026-12-02T15:00:25Z"}]}},
 {"metadata":{"namespace":"t-5","name":"dstart-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":1,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T15:00:04Z"}]}},
 {"metadata":{"namespace":"t-5","name":"dnostatus-1","labels":{"app.kubernetes.io/managed-by":"titan-function-worker","titan/tenant-id":"T5","titan/function-id":"F5","titan/version-id":"V6"}},
  "spec":{"activeDeadlineSeconds":30,"template":{"spec":{"containers":[{"name":"function","resources":{"limits":{"memory":"128Mi"}}}]}}},
  "status":{"startTime":"2026-12-02T15:00:00Z","conditions":[{"type":"Failed","status":"True","reason":"DeadlineExceeded","lastTransitionTime":"2026-12-02T15:00:33Z"}]}}
]}`

const runPods = `{"items":[
 {"metadata":{"namespace":"t-1","name":"ok-1-abc","labels":{"batch.kubernetes.io/job-name":"ok-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T14:21:25Z","finishedAt":"2026-12-02T14:21:31Z"}}}]}},
 {"metadata":{"namespace":"t-1","name":"err-1-abc","labels":{"batch.kubernetes.io/job-name":"err-1"}},
  "status":{"phase":"Failed","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":1,"startedAt":"2026-12-02T15:37:03Z","finishedAt":"2026-12-02T15:37:06Z"}}}]}},
 {"metadata":{"namespace":"t-3","name":"nostart-1-abc","labels":{"batch.kubernetes.io/job-name":"nostart-1"}},
  "status":{"phase":"Failed","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":128,"reason":"StartError","startedAt":"1970-01-01T00:00:00Z","finishedAt":"2026-12-02T15:37:03Z"}}}]}},
 {"metadata":{"namespace":"t-3","name":"zero-1-abc","labels":{"batch.kubernetes.io/job-name":"zero-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[{"name":"sidecar","state":{"terminated":{"startedAt":"2026-12-02T15:00:00Z","finishedAt":"2026-12-02T15:30:00Z"}}},{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T15:37:03Z","finishedAt":"2026-12-02T15:37:03Z"}}}]}},
 {"metadata":{"namespace":"t-3","name":"nocontainer-1-abc","labels":{"batch.kubernetes.io/job-name":"nocontainer-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[]}},
 {"metadata":{"namespace":"t-9","name":"ok-1-other-namespace","labels":{"batch.kubernetes.io/job-name":"ok-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[{"name":"function","state":{"terminated":{"startedAt":"2026-12-02T10:00:00Z","finishedAt":"2026-12-02T10:50:00Z"}}}]}},
 {"metadata":{"namespace":"t-5","name":"dpod-1-abc","labels":{"batch.kubernetes.io/job-name":"dpod-1"}},
  "status":{"phase":"Failed","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T15:00:03Z","finishedAt":"2026-12-02T15:00:18Z"}}}]}},
 {"metadata":{"namespace":"t-5","name":"multi-1-a","labels":{"batch.kubernetes.io/job-name":"multi-1"}},
  "status":{"phase":"Failed","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T15:00:03Z","finishedAt":"2026-12-02T15:00:06Z"}}}]}},
 {"metadata":{"namespace":"t-5","name":"multi-1-b","labels":{"batch.kubernetes.io/job-name":"multi-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T15:00:10Z","finishedAt":"2026-12-02T15:00:14Z"}}}]}},
 {"metadata":{"namespace":"t-5","name":"backwards-1-abc","labels":{"batch.kubernetes.io/job-name":"backwards-1"}},
  "status":{"phase":"Succeeded","containerStatuses":[{"name":"function","state":{"terminated":{"exitCode":0,"startedAt":"2026-12-02T15:00:10Z","finishedAt":"2026-12-02T15:00:05Z"}}}]}},
 {"metadata":{"namespace":"t-5","name":"dstart-1-abc","labels":{"batch.kubernetes.io/job-name":"dstart-1"}},
  "status":{"phase":"Failed","containerStatuses":[{"name":"function","state":{"waiting":{"reason":"ContainerCreating"}}}]}},
 {"metadata":{"namespace":"t-5","name":"dnostatus-1-abc","labels":{"batch.kubernetes.io/job-name":"dnostatus-1"}},
  "status":{"phase":"Failed"}}
]}`

func runsServer(t *testing.T, jobs, pods string) (*Client, *[]string) {
	t.Helper()
	queries := []string{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		queries = append(queries, r.URL.Path+"?"+r.URL.RawQuery)
		switch r.URL.Path {
		case "/apis/batch/v1/jobs":
			w.Write([]byte(jobs))
		case "/api/v1/pods":
			w.Write([]byte(pods))
		default:
			t.Errorf("path %s", r.URL.Path)
		}
	}))
	t.Cleanup(server.Close)
	return New(server.URL, server.Client(), func() (string, error) { return "token", nil }), &queries
}

func TestFinishedRuns_ReadsTheEndedJobsOfTheWorkersCronJobs_AndTheirPods(t *testing.T) {
	client, queries := runsServer(t, runJobs, runPods)

	runs, err := client.FinishedRuns(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// The API server does the selecting: the Jobs the worker's CronJobs made, and the pods that belong to a Job, in
	// every phase (a run that ended is a Succeeded or Failed pod, which a Running-only selector never sees).
	joined := strings.Join(*queries, "\n")
	for _, want := range []string{"/apis/batch/v1/jobs", "app.kubernetes.io%2Fmanaged-by%3Dtitan-function-worker", "/api/v1/pods", "batch.kubernetes.io%2Fjob-name"} {
		if !strings.Contains(joined, want) {
			t.Errorf("queries %q lack %q", joined, want)
		}
	}
	if strings.Contains(joined, "status.phase") {
		t.Errorf("the pods of ended runs are not Running ones: %q", joined)
	}

	byName := map[string]RunUsage{}
	for _, run := range runs {
		byName[run.JobName] = run
	}
	// A Job that is still running, that is only heading for its end (FailureTarget, no Failed yet), that names no
	// function, or whose function container has no memory limit is no run to count.
	for _, absent := range []string{"running-1", "ending-1", "nolimit-1", "nofunction-1", "falsecond-1"} {
		if _, ok := byName[absent]; ok {
			t.Errorf("%s is no ended run to count: %+v", absent, byName[absent])
		}
	}
	if len(runs) != 13 {
		t.Fatalf("runs = %+v", runs)
	}

	ok := byName["ok-1"]
	if ok.Namespace != "t-1" || ok.TenantId != "T1" || ok.FunctionId != "F1" || ok.VersionId != "V1" || ok.MemoryMiB != 128 {
		t.Errorf("who ran = %+v", ok)
	}
	// The time the code ran is the container's (6 s here), not the Job's (13 s: it holds the sandbox's start and end), and the
	// pod is the one of the Job's own namespace: the pod of another namespace's Job of the same name ran 50 minutes.
	if !ok.Ran || ok.Duration != 6*time.Second {
		t.Errorf("ok-1 ran %v (ran %v), want 6s", ok.Duration, ok.Ran)
	}
	if want := time.Date(2026, 12, 2, 14, 21, 36, 0, time.UTC); !ok.EndedAt.Equal(want) {
		t.Errorf("ok-1 ended at %s, want the Job's Complete condition %s", ok.EndedAt, want)
	}

	// A function that failed ran as long as one that did not.
	if e := byName["err-1"]; !e.Ran || e.Duration != 3*time.Second || e.MemoryMiB != 256 {
		t.Errorf("err-1 = %+v", e)
	}
	if e := byName["err-1"]; !e.EndedAt.Equal(time.Date(2026, 12, 2, 15, 37, 10, 0, time.UTC)) {
		t.Errorf("err-1 ended at %s", e.EndedAt)
	}

	// A run stopped at its deadline with no pod to read ran as long as the deadline. It ends at the Failed condition (14:21:46),
	// not at FailureTarget (14:21:43): only then have its pods terminated.
	if d := byName["deadline-1"]; !d.Ran || d.Duration != 20*time.Second || !d.EndedAt.Equal(time.Date(2026, 12, 2, 14, 21, 46, 0, time.UTC)) {
		t.Errorf("deadline-1 = %+v", d)
	}
	// A run stopped at its deadline whose pod is still there is read from the container (15 s), not from the deadline (20 s).
	if d := byName["dpod-1"]; !d.Ran || d.Duration != 15*time.Second {
		t.Errorf("dpod-1 = %+v", d)
	}
	// A run stopped at its deadline whose pod is there and shows the code never started (the sandbox was still being made) is
	// no run to bill: the deadline is the time only when no pod is left to say.
	if d := byName["dstart-1"]; d.Ran {
		t.Errorf("dstart-1 has a pod whose container never started: %+v", d)
	}
	// The same with a pod that reports no container at all (killed before the kubelet said anything): a pod that is left is
	// the answer, whatever it holds.
	if d := byName["dnostatus-1"]; d.Ran {
		t.Errorf("dnostatus-1 has a pod with no container status: %+v", d)
	}
	// A deadline of 0 is no deadline to bill from.
	if n := byName["nodeadline-1"]; n.Ran {
		t.Errorf("nodeadline-1 has no deadline and no pod: %+v", n)
	}
	// Every pod of a Job is time the code ran.
	if m := byName["multi-1"]; !m.Ran || m.Duration != 7*time.Second {
		t.Errorf("multi-1 = %+v, want 3 s + 4 s", m)
	}
	// A container that finished before it started has no time to read.
	if b := byName["backwards-1"]; b.Ran {
		t.Errorf("backwards-1 = %+v", b)
	}
	// Any other end without a pod: nobody can say how long it ran.
	if l := byName["lost-1"]; l.Ran {
		t.Errorf("lost-1 has no pod and no deadline to read its time from: %+v", l)
	}
	// A container that never started has startedAt 1970-01-01.
	if n := byName["nostart-1"]; n.Ran {
		t.Errorf("nostart-1 never ran the code: %+v", n)
	}
	// 0 s is a run that ran; the memory is the function container's, not the sidecar's, and the time too.
	if z := byName["zero-1"]; !z.Ran || z.Duration != 0 || z.MemoryMiB != 2048 {
		t.Errorf("zero-1 = %+v", z)
	}
	// A Job that is Complete while its pod shows no terminated container: the time is unknown, nothing to bill.
	if n := byName["nocontainer-1"]; n.Ran {
		t.Errorf("nocontainer-1 has no terminated container to read: %+v", n)
	}
}

func TestFinishedRuns_ErrorOfEitherReadFailsTheRead(t *testing.T) {
	for _, failing := range []string{"/apis/batch/v1/jobs", "/api/v1/pods"} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == failing {
				http.Error(w, "down", http.StatusInternalServerError)
				return
			}
			w.Write([]byte(`{"items":[]}`))
		}))
		client := New(server.URL, server.Client(), func() (string, error) { return "token", nil })

		if _, err := client.FinishedRuns(context.Background()); err == nil {
			t.Errorf("a failed read of %s must fail the read: a batch without those runs would lose them", failing)
		}
		server.Close()
	}
}

func TestRunUsageMinutes_IsTheTimeRoundedUpToTheMinute_AtLeastOne_AndNoneForCodeThatNeverRan(t *testing.T) {
	cases := []struct {
		name string
		run  RunUsage
		want int
	}{
		{"six seconds", RunUsage{Ran: true, Duration: 6 * time.Second}, 1},
		{"zero seconds", RunUsage{Ran: true, Duration: 0}, 1},
		{"59 seconds", RunUsage{Ran: true, Duration: 59 * time.Second}, 1},
		{"60 seconds", RunUsage{Ran: true, Duration: 60 * time.Second}, 1},
		{"61 seconds", RunUsage{Ran: true, Duration: 61 * time.Second}, 2},
		{"five minutes", RunUsage{Ran: true, Duration: 300 * time.Second}, 5},
		{"never ran", RunUsage{Ran: false, Duration: 30 * time.Second}, 0},
	}
	for _, c := range cases {
		if got := c.run.Minutes(); got != c.want {
			t.Errorf("%s: Minutes() = %d, want %d", c.name, got, c.want)
		}
	}
}
