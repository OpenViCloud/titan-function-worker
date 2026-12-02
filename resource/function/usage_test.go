package function

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

type fakePods struct {
	pods []kube.PodUsage
	err  error
	// runs are the cron runs the cluster still shows, ended or not in the minute that is counted; runsErr fails that read.
	runs    []kube.RunUsage
	runsErr error
	// whileListing runs inside the read, so a test can let the clock move while the API server is slow.
	whileListing func()
}

func (f *fakePods) FunctionPods(ctx context.Context) ([]kube.PodUsage, error) {
	if f.whileListing != nil {
		f.whileListing()
	}
	return f.pods, f.err
}

func (f *fakePods) FinishedRuns(ctx context.Context) ([]kube.RunUsage, error) {
	return f.runs, f.runsErr
}

var (
	countedAt = time.Date(2026, 11, 30, 9, 3, 41, 500, time.UTC)
	quiet     = slog.New(slog.NewTextHandler(io.Discard, nil))
)

func pod(name, tenant, function string, memoryMiB int) kube.PodUsage {
	return kube.PodUsage{Namespace: "t-" + tenant, Name: name, TenantId: tenant, FunctionId: function, VersionId: "v1", MemoryMiB: memoryMiB}
}

// run is a cron run that ended at the given time after running for the given seconds.
func run(name, tenant, function string, memoryMiB int, endedAt time.Time, seconds int) kube.RunUsage {
	return kube.RunUsage{Namespace: "t-" + tenant, JobName: name, TenantId: tenant, FunctionId: function, VersionId: "v1", MemoryMiB: memoryMiB,
		EndedAt: endedAt, Duration: time.Duration(seconds) * time.Second, Ran: true}
}

// countsOf reads a sent batch as "tenant/function/memory=instances".
func countsOf(t *testing.T, body string) []string {
	t.Helper()
	var parsed usageBody
	if err := json.Unmarshal([]byte(body), &parsed); err != nil {
		t.Fatal(err)
	}
	got := []string{}
	for _, count := range parsed.Instances {
		got = append(got, count.TenantId+"/"+count.FunctionId+"/"+itoa(count.MemoryMiB)+"="+itoa(count.Instances))
	}
	sort.Strings(got)
	return got
}

type usageBody struct {
	SampledAt time.Time `json:"sampledAt"`
	Instances []struct {
		FunctionId string `json:"functionId"`
		TenantId   string `json:"tenantId"`
		MemoryMiB  int    `json:"memoryMiB"`
		Instances  int    `json:"instances"`
	} `json:"instances"`
}

func TestReportUsage_CountsTheInstancesOfEachFunctionAtEachMemory_AndSendsOneBatchForTheCluster(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cluster := &fakePods{pods: []kube.PodUsage{
		pod("a-1", "t1", "f1", 128), pod("a-2", "t1", "f1", 128), // two instances of f1 at 128
		pod("a-3", "t1", "f1", 256), // f1 at another memory: a rollout that changed the size
		pod("b-1", "t2", "f2", 1024),
	}}

	if err := ReportUsage(context.Background(), cp.Client(), cluster, "fn-dev", func() time.Time { return countedAt }, quiet); err != nil {
		t.Fatal(err)
	}

	requests := cp.Requests()
	if len(requests) != 1 || requests[0].Method != "POST" || requests[0].Path != "/internal/clusters/fn-dev/function-usage" {
		t.Fatalf("requests = %+v", requests)
	}
	if requests[0].Token != testsupport.Token {
		t.Fatalf("the batch goes with the internal token, got %q", requests[0].Token)
	}
	var body usageBody
	if err := json.Unmarshal([]byte(requests[0].Body), &body); err != nil {
		t.Fatal(err)
	}
	// One sample is one minute: counted at the minute it falls in, so a worker that restarts and counts again in the
	// same minute meets the key and is skipped by the control plane.
	if want := time.Date(2026, 11, 30, 9, 3, 0, 0, time.UTC); !body.SampledAt.Equal(want) {
		t.Fatalf("sampledAt = %s, want %s", body.SampledAt, want)
	}
	got := []string{}
	for _, count := range body.Instances {
		got = append(got, count.TenantId+"/"+count.FunctionId+"/"+itoa(count.MemoryMiB)+"="+itoa(count.Instances))
	}
	sort.Strings(got)
	want := []string{"t1/f1/128=2", "t1/f1/256=1", "t2/f2/1024=1"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("counts = %v, want %v", got, want)
	}
}

func TestReportUsage_StampsTheMinuteInUTC_WhateverZoneTheClockIsIn(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	local := time.Date(2026, 11, 30, 16, 3, 41, 0, time.FixedZone("UTC+7", 7*3600))

	if err := ReportUsage(context.Background(), cp.Client(), &fakePods{pods: []kube.PodUsage{pod("a-1", "t1", "f1", 128)}}, "fn-dev", func() time.Time { return local }, quiet); err != nil {
		t.Fatal(err)
	}

	// The raw JSON, not a parsed instant: a parsed +07:00 time would still be the same instant.
	if body := cp.Requests()[0].Body; !strings.Contains(body, `"sampledAt":"2026-11-30T09:03:00Z"`) {
		t.Fatalf("body = %s", body)
	}
}

func TestReportUsage_ASlowRead_StampsTheMinuteTheCountBegan_NotTheOneTheReadEndedIn(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	clock := time.Date(2026, 11, 30, 9, 3, 59, 0, time.UTC)
	cluster := &fakePods{
		pods:         []kube.PodUsage{pod("a-1", "t1", "f1", 128)},
		whileListing: func() { clock = clock.Add(2 * time.Second) }, // the read ends at 09:04:01
	}

	if err := ReportUsage(context.Background(), cp.Client(), cluster, "fn-dev", func() time.Time { return clock }, quiet); err != nil {
		t.Fatal(err)
	}

	// The instances were counted from 09:03:59: the minute they belong to is 09:03, however long the read took.
	if body := cp.Requests()[0].Body; !strings.Contains(body, `"sampledAt":"2026-11-30T09:03:00Z"`) {
		t.Fatalf("body = %s", body)
	}
}

func TestReportUsage_NoInstance_SendsAnEmptyBatch_SoTheControlPlaneKnowsTheCountIsAlive(t *testing.T) {
	cp := testsupport.NewControlPlane(t)

	if err := ReportUsage(context.Background(), cp.Client(), &fakePods{}, "fn-dev", func() time.Time { return countedAt }, quiet); err != nil {
		t.Fatal(err)
	}

	requests := cp.Requests()
	if len(requests) != 1 {
		t.Fatalf("an empty cluster still sends its batch every minute, got %+v", requests)
	}
	if want := `{"sampledAt":"2026-11-30T09:03:00Z","instances":[]}`; requests[0].Body != want {
		t.Fatalf("body = %s, want %s", requests[0].Body, want)
	}
}

func TestReportUsage_AClusterThatCannotBeRead_FailsTheCycle_AndSendsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)

	err := ReportUsage(context.Background(), cp.Client(), &fakePods{err: errors.New("api server down")}, "fn-dev", func() time.Time { return countedAt }, quiet)

	if err == nil {
		t.Fatal("expected the failure to reach the runner, which logs it and tries again next cycle")
	}
	if len(cp.Requests()) != 0 {
		t.Fatalf("sent %+v", cp.Requests())
	}
}

func TestReportUsage_AControlPlaneThatRefuses_FailsTheCycle(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	cp.Respond("POST", "/internal/clusters/fn-dev/function-usage", 500, "")

	err := ReportUsage(context.Background(), cp.Client(), &fakePods{pods: []kube.PodUsage{pod("a-1", "t1", "f1", 128)}}, "fn-dev", func() time.Time { return countedAt }, quiet)

	if err == nil {
		t.Fatal("a batch the control plane did not take is lost to billing, so the cycle must say so")
	}
}

// The minute counted is 09:03 (countedAt is 09:03:41): a run is counted in the sample of the minute after it ended, so the
// runs of the window [09:02:00, 09:03:00) are this sample's, and the windows of consecutive samples tile.
var (
	windowStart = time.Date(2026, 11, 30, 9, 2, 0, 0, time.UTC)
	windowEnd   = time.Date(2026, 11, 30, 9, 3, 0, 0, time.UTC)
)

func sendUsage(t *testing.T, cluster *fakePods, at time.Time) []string {
	t.Helper()
	cp := testsupport.NewControlPlane(t)
	if err := ReportUsage(context.Background(), cp.Client(), cluster, "fn-dev", func() time.Time { return at }, quiet); err != nil {
		t.Fatal(err)
	}
	requests := cp.Requests()
	if len(requests) != 1 {
		t.Fatalf("requests = %+v", requests)
	}
	return countsOf(t, requests[0].Body)
}

func TestReportUsage_ARunThatEndedInTheMinuteBefore_IsOneMinuteOfItsFunction_WhateverItsLength(t *testing.T) {
	cluster := &fakePods{runs: []kube.RunUsage{run("r-1", "t1", "f1", 128, windowStart.Add(30*time.Second), 6)}}

	got := sendUsage(t, cluster, countedAt)

	if want := []string{"t1/f1/128=1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("counts = %v, want %v: a run that only had a cron pod still sends its batch", got, want)
	}
}

func TestReportUsage_ARunIsItsTimeRoundedUpToTheMinute_AtLeastOne(t *testing.T) {
	end := windowStart.Add(10 * time.Second)
	for seconds, minutes := range map[int]int{0: 1, 6: 1, 59: 1, 60: 1, 61: 2, 300: 5} {
		cluster := &fakePods{runs: []kube.RunUsage{run("r", "t1", "f1", 128, end, seconds)}}

		got := sendUsage(t, cluster, countedAt)

		if want := []string{"t1/f1/128=" + itoa(minutes)}; !reflect.DeepEqual(got, want) {
			t.Errorf("a run of %d s: counts = %v, want %v", seconds, got, want)
		}
	}
}

func TestReportUsage_ARunCountsInTheWindowItEndedIn_AndInNoOther(t *testing.T) {
	cases := []struct {
		name  string
		endAt time.Time
		want  []string
	}{
		{"the first second of the window", windowStart, []string{"t1/f1/128=1"}},
		{"the last second of the window", windowEnd.Add(-time.Second), []string{"t1/f1/128=1"}},
		{"the second the window ends at belongs to the next one", windowEnd, []string{}},
		{"the second before the window began is the last one's", windowStart.Add(-time.Second), []string{}},
	}
	for _, c := range cases {
		cluster := &fakePods{runs: []kube.RunUsage{run("r", "t1", "f1", 128, c.endAt, 6)}}

		got := sendUsage(t, cluster, countedAt)

		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s: counts = %v, want %v", c.name, got, c.want)
		}
	}
}

func TestReportUsage_AJobThatTheClusterKeepsForManyMinutes_IsCountedInOneSample_NotInEach(t *testing.T) {
	// A CronJob keeps its last runs (history limit 5): every cycle sees the ones it still has.
	kept := []kube.RunUsage{
		run("r-1", "t1", "f1", 128, windowStart.Add(-3*time.Minute), 6),
		run("r-2", "t1", "f1", 128, windowStart.Add(-2*time.Minute), 6),
		run("r-3", "t1", "f1", 128, windowStart.Add(-1*time.Minute), 6),
		run("r-4", "t1", "f1", 128, windowStart, 6),
	}
	perCycle := []int{}
	for cycle := -3; cycle <= 1; cycle++ {
		counts := 0
		for _, count := range sendUsage(t, &fakePods{runs: kept}, countedAt.Add(time.Duration(cycle)*time.Minute)) {
			n, err := strconv.Atoi(count[strings.LastIndex(count, "=")+1:])
			if err != nil {
				t.Fatal(err)
			}
			counts += n
		}
		perCycle = append(perCycle, counts)
	}

	// Each run is the one minute of the cycle after it ended, so the minutes line up with the cycles, and none twice.
	if want := []int{1, 1, 1, 1, 0}; !reflect.DeepEqual(perCycle, want) {
		t.Fatalf("minutes counted by each of five cycles = %v, want %v", perCycle, want)
	}
}

func TestReportUsage_TheRunsOfAFunction_AddToItsPodsInTheOneCountOfTheBatch(t *testing.T) {
	cluster := &fakePods{
		pods: []kube.PodUsage{pod("a-1", "t1", "f1", 128), pod("a-2", "t1", "f1", 128)},
		runs: []kube.RunUsage{
			run("r-1", "t1", "f1", 128, windowStart.Add(5*time.Second), 6),   // the function of the two pods: one count, 3
			run("r-2", "t1", "f1", 256, windowStart.Add(6*time.Second), 70),  // the same function at another size: its own count
			run("r-3", "t2", "f9", 512, windowStart.Add(7*time.Second), 120), // a function with no pod
		},
	}

	got := sendUsage(t, cluster, countedAt)

	// The control plane keeps the first count of a key: one count per function and memory, or a run is lost.
	if want := []string{"t1/f1/128=3", "t1/f1/256=2", "t2/f9/512=2"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("counts = %v, want %v", got, want)
	}
}

func TestReportUsage_ARunThatNeverRanTheCode_CostsNothing(t *testing.T) {
	never := kube.RunUsage{Namespace: "t-t1", JobName: "r", TenantId: "t1", FunctionId: "f1", MemoryMiB: 128, EndedAt: windowStart.Add(time.Second)}

	got := sendUsage(t, &fakePods{runs: []kube.RunUsage{never}}, countedAt)

	if len(got) != 0 {
		t.Fatalf("counts = %v: a run whose code never started is no instance-minute", got)
	}
}

func TestReportUsage_ARunsRead_ThatCannotBeDone_FailsTheCycle_AndSendsNothing(t *testing.T) {
	cp := testsupport.NewControlPlane(t)

	err := ReportUsage(context.Background(), cp.Client(), &fakePods{pods: []kube.PodUsage{pod("a-1", "t1", "f1", 128)}, runsErr: errors.New("api server down")}, "fn-dev", func() time.Time { return countedAt }, quiet)

	if err == nil {
		t.Fatal("a batch without the runs would hold their minute's key and lose them: the cycle must fail instead")
	}
	if len(cp.Requests()) != 0 {
		t.Fatalf("sent %+v", cp.Requests())
	}
}

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
