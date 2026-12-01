package function

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

type fakePods struct {
	pods []kube.PodUsage
	err  error
	// whileListing runs inside the read, so a test can let the clock move while the API server is slow.
	whileListing func()
}

func (f *fakePods) FunctionPods(ctx context.Context) ([]kube.PodUsage, error) {
	if f.whileListing != nil {
		f.whileListing()
	}
	return f.pods, f.err
}

var (
	countedAt = time.Date(2026, 11, 30, 9, 3, 41, 500, time.UTC)
	quiet     = slog.New(slog.NewTextHandler(io.Discard, nil))
)

func pod(name, tenant, function string, memoryMiB int) kube.PodUsage {
	return kube.PodUsage{Namespace: "t-" + tenant, Name: name, TenantId: tenant, FunctionId: function, VersionId: "v1", MemoryMiB: memoryMiB}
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

func itoa(n int) string {
	b, _ := json.Marshal(n)
	return string(b)
}
