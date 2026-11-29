package function

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
	"github.com/OpenViCloud/titan-function-worker/victorialogs"
)

type fakeRuns struct {
	jobs    []kube.JobState
	listErr error
	markErr error
	marked  []string
}

func (f *fakeRuns) WorkerJobs(ctx context.Context) ([]kube.JobState, error) { return f.jobs, f.listErr }

func (f *fakeRuns) MarkRunLogged(ctx context.Context, namespace, name string) error {
	if f.markErr != nil {
		return f.markErr
	}
	f.marked = append(f.marked, namespace+"/"+name)
	for i := range f.jobs {
		if f.jobs[i].Namespace == namespace && f.jobs[i].Name == name {
			f.jobs[i].Logged = true
		}
	}
	return nil
}

type fakeStore struct {
	lines    []victorialogs.Line
	writeErr error
}

func (f *fakeStore) Write(ctx context.Context, lines []victorialogs.Line) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	f.lines = append(f.lines, lines...)
	return nil
}

var stoppedAt = time.Date(2026, 11, 29, 2, 0, 31, 0, time.UTC)

func runsOf() *fakeRuns {
	return &fakeRuns{jobs: []kube.JobState{
		{Namespace: namespace, Name: "fnx-cron-29384", TenantId: tenantId, FunctionId: functionId, VersionId: versionId, DeadlineSeconds: 30, DeadlineExceededAt: stoppedAt},
		{Namespace: namespace, Name: "fnx-cron-29383", TenantId: tenantId, FunctionId: functionId, VersionId: versionId, DeadlineSeconds: 30, DeadlineExceededAt: stoppedAt.Add(-time.Minute), Logged: true},
		{Namespace: namespace, Name: "fnx-cron-29385", TenantId: tenantId, FunctionId: functionId, VersionId: versionId, DeadlineSeconds: 30},
	}}
}

func TestLogRuns_WritesOneLinePerRunStoppedAtItsTimeout_ThenMarksItsJob_AndNeverTwice(t *testing.T) {
	runs, store := runsOf(), &fakeStore{}
	logger, logs := testsupport.NewLogCapture(t)

	if err := LogRuns(context.Background(), runs, store, logger); err != nil {
		t.Fatal(err)
	}
	if err := LogRuns(context.Background(), runs, store, logger); err != nil {
		t.Fatal(err)
	}

	want := []victorialogs.Line{{
		Time: stoppedAt, TenantId: tenantId, FunctionId: functionId, VersionId: versionId, Stream: victorialogs.StreamTitan,
		Message: "Run fnx-cron-29384 stopped: it ran longer than the function's timeout of 30 s.",
	}}
	if !reflect.DeepEqual(store.lines, want) {
		t.Fatalf("lines %+v", store.lines)
	}
	if !reflect.DeepEqual(runs.marked, []string{namespace + "/fnx-cron-29384"}) {
		t.Fatalf("marked %v", runs.marked)
	}
	if records := logs.Records("run stop logged"); len(records) != 1 || records[0]["job"] != "fnx-cron-29384" || records[0]["functionId"] != functionId {
		t.Fatalf("log %v", records)
	}
}

// Written, then marked: a mark that fails leaves the Job for the next cycle, which writes the line again (a line
// twice, never none).
func TestLogRuns_AStoreOrAMarkThatFails_FailsTheCycle_AndTheRunIsLeftForTheNext(t *testing.T) {
	runs, store := runsOf(), &fakeStore{writeErr: errors.New("401")}
	if err := LogRuns(context.Background(), runs, store, testsupport.DiscardLogger()); err == nil || len(runs.marked) != 0 {
		t.Fatalf("err %v, marked %v: a line not written leaves its Job unmarked", err, runs.marked)
	}

	runs, store = runsOf(), &fakeStore{}
	runs.markErr = errors.New("409")
	if err := LogRuns(context.Background(), runs, store, testsupport.DiscardLogger()); err == nil || len(store.lines) != 1 {
		t.Fatalf("err %v, lines %v", err, store.lines)
	}

	runs.listErr = errors.New("503")
	if err := LogRuns(context.Background(), runs, &fakeStore{}, testsupport.DiscardLogger()); err == nil {
		t.Fatal("a list that fails says nothing about the runs: an error")
	}
}
