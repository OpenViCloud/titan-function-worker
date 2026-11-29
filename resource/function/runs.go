package function

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/OpenViCloud/titan-function-worker/kube"
	"github.com/OpenViCloud/titan-function-worker/victorialogs"
)

// RunCluster is what LogRuns reads and marks of the cluster: the runs of the worker's CronJobs.
type RunCluster interface {
	WorkerJobs(ctx context.Context) ([]kube.JobState, error)
	MarkRunLogged(ctx context.Context, namespace, name string) error
}

// LogStore is where the line of a run goes: the function's log.
type LogStore interface {
	Write(ctx context.Context, lines []victorialogs.Line) error
}

// LogRuns writes one line into the function's log for each run the Job controller stopped at its deadline: a run
// killed at its timeout prints nothing of its own (titan-ops features/ovc-function/design.md#function-logs). The line
// is written, then the run's Job marked; a mark that fails leaves the run for the next cycle, so a line may come twice,
// never not at all, while the Job lives.
func LogRuns(ctx context.Context, cluster RunCluster, store LogStore, logger *slog.Logger) error {
	jobs, err := cluster.WorkerJobs(ctx)
	if err != nil {
		return err
	}
	for _, job := range jobs {
		if job.DeadlineExceededAt.IsZero() || job.Logged {
			continue
		}
		line := victorialogs.Line{
			Time: job.DeadlineExceededAt, TenantId: job.TenantId, FunctionId: job.FunctionId, VersionId: job.VersionId,
			Stream:  victorialogs.StreamTitan,
			Message: fmt.Sprintf("Run %s stopped: it ran longer than the function's timeout of %d s.", job.Name, job.DeadlineSeconds),
		}
		if err := store.Write(ctx, []victorialogs.Line{line}); err != nil {
			return fmt.Errorf("write the stop of run %s: %w", job.Name, err)
		}
		if err := cluster.MarkRunLogged(ctx, job.Namespace, job.Name); err != nil {
			return fmt.Errorf("mark run %s logged: %w", job.Name, err)
		}
		logger.Info("run stop logged", "job", job.Name, "functionId", job.FunctionId, "versionId", job.VersionId)
	}
	return nil
}
