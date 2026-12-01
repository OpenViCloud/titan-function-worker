package function

import (
	"context"
	"fmt"
	"log/slog"
	"sort"
	"time"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// UsageCluster is what the instance count reads of the cluster: the pods of every function.
type UsageCluster interface {
	FunctionPods(ctx context.Context) ([]kube.PodUsage, error)
}

type usageCount struct {
	FunctionId string `json:"functionId"`
	TenantId   string `json:"tenantId"`
	MemoryMiB  int    `json:"memoryMiB"`
	Instances  int    `json:"instances"`
}

type usageBatch struct {
	SampledAt time.Time    `json:"sampledAt"`
	Instances []usageCount `json:"instances"`
}

// ReportUsage counts the instances alive now, by function and memory, and sends the control plane one batch for the cluster
// (titan-ops features/ovc-function/design.md#function-billing). One count is one minute of each instance it counts: the control
// plane bills the sum over a bucket, so the runner calls this every minute, and the count is stamped with the minute it
// falls in, so a second count in the same minute (a worker that restarted) meets the key there and is skipped. A cluster with no
// instance still sends its batch, with no count: it bills nothing, and the batch tells the control plane the count is alive
// (titan-ops features/billing/metering/design.md#meter-liveness). A batch that does not arrive is a minute not billed; the next
// cycle does not send it again.
func ReportUsage(ctx context.Context, cp *controlplane.Client, cluster UsageCluster, clusterId string, now func() time.Time, logger *slog.Logger) error {
	// Taken before the list: a slow read of the API server must not push the stamp over a minute boundary the tick began before.
	countedAt := now().UTC().Truncate(time.Minute)
	pods, err := cluster.FunctionPods(ctx)
	if err != nil {
		return err
	}
	type key struct {
		tenant, function string
		memory           int
	}
	counted := map[key]int{}
	for _, pod := range pods {
		counted[key{pod.TenantId, pod.FunctionId, pod.MemoryMiB}]++
	}
	batch := usageBatch{SampledAt: countedAt, Instances: []usageCount{}}
	for k, instances := range counted {
		batch.Instances = append(batch.Instances, usageCount{FunctionId: k.function, TenantId: k.tenant, MemoryMiB: k.memory, Instances: instances})
	}
	// A batch reads the same however the map was walked.
	sort.Slice(batch.Instances, func(i, j int) bool {
		a, b := batch.Instances[i], batch.Instances[j]
		if a.FunctionId != b.FunctionId {
			return a.FunctionId < b.FunctionId
		}
		return a.MemoryMiB < b.MemoryMiB
	})

	if err := cp.Post(ctx, "/internal/clusters/"+clusterId+"/function-usage", batch); err != nil {
		return fmt.Errorf("send the instance count: %w", err)
	}
	logger.Info("function usage sent", "instances", len(pods), "counts", len(batch.Instances))
	return nil
}
