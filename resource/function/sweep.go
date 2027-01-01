package function

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/kube"
)

// Leftovers is what the sweep and a delete need of the API server.
type Leftovers interface {
	FunctionObjects(ctx context.Context, functionId string) ([]kube.FunctionObject, error)
	DeleteFunctionObject(ctx context.Context, object kube.FunctionObject) (isAsked bool, err error)
}

// statesPerRequest keeps the URL short; the control plane takes at most 100 ids.
const statesPerRequest = 50

const statusDeleted = "Deleted"

// functionState mirrors one row of GET /internal/reconcile/functions/states.
type functionState struct {
	Id     string `json:"id"`
	Status string `json:"status"`
}

// Sweep removes from the cluster whatever is left of the functions the control plane records as Deleted: it lists the
// objects of every function (kube.FunctionObjects), asks for the state of those functions, and deletes the objects of the
// Deleted ones. It is the one pass that deletes without a command (titan-ops architecture/desired-and-current.md#leftover-sweep):
// Deleted is final, so nothing of such a function is wanted again. A function the control plane does not know is logged
// and left: a database brought back from an older backup does not know the functions made since.
func Sweep(ctx context.Context, cp *controlplane.Client, cluster Leftovers, clusterId string, logger *slog.Logger) error {
	objects, err := cluster.FunctionObjects(ctx, "")
	if err != nil {
		return err
	}
	byFunction := map[string][]kube.FunctionObject{}
	ids := []string{}
	for _, object := range objects {
		if _, err := kube.FunctionName(object.FunctionId); err != nil {
			logger.Warn("an object whose function label is not an id is left", "objectKind", object.Kind, "namespace", object.Namespace, "name", object.Name)
			continue
		}
		if byFunction[object.FunctionId] == nil {
			ids = append(ids, object.FunctionId)
		}
		byFunction[object.FunctionId] = append(byFunction[object.FunctionId], object)
	}

	failures := []error{}
	for start := 0; start < len(ids); start += statesPerRequest {
		batch := ids[start:min(start+statesPerRequest, len(ids))]
		statuses, err := readStatuses(ctx, cp, clusterId, batch)
		if err != nil {
			return err
		}
		for _, id := range batch {
			status, isKnown := statuses[id]
			if !isKnown {
				logger.Warn("a function the control plane does not know is left on the cluster", "functionId", id, "objects", len(byFunction[id]))
				continue
			}
			if status != statusDeleted {
				continue
			}
			for _, object := range byFunction[id] {
				if object.Deleting {
					continue
				}
				isAsked, err := cluster.DeleteFunctionObject(ctx, object)
				if err != nil {
					failures = append(failures, fmt.Errorf("delete %s %s/%s: %w", object.Kind, object.Namespace, object.Name, err))
					continue
				}
				if !isAsked {
					continue
				}
				logger.Info("deleted what was left of a deleted function", "functionId", id, "objectKind", object.Kind, "namespace", object.Namespace, "name", object.Name)
			}
		}
	}
	return errors.Join(failures...)
}

func readStatuses(ctx context.Context, cp *controlplane.Client, clusterId string, ids []string) (map[string]string, error) {
	query := url.Values{"clusterId": {clusterId}, "ids": {strings.Join(ids, ",")}}
	var states []functionState
	if err := cp.GetJSON(ctx, "/internal/reconcile/functions/states?"+query.Encode(), &states); err != nil {
		return nil, err
	}
	statuses := map[string]string{}
	for _, state := range states {
		statuses[state.Id] = state.Status
	}
	return statuses, nil
}
