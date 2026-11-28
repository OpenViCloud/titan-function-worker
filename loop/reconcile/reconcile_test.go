package reconcile

import (
	"context"
	"errors"
	"log/slog"
	"testing"

	"github.com/OpenViCloud/titan-function-worker/controlplane"
	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

func recordingKind(name string, ranIn *[]string, err error) Kind {
	return Kind{
		Name: name,
		Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			*ranIn = append(*ranIn, name+"@"+clusterId)
			return err
		},
	}
}

func TestCycle_RunsEveryKindInOrder_InTheWorkersCluster_AndAFailingOneDoesNotStopTheNext(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	ran := []string{}
	kinds := []Kind{recordingKind("first", &ran, errors.New("api server said no")), recordingKind("second", &ran, nil)}

	NewRunner(cp.Client(), "fn-local", kinds, 0, testsupport.DiscardLogger()).Cycle(context.Background())

	if len(ran) != 2 || ran[0] != "first@fn-local" || ran[1] != "second@fn-local" {
		t.Fatalf("ran %v", ran)
	}
	if requests := cp.Requests(); len(requests) != 0 {
		t.Fatalf("the cycle itself called the control plane: %v", requests)
	}
}

func TestCycle_HandsEachKindALoggerWithItsKindAndCluster_AndLogsHowLongEachTook(t *testing.T) {
	cp := testsupport.NewControlPlane(t)
	logger, logs := testsupport.NewLogCapture(t)
	logging := func(name string) Kind {
		return Kind{Name: name, Reconcile: func(ctx context.Context, cp *controlplane.Client, clusterId string, logger *slog.Logger) error {
			logger.Info("kind ran")
			return nil
		}}
	}

	NewRunner(cp.Client(), "fn-local", []Kind{logging("first"), logging("second")}, 0, logger).Cycle(context.Background())

	ran := logs.Records("kind ran")
	if len(ran) != 2 || ran[0]["kind"] != "first" || ran[1]["kind"] != "second" || ran[0]["clusterId"] != "fn-local" {
		t.Fatalf("kind lines: %v", ran)
	}
	done := logs.One("reconcile cluster done")
	durations, isObject := done["durationsMs"].(map[string]any)
	if done["clusterId"] != "fn-local" || !isObject {
		t.Fatalf("cluster line: %v", done)
	}
	for _, name := range []string{"first", "second"} {
		if _, isNumber := durations[name].(float64); !isNumber {
			t.Errorf("durationsMs.%s = %v, want a number", name, durations[name])
		}
	}
}
