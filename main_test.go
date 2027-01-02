package main

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/OpenViCloud/titan-function-worker/testsupport"
)

// The worker asks for a command under one lease of its own per slot. No slot asks twice: the poll interval is an hour.
func TestCommandLoop_AsksForACommandInEverySlot(t *testing.T) {
	const slots = 3
	cp := testsupport.NewControlPlane(t)
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	loop := commandLoop(cp.Client(), nil, config{commandSlots: slots, pollInterval: time.Hour},
		slog.New(slog.NewTextHandler(io.Discard, nil)))
	go func() {
		loop.Run(ctx)
		close(stopped)
	}()
	leases := func() int {
		asked := map[string]bool{}
		for _, request := range cp.RequestsTo(http.MethodPut + " /internal/provider-commands/leases/") {
			asked[request.Path] = true
		}
		return len(asked)
	}
	for deadline := time.Now().Add(5 * time.Second); leases() < slots && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-stopped
	if got := leases(); got != slots {
		t.Fatalf("asked under %d leases, want %d", got, slots)
	}
}
