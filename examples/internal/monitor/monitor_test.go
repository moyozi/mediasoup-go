package monitor

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/moyozi/mediasoup"
)

func TestCollectorPrometheus(t *testing.T) {
	collector := New()
	hooks := collector.Hooks()

	hooks.OnRPCRequest(mediasoup.RPCRequestMetric{
		Method:   "TRANSPORT_PRODUCE",
		Duration: 50 * time.Millisecond,
	})
	hooks.OnRPCRequest(mediasoup.RPCRequestMetric{
		Method:   "TRANSPORT_PRODUCE",
		Duration: 150 * time.Millisecond,
		Err:      errors.New("boom"),
	})
	hooks.OnRPCRequest(mediasoup.RPCRequestMetric{
		Method:   "WORKER_DUMP",
		Duration: 10 * time.Millisecond,
		Err:      errors.New("timeout"),
		TimedOut: true,
	})
	hooks.OnNotify(mediasoup.RPCNotifyMetric{
		Event:    "WORKER_CLOSE",
		Duration: time.Millisecond,
	})
	hooks.OnMessage(mediasoup.ChannelMessageMetric{Kind: "response", Size: 42})
	hooks.OnMessage(mediasoup.ChannelMessageMetric{Kind: "notification", Event: "PRODUCER_SCORE", Size: 58})
	hooks.OnWorkerEvent(mediasoup.WorkerMetricEvent{State: "started", PID: 1234})
	hooks.OnWorkerEvent(mediasoup.WorkerMetricEvent{State: "closed", PID: 1234})

	snapshot := collector.Snapshot()
	if snapshot.RPCRequests != 3 {
		t.Errorf("RPCRequests = %d, want 3", snapshot.RPCRequests)
	}
	if snapshot.RPCErrors != 2 {
		t.Errorf("RPCErrors = %d, want 2", snapshot.RPCErrors)
	}
	if snapshot.RPCTimeouts != 1 {
		t.Errorf("RPCTimeouts = %d, want 1", snapshot.RPCTimeouts)
	}
	if snapshot.NotifyCount != 1 {
		t.Errorf("NotifyCount = %d, want 1", snapshot.NotifyCount)
	}
	if snapshot.MessageBytes != 100 {
		t.Errorf("MessageBytes = %d, want 100", snapshot.MessageBytes)
	}
	if snapshot.Worker.Started != 1 || snapshot.Worker.Closed != 1 || snapshot.Worker.Active != 0 {
		t.Errorf("Worker = %+v, want started=1 closed=1 active=0", snapshot.Worker)
	}
	if got := snapshot.Methods["TRANSPORT_PRODUCE"]; got.Requests != 2 || got.Errors != 1 {
		t.Errorf("TRANSPORT_PRODUCE stats = %+v, want requests=2 errors=1", got)
	}

	var out strings.Builder
	if err := collector.WritePrometheus(&out); err != nil {
		t.Fatalf("WritePrometheus() error = %v", err)
	}
	text := out.String()

	for _, want := range []string{
		`mediasoup_sdk_worker_rpc_requests_total{method="TRANSPORT_PRODUCE"} 2`,
		`mediasoup_sdk_worker_rpc_errors_total{method="TRANSPORT_PRODUCE"} 1`,
		`mediasoup_sdk_worker_rpc_timeouts_total{method="WORKER_DUMP"} 1`,
		`mediasoup_sdk_worker_rpc_duration_seconds_count{method="TRANSPORT_PRODUCE"} 2`,
		`mediasoup_sdk_worker_notifications_total{event="WORKER_CLOSE"} 1`,
		`mediasoup_sdk_worker_messages_total{kind="response"} 1`,
		`mediasoup_sdk_worker_messages_bytes_total 100`,
		`mediasoup_sdk_worker_started_total 1`,
		`mediasoup_sdk_worker_closed_total 1`,
		`mediasoup_sdk_worker_up 0`,
	} {
		if !strings.Contains(text, want) {
			t.Errorf("metrics output missing %q:\n%s", want, text)
		}
	}
}

func TestCollectorWorkerStates(t *testing.T) {
	collector := New()
	hooks := collector.Hooks()

	hooks.OnWorkerEvent(mediasoup.WorkerMetricEvent{State: "start_failed", Err: errors.New("exec")})
	hooks.OnWorkerEvent(mediasoup.WorkerMetricEvent{State: "started", PID: 10})
	snapshot := collector.Snapshot()
	if snapshot.Worker.StartFailures != 1 || snapshot.Worker.Started != 1 || snapshot.Worker.Active != 1 {
		t.Fatalf("Worker = %+v", snapshot.Worker)
	}

	hooks.OnWorkerEvent(mediasoup.WorkerMetricEvent{State: "died", PID: 10, Err: errors.New("exit")})
	snapshot = collector.Snapshot()
	if snapshot.Worker.Died != 1 || snapshot.Worker.Active != 0 {
		t.Fatalf("Worker = %+v", snapshot.Worker)
	}
	if snapshot.Worker.LastState != "died" || snapshot.Worker.PID != 10 {
		t.Fatalf("Worker = %+v", snapshot.Worker)
	}
}

func TestCollectorConcurrent(t *testing.T) {
	collector := New()
	hooks := collector.Hooks()

	const goroutines = 8
	const iterations = 200
	var wg sync.WaitGroup
	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				hooks.OnRPCRequest(mediasoup.RPCRequestMetric{
					Method:   "TRANSPORT_GET_STATS",
					Duration: time.Microsecond,
				})
				hooks.OnMessage(mediasoup.ChannelMessageMetric{Kind: "response", Size: 16})
			}
		}()
	}
	wg.Wait()

	snapshot := collector.Snapshot()
	if snapshot.RPCRequests != goroutines*iterations {
		t.Errorf("RPCRequests = %d, want %d", snapshot.RPCRequests, goroutines*iterations)
	}
	if snapshot.MessageBytes != goroutines*iterations*16 {
		t.Errorf("MessageBytes = %d, want %d", snapshot.MessageBytes, goroutines*iterations*16)
	}
}
