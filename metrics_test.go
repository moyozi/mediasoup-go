package mediasoup

import (
	"testing"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
)

func TestChannelMetricsRecordsRequestSuccess(t *testing.T) {
	ch := okChannel(t)

	var metrics []RPCRequestMetric
	ch.metrics.OnRPCRequest = func(m RPCRequestMetric) {
		metrics = append(metrics, m)
	}

	if _, err := ch.Request(Request.MethodWORKER_DUMP, nil, ""); err != nil {
		t.Fatalf("Request() error = %v", err)
	}

	if len(metrics) != 1 {
		t.Fatalf("OnRPCRequest calls = %d, want 1", len(metrics))
	}

	if got := metrics[0].Method; got != "WORKER_DUMP" {
		t.Errorf("Method = %q, want WORKER_DUMP", got)
	}
	if metrics[0].Err != nil {
		t.Errorf("Err = %v, want nil", metrics[0].Err)
	}
	if metrics[0].TimedOut {
		t.Error("TimedOut = true, want false")
	}
	if metrics[0].Duration <= 0 {
		t.Errorf("Duration = %v, want > 0", metrics[0].Duration)
	}
}

func TestChannelMetricsRecordsRequestError(t *testing.T) {
	ch := lifecycleChannel()

	var metrics []RPCRequestMetric
	ch.metrics.OnRPCRequest = func(m RPCRequestMetric) {
		metrics = append(metrics, m)
	}

	if _, err := ch.Request(Request.MethodWORKER_DUMP, nil, ""); err == nil {
		t.Fatal("Request() error = nil, want write error")
	}

	if len(metrics) != 1 {
		t.Fatalf("OnRPCRequest calls = %d, want 1", len(metrics))
	}
	if metrics[0].Err == nil {
		t.Error("Err = nil, want the channel write error")
	}
	if got := metrics[0].Method; got != "WORKER_DUMP" {
		t.Errorf("Method = %q, want WORKER_DUMP", got)
	}
}

func TestChannelMetricsRecordsNotify(t *testing.T) {
	ch := okChannel(t)

	var metrics []RPCNotifyMetric
	ch.metrics.OnNotify = func(m RPCNotifyMetric) {
		metrics = append(metrics, m)
	}

	if err := ch.Notify(Notification.EventWORKER_CLOSE, nil, ""); err != nil {
		t.Fatalf("Notify() error = %v", err)
	}

	if len(metrics) != 1 {
		t.Fatalf("OnNotify calls = %d, want 1", len(metrics))
	}
	if got := metrics[0].Event; got != "WORKER_CLOSE" {
		t.Errorf("Event = %q, want WORKER_CLOSE", got)
	}
	if metrics[0].Err != nil {
		t.Errorf("Err = %v, want nil", metrics[0].Err)
	}
	if metrics[0].Duration < 0 {
		t.Errorf("Duration = %v, want >= 0", metrics[0].Duration)
	}

}
