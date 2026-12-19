// Package monitor provides a small, dependency-free collector implementing
// mediasoup.MetricsHooks and a Prometheus text exposition writer. It is used by
// the examples to demonstrate how to wire SDK instrumentation into monitoring.
package monitor

import (
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/moyozi/mediasoup"
)

// MethodStats is the per-method RPC request snapshot.
type MethodStats struct {
	Requests           uint64
	Errors             uint64
	Timeouts           uint64
	DurationSumSeconds float64
	DurationCount      uint64
}

// EventStats is the per-event notification snapshot.
type EventStats struct {
	Count              uint64
	Errors             uint64
	DurationSumSeconds float64
	DurationCount      uint64
}

// WorkerStats is the worker lifecycle snapshot.
type WorkerStats struct {
	Started       uint64
	StartFailures uint64
	Died          uint64
	Closed        uint64
	Active        int
	PID           int
	LastState     string
}

// Snapshot is an immutable copy of the collector state.
type Snapshot struct {
	Methods      map[string]MethodStats
	Events       map[string]EventStats
	Messages     map[string]uint64
	MessageBytes uint64
	RPCRequests  uint64
	RPCErrors    uint64
	RPCTimeouts  uint64
	NotifyCount  uint64
	NotifyErrors uint64
	Worker       WorkerStats
}

// Collector is a concurrency-safe mediasoup.MetricsHooks sink.
type Collector struct {
	mu           sync.Mutex
	methods      map[string]*MethodStats
	events       map[string]*EventStats
	messages     map[string]uint64
	messageBytes uint64
	rpcRequests  uint64
	rpcErrors    uint64
	rpcTimeouts  uint64
	notifyCount  uint64
	notifyErrors uint64
	worker       WorkerStats
}

// New creates an empty Collector.
func New() *Collector {
	return &Collector{
		methods:  make(map[string]*MethodStats),
		events:   make(map[string]*EventStats),
		messages: make(map[string]uint64),
	}
}

// Hooks returns the mediasoup.MetricsHooks that feed this collector.
func (c *Collector) Hooks() mediasoup.MetricsHooks {
	return mediasoup.MetricsHooks{
		OnRPCRequest:  c.observeRPCRequest,
		OnNotify:      c.observeNotify,
		OnMessage:     c.observeMessage,
		OnWorkerEvent: c.observeWorkerEvent,
	}
}

func (c *Collector) observeRPCRequest(m mediasoup.RPCRequestMetric) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.rpcRequests++
	stat := c.methods[m.Method]
	if stat == nil {
		stat = &MethodStats{}
		c.methods[m.Method] = stat
	}
	stat.Requests++
	if m.Err != nil {
		stat.Errors++
		c.rpcErrors++
	}
	if m.TimedOut {
		stat.Timeouts++
		c.rpcTimeouts++
	}
	stat.DurationSumSeconds += m.Duration.Seconds()
	stat.DurationCount++
}

func (c *Collector) observeNotify(m mediasoup.RPCNotifyMetric) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.notifyCount++
	stat := c.events[m.Event]
	if stat == nil {
		stat = &EventStats{}
		c.events[m.Event] = stat
	}
	stat.Count++
	if m.Err != nil {
		stat.Errors++
		c.notifyErrors++
	}
	stat.DurationSumSeconds += m.Duration.Seconds()
	stat.DurationCount++
}

func (c *Collector) observeMessage(m mediasoup.ChannelMessageMetric) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if m.Kind == "" {
		m.Kind = "unknown"
	}
	c.messages[m.Kind]++
	c.messageBytes += uint64(max(m.Size, 0))
}

func (c *Collector) observeWorkerEvent(m mediasoup.WorkerMetricEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch m.State {
	case "started":
		c.worker.Started++
		c.worker.Active++
		c.worker.PID = m.PID
	case "start_failed":
		c.worker.StartFailures++
	case "died":
		c.worker.Died++
		if c.worker.Active > 0 {
			c.worker.Active--
		}
	case "closed":
		c.worker.Closed++
		if c.worker.Active > 0 {
			c.worker.Active--
		}
	}
	if m.PID > 0 {
		c.worker.PID = m.PID
	}
	c.worker.LastState = m.State
}

// Snapshot returns a deep copy of the current counters.
func (c *Collector) Snapshot() Snapshot {
	c.mu.Lock()
	defer c.mu.Unlock()

	snapshot := Snapshot{
		Methods:      make(map[string]MethodStats, len(c.methods)),
		Events:       make(map[string]EventStats, len(c.events)),
		Messages:     make(map[string]uint64, len(c.messages)),
		MessageBytes: c.messageBytes,
		RPCRequests:  c.rpcRequests,
		RPCErrors:    c.rpcErrors,
		RPCTimeouts:  c.rpcTimeouts,
		NotifyCount:  c.notifyCount,
		NotifyErrors: c.notifyErrors,
		Worker:       c.worker,
	}
	for method, stat := range c.methods {
		snapshot.Methods[method] = *stat
	}
	for event, stat := range c.events {
		snapshot.Events[event] = *stat
	}
	for kind, count := range c.messages {
		snapshot.Messages[kind] = count
	}
	return snapshot
}

// WritePrometheus writes all counters in the Prometheus text exposition format.
func (c *Collector) WritePrometheus(w io.Writer) error {
	snapshot := c.Snapshot()
	methods := sortedKeys(snapshot.Methods)
	events := sortedKeys(snapshot.Events)
	messages := sortedKeys(snapshot.Messages)

	var b strings.Builder
	writeMetric := func(name, help, typ string, value any) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n%s %v\n", name, help, name, typ, name, value)
	}

	b.WriteString("# HELP mediasoup_sdk_worker_rpc_requests_total Total number of worker RPC requests.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_rpc_requests_total counter\n")
	for _, method := range methods {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_rpc_requests_total{method=\"%s\"} %d\n",
			promLabel(method), snapshot.Methods[method].Requests)
	}
	b.WriteString("# HELP mediasoup_sdk_worker_rpc_errors_total Total number of failed worker RPC requests.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_rpc_errors_total counter\n")
	for _, method := range methods {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_rpc_errors_total{method=\"%s\"} %d\n",
			promLabel(method), snapshot.Methods[method].Errors)
	}
	b.WriteString("# HELP mediasoup_sdk_worker_rpc_timeouts_total Total number of timed out worker RPC requests.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_rpc_timeouts_total counter\n")
	for _, method := range methods {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_rpc_timeouts_total{method=\"%s\"} %d\n",
			promLabel(method), snapshot.Methods[method].Timeouts)
	}
	b.WriteString("# HELP mediasoup_sdk_worker_rpc_duration_seconds Worker RPC request duration in seconds.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_rpc_duration_seconds summary\n")
	for _, method := range methods {
		stat := snapshot.Methods[method]
		fmt.Fprintf(&b, "mediasoup_sdk_worker_rpc_duration_seconds_sum{method=\"%s\"} %g\n",
			promLabel(method), stat.DurationSumSeconds)
		fmt.Fprintf(&b, "mediasoup_sdk_worker_rpc_duration_seconds_count{method=\"%s\"} %d\n",
			promLabel(method), stat.DurationCount)
	}

	b.WriteString("# HELP mediasoup_sdk_worker_notifications_total Total number of notifications sent to the worker.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_notifications_total counter\n")
	for _, event := range events {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_notifications_total{event=\"%s\"} %d\n",
			promLabel(event), snapshot.Events[event].Count)
	}
	b.WriteString("# HELP mediasoup_sdk_worker_notification_errors_total Total number of failed notifications to the worker.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_notification_errors_total counter\n")
	for _, event := range events {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_notification_errors_total{event=\"%s\"} %d\n",
			promLabel(event), snapshot.Events[event].Errors)
	}
	b.WriteString("# HELP mediasoup_sdk_worker_notification_duration_seconds Notification send duration in seconds.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_notification_duration_seconds summary\n")
	for _, event := range events {
		stat := snapshot.Events[event]
		fmt.Fprintf(&b, "mediasoup_sdk_worker_notification_duration_seconds_sum{event=\"%s\"} %g\n",
			promLabel(event), stat.DurationSumSeconds)
		fmt.Fprintf(&b, "mediasoup_sdk_worker_notification_duration_seconds_count{event=\"%s\"} %d\n",
			promLabel(event), stat.DurationCount)
	}

	b.WriteString("# HELP mediasoup_sdk_worker_messages_total Total number of frames received from the worker by kind.\n")
	b.WriteString("# TYPE mediasoup_sdk_worker_messages_total counter\n")
	for _, kind := range messages {
		fmt.Fprintf(&b, "mediasoup_sdk_worker_messages_total{kind=\"%s\"} %d\n",
			promLabel(kind), snapshot.Messages[kind])
	}
	writeMetric("mediasoup_sdk_worker_messages_bytes_total",
		"Total encoded bytes received from the worker.", "counter", snapshot.MessageBytes)
	writeMetric("mediasoup_sdk_worker_started_total",
		"Total number of worker processes started.", "counter", snapshot.Worker.Started)
	writeMetric("mediasoup_sdk_worker_start_failures_total",
		"Total number of worker start failures.", "counter", snapshot.Worker.StartFailures)
	writeMetric("mediasoup_sdk_worker_died_total",
		"Total number of unexpected worker exits.", "counter", snapshot.Worker.Died)
	writeMetric("mediasoup_sdk_worker_closed_total",
		"Total number of graceful worker closes.", "counter", snapshot.Worker.Closed)
	up := 0
	if snapshot.Worker.Active > 0 {
		up = 1
	}
	writeMetric("mediasoup_sdk_worker_up",
		"Whether at least one instrumented worker is running (1) or not (0).", "gauge", up)

	_, err := io.WriteString(w, b.String())
	return err
}

func sortedKeys[T any](m map[string]T) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func promLabel(value string) string {
	replacer := strings.NewReplacer(
		`\`, `\\`,
		`"`, `\"`,
		"\n", `\n`,
	)
	return replacer.Replace(value)
}
