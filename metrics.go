package mediasoup

import "time"

// MetricsHooks receives lightweight runtime instrumentation events from the
// SDK. All callbacks are optional; a zero value disables instrumentation.
//
// Callbacks may be invoked concurrently from the channel read loop, request
// callers and worker lifecycle goroutines. Implementations must be safe for
// concurrent use and should return quickly (for example, update counters or
// enqueue a sample instead of doing blocking I/O).
type MetricsHooks struct {
	// OnRPCRequest is called after every request/response round trip with the
	// mediasoup-worker, regardless of whether it succeeded.
	OnRPCRequest func(RPCRequestMetric)

	// OnNotify is called after every notification sent to the worker.
	OnNotify func(RPCNotifyMetric)

	// OnMessage is called for every frame received from the worker.
	OnMessage func(ChannelMessageMetric)

	// OnWorkerEvent is called when the worker subprocess starts, exits, fails
	// to start, or is closed.
	OnWorkerEvent func(WorkerMetricEvent)
}

// RPCRequestMetric describes one completed request/response round trip with the
// mediasoup-worker.
type RPCRequestMetric struct {
	// Method is the worker request method name, e.g. "TransportProduce".
	//
	// Since the 3.40 schema the name is the FlatBuffers ChannelRequestBody
	// enum member (PascalCase) rather than the pre-3.40 SCREAMING_SNAKE
	// Request.Method one, so a label value changed with the schema upgrade.
	Method string
	// Duration is the full wall-clock time spent from sending the request until
	// a response, rejection, write failure or timeout.
	Duration time.Duration
	// Err is nil on success, or the rejection/timeout/channel error.
	Err error
	// TimedOut reports whether Err was caused by the request timeout.
	TimedOut bool
}

// RPCNotifyMetric describes one notification sent to the worker.
type RPCNotifyMetric struct {
	// Event is the worker notification event name, e.g. "WorkerClose". Like
	// Method, it follows the FlatBuffers ChannelNotificationBody enum member
	// naming of the 3.40 schema.
	Event    string
	Duration time.Duration
	Err      error
}

// ChannelMessageMetric describes one FlatBuffers frame received from the
// worker through the control pipe.
type ChannelMessageMetric struct {
	// Kind is one of "log", "notification", "response" or "unknown".
	Kind string
	// Event is the notification/log event name when applicable.
	Event string
	// Size is the total encoded frame size in bytes, including the 4-byte size
	// prefix.
	Size int
}

// WorkerMetricEvent describes a worker subprocess lifecycle transition.
type WorkerMetricEvent struct {
	// State is one of "started", "start_failed", "died" or "closed".
	State string
	// PID is the worker subprocess pid when available.
	PID int
	// Err carries the start failure or unexpected exit error when applicable.
	Err error
}
