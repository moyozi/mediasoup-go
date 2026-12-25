// OpenTelemetry integration example.
//
// It wires mediasoup.MetricsHooks into OpenTelemetry metric instruments and
// exports them with the stdout metric exporter. In production, replace the
// stdoutmetric exporter with an OTLP or Prometheus exporter.
//
// Run:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdoutmetric"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"

	"github.com/moyozi/mediasoup"
)

type otelMetrics struct {
	rpcRequests    metric.Int64Counter
	rpcErrors      metric.Int64Counter
	rpcDuration    metric.Float64Histogram
	notifications  metric.Int64Counter
	notifyErrors   metric.Int64Counter
	notifyDuration metric.Float64Histogram
	messages       metric.Int64Counter
	messageBytes   metric.Int64Counter
	workerEvents   metric.Int64Counter
	activeWorkers  atomic.Int64
}

func instrument[T any](value T, err error) T {
	if err != nil {
		panic(fmt.Sprintf("create OpenTelemetry instrument: %v", err))
	}
	return value
}

func newOtelMetrics(meter metric.Meter) *otelMetrics {
	m := &otelMetrics{}
	m.rpcRequests = instrument(meter.Int64Counter(
		"mediasoup.worker.rpc.requests",
		metric.WithDescription("Total number of worker RPC requests."),
		metric.WithUnit("{request}"),
	))
	m.rpcErrors = instrument(meter.Int64Counter(
		"mediasoup.worker.rpc.errors",
		metric.WithDescription("Total number of failed worker RPC requests."),
		metric.WithUnit("{request}"),
	))
	m.rpcDuration = instrument(meter.Float64Histogram(
		"mediasoup.worker.rpc.duration",
		metric.WithDescription("Worker RPC request duration."),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
	))
	m.notifications = instrument(meter.Int64Counter(
		"mediasoup.worker.notifications",
		metric.WithDescription("Total number of notifications sent to the worker."),
		metric.WithUnit("{notification}"),
	))
	m.notifyErrors = instrument(meter.Int64Counter(
		"mediasoup.worker.notification.errors",
		metric.WithDescription("Total number of failed notifications sent to the worker."),
		metric.WithUnit("{notification}"),
	))
	m.notifyDuration = instrument(meter.Float64Histogram(
		"mediasoup.worker.notification.duration",
		metric.WithDescription("Notification send duration."),
		metric.WithUnit("s"),
	))
	m.messages = instrument(meter.Int64Counter(
		"mediasoup.worker.messages",
		metric.WithDescription("Total number of frames received from the worker by kind."),
		metric.WithUnit("{frame}"),
	))
	m.messageBytes = instrument(meter.Int64Counter(
		"mediasoup.worker.messages.bytes",
		metric.WithDescription("Total encoded bytes received from the worker."),
		metric.WithUnit("By"),
	))
	m.workerEvents = instrument(meter.Int64Counter(
		"mediasoup.worker.events",
		metric.WithDescription("Worker subprocess lifecycle transitions."),
		metric.WithUnit("{event}"),
	))
	instrument(meter.Int64ObservableGauge(
		"mediasoup.worker.up",
		metric.WithDescription("Whether at least one instrumented worker is running (1) or not (0)."),
		metric.WithInt64Callback(func(_ context.Context, observer metric.Int64Observer) error {
			up := int64(0)
			if m.activeWorkers.Load() > 0 {
				up = 1
			}
			observer.Observe(up)
			return nil
		}),
	))
	return m
}

func (m *otelMetrics) hooks() mediasoup.MetricsHooks {
	return mediasoup.MetricsHooks{
		OnRPCRequest: func(event mediasoup.RPCRequestMetric) {
			ctx := context.Background()
			attrs := metric.WithAttributes(attribute.String("method", event.Method))
			m.rpcRequests.Add(ctx, 1, attrs)
			m.rpcDuration.Record(ctx, event.Duration.Seconds(), attrs)
			if event.Err != nil {
				kind := "error"
				if event.TimedOut {
					kind = "timeout"
				}
				m.rpcErrors.Add(ctx, 1, metric.WithAttributes(
					attribute.String("method", event.Method),
					attribute.String("error.type", kind),
				))
			}
		},
		OnNotify: func(event mediasoup.RPCNotifyMetric) {
			ctx := context.Background()
			attrs := metric.WithAttributes(attribute.String("event", event.Event))
			m.notifications.Add(ctx, 1, attrs)
			m.notifyDuration.Record(ctx, event.Duration.Seconds(), attrs)
			if event.Err != nil {
				m.notifyErrors.Add(ctx, 1, attrs)
			}
		},
		OnMessage: func(event mediasoup.ChannelMessageMetric) {
			ctx := context.Background()
			kind := event.Kind
			if kind == "" {
				kind = "unknown"
			}
			m.messages.Add(ctx, 1, metric.WithAttributes(attribute.String("kind", kind)))
			if event.Size > 0 {
				m.messageBytes.Add(ctx, int64(event.Size))
			}
		},
		OnWorkerEvent: func(event mediasoup.WorkerMetricEvent) {
			ctx := context.Background()
			m.workerEvents.Add(ctx, 1, metric.WithAttributes(attribute.String("state", event.State)))
			switch event.State {
			case "started":
				m.activeWorkers.Add(1)
			case "died", "closed":
				if m.activeWorkers.Add(-1) < 0 {
					m.activeWorkers.Store(0)
				}
			}
		},
	}
}

func main() {
	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		fmt.Fprintln(os.Stderr, "MEDIASOUP_WORKER_BIN is required, for example:")
		fmt.Fprintln(os.Stderr, "  MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .")
		os.Exit(1)
	}

	// The SDK init sets slog to Debug; keep the example output readable.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if err := run(); err != nil {
		slog.Error("otel example failed", "error", err)
		os.Exit(1)
	}
}

func run() (err error) {
	exporter, err := stdoutmetric.New(stdoutmetric.WithPrettyPrint())
	if err != nil {
		return fmt.Errorf("stdoutmetric.New: %w", err)
	}
	reader := sdkmetric.NewPeriodicReader(exporter, sdkmetric.WithInterval(30*time.Second))
	provider := sdkmetric.NewMeterProvider(
		sdkmetric.WithReader(reader),
		sdkmetric.WithResource(resource.NewSchemaless(
			attribute.String("service.name", "mediasoup-otel-example"),
		)),
	)
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if shutdownErr := provider.Shutdown(ctx); err == nil && shutdownErr != nil {
			err = fmt.Errorf("meter provider shutdown: %w", shutdownErr)
		}
	}()

	meter := provider.Meter("github.com/moyozi/mediasoup/examples/otel")
	metrics := newOtelMetrics(meter)

	worker := mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel: new(mediasoup.Error),
		Metrics:  metrics.hooks(),
	})
	if worker == nil {
		return errors.New("failed to start mediasoup-worker")
	}
	defer worker.Close()

	router, err := worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: []*mediasoup.RtpCodecCapability{
			{
				Kind:      mediasoup.AudioMediaKind,
				MimeType:  "audio/opus",
				ClockRate: 48000,
				Channels:  new(byte(2)),
			},
			{
				Kind:      mediasoup.VideoMediaKind,
				MimeType:  "video/VP8",
				ClockRate: 90000,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("CreateRouter: %w", err)
	}

	transport, err := router.CreateWebRtcTransport(&mediasoup.WebRtcTransportOptions{
		EnableUdp:  new(true),
		EnableTcp:  new(false),
		EnableSctp: new(true),
		WebRtcTransportListen: &mediasoup.WebRtcTransportListen{
			ListenInfos: []mediasoup.TransportListenInfo{{
				Protocol:         mediasoup.UDPTransportProtocol,
				IP:               "127.0.0.1",
				AnnouncedAddress: new("127.0.0.1"),
				Port:             new(uint16(0)),
			}},
		},
	})
	if err != nil {
		return fmt.Errorf("CreateWebRtcTransport: %w", err)
	}
	defer transport.Close()

	ssrc := uint32(0x20304050)
	producer, err := transport.Produce(&mediasoup.ProducerOptions{
		Kind: mediasoup.AudioMediaKind,
		RTPParameters: mediasoup.RtpParameters{
			MID: new("0"),
			Codecs: []*mediasoup.RtpCodecParameters{{
				MimeType:    "audio/opus",
				PayloadType: 111,
				ClockRate:   48000,
				Channels:    new(byte(2)),
			}},
			Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &ssrc}},
		},
	})
	if err != nil {
		return fmt.Errorf("Produce: %w", err)
	}
	if err := producer.Pause(); err != nil {
		return fmt.Errorf("producer.Pause: %w", err)
	}
	if err := producer.Resume(); err != nil {
		return fmt.Errorf("producer.Resume: %w", err)
	}

	caps := mediasoup.RtpCapabilities{Codecs: []*mediasoup.RtpCodecCapability{{
		Kind:      mediasoup.AudioMediaKind,
		MimeType:  "audio/opus",
		ClockRate: 48000,
		Channels:  new(byte(2)),
	}}}
	consumer, err := transport.Consume(&mediasoup.ConsumerOptions{
		ProducerID:      producer.ID(),
		RTPCapabilities: caps,
	})
	if err != nil {
		return fmt.Errorf("Consume: %w", err)
	}
	if err := consumer.Resume(); err != nil {
		return fmt.Errorf("consumer.Resume: %w", err)
	}

	if _, err := router.Dump(context.Background()); err != nil {
		return fmt.Errorf("router.Dump: %w", err)
	}
	if _, err := transport.GetStats(); err != nil {
		return fmt.Errorf("transport.GetStats: %w", err)
	}
	if _, err := worker.GetResourceUsage(); err != nil {
		return fmt.Errorf("worker.GetResourceUsage: %w", err)
	}

	// Close explicitly so worker "closed" metrics are recorded before the
	// MeterProvider flushes on shutdown.
	worker.Close()
	slog.Info("otel example finished; metrics are flushed to stdout")
	return nil
}
