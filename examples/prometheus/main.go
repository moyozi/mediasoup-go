// Prometheus integration example.
//
// It wires mediasoup.MetricsHooks into client_golang metrics, starts a small
// worker/router/transport/producer/consumer scenario and exposes the metrics on
// GET /metrics.
//
// Run:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
//	curl http://localhost:9090/metrics
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/moyozi/mediasoup"
)

type promMetrics struct {
	registry *prometheus.Registry

	rpcRequests    *prometheus.CounterVec
	rpcErrors      *prometheus.CounterVec
	rpcTimeouts    *prometheus.CounterVec
	rpcDuration    *prometheus.HistogramVec
	notifications  *prometheus.CounterVec
	notifyErrors   *prometheus.CounterVec
	notifyDuration *prometheus.HistogramVec
	messages       *prometheus.CounterVec
	messageBytes   prometheus.Counter

	workerStarted       prometheus.Counter
	workerStartFailures prometheus.Counter
	workerDied          prometheus.Counter
	workerClosed        prometheus.Counter
	workerUp            prometheus.Gauge
}

func newPromMetrics() *promMetrics {
	m := &promMetrics{
		registry: prometheus.NewRegistry(),
		rpcRequests: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_rpc_requests_total",
			Help: "Total number of worker RPC requests.",
		}, []string{"method"}),
		rpcErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_rpc_errors_total",
			Help: "Total number of failed worker RPC requests.",
		}, []string{"method"}),
		rpcTimeouts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_rpc_timeouts_total",
			Help: "Total number of timed out worker RPC requests.",
		}, []string{"method"}),
		rpcDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "mediasoup_sdk_worker_rpc_duration_seconds",
			Help:    "Worker RPC request duration in seconds.",
			Buckets: []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
		}, []string{"method"}),
		notifications: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_notifications_total",
			Help: "Total number of notifications sent to the worker.",
		}, []string{"event"}),
		notifyErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_notification_errors_total",
			Help: "Total number of failed notifications sent to the worker.",
		}, []string{"event"}),
		notifyDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name:    "mediasoup_sdk_worker_notification_duration_seconds",
			Help:    "Notification send duration in seconds.",
			Buckets: prometheus.DefBuckets,
		}, []string{"event"}),
		messages: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_messages_total",
			Help: "Total number of frames received from the worker by kind.",
		}, []string{"kind"}),
		messageBytes: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_messages_bytes_total",
			Help: "Total encoded bytes received from the worker.",
		}),
		workerStarted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_started_total",
			Help: "Total number of worker processes started.",
		}),
		workerStartFailures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_start_failures_total",
			Help: "Total number of worker start failures.",
		}),
		workerDied: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_died_total",
			Help: "Total number of unexpected worker exits.",
		}),
		workerClosed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "mediasoup_sdk_worker_closed_total",
			Help: "Total number of graceful worker closes.",
		}),
		workerUp: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "mediasoup_sdk_worker_up",
			Help: "Whether at least one instrumented worker is running (1) or not (0).",
		}),
	}

	m.registry.MustRegister(
		m.rpcRequests,
		m.rpcErrors,
		m.rpcTimeouts,
		m.rpcDuration,
		m.notifications,
		m.notifyErrors,
		m.notifyDuration,
		m.messages,
		m.messageBytes,
		m.workerStarted,
		m.workerStartFailures,
		m.workerDied,
		m.workerClosed,
		m.workerUp,
	)
	return m
}

func (m *promMetrics) hooks() mediasoup.MetricsHooks {
	return mediasoup.MetricsHooks{
		OnRPCRequest: func(event mediasoup.RPCRequestMetric) {
			m.rpcRequests.WithLabelValues(event.Method).Inc()
			m.rpcDuration.WithLabelValues(event.Method).Observe(event.Duration.Seconds())
			if event.Err != nil {
				m.rpcErrors.WithLabelValues(event.Method).Inc()
			}
			if event.TimedOut {
				m.rpcTimeouts.WithLabelValues(event.Method).Inc()
			}
		},
		OnNotify: func(event mediasoup.RPCNotifyMetric) {
			m.notifications.WithLabelValues(event.Event).Inc()
			m.notifyDuration.WithLabelValues(event.Event).Observe(event.Duration.Seconds())
			if event.Err != nil {
				m.notifyErrors.WithLabelValues(event.Event).Inc()
			}
		},
		OnMessage: func(event mediasoup.ChannelMessageMetric) {
			if event.Kind == "" {
				event.Kind = "unknown"
			}
			m.messages.WithLabelValues(event.Kind).Inc()
			if event.Size > 0 {
				m.messageBytes.Add(float64(event.Size))
			}
		},
		OnWorkerEvent: func(event mediasoup.WorkerMetricEvent) {
			switch event.State {
			case "started":
				m.workerStarted.Inc()
				m.workerUp.Set(1)
			case "start_failed":
				m.workerStartFailures.Inc()
				m.workerUp.Set(0)
			case "died":
				m.workerDied.Inc()
				m.workerUp.Set(0)
			case "closed":
				m.workerClosed.Inc()
				m.workerUp.Set(0)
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

	// The SDK init sets slog to Debug; keep the example output focused on HTTP.
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if err := run(); err != nil {
		slog.Error("prometheus example failed", "error", err)
		os.Exit(1)
	}
}

func run() error {
	metrics := newPromMetrics()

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

	ssrc := uint32(0x10203040)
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

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(metrics.registry, promhttp.HandlerOpts{
		EnableOpenMetrics: false,
	}))
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"ok","workerPid":%d}`+"\n", worker.Pid())
	})

	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":9090"
	}
	srv := &http.Server{Addr: addr, Handler: mux}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdownCtx)
	}()

	slog.Info("prometheus example listening", "addr", addr, "metrics", "/metrics", "health", "/health")
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("http.ListenAndServe: %w", err)
	}
	return nil
}
