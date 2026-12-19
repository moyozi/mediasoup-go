# mediasoupgo

**Bring mediasoup's production-grade SFU engine into Go — with an idiomatic API and no Node.js runtime in your media path.**

[English](README.md) | [简体中文](README.zh-CN.md)

![Go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)
![mediasoup](https://img.shields.io/badge/mediasoup-v3-111827)
![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-6B7280)
![e2e](https://img.shields.io/badge/e2e-real%20mediasoup--worker-16A34A)
![GitHub stars](https://img.shields.io/github/stars/hongshengjie/mediasoupgo?style=social)

`mediasoupgo` is a Go wrapper for the [mediasoup](https://mediasoup.org) v3 `mediasoup-worker`.
It launches the worker as a child process, speaks the native FlatBuffers protocol over the
worker channel, and exposes Worker, Router, Transport, Producer, Consumer, DataProducer,
DataConsumer, and RTP Observer APIs that closely mirror the official mediasoup Node.js API.

If you already run Go services and want WebRTC SFU capabilities without introducing a
Node.js media tier, `mediasoupgo` gives you the real mediasoup worker with a Go-native
control plane.

---

## Why mediasoupgo?

- **Same battle-tested engine** — drives the official `mediasoup-worker`; not a reimplementation of WebRTC/SFU logic.
- **Go-native control plane** — write signaling, room logic, and media orchestration in one Go codebase.
- **API you already know** — Worker / Router / Transport / Producer / Consumer concepts map directly to mediasoup v3.
- **Full transport coverage** — WebRTC, Plain, Pipe, and Direct transports, plus SCTP data channels and SRTP.
- **Real example included** — a multi-party videoroom with a Go backend and a browser frontend (Bun + mediasoup-client).
- **Tested end to end** — unit tests, real-worker e2e tests, codec matrix tests, and FFmpeg/GStreamer integrations.

---

## Features at a Glance

| Area | Capabilities |
| --- | --- |
| **Worker / Router / WebRtcServer** | Lifecycle management, dump, resource usage statistics, dynamic settings updates |
| **Transports** | `WebRtcTransport`, `PlainTransport`, `PipeTransport`, `DirectTransport`; UDP/TCP, ICE/DTLS, SCTP, SRTP, bitrate limits |
| **Producer / Consumer** | Audio/video produce & consume, pause/resume, Simulcast, SVC, preferred layers, priority, key frame requests, RTP parameters, dump & stats |
| **Data Channels** | `DataProducer` / `DataConsumer` over SCTP DataChannel |
| **RTP Observers** | `AudioLevelObserver`, `ActiveSpeakerObserver` |
| **Router-to-Router** | `PipeToRouter` within a worker or across workers |
| **Negotiation** | ORTC codec negotiation, RTP capabilities matching, H264 profile handling |
| **Events** | `On` / `Once`, worker/transport/producer/consumer notifications, RTP stream stats, dump parsing |
| **Instrumentation** | `WorkerSettings.Metrics` exposes RPC latency/errors/timeouts, notifications, received frames and worker lifecycle callbacks; includes Prometheus and OpenTelemetry integration examples |

---

## Architecture

```mermaid
flowchart LR
    App["Your Go service"] --> SDK["mediasoupgo"]
    SDK -->|"FlatBuffers protocol"| Worker["mediasoup-worker"]
    Worker --> Router["Router"]
    Router --> Transports["WebRtc / Plain / Pipe / Direct Transport"]
    Transports --> Media["Producer / Consumer"]
    Transports --> Data["DataProducer / DataConsumer"]
    Router --> Observers["AudioLevel / ActiveSpeaker Observer"]
```

The Go process owns the control plane and launches `mediasoup-worker` locally. All signaling
calls and notifications are exchanged with the worker over its native FlatBuffers channel.

---

## Quick Start

### Requirements

- **Go 1.26+**
- A compiled **`mediasoup-worker`** binary
  - Passed via `MEDIASOUP_WORKER_BIN` (for example, the `mediasoup-worker` in the parent directory).
- For the browser demo: **[Bun](https://bun.sh) 1.3.10+**
- Optional: **`ffmpeg`** and **`gst-launch-1.0`** for external tool integration tests

### Minimal Example

```go
package main

import "github.com/moyozi/mediasoup"

func main() {
	w := mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel: new(mediasoup.Error),
	})
	defer w.Close()

	router, err := w.CreateRouter(&mediasoup.RouterOption{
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
		panic(err)
	}
	defer router.Close()

	_ = router
}
```

Run the included feature-tour example from the repository root. It exercises Worker/Router setup, WebRtcServer, all four transport types, Producer/Consumer, SCTP data channels, PipeToRouter, RTP observers, events, and cascading close:

```bash
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples
```

### Monitoring instrumentation

The SDK ships dependency-free `MetricsHooks`, configured through `WorkerSettings.Metrics`:

```go
w := mediasoup.NewWorker(&mediasoup.WorkerSettings{
	Metrics: mediasoup.MetricsHooks{
		OnRPCRequest: func(m mediasoup.RPCRequestMetric) {
			// m.Method, m.Duration, m.Err, m.TimedOut
		},
		OnNotify: func(m mediasoup.RPCNotifyMetric) {},
		OnMessage: func(m mediasoup.ChannelMessageMetric) {},
		OnWorkerEvent: func(m mediasoup.WorkerMetricEvent) {
			// started / start_failed / died / closed
		},
	},
})
```

`examples/videoroom` exposes a Prometheus text `GET /metrics` endpoint with the
`mediasoup_sdk_worker_*` series plus room/connection gauges. `examples/main.go`
also asserts and prints a metrics summary when the feature tour completes.

Two standalone integration example modules are included so monitoring client
dependencies never leak into the SDK module:

**Prometheus (`client_golang`)**

```bash
cd examples/prometheus
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
# in another terminal
curl http://localhost:9090/metrics   # override the listen address with ADDR=:9090
```

It implements `mediasoup.MetricsHooks` with `prometheus.NewCounterVec` /
`HistogramVec` / `Gauge` and serves `/metrics` and `/health` using `promhttp.HandlerFor`.

**OpenTelemetry (OTel SDK Metrics)**

```bash
cd examples/otel
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
```

It implements `MetricsHooks` with an OTel `MeterProvider`, `Int64Counter`,
`Float64Histogram` and `Int64ObservableGauge`. The example uses `stdoutmetric`
so the `mediasoup.worker.*` metrics are visible immediately; swap in an OTLP or
Prometheus exporter for production.

---

## Try the Videoroom Demo

A complete multi-party video room: Go backend over WebSocket + browser frontend built with
Bun and mediasoup-client.

### 1. Start the Go backend

```bash
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/videoroom
```

| Environment Variable | Default | Description |
| --- | --- | --- |
| `MEDIASOUP_WORKER_BIN` | none (required) | Path to the `mediasoup-worker` executable |
| `ADDR` | `:3000` | HTTP / WebSocket listen address; WS endpoint is `/ws` |
| `MEDIASOUP_PORT` | `2233` | WebRTC UDP port |

### 2. Start the browser frontend

```bash
cd examples-frontend/videoroom
bun install
bun run start
```

Open <http://localhost:3001> in multiple browser tabs, join the same room, and you are live.

The frontend dev server proxies `/ws` to `http://localhost:3000`. To point it elsewhere:

```bash
BACKEND_URL=http://localhost:3100 PORT=3101 bun run start
```

### 3. Things to try in the UI

- **Publish** — standard audio/video publishing
- **Publish simulcast** — VP8 3-layer Simulcast
- **Publish SVC** — VP9 `L3T3` SVC
- **Stop publishing** — close all active Producers
- **Send data** — create/reuse a DataProducer and send SCTP messages
- **Max bitrate + Limit bandwidth** — set send/receive bitrate limits
- **Get stats** — inspect transport bitrate and bitrate limits
- **Live audio indicators** — volume bar, dB value, speaking highlight, and active speaker badge

---

## Testing

### Go tests

```bash
# Unit tests (no worker required)
go test ./...

# End-to-end tests with a real mediasoup-worker
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker \
  go test -tags e2e -timeout 180s .
```

The e2e suite covers Worker/Router, all four transport types, Producer/Consumer, data
channels, observers, audio/video codec matrices, Simulcast/SVC, cross-worker
PipeTransport/SRTP, and FFmpeg / GStreamer integrations over PlainTransport. Tests that
need `ffmpeg` or `gst-launch-1.0` are skipped automatically when those tools are missing.

### Frontend tests

With the backend and frontend dev server running:

```bash
cd examples-frontend/videoroom

bun test                         # protocol conformance tests
bun run smoke --url ws://localhost:3001/ws
bun run room --url ws://localhost:3001/ws
bun run browser --base http://localhost:3001
```

`bun run browser` uses `chrome-devtools-mcp` to verify Simulcast, SVC, bandwidth limits,
AudioLevel, and ActiveSpeaker rendering in a real Chrome browser.

---

## Project Layout

```text
.
├── *.go                          # Go SDK core
├── internal/                     # FlatBuffers generated code, events, H264, concurrent map, etc.
├── examples/main.go              # Self-checking feature-tour example
├── examples/prometheus/          # Prometheus client_golang integration (separate module)
├── examples/otel/                # OpenTelemetry Metrics integration (separate module)
├── examples/videoroom/           # Multi-party room Go backend (WebSocket)
└── examples-frontend/videoroom/  # Browser frontend demo (Bun + mediasoup-client)
```

---

## Important Notes

- **PipeToRouter within one worker**: pass `KeepID=false`.
- **PipeToRouter across workers**: `KeepID=true` is supported.
- **Codec matching**: RTP codecs must match the Router's `RouterRtpCapabilities`.
  For example, VP9 requires matching `profile-id`, and H264 requires matching
  `packetization-mode` and `profile-level-id`.
- **Offline frontend installs**: use the bundled `vendor/fake-mediastreamtrack`;
  see `examples-frontend/readme.md` for details.

---

## Contributing

Issues and pull requests are welcome. If `mediasoupgo` helps your project, a star on
[GitHub](https://github.com/hongshengjie/mediasoupgo) is appreciated.
