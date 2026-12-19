# mediasoupgo

**把 mediasoup 的生产级 SFU 引擎带入 Go —— 保持地道 Go API，媒体链路无需 Node.js 运行时。**

[English](README.md) | 简体中文

![Go](https://img.shields.io/badge/Go-1.26%2B-00ADD8?logo=go&logoColor=white)
![mediasoup](https://img.shields.io/badge/mediasoup-v3-111827)
![Platform](https://img.shields.io/badge/platform-Linux%20%7C%20macOS-6B7280)
![e2e](https://img.shields.io/badge/e2e-real%20mediasoup--worker-16A34A)
![GitHub stars](https://img.shields.io/github/stars/hongshengjie/mediasoupgo?style=social)

`mediasoupgo` 是 [mediasoup](https://mediasoup.org) v3 `mediasoup-worker` 的 Go 封装。
它在进程内启动 `mediasoup-worker` 子进程，通过原生 FlatBuffers 协议与 worker 通信，
并提供与官方 mediasoup Node.js API 基本对齐的 Worker、Router、Transport、Producer、
Consumer、DataProducer、DataConsumer 与 RTP Observer 等对象。

如果你的服务已经运行在 Go 技术栈上，又希望引入 WebRTC SFU 能力，同时不想额外维护
一层 Node.js 媒体服务，`mediasoupgo` 可以让你直接使用真实的 mediasoup worker，
配合 Go 原生控制面。

---

## 为什么选择 mediasoupgo？

- **同一个久经考验的引擎**：驱动官方 `mediasoup-worker`，而非重新实现 WebRTC/SFU 逻辑。
- **Go 原生控制面**：信令、房间逻辑与媒体编排都留在同一套 Go 代码库中。
- **熟悉的 API 模型**：Worker / Router / Transport / Producer / Consumer 等概念与 mediasoup v3 直接对应。
- **完整 Transport 覆盖**：WebRTC、Plain、Pipe、Direct 四种 Transport，支持 SCTP 数据通道与 SRTP。
- **自带真实示例**：包含 Go 后端 + 浏览器前端（Bun + mediasoup-client）的多人视频房间。
- **端到端验证**：单元测试、真实 worker e2e 测试、编解码矩阵测试，以及 FFmpeg/GStreamer 集成测试。

---

## 功能一览

| 模块 | 能力 |
| --- | --- |
| **Worker / Router / WebRtcServer** | 生命周期管理、Dump、资源统计、动态更新设置 |
| **多种 Transport** | `WebRtcTransport`、`PlainTransport`、`PipeTransport`、`DirectTransport`；支持 UDP/TCP、ICE/DTLS、SCTP、SRTP 及最大/最小码率限制 |
| **Producer / Consumer** | 音视频 Produce/Consume、Pause/Resume、Simulcast、SVC、PreferredLayers、优先级、关键帧请求、RTP 参数查询、Dump 与统计 |
| **数据通道** | 基于 SCTP DataChannel 的 `DataProducer` / `DataConsumer` |
| **RTP Observer** | `AudioLevelObserver`、`ActiveSpeakerObserver` |
| **Router 间转发** | 同一 worker 内或跨 worker 的 `PipeToRouter` |
| **协商能力** | ORTC 编解码协商、RTP 能力匹配、H264 profile 处理 |
| **事件与扩展** | `On` / `Once`、worker/transport/producer/consumer 通知、RTP 流统计与 dump 解析 |
| **监控埋点** | `WorkerSettings.Metrics` 暴露 RPC 耗时/错误/超时、通知、收包和 worker 生命周期回调；提供 Prometheus / OpenTelemetry 集成示例 |

---

## 架构

```mermaid
flowchart LR
    App["你的 Go 服务"] --> SDK["mediasoupgo"]
    SDK -->|"FlatBuffers 协议"| Worker["mediasoup-worker"]
    Worker --> Router["Router"]
    Router --> Transports["WebRtc / Plain / Pipe / Direct Transport"]
    Transports --> Media["Producer / Consumer"]
    Transports --> Data["DataProducer / DataConsumer"]
    Router --> Observers["AudioLevel / ActiveSpeaker Observer"]
```

Go 进程负责控制面并在本地启动 `mediasoup-worker`。所有信令调用与通知都通过
worker 的原生 FlatBuffers 通道交换。

---

## 快速开始

### 环境要求

- **Go 1.26+**
- 已编译好的 **`mediasoup-worker`** 可执行文件
  - 通过 `MEDIASOUP_WORKER_BIN` 指定路径，例如仓库上一级目录的 `mediasoup-worker`。
- 浏览器示例需要 **[Bun](https://bun.sh) 1.3.10+**
- 可选：**`ffmpeg`**、**`gst-launch-1.0`**（用于外部工具集成测试）

### 最小示例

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

在仓库根目录运行内置功能演示（同时作为自检，覆盖 Worker/Router、WebRtcServer、四种 Transport、Producer/Consumer、SCTP 数据通道、PipeToRouter、RTP Observer、事件和级联关闭）：

```bash
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples
```

### 监控埋点

SDK 提供无外部依赖的 `MetricsHooks`，通过 `WorkerSettings.Metrics` 接入：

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

`examples/videoroom` 已内置 Prometheus 文本格式的 `GET /metrics` 端点，包含
`mediasoup_sdk_worker_*` 指标以及房间数、连接数 gauge；`examples/main.go` 也会在
运行结束时断言并打印埋点汇总。

仓库还提供两个独立的集成示例模块，避免把监控客户端依赖带进 SDK 本体：

**Prometheus（`client_golang`）**

```bash
cd examples/prometheus
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
# 另一个终端
curl http://localhost:9090/metrics   # 可用 ADDR=:9090 修改监听地址
```

使用 `prometheus.NewCounterVec`/`HistogramVec`/`Gauge` 实现 `mediasoup.MetricsHooks`，
通过 `promhttp.HandlerFor` 暴露 `/metrics` 和 `/health`。

**OpenTelemetry（OTel SDK Metrics）**

```bash
cd examples/otel
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run .
```

使用 OTel `MeterProvider` + `Int64Counter` / `Float64Histogram` / `Int64ObservableGauge`
实现 `MetricsHooks`，默认用 `stdoutmetric` 导出，便于直接看到 `mediasoup.worker.*`
指标；生产环境可替换为 OTLP 或 Prometheus exporter。

---

## 体验 Videoroom 示例

一个完整的多人视频房间：Go 后端提供 WebSocket 服务，浏览器前端基于 Bun 与
mediasoup-client 构建。

### 1. 启动 Go 后端

```bash
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/videoroom
```

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `MEDIASOUP_WORKER_BIN` | 无（必填） | `mediasoup-worker` 可执行文件路径 |
| `ADDR` | `:3000` | HTTP / WebSocket 服务监听地址，WS 路径为 `/ws` |
| `MEDIASOUP_PORT` | `2233` | WebRTC UDP 端口 |

### 2. 启动浏览器前端

```bash
cd examples-frontend/videoroom
bun install
bun run start
```

打开多个浏览器标签页访问 <http://localhost:3001>，加入同一个房间即可开始互通。

前端 dev server 会把 `/ws` 代理到 `http://localhost:3000`。如果后端在其他地址：

```bash
BACKEND_URL=http://localhost:3100 PORT=3101 bun run start
```

### 3. 页面功能

- **Publish**：发布普通音视频
- **Publish simulcast**：VP8 3 层 Simulcast
- **Publish SVC**：VP9 `L3T3` SVC
- **Stop publishing**：关闭当前发布的所有 Producer
- **Send data**：创建/复用 DataProducer 并通过 SCTP 发送消息
- **Max bitrate + Limit bandwidth**：设置收发最大码率
- **Get stats**：查看 transport 收发码率与码率上限
- **实时音量反馈**：远端画面显示音量条、dB 数值、speaking 高亮及 active speaker 徽标

---

## 测试

### Go 测试

```bash
# 单元测试（不需要 worker）
go test ./...

# 使用真实 mediasoup-worker 的端到端测试
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker \
  go test -tags e2e -timeout 180s .
```

e2e 测试覆盖 Worker/Router、四种 Transport、Producer/Consumer、数据通道、Observer、
音视频编解码矩阵、Simulcast/SVC、跨 worker PipeTransport/SRTP，以及 FFmpeg /
GStreamer 与 PlainTransport 的集成测试。缺少 `ffmpeg` 或 `gst-launch-1.0` 时相关用例会自动跳过。

### 前端测试

先确保后端与前端 dev server 已启动：

```bash
cd examples-frontend/videoroom

bun test                         # 前端协议一致性测试
bun run smoke --url ws://localhost:3001/ws
bun run room --url ws://localhost:3001/ws
bun run browser --base http://localhost:3001
```

`bun run browser` 使用 `chrome-devtools-mcp` 在真实 Chrome 中验证 Simulcast、SVC、
带宽限制、AudioLevel 与 ActiveSpeaker 页面展示。

---

## 目录结构

```text
.
├── *.go                          # Go SDK 主体
├── internal/                     # FlatBuffers 生成代码、事件、H264、并发 map 等
├── examples/main.go              # 可自检的功能演示示例
├── examples/prometheus/          # Prometheus client_golang 集成示例（独立 module）
├── examples/otel/                # OpenTelemetry Metrics 集成示例（独立 module）
├── examples/videoroom/           # 多人房间 Go 后端（WebSocket）
└── examples-frontend/videoroom/  # 浏览器前端示例（Bun + mediasoup-client）
```

---

## 注意事项

- **同一 worker 内使用 `PipeToRouter()`**：必须传 `KeepID=false`。
- **不同 worker 之间使用 `PipeToRouter()`**：支持 `KeepID=true`。
- **编解码匹配**：RTP 参数的 codec 必须与 Router 的 `RouterRtpCapabilities` 匹配。
  例如 VP9 需要匹配 `profile-id`，H264 需要匹配 `packetization-mode` 与 `profile-level-id`。
- **离线安装前端依赖**：可使用仓库内的 `vendor/fake-mediastreamtrack`，
  详见 `examples-frontend/readme.md`。

---

## 参与贡献

欢迎提交 Issue 与 Pull Request。如果 `mediasoupgo` 对你的项目有帮助，也欢迎在
[GitHub](https://github.com/hongshengjie/mediasoupgo) 上点一个 Star。
