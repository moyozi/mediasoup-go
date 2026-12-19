# mediasoup-worker 压力测试报告

本文整理单 `mediasoup-worker` 在本机环境下的容量压测数据。测试分为三层：

1. **控制面对象容量**：只创建 Worker / Router / Transport / Producer / Consumer 等对象，不发送持续媒体。
2. **PlainTransport 媒体转发**：真实 RTP over UDP 持续发包，但不包含 ICE / DTLS / SRTP。
3. **WebRtcTransport 真实 WebRTC 媒体**：使用 Pion WebRTC 客户端，经过真实 ICE + DTLS + SRTP 连接。

> 结论先行：**控制面对象数量不能直接当作真实音视频并发容量**。真实可承载的并发流数量主要由 Worker 事件循环 CPU、SRTP 加解密、包率、码率和网络带宽决定。

---

## 一、测试环境

| 项目 | 配置 |
| --- | --- |
| CPU | 12 核 |
| 内存 | 31 GiB |
| 系统 | Linux x86_64 |
| `ulimit -n` | 524288 |
| Go | 1.26 |
| `mediasoup-worker` | 本地二进制 |
| Worker 日志级别 | `error` |
| 网络 | UDP 127.0.0.1 环回 |
| 并发建立对象 | `-parallel=8`（部分小规模用例为 `-parallel=2/4`） |

### 编解码配置

| 项目 | 配置 |
| --- | --- |
| 音频编码 | Opus，48000 Hz，2 声道，Payload Type 111 |
| 视频编码 | VP8，90000 Hz，Payload Type 96 |
| RTX | 关闭 |
| Simulcast / SVC | 未启用 |
| Header Extensions | 未使用 |
| SCTP / DataChannel | 未启用 |

---

## 二、控制面对象容量测试

测试工具：`examples/stress`（`streams` / `conference` / `fanout` 模式）。

### 2.1 测试条件

- 音视频码率：**未设置 / 未发送媒体**
- `streams` / `conference`：只创建控制面对象，**0 个 RTP 包**
- `streams` / `conference` 的 `WebRtcTransport.Connect()` 只传固定假指纹，**没有真实 ICE / DTLS / SRTP 握手**
- `fanout` 使用 `DirectTransport`，只给每个订阅者发送 **1 个音频 + 1 个视频 RTP 包** 验证转发：
  - 音频包：12B RTP 头 + 4B payload = 16B
  - 视频包：12B RTP 头 + 7B payload = 19B
  - 每个订阅者总计约 35B（一次性，不是持续码率）

### 2.2 Producer 路数测试（streams）

每个 Producer 交替为音频/视频，运行在同一个 WebRtcTransport 上。

| Producer 路数 | 音频 + 视频 | 耗时 | Worker RSS（增量） | Go 进程 RSS | Worker CPU |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 50,000 | 25,000 + 25,000 | 27.84s | 123.5 MB（+111.2 MB） | 200.7 MB | 4.69s |
| 100,000 | 50,000 + 50,000 | 55.95s | 233.7 MB（+221.5 MB） | 421.4 MB | 9.40s |

**解读：**

- 控制面可成功创建 **100,000 路 Producer 对象**，无失败。
- 按增量内存估算：Worker 约 **2.2 KB/路**，Go 父进程约 **4 KB/路**。
- 该结果代表**对象管理能力**，不代表 10 万路真实音视频流的转发能力。

### 2.3 多人会议对象组合（conference）

每个参与者各有 1 个 WebRtcTransport，发布 1 路音频 + 1 路视频，并消费其他所有人的音频 + 视频（全互联）。

| 参会人数 | Producer 数 | Consumer 流数（2×N×(N-1)） | 耗时 | Worker RSS | Go 进程 RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 200 | 19,800 | 1.73s | 159.5 MB | 72.0 MB |
| 200 | 400 | 79,600 | 5.76s | 589.3 MB | 255.2 MB |
| 300 | 600 | 179,400 | 7.68s | 1,306.2 MB | 538.8 MB |
| 500 | 1,000 | 499,000 | 17.60s | 3,588.1 MB | 1,518.9 MB |

**解读：**

- 控制面实测可创建 **500 人全互联会议对象组合**：500 个 WebRtcTransport、1,000 个 Producer、499,000 个 Consumer 对象。
- 该测试无真实媒体、无 ICE/DTLS/SRTP 握手，只证明 Worker 对象/内存管理能力。
- 500 人全互联时若每人 1.5 Mbps 视频 + 48 kbps 音频，仅出口带宽就约 **386 Gbps**，单机不现实；实际会议需 Simulcast/SVC、选择性订阅及多 Worker 扩展。

### 2.4 1 路推流 + 多路 DirectTransport 拉流对象（fanout）

| 订阅人数 | Consumer 流数（音频+视频） | 耗时 | Worker RSS | Go 进程 RSS | 单包转发验证 |
| ---: | ---: | ---: | ---: | ---: | --- |
| 5,000 | 10,000 | 1.15s | 159.0 MB | 58.7 MB | 音频 5000/5000，视频 5000/5000 |
| 10,000 | 20,000 | 2.33s | 318.5 MB | 105.4 MB | 音频 10000/10000，视频 10000/10000 |
| 50,000 | 100,000 | 6.03s | 1,545.6 MB | 480.9 MB | 音频 50000/50000，视频 50000/50000 |

> 该场景使用 DirectTransport，经控制通道向 Go 侧发 RTP 通知，且只发送 1 个音频包 + 1 个视频包，**不是持续码率转发**。

---

## 三、PlainTransport 持续媒体转发测试

测试工具：`examples/stress` 的 `media` 模式。

### 3.1 测试条件

- 拓扑：1 个 PlainTransport 推流端（音频 + 视频）+ N 个 PlainTransport 订阅端
- 传输：RTP over UDP loopback（127.0.0.1）
- **不包含 ICE / DTLS / SRTP 加密**
- 使用合成 RTP payload，按目标码率计算包大小：

```text
总包长 = bitrate / 8 / pps
payload = 总包长 - 12（RTP 头）
```

- 音频：48 kbps @ 50 pps，payload = 108B，总包长 = 120B
- 视频：1.5 Mbps @ 300 pps，payload = 613B，总包长 = 625B
- 接收端使用真实 UDP socket 统计收到的包数、字节数、丢包率
- 每路订阅配置约 1.55 Mbps

### 3.2 档位 A：音频 48 kbps @ 50pps，视频 1.5 Mbps @ 300pps（350pps/订阅者）

| 订阅人数 | 时长 | 发送包（音频/视频） | 接收验证 | 实测总出口 | 丢包 | Worker CPU |
| ---: | ---: | ---: | --- | ---: | ---: | ---: |
| 100 | 5s | 251 / 1501 | 音频 25100/25100，视频 150100/150100 | 160.33 Mbps | 0% | 2.69s / 5s |
| 150 | 5s | 250 / 1500 | 音频 37500/37500，视频 225000/225000 | 240.36 Mbps | 0% | 2.91s / 5s |
| 200 | 3s | 151 / 901 | 音频 29000/30200，视频 173386/180200 | 308.72 Mbps | 音频 3.97%，视频 3.78% | 2.08s / 3s |

补充：200 订阅者 5s 测试中，丢包约为音频 6.0%、视频 6.2%。

**结论：** 350pps/订阅者 的包率下：

- 150 个订阅者（约 240 Mbps、52,500 pps 转发）无丢包；
- 200 个订阅者（约 309 Mbps、70,000 pps 转发）开始出现 4%~6% 丢包；
- 该档位主要瓶颈是包率/事件循环处理能力，而非纯粹带宽。

### 3.3 档位 B：保持码率，降低包率（音频 20pps，视频 100pps，120pps/订阅者）

| 订阅人数 | 时长 | 接收验证 | 实测总出口 | 丢包 | Worker CPU | Go 进程 CPU |
| ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 200 | 3s | 音频 12000/12000，视频 60000/60000 | 313.31 Mbps | 0% | 1.35s / 3s | - |
| 500 | 3s | 音频 30000/30000，视频 150000/150000 | 783.27 Mbps | 0% | 2.17s / 3s | - |
| 1,000 | 3s | 音频 33000/60000，视频 162000/300000 | 846.44 Mbps（实际收到） | 音频 45%，视频 46% | 2.37s / 3s | 6.04s / 3s |

**结论：**

- 500 个 PlainTransport 订阅者、约 783 Mbps 总出口、约 60,000 pps，实测 0% 丢包；
- 1,000 个订阅者目标约 1.55 Gbps，开始大量丢包；
- PlainTransport 测试不包含 DTLS/SRTP 加密，因此不能等同于真实 WebRTC 加密媒体容量。

---

## 四、WebRtcTransport 真实 WebRTC 媒体测试

测试工具：`examples/webrtc-stress`（独立 module，依赖 `pion/webrtc v4`）。

### 4.1 测试条件

- 传输：`WebRtcTransport` 绑定同一个 `WebRtcServer`（UDP 127.0.0.1）
- 客户端：Pion WebRTC PeerConnection，真实 **ICE + DTLS + SRTP**
- 音频：Opus 48 kbps @ 50 pps（120B RTP 包）
- 视频：VP8 1.5 Mbps @ 300 pps（625B RTP 包，首包 keyframe）
- 每个流约 1.55 Mbps；每个订阅者拉取音频 + 视频共 2 路 Consumer/Track
- 持续 3 秒，测试结束统计实际 RTP 包数、丢包、实测进出带宽、Worker CPU 和 Pion 测试进程 CPU
- Pion 客户端和 Worker 运行在同一台 12 核机器上（客户端 CPU 会与 Worker 竞争调度）

### 4.2 多人音视频会议（全互联，WebRtcTransport）

每个参与者使用 2 个 WebRtcTransport（发送 + 接收）和 2 个 Pion PeerConnection；每人发布 1 路音频 + 1 路视频，并拉取其他所有人的音频 + 视频。

| 参会人数 | Transport | Producer | Consumer 流 / Track | 入口带宽 | 实测总出口 | 丢包 | Worker CPU（3s 内） | Pion CPU（3s 内） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 10 | 10 | 40 | 7.74 Mbps | 31.83 Mbps | 0% | 0.90s | 4.07s |
| 10 | 20 | 20 | 180 | 15.46 Mbps | 143.03 Mbps | 0% | 1.97s | 8.93s |
| 12 | 24 | 24 | 264 | 18.58 Mbps | 210.04 Mbps | 0% | 2.24s | 9.98s |
| 15 | 30 | 30 | 420 | 23.19 Mbps | 273.69 Mbps（实际收到） | 音频 18.25%，视频 18.00% | 2.59s | 12.25s |

**解读：**

- 当前环境下，真实 WebRTC 全互联会议在 **12 人 / 264 路 Consumer-Track / 约 210 Mbps 总出口** 时仍 0% 丢包；
- 到 **15 人 / 420 路 Track** 时开始出现约 18% 丢包，已超出当前单 Worker 处理能力；
- 这是“全互联、每人拉取其他所有人”的最坏场景；实际生产常用 Simulcast/SVC、选择性订阅、多 Worker 分区，可支撑更多人。

### 4.3 1 路音视频推流 + N 个 WebRtcTransport 拉流

1 个 Pion 发布者发布音频 + 视频，N 个订阅者各自创建独立 WebRtcTransport + Pion PeerConnection 拉取音频 + 视频。

| 订阅人数 | Transport | Consumer 流 / Track | 入口带宽 | 实测总出口 | 丢包 | Worker CPU（3s 内） | Pion CPU（3s 内） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 5 | 6 | 10 | 1.55 Mbps | 7.96 Mbps | 0% | 0.30s | 1.53s |
| 10 | 11 | 20 | 1.55 Mbps | 15.93 Mbps | 0% | 0.47s | 2.53s |
| 20 | 21 | 40 | 1.55 Mbps | 31.83 Mbps | 0% | 0.82s | 4.23s |
| 50 | 51 | 100 | 1.55 Mbps | 79.48 Mbps | 0% | 1.84s | 8.89s |
| 100 | 101 | 200 | 1.55 Mbps | 159.14 Mbps | 0% | 2.27s | 10.57s |
| 200 | 201 | 400 | 1.53 Mbps | 269.08 Mbps（实际收到） | 音频 14.57%，视频 14.54% | 3.09s | 15.01s |

**解读：**

- 1 路 48 kbps 音频 + 1.5 Mbps 视频推流，实测可支撑 **100 个 WebRtcTransport 订阅者（200 路 Consumer/Track，总出口约 159 Mbps）**，0% 丢包；
- 到 **200 个订阅者** 时出现约 14.5% 丢包，Worker CPU 在 3s 内消耗约 3.09s，基本达到单核事件循环上限；
- 测试包含真实 SRTP/DTLS/ICE 开销；由于 Pion 客户端与 Worker 同机运行，客户端 CPU 也会影响调度，生产环境将客户端分散到其他机器时结果可能有所变化。

### 4.4 2 Worker WebRtcTransport：1 路音视频推流 → 2 个 Worker 分载拉流

测试拓扑：

```text
Worker A: WebRtcTransport + Pion 发布者（音频+视频）
              │
              │ Router.PipeToRouter(KeepID=true, EnableSrtp=true)
              ▼
Worker B: PipeProducer（音频+视频）

N 个 WebRtcTransport + Pion 订阅者平均分配到 Worker A 和 Worker B：
- Worker A 的一半订阅者直接消费本 Worker 的 Producer
- Worker B 的一半订阅者消费 PipeTransport 送来的 PipeProducer
```

测试条件：真实 ICE/DTLS/SRTP；音频 Opus 48 kbps @ 50pps；视频 VP8 1.5 Mbps @ 300pps；每个订阅者拉取音频+视频（2 路 Track）；持续 3 秒；两个 Worker 与 Pion 测试进程同机。

| 总订阅人数（2 Worker 分载） | WebRtcTransport + 2 PipeTransport | Consumer 流 / Track | 入口带宽 | 实测总出口 | 丢包 | Worker A CPU（3s） | Worker B CPU（3s） | Pion CPU（3s） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100（50+50） | 103 | 200 | 1.54 Mbps | 158.07 Mbps | 0% | 2.05s | 2.02s | 17.51s |
| 200（100+100） | 203 | 400 | 1.52 Mbps | 313.49 Mbps | 0% | 2.38s | 2.29s | 19.60s |
| 300（150+150） | 303 | 600 | 1.54 Mbps | 473.78 Mbps | 0% | 2.85s | 2.69s | 22.35s |
| 400（200+200） | 403 | 800 | 1.53 Mbps | 583.80 Mbps（实际收到） | 音频 7.947%，视频 7.379% | 3.65s | 3.40s | 28.29s |

内存：

| 总订阅人数 | Worker A RSS（增量） | Worker B RSS（增量） | 测试进程 RSS |
| ---: | ---: | ---: | ---: |
| 100 | 21.0 MB（+8.7 MB） | 21.2 MB（+8.6 MB） | 73.7 MB |
| 200 | 28.1 MB（+15.9 MB） | 28.1 MB（+15.5 MB） | 125.5 MB |
| 300 | 35.0 MB（+22.9 MB） | 34.8 MB（+22.4 MB） | 177.8 MB |
| 400 | 41.4 MB（+29.1 MB） | 41.4 MB（+29.1 MB） | 229.4 MB |

**解读：**

- 1 路音视频推流经 PipeTransport 分发，**2 个 Worker 合计实测可稳定支撑 300 个 WebRtcTransport 订阅者（600 路 Consumer/Track，约 473.78 Mbps 总出口）**，0% 丢包；
- 400 个订阅者（800 路 Track，目标约 620 Mbps）时出现约 7.4%~7.9% 丢包；
- 相比单 Worker 的 100 订阅者上限，双 Worker 分载把可稳定承载订阅者提升到约 3 倍，接近两个 Worker 各承担约 150 个订阅者的能力。

### 4.5 2 Worker WebRtcTransport：多个 Producer 在 Worker A，拉流分布在 2 个 Worker

测试拓扑：

```text
Worker A: P 个 WebRtcTransport + Pion 发布者（每个发布音频+视频）
              │
              │ PipeToRouter(KeepID=true, EnableSrtp=true)，
              │ P 组音视频流复用同一对 PipeTransport
              ▼
Worker B: P 组 PipeProducer（音频+视频）

N 个 WebRtcTransport + Pion 订阅者平均分配在 Worker A / Worker B：
每个订阅者消费全部 P 个发布者的音频+视频（共 2P 路 Track）
```

本次实测取 P=4（4 个发布者 = 4 路音频 + 4 路视频，共 8 路原始流）；每个订阅者拉取 8 路 Track；音频 48 kbps @ 50pps，视频 1.5 Mbps @ 300pps；持续 3 秒。

| 总订阅人数（2 Worker 分载） | Producer 数（Worker A） | Consumer 流 / Track | 总入口带宽 | 实测总出口 | 丢包 | Worker A CPU（3s） | Worker B CPU（3s） | Pion CPU（3s） |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 25 | 8 | 200 | 6.17 Mbps | 158.66 Mbps | 0% | 1.96s | 1.81s | 15.11s |
| 50 | 8 | 400 | 6.16 Mbps | 316.45 Mbps | 0% | 2.13s | 2.08s | 16.67s |
| 75 | 8 | 600 | 6.18 Mbps | 476.63 Mbps | 0% | 2.11s | 2.02s | 16.95s |
| 100 | 8 | 800 | 6.18 Mbps | 622.05 Mbps（实际收到） | 音频 1.827%，视频 2.011% | 2.72s | 2.62s | 21.73s |

内存：

| 总订阅人数 | Worker A RSS（增量） | Worker B RSS（增量） | 测试进程 RSS |
| ---: | ---: | ---: | ---: |
| 25 | 16.9 MB（+4.6 MB） | 16.6 MB（+3.8 MB） | 56.0 MB |
| 50 | 19.2 MB（+6.8 MB） | 18.4 MB（+6.2 MB） | 75.8 MB |
| 75 | 21.6 MB（+9.2 MB） | 20.9 MB（+8.4 MB） | 96.4 MB |
| 100 | 23.7 MB（+11.2 MB） | 23.2 MB（+11.0 MB） | 116.4 MB |

**解读：**

- 4 个音视频发布者全部在 Worker A，通过同一对 PipeTransport（SRTP）把 8 路流送到 Worker B；订阅者分布在两个 Worker；
- 实测 **75 个订阅者（每个拉取 8 路 Track，共 600 路 Track，总出口约 476.63 Mbps）** 时 0% 丢包；
- 100 个订阅者（800 路 Track，目标约 620 Mbps）时开始出现约 1.8%~2.0% 丢包；
- 对比 4.4 节单发布者场景，在相同总出口带宽约 476 Mbps 下，多发布者场景因为每个订阅者需要处理 8 路 Track、且 PipeTransport 承载 4 组音视频复用流，Pion/Worker 的总处理开销略高。

---

## 五、多 Worker PipeTransport 跨 Worker 压测

测试工具：`examples/stress` 的 `pipe-fanout` / `pipe-bidir` 模式，使用 **2 个独立 `mediasoup-worker` 进程**。

### 5.1 测试条件

- 跨 Worker 通过 `Router.PipeToRouter()` 创建 PipeTransport 对
- `KeepID=true`（不同 Worker 间 Producer ID 可复用）
- `EnableSrtp=true`，跨 Worker PipeTransport 使用 SRTP 加密
- 源端/订阅端使用 PlainTransport UDP（127.0.0.1 环回）
- 音频：Opus 48 kbps @ 50 pps，120B/包
- 视频：VP8 1.5 Mbps @ 300 pps，625B/包，视频首包 keyframe
- 每个 Worker 日志级别 `error`，两个 Worker 与测试进程在同一台 12 核 / 31 GiB 主机
- 每轮持续 3 秒，统计实际 RTP 包数、丢包、进出口带宽、两个 Worker 的 CPU/RSS

### 5.2 场景一：Worker A 推流 → PipeTransport(SRTP) → Worker B 多订阅者拉流

拓扑：

```text
Worker A: PlainTransport 推流端（音频 + 视频）
              │
              │ Router.PipeToRouter(KeepID=true, EnableSrtp=true)
              ▼
Worker B: Router B 上生成跨 Worker 的 PipeProducer（音频 + 视频）
              │
              └── N 个 PlainTransport 订阅者，各自拉取音频 + 视频
```

| 订阅人数（Worker B） | Consumer 流数 | 发送包（音频/视频） | 接收验证（音频/视频） | 入口带宽 | 实测总出口 | 丢包 | Worker A CPU（3s） | Worker B CPU（3s） |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 100 | 200 | 151 / 901 | 15100/15100，90100/90100 | 1.55 Mbps | 160.44 Mbps | 0% | 0.12s | 1.66s |
| 150 | 300 | 151 / 901 | 22650/22650，135150/135150 | 1.55 Mbps | 240.65 Mbps | 0% | 0.10s | 1.82s |
| 200 | 400 | 151 / 901 | 27000/30200，161604/180200 | 1.55 Mbps | 287.74 Mbps（实际收到） | 音频 10.596%，视频 10.320% | 0.10s | 2.09s |

内存与测试进程 CPU：

| 订阅人数 | Worker A RSS（增量） | Worker B RSS（增量） | 测试进程 RSS | 测试进程 CPU（3s 内） |
| ---: | ---: | ---: | ---: | ---: |
| 100 | 13.5 MB（+1.0 MB） | 16.6 MB（+4.0 MB） | 13.9 MB | 3.66s |
| 150 | 13.7 MB（+1.0 MB） | 18.0 MB（+5.6 MB） | 14.5 MB | 3.96s |
| 200 | 13.4 MB（+1.0 MB） | 19.5 MB（+7.1 MB） | 15.3 MB | 4.53s |

**解读：**

- 2 个 Worker + SRTP PipeTransport 下，Worker B 支撑 **150 个订阅者（300 路 Consumer，约 240.65 Mbps 实际出口）** 时仍 0% 丢包；
- 200 个订阅者（目标约 309 Mbps）时开始出现约 10% 丢包，瓶颈在 Worker B 的扇出转发/进程事件循环；
- Worker A 只负责接收 1 路推流并加密送入 PipeTransport，CPU 很低（0.10~0.12s/3s）；
- 该场景验证了**跨 Worker 单向媒体转发 + 多订阅者扇出**的 PipeTransport 能力。

### 5.3 场景二：两个 Worker 双向 PipeTransport 多路音视频互通

拓扑：

```text
Worker A: K 个音频+视频源 → Router A ─┐
                                      ├── PipeTransport(SRTP) 双向 ──┐
Worker B: K 个音频+视频源 → Router B ─┘                               │
                                                                      ▼
Worker A / B 各自用 PlainTransport 订阅对端通过 PipeTransport 送来的 K 路音视频
```

测试中每个方向有 K 组音视频流（每组 = 1 音频 + 1 视频），双方向同时发送。

| 每组每 Worker 流对数 K | Producer 数 | Consumer 流数 | 发送包（音频/视频） | 接收验证（音频/视频） | 总入口带宽 | 实测总出口 | 丢包 | Worker A CPU（3s） | Worker B CPU（3s） |
| ---: | ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 10 | 40（20 音 + 20 视） | 40 | 3013 / 18015 | 3013/3013，18015/18015 | 30.98 Mbps | 32.06 Mbps | 0% | 1.00s | 1.01s |
| 20 | 80（40 音 + 40 视） | 80 | 6030 / 36022 | 6030/6030，36022/36022 | 61.93 Mbps | 64.11 Mbps | 0% | 1.82s | 1.85s |
| 50 | 200（100 音 + 100 视） | 200 | 15099 / 90081 | 14176/15099，84744/90081 | 154.87 Mbps | 150.80 Mbps（实际收到） | 音频 6.113%，视频 5.925% | 2.21s | 2.21s |

内存与测试进程 CPU：

| K | Worker A RSS（增量） | Worker B RSS（增量） | 测试进程 RSS | 测试进程 CPU（3s 内） |
| ---: | ---: | ---: | ---: | ---: |
| 10 | 14.6 MB（+2.1 MB） | 14.4 MB（+2.1 MB） | 13.4 MB | 2.74s |
| 20 | 15.4 MB（+3.1 MB） | 15.4 MB（+2.9 MB） | 14.0 MB | 4.69s |
| 50 | 18.4 MB（+6.1 MB） | 18.5 MB（+6.0 MB） | 16.6 MB | 5.63s |

**解读：**

- 双向同时发送时，两个 Worker 对称承载；K=20（每 Worker 20 组音频+视频，双向共 80 个 Producer/Consumer，实测总出口约 64.11 Mbps）0% 丢包；
- K=50 时单方向约 77 Mbps、双向总入口约 155 Mbps，出现约 6% 丢包，已超过当前双 Worker 在本机环回下的稳定转发能力；
- 该场景验证了**跨 Worker 双向共享同一对 PipeTransport、双向 SRTP 加密与多路复用**的能力。

---

## 六、测试结论汇总

| 测试类型 | 测试内容 | 实测结果 |
| --- | --- | --- |
| 控制面对象 | Producer 路数 | 成功创建 100,000 路 Producer 对象 |
| 控制面对象 | 全互联会议对象组合 | 成功创建 500 人 / 499,000 Consumer 对象 |
| 控制面对象 | DirectTransport 拉流对象 | 成功创建 50,000 订阅者 / 100,000 Consumer 对象 |
| PlainTransport 持续媒体 | 1 路推流 + 多订阅（低包率档） | 500 订阅者≈783 Mbps 0% 丢包；1,000 订阅者开始大量丢包 |
| PlainTransport 持续媒体 | 1 路推流 + 多订阅（高包率档） | 150 订阅者≈240 Mbps 0% 丢包；200 订阅者出现 4%~6% 丢包 |
| WebRtcTransport 真实 WebRTC | 多人全互联会议 | 12 人 / 264 Track / 210 Mbps 0% 丢包；15 人出现约 18% 丢包 |
| WebRtcTransport 真实 WebRTC | 1 路推流 + 多拉流 | 100 订阅者 / 200 Track / 159 Mbps 0% 丢包；200 订阅者出现约 14.5% 丢包 |
| 2 Worker WebRtcTransport | 1 路推流 → 2 Worker 分载拉流 | 300 订阅者 / 600 Track / 473.78 Mbps 0% 丢包；400 订阅者出现约 7.4%~7.9% 丢包 |
| 2 Worker WebRtcTransport | 4 路发布者在 Worker A，订阅者分布在 2 Worker | 75 订阅者 / 600 Track / 476.63 Mbps 0% 丢包；100 订阅者出现约 1.8%~2.0% 丢包 |
| 2 Worker PipeTransport(SRTP) | 单向：Worker A 推流 → Worker B 多订阅者 | 150 订阅者 / 300 Consumer / 240.65 Mbps 0% 丢包；200 订阅者约 10% 丢包 |
| 2 Worker PipeTransport(SRTP) | 双向：每 Worker 多路音视频互通 | K=20（双向共 80 路对象，约 64.11 Mbps）0% 丢包；K=50（双向入口约 155 Mbps）约 6% 丢包 |

### 结论与注意事项

1. **控制面数字（100k Producer / 499k Consumer）只代表对象容量**，测试中没有持续媒体流量。
2. **PlainTransport 数字不包含 DTLS/SRTP/ICE 加密开销**，属于未加密 RTP UDP 转发的参考上限。
3. **WebRtcTransport 数字包含真实 ICE/DTLS/SRTP**，更接近真实 WebRTC 媒体路径，但仍受限于：
   - 单机环回测试；
   - Pion 客户端和 Worker 共用同一台机器；
   - 使用合成 RTP payload，而非真实编码器码流；
   - 全互联会议为最坏场景，生产环境通常采用 Simulcast/SVC、选择性订阅；
   - 未测试 TURN/复杂网络/NAT/大量重传/丢包恢复。
4. **容量规划建议**：以上数字仅代表当前 12 核 / 31 GiB 机器的实测结果；实际部署必须根据目标机器 CPU、网卡带宽、SRTP 开销、编码码率、包率、Simulcast 层数及是否全互联重新压测。

---

## 七、复现命令

### 控制面 & PlainTransport 压测

```bash
# 所有控制面 + PlainTransport 场景（默认参数）
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress

# 100,000 Producer 路数
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
  -mode=streams -streams=100000

# 500 人全互联会议对象
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
  -mode=conference -conference=500

# PlainTransport 真实持续码率
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
  -mode=media -media-subscribers=500 \
  -audio-bitrate=48000 -video-bitrate=1500000 \
  -audio-pps=20 -video-pps=100 -duration=3s

# 2 Worker PipeTransport 单向 fanout
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
  -mode=pipe-fanout -pipe-subscribers=150 -duration=3s -pipe-srtp=true

# 2 Worker PipeTransport 双向多路音视频
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples/stress \
  -mode=pipe-bidir -pipe-bidir-streams=20 -duration=3s -pipe-srtp=true
```

### WebRtcTransport + Pion 真实 WebRTC 压测

```bash
cd examples/webrtc-stress

# 多人音视频会议
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run . \
  -mode=conference -conference-participants=12 -duration=3s

# 1 路音视频推流 + 多个 WebRtcTransport 拉流
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run . \
  -mode=fanout -subscribers=100 -duration=3s

# 2 Worker：1 路推流 -> Worker B PipeTransport -> 2 个 Worker 分载拉流
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run . \
  -mode=two-worker-fanout -two-worker-subscribers=300 -duration=3s

# 2 Worker：4 路推流全部在 Worker A，订阅者分布在 2 个 Worker
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run . \
  -mode=two-worker-multipub -two-worker-publishers=4 -two-worker-subscribers=75 -duration=3s
```

`examples/stress` 和 `examples/webrtc-stress` 每次运行都会先输出 `conditions:` 行，明确标注 codec、码率、包率、传输方式和限制。
