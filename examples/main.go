package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"time"

	"github.com/moyozi/mediasoup"
	monitor "github.com/moyozi/mediasoup/examples/internal/monitor"
)

const (
	exampleAudioSSRC  uint32 = 0x11112222
	exampleVideoSSRC  uint32 = 0x33334444
	exampleDirectSSRC uint32 = 0x55556666
	examplePlainSSRC  uint32 = 0x77778888
)

// scenario 持有需要跨步骤共享的对象。每个 step 都同时充当自检：
// 调用真实 mediasoup-worker，检查返回值、状态、Dump/Stats 和事件。
type scenario struct {
	worker  mediasoup.Worker
	server  mediasoup.WebRtcServer
	router  mediasoup.Router
	routerB mediasoup.Router

	transport     mediasoup.WebRtcTransport
	audioProducer mediasoup.Producer
	videoProducer mediasoup.Producer
	consumer      mediasoup.Consumer
	dataProducer  mediasoup.DataProducer
	dataConsumer  mediasoup.DataConsumer

	workerNewServer    atomic.Int32
	workerNewRouter    atomic.Int32
	routerNewTransport atomic.Int32
	routerNewObserver  atomic.Int32
}

func main() {
	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		fmt.Fprintln(os.Stderr, "MEDIASOUP_WORKER_BIN is required, for example:")
		fmt.Fprintln(os.Stderr, "  MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go run ./examples")
		os.Exit(1)
	}

	// 包自身的 init 把 slog 默认级别设为了 Debug（会打印每一次请求），
	// 示例里覆盖为 Info 让输出保持可读；worker 日志仍会通过 slog 输出。
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	})))

	if err := run(); err != nil {
		slog.Error("example failed", "error", err)
		os.Exit(1)
	}
	slog.Info("all example scenarios passed")
}

func run() (err error) {
	defer func() {
		if r := recover(); r != nil {
			if e, ok := r.(error); ok {
				err = e
			} else {
				err = fmt.Errorf("%v", r)
			}
		}
	}()

	collector := monitor.New()
	worker := mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel: new(mediasoup.Warn),
		LogTags:  mediasoup.DefaultLogTags(),
		AppData:  mediasoup.WorkerAppData{"example": "feature-tour"},
		Metrics:  collector.Hooks(),
	})
	if worker == nil {
		return fmt.Errorf(
			"failed to start mediasoup-worker (check MEDIASOUP_WORKER_BIN=%q)",
			os.Getenv("MEDIASOUP_WORKER_BIN"),
		)
	}
	defer worker.Close()

	s := &scenario{worker: worker}
	steps := []struct {
		name string
		fn   func()
	}{
		{"worker basics", s.workerBasics},
		{"router basics", s.routerBasics},
		{"WebRtcServer + WebRtcTransport", s.webRtcServerAndTransport},
		{"Producer / Consumer", s.producerConsumer},
		{"SCTP DataProducer / DataConsumer", s.dataChannel},
		{"DirectTransport (RTP send + RTCP)", s.directTransport},
		{"PlainTransport (comedia UDP + RTP)", s.plainTransport},
		{"PipeTransport + PipeToRouter", s.pipeTransport},
		{"RTP observers", s.rtpObservers},
		{"close propagation and events", s.lifecycle},
	}

	for _, step := range steps {
		slog.Info("scenario start", "name", step.name)
		step.fn()
		slog.Info("scenario passed", "name", step.name)
	}

	snapshot := collector.Snapshot()
	must(snapshot.RPCRequests > 0, "metrics recorded no RPC requests")
	must(snapshot.RPCErrors == 0, "metrics recorded %d unexpected RPC errors", snapshot.RPCErrors)
	must(snapshot.RPCTimeouts == 0, "metrics recorded %d timeouts", snapshot.RPCTimeouts)
	must(snapshot.NotifyCount > 0, "metrics recorded no notifications")
	must(snapshot.Messages["response"] > 0, "metrics recorded no response frames: %v", snapshot.Messages)
	must(snapshot.MessageBytes > 0, "metrics recorded no received bytes")
	must(snapshot.Worker.Started == 1, "worker started metric = %d, want 1", snapshot.Worker.Started)
	must(snapshot.Worker.Closed == 1, "worker closed metric = %d, want 1", snapshot.Worker.Closed)
	must(snapshot.Worker.Died == 0, "worker died metric = %d, want 0", snapshot.Worker.Died)
	must(snapshot.Worker.Active == 0, "worker active metric = %d, want 0", snapshot.Worker.Active)
	slog.Info("metrics summary",
		"rpcRequests", snapshot.RPCRequests,
		"rpcErrors", snapshot.RPCErrors,
		"methods", len(snapshot.Methods),
		"notifications", snapshot.NotifyCount,
		"messages", snapshot.Messages,
		"messageBytes", snapshot.MessageBytes,
		"workerStarted", snapshot.Worker.Started,
		"workerClosed", snapshot.Worker.Closed,
	)

	return nil
}

func (s *scenario) workerBasics() {
	w := s.worker
	must(w.Pid() > 0, "worker pid = %d, want > 0", w.Pid())
	must(!w.Closed(), "worker should not be closed")
	must(!w.Died(), "worker should not be dead")
	must(!w.SubprocessClosed(), "worker subprocess should not be closed yet")
	must(w.AppData()["example"] == "feature-tour", "worker AppData = %v", w.AppData())
	must(w.Observer() != nil, "worker observer is nil")

	w.Observer().On("newwebrtcserver", func(mediasoup.WorkerObserverEvents) {
		s.workerNewServer.Add(1)
	})
	w.Observer().On("newrouter", func(mediasoup.WorkerObserverEvents) {
		s.workerNewRouter.Add(1)
	})

	w.SetAppData(mediasoup.WorkerAppData{"example": "feature-tour-updated"})
	must(w.AppData()["example"] == "feature-tour-updated", "worker SetAppData did not update")

	dump, err := w.Dump()
	mustErr(err, "worker.Dump")
	must(dump != nil && dump.PID == uint32(w.Pid()), "worker Dump PID = %v, pid = %d", dump, w.Pid())

	usage, err := w.GetResourceUsage()
	mustErr(err, "worker.GetResourceUsage")
	must(usage != nil, "worker GetResourceUsage returned nil")

	mustErr(w.UpdateSettings(&mediasoup.WorkerUpdateableSettings{
		LogLevel: string(mediasoup.Warn),
		LogTags:  []string{string(mediasoup.Info), string(mediasoup.Message)},
	}), "worker.UpdateSettings")
}

func (s *scenario) routerBasics() {
	router, err := s.worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: exampleMediaCodecs(),
		AppData:     mediasoup.RouterAppData{"name": "router-a"},
	})
	mustErr(err, "CreateRouter(router-a)")
	s.router = router

	must(router.Id() != "", "router Id is empty")
	must(!router.Closed(), "router should not be closed")
	must(router.AppData()["name"] == "router-a", "router AppData = %v", router.AppData())
	must(router.Observer() != nil, "router observer is nil")

	router.SetAppData(mediasoup.RouterAppData{"name": "router-a-updated"})
	must(router.AppData()["name"] == "router-a-updated", "router SetAppData did not update")

	caps := router.RtpCapabilities()
	must(caps != nil && len(caps.Codecs) >= 2, "router RtpCapabilities = %+v", caps)

	dump, err := router.Dump(context.Background())
	mustErr(err, "router.Dump")
	must(dump != nil && dump.ID == router.Id(), "router Dump = %+v", dump)
	must(len(dump.TransportIDs) == 0, "fresh router Dump should have no transports: %v", dump.TransportIDs)

	// UpdateMediaCodecs 与官方一致，只更新 SDK 侧能力并校验输入。
	mustErr(router.UpdateMediaCodecs(exampleMediaCodecs()), "router.UpdateMediaCodecs")
	must(len(router.RtpCapabilities().Codecs) >= 2, "UpdateMediaCodecs dropped codecs")

	router.Observer().On("newtransport", func(mediasoup.RouterObserverEvents) {
		s.routerNewTransport.Add(1)
	})
	router.Observer().On("newrtpobserver", func(mediasoup.RouterObserverEvents) {
		s.routerNewObserver.Add(1)
	})

	routerB, err := s.worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: exampleMediaCodecs(),
		AppData:     mediasoup.RouterAppData{"name": "router-b"},
	})
	mustErr(err, "CreateRouter(router-b)")
	s.routerB = routerB
	must(routerB.Id() != router.Id(), "two routers got the same id")
	must(s.workerNewRouter.Load() == 2, "worker newrouter events = %d, want 2", s.workerNewRouter.Load())
}

func (s *scenario) webRtcServerAndTransport() {
	server, err := s.worker.CreateWebRtcServer(&mediasoup.WebRtcServerOption{
		ListenInfos: []*mediasoup.TransportListenInfo{{
			Protocol:         mediasoup.UDPTransportProtocol,
			IP:               "127.0.0.1",
			AnnouncedAddress: new("127.0.0.1"),
			Port:             new(uint16(0)),
		}},
		AppData: mediasoup.WebRtcServerAppData{"name": "server-a"},
	})
	mustErr(err, "CreateWebRtcServer")
	s.server = server

	must(server.Id() != "", "webRtcServer Id is empty")
	must(!server.Closed(), "webRtcServer should not be closed")
	must(server.AppData()["name"] == "server-a", "webRtcServer AppData = %v", server.AppData())
	server.SetAppData(mediasoup.WebRtcServerAppData{"name": "server-a-updated"})
	must(server.AppData()["name"] == "server-a-updated", "webRtcServer SetAppData did not update")
	must(server.Observer() != nil, "webRtcServer observer is nil")
	must(s.workerNewServer.Load() == 1, "worker newwebrtcserver events = %d, want 1", s.workerNewServer.Load())

	serverDump, err := server.Dump()
	mustErr(err, "webRtcServer.Dump")
	must(serverDump.ID == server.Id(), "webRtcServer Dump ID = %q, want %q", serverDump.ID, server.Id())
	must(len(serverDump.UDPSockets) > 0, "webRtcServer Dump has no UDP sockets")

	transport, err := s.router.CreateWebRtcTransport(&mediasoup.WebRtcTransportOptions{
		EnableUdp:             new(true),
		EnableTcp:             new(false),
		EnableSctp:            new(true),
		AppData:               mediasoup.AppData{"name": "transport-webrtc"},
		WebRtcTransportListen: &mediasoup.WebRtcTransportListen{WebRtcServer: server},
	})
	mustErr(err, "CreateWebRtcTransport(via WebRtcServer)")
	s.transport = transport

	must(transport.ID() != "", "transport ID is empty")
	must(transport.Type() == "webrtc", "transport Type = %q", transport.Type())
	must(!transport.Closed(), "transport should not be closed")
	must(transport.AppData()["name"] == "transport-webrtc", "transport AppData = %v", transport.AppData())
	transport.SetAppData(mediasoup.TransportAppData{"name": "transport-webrtc-updated"})
	must(transport.AppData()["name"] == "transport-webrtc-updated", "transport SetAppData did not update")
	must(s.routerNewTransport.Load() >= 1, "router newtransport events = %d, want >= 1", s.routerNewTransport.Load())

	must(transport.IceRole() == "controlled", "IceRole = %q, want controlled", transport.IceRole())
	iceParams := transport.IceParameters()
	must(iceParams.UsernameFragment != "" && iceParams.Password != "", "IceParameters = %+v", iceParams)
	must(len(transport.IceCandidates()) > 0, "IceCandidates is empty")
	must(transport.IceState() != "", "IceState is empty")
	dtlsParams := transport.DtlsParameters()
	must(len(dtlsParams.Fingerprints) > 0, "DtlsParameters fingerprints is empty")
	must(transport.DtlsState() != "", "DtlsState is empty")
	must(transport.SctpParameters() != nil, "SctpParameters is nil")
	must(transport.SctpState() != nil, "SctpState is nil")

	mustErr(transport.SetMaxIncomingBitrate(1_000_000), "SetMaxIncomingBitrate")
	mustErr(transport.SetMaxOutgoingBitrate(2_000_000), "SetMaxOutgoingBitrate")
	mustErr(transport.SetMinOutgoingBitrate(500_000), "SetMinOutgoingBitrate")
	mustErr(transport.EnableTraceEvent([]mediasoup.TransportTraceEventType{
		mediasoup.ProbationTransportTraceEventType,
		mediasoup.BWETransportTraceEventType,
	}), "transport.EnableTraceEvent")

	mustErr(transport.Connect(mediasoup.DtlsParameters{
		Role: new(mediasoup.ClientDtlsRole),
		Fingerprints: []mediasoup.DtlsFingerprint{{
			Algorithm: mediasoup.SHA256FingerprintAlgorithm,
			Value:     "AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99",
		}},
	}), "WebRtcTransport.Connect")
	role := transport.DtlsParameters().Role
	must(role != nil && *role != "", "DtlsParameters.Role is empty after Connect")

	oldIce := transport.IceParameters()
	newIce, err := transport.RestartIce()
	mustErr(err, "WebRtcTransport.RestartIce")
	must(newIce.UsernameFragment != "" && newIce.Password != "", "new IceParameters = %+v", newIce)
	must(newIce.UsernameFragment != oldIce.UsernameFragment ||
		newIce.Password != oldIce.Password, "RestartIce returned the same credentials")
	must(transport.IceParameters().UsernameFragment == newIce.UsernameFragment,
		"RestartIce did not update transport ICE parameters")

	transportDump, err := transport.Dump()
	mustErr(err, "WebRtcTransport.Dump")
	must(transportDump.ID == transport.ID(), "WebRtcTransport Dump ID = %q", transportDump.ID)
	stats, err := transport.GetStats()
	mustErr(err, "WebRtcTransport.GetStats")
	_, isTransportStats := firstStatOf[mediasoup.TransportStats](stats)
	must(isTransportStats, "WebRtcTransport stats = %+v", stats)

	serverDump, err = server.Dump()
	mustErr(err, "webRtcServer.Dump(after transport)")
	must(containsString(serverDump.WebRtcTransportIDs, transport.ID()),
		"webRtcServer Dump transports = %v, want %q", serverDump.WebRtcTransportIDs, transport.ID())
	must(len(serverDump.LocalIceUsernameFragments) > 0, "webRtcServer Dump has no ICE fragments")
}

func (s *scenario) producerConsumer() {
	audio, err := s.transport.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: exampleAudioRtpParameters(exampleAudioSSRC),
		AppData:       mediasoup.ProducerAppData{"track": "audio"},
	})
	mustErr(err, "Produce(audio)")
	s.audioProducer = audio

	must(audio.ID() != "", "audio producer ID is empty")
	must(audio.Kind() == mediasoup.AudioMediaKind, "audio producer Kind = %q", audio.Kind())
	must(audio.Type() == mediasoup.SimpleProducerType, "audio producer Type = %q", audio.Type())
	must(!audio.Closed() && !audio.Paused(), "audio producer state closed=%v paused=%v", audio.Closed(), audio.Paused())
	must(len(audio.RTPParameters().Codecs) > 0, "audio producer RTPParameters is empty")
	must(len(audio.ConsumableRTPParameters().Codecs) > 0, "audio producer ConsumableRTPParameters is empty")
	must(audio.AppData()["track"] == "audio", "audio producer AppData = %v", audio.AppData())
	audio.SetAppData(mediasoup.AppData{"track": "audio-updated"})
	must(audio.AppData()["track"] == "audio-updated", "audio producer SetAppData did not update")
	must(audio.Observer() != nil, "audio producer observer is nil")

	var producerPauses, producerResumes atomic.Int32
	audio.Observer().On("pause", func(mediasoup.ProducerObserverEvents) { producerPauses.Add(1) })
	audio.Observer().On("resume", func(mediasoup.ProducerObserverEvents) { producerResumes.Add(1) })
	mustErr(audio.Pause(), "audio producer Pause")
	must(audio.Paused(), "audio producer should be paused")
	must(producerPauses.Load() == 1, "producer pause events = %d, want 1", producerPauses.Load())
	mustErr(audio.Resume(), "audio producer Resume")
	must(!audio.Paused(), "audio producer should be resumed")
	must(producerResumes.Load() == 1, "producer resume events = %d, want 1", producerResumes.Load())

	mustErr(audio.EnableTraceEvent([]mediasoup.ProducerTraceEventType{
		mediasoup.RTPProducerTraceEventType,
		mediasoup.KeyframeProducerTraceEventType,
		mediasoup.NackProducerTraceEventType,
		mediasoup.PliProducerTraceEventType,
		mediasoup.FirProducerTraceEventType,
	}), "producer.EnableTraceEvent")
	producerDump, err := audio.Dump()
	mustErr(err, "producer.Dump")
	must(producerDump.ID == audio.ID(), "producer Dump ID = %q", producerDump.ID)
	_, err = audio.GetStats()
	mustErr(err, "producer.GetStats")

	video, err := s.transport.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.VideoMediaKind,
		RTPParameters: exampleVideoRtpParameters(exampleVideoSSRC),
		AppData:       mediasoup.ProducerAppData{"track": "video"},
	})
	mustErr(err, "Produce(video)")
	s.videoProducer = video
	must(video.Kind() == mediasoup.VideoMediaKind, "video producer Kind = %q", video.Kind())
	must(video.Type() == mediasoup.SimpleProducerType, "video producer Type = %q", video.Type())

	caps := &mediasoup.RtpCapabilities{Codecs: []*mediasoup.RtpCodecCapability{{
		Kind:      mediasoup.AudioMediaKind,
		MimeType:  "audio/opus",
		ClockRate: 48000,
		Channels:  new(byte(2)),
	}}}
	must(s.router.CanConsume(audio.ID(), caps), "router.CanConsume(audio) = false")
	must(!s.router.CanConsume("does-not-exist", caps), "router.CanConsume(unknown) = true")

	consumer, err := s.transport.Consume(&mediasoup.ConsumerOptions{
		ProducerID:      audio.ID(),
		RTPCapabilities: *caps,
		Paused:          new(true),
		AppData:         mediasoup.AppData{"role": "audio-consumer"},
	})
	mustErr(err, "Consume(audio)")
	s.consumer = consumer

	must(consumer.ID() != "", "consumer ID is empty")
	must(consumer.ProducerID() == audio.ID(), "consumer ProducerID = %q", consumer.ProducerID())
	must(consumer.Kind() == mediasoup.AudioMediaKind, "consumer Kind = %q", consumer.Kind())
	must(consumer.Type() == mediasoup.SimpleConsumerType, "consumer Type = %q", consumer.Type())
	must(consumer.Paused(), "new consumer should be paused")
	must(consumer.Priority() == 1, "consumer Priority = %d, want 1", consumer.Priority())
	must(len(consumer.RTPParameters().Codecs) > 0, "consumer RTPParameters is empty")
	must(consumer.AppData()["role"] == "audio-consumer", "consumer AppData = %v", consumer.AppData())
	consumer.SetAppData(mediasoup.AppData{"role": "audio-consumer-updated"})
	must(consumer.AppData()["role"] == "audio-consumer-updated", "consumer SetAppData did not update")

	var consumerPauses, consumerResumes atomic.Int32
	consumer.Observer().On("pause", func(mediasoup.ConsumerObserverEvents) { consumerPauses.Add(1) })
	consumer.Observer().On("resume", func(mediasoup.ConsumerObserverEvents) { consumerResumes.Add(1) })
	mustErr(consumer.Resume(), "consumer.Resume")
	must(!consumer.Paused(), "consumer should be resumed")
	must(consumerResumes.Load() == 1, "consumer resume events = %d, want 1", consumerResumes.Load())
	mustErr(consumer.Pause(), "consumer.Pause")
	must(consumer.Paused(), "consumer should be paused")
	must(consumerPauses.Load() == 1, "consumer pause events = %d, want 1", consumerPauses.Load())
	mustErr(consumer.Resume(), "consumer.Resume(second)")
	must(consumerResumes.Load() == 2, "consumer resume events = %d, want 2", consumerResumes.Load())

	mustErr(consumer.SetPriority(2), "consumer.SetPriority")
	must(consumer.Priority() == 2, "consumer Priority = %d, want 2", consumer.Priority())
	mustErr(consumer.UnsetPriority(), "consumer.UnsetPriority")
	must(consumer.Priority() == 1, "consumer Priority after unset = %d, want 1", consumer.Priority())
	mustErr(consumer.SetPreferredLayers(mediasoup.ConsumerLayers{
		SpatialLayer:  0,
		TemporalLayer: new(byte(0)),
	}), "consumer.SetPreferredLayers")
	mustErr(consumer.EnableTraceEvent([]mediasoup.ConsumerTraceEventType{
		mediasoup.RTPConsumerTraceEventType,
		mediasoup.KeyframeConsumerTraceEventType,
		mediasoup.NackConsumerTraceEventType,
		mediasoup.PliConsumerTraceEventType,
		mediasoup.FirConsumerTraceEventType,
	}), "consumer.EnableTraceEvent")

	consumerDump, err := consumer.Dump()
	mustErr(err, "consumer.Dump")
	must(consumerDump.GetType() == string(mediasoup.SimpleConsumerType),
		"consumer Dump = %+v", consumerDump)
	_, err = consumer.GetStats()
	mustErr(err, "consumer.GetStats")

	videoCaps := &mediasoup.RtpCapabilities{Codecs: []*mediasoup.RtpCodecCapability{{
		Kind:      mediasoup.VideoMediaKind,
		MimeType:  "video/VP8",
		ClockRate: 90000,
	}}}
	must(s.router.CanConsume(video.ID(), videoCaps), "router.CanConsume(video) = false")
	videoConsumer, err := s.transport.Consume(&mediasoup.ConsumerOptions{
		ProducerID:      video.ID(),
		RTPCapabilities: *videoCaps,
		AppData:         mediasoup.AppData{"role": "video-consumer"},
	})
	mustErr(err, "Consume(video)")
	must(videoConsumer.Kind() == mediasoup.VideoMediaKind, "video consumer Kind = %q", videoConsumer.Kind())
	must(!videoConsumer.Paused(), "video consumer should not be paused")
}

func (s *scenario) dataChannel() {
	ordered := true
	dataProducer, err := s.transport.ProduceData(&mediasoup.DataProducerOptions{
		Label:                new("example-channel"),
		Protocol:             new("chat"),
		SCTPStreamParameters: &mediasoup.SctpStreamParameters{StreamID: 0, Ordered: &ordered},
		AppData:              mediasoup.AppData{"role": "data-producer"},
	})
	mustErr(err, "ProduceData")
	s.dataProducer = dataProducer

	must(dataProducer.ID() != "", "dataProducer ID is empty")
	must(dataProducer.Type() == mediasoup.SCTPDataProducerType, "dataProducer Type = %q", dataProducer.Type())
	must(dataProducer.Label() == "example-channel", "dataProducer Label = %q", dataProducer.Label())
	must(dataProducer.Protocol() == "chat", "dataProducer Protocol = %q", dataProducer.Protocol())
	must(!dataProducer.Closed() && !dataProducer.Paused(), "dataProducer state closed=%v paused=%v",
		dataProducer.Closed(), dataProducer.Paused())
	must(dataProducer.SCTPStreamParameters() != nil &&
		dataProducer.SCTPStreamParameters().StreamID == 0, "dataProducer SCTPStreamParameters = %+v",
		dataProducer.SCTPStreamParameters())
	must(dataProducer.AppData()["role"] == "data-producer", "dataProducer AppData = %v", dataProducer.AppData())
	dataProducer.SetAppData(mediasoup.AppData{"role": "data-producer-updated"})
	must(dataProducer.AppData()["role"] == "data-producer-updated", "dataProducer SetAppData did not update")
	must(dataProducer.Observer() != nil, "dataProducer observer is nil")

	var dataProducerPauses, dataProducerResumes atomic.Int32
	dataProducer.Observer().On("pause", func(mediasoup.DataProducerObserverEvents) {
		dataProducerPauses.Add(1)
	})
	dataProducer.Observer().On("resume", func(mediasoup.DataProducerObserverEvents) {
		dataProducerResumes.Add(1)
	})

	dataConsumer, err := s.transport.ConsumeData(&mediasoup.DataConsumerOptions{
		DataProducerID: dataProducer.ID(),
		Ordered:        &ordered,
		AppData:        mediasoup.AppData{"role": "data-consumer"},
	})
	mustErr(err, "ConsumeData")
	s.dataConsumer = dataConsumer

	must(dataConsumer.ID() != "", "dataConsumer ID is empty")
	must(dataConsumer.DataProducerID() == dataProducer.ID(), "dataConsumer DataProducerID = %q", dataConsumer.DataProducerID())
	must(dataConsumer.Type() == mediasoup.SCTPDataConsumerType, "dataConsumer Type = %q", dataConsumer.Type())
	must(!dataConsumer.Closed() && !dataConsumer.Paused(), "dataConsumer state closed=%v paused=%v",
		dataConsumer.Closed(), dataConsumer.Paused())
	must(dataConsumer.AppData()["role"] == "data-consumer", "dataConsumer AppData = %v", dataConsumer.AppData())
	dataConsumer.SetAppData(mediasoup.AppData{"role": "data-consumer-updated"})
	must(dataConsumer.AppData()["role"] == "data-consumer-updated", "dataConsumer SetAppData did not update")
	must(dataConsumer.Observer() != nil, "dataConsumer observer is nil")

	mustErr(dataProducer.Pause(), "dataProducer.Pause")
	must(dataProducer.Paused(), "dataProducer should be paused")
	must(dataProducerPauses.Load() == 1, "dataProducer pause events = %d, want 1", dataProducerPauses.Load())
	mustErr(waitFor(2*time.Second, "DataConsumer observes DataProducer paused", func() bool {
		return dataConsumer.DataProducerPaused()
	}), "wait DataProducer paused")

	mustErr(dataProducer.Resume(), "dataProducer.Resume")
	must(!dataProducer.Paused(), "dataProducer should be resumed")
	must(dataProducerResumes.Load() == 1, "dataProducer resume events = %d, want 1", dataProducerResumes.Load())
	mustErr(waitFor(2*time.Second, "DataConsumer observes DataProducer resumed", func() bool {
		return !dataConsumer.DataProducerPaused()
	}), "wait DataProducer resumed")

	mustErr(dataConsumer.Pause(), "dataConsumer.Pause")
	must(dataConsumer.Paused(), "dataConsumer should be paused")
	mustErr(dataConsumer.Resume(), "dataConsumer.Resume")
	must(!dataConsumer.Paused(), "dataConsumer should be resumed")

	mustErr(dataConsumer.SetBufferedAmountLowThreshold(1024), "dataConsumer.SetBufferedAmountLowThreshold")
	buffered, err := dataConsumer.GetBufferedAmount()
	mustErr(err, "dataConsumer.GetBufferedAmount")
	must(buffered >= 0, "dataConsumer buffered amount = %d", buffered)

	sentBuffered, err := dataConsumer.Send([]byte("hello"), true, nil)
	mustErr(err, "dataConsumer.Send(string)")
	slog.Debug("dataConsumer sent message", "bufferedAmount", sentBuffered)
	_, err = dataConsumer.Send([]byte{}, true, nil)
	mustErr(err, "dataConsumer.Send(empty string)")
	_, err = dataConsumer.Send([]byte{0x01, 0x02, 0x03}, false, nil)
	mustErr(err, "dataConsumer.Send(binary)")

	mustErr(dataConsumer.SetSubchannels([]uint16{0, 1}), "dataConsumer.SetSubchannels")
	mustErr(dataConsumer.AddSubchannel(2), "dataConsumer.AddSubchannel")
	must(len(dataConsumer.Subchannels()) == 3, "dataConsumer Subchannels = %v, want 3 entries", dataConsumer.Subchannels())
	mustErr(dataConsumer.RemoveSubchannel(2), "dataConsumer.RemoveSubchannel")
	must(len(dataConsumer.Subchannels()) == 2, "dataConsumer Subchannels = %v, want 2 entries", dataConsumer.Subchannels())

	producerDump, err := dataProducer.Dump()
	mustErr(err, "dataProducer.Dump")
	must(producerDump.ID == dataProducer.ID(), "dataProducer Dump ID = %q", producerDump.ID)
	_, err = dataProducer.GetStats()
	mustErr(err, "dataProducer.GetStats")

	consumerDump, err := dataConsumer.Dump()
	mustErr(err, "dataConsumer.Dump")
	must(consumerDump.ID == dataConsumer.ID(), "dataConsumer Dump ID = %q", consumerDump.ID)
	_, err = dataConsumer.GetStats()
	mustErr(err, "dataConsumer.GetStats")
}

func (s *scenario) directTransport() {
	direct, err := s.router.CreateDirectTransport(&mediasoup.DirectTransportOptions{
		AppData: mediasoup.AppData{"name": "direct-transport"},
	})
	mustErr(err, "CreateDirectTransport")
	defer direct.Close()

	must(direct.Type() == "direct", "DirectTransport Type = %q", direct.Type())
	must(!direct.Closed(), "DirectTransport should not be closed")
	must(direct.AppData()["name"] == "direct-transport", "DirectTransport AppData = %v", direct.AppData())
	mustErr(direct.Connect(), "DirectTransport.Connect")

	producer, err := direct.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: exampleAudioRtpParameters(exampleDirectSSRC),
		AppData:       mediasoup.ProducerAppData{"transport": "direct"},
	})
	mustErr(err, "DirectTransport.Produce")
	must(producer.ID() != "", "direct producer ID is empty")
	must(producer.Type() == mediasoup.SimpleProducerType, "direct producer Type = %q", producer.Type())

	sendRTPPackets(producer, 111, exampleDirectSSRC, 5)
	mustErr(waitProducerPackets(producer, 5, 2*time.Second), "wait direct producer packets")
	stats, err := producer.GetStats()
	mustErr(err, "direct producer.GetStats")
	inbound, ok := firstStatOf[mediasoup.InboundRtpStats](stats)
	must(ok && inbound.PacketsReceived >= 5 && inbound.BytesReceived > 0,
		"direct producer stats = %+v", stats)

	// 一个最小的 RTCP Receiver Report：version 2, RR, length 1, SSRC 0。
	direct.SendRtcp([]byte{0x80, 0xc9, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00})

	dump, err := direct.Dump()
	mustErr(err, "DirectTransport.Dump")
	must(dump.ID == direct.ID(), "DirectTransport Dump ID = %q", dump.ID)
	directStats, err := direct.GetStats()
	mustErr(err, "DirectTransport.GetStats")
	transportStats, ok := firstStatOf[mediasoup.TransportStats](directStats)
	must(ok && transportStats.BytesReceived > 0,
		"DirectTransport stats = %+v", directStats)
}

func (s *scenario) plainTransport() {
	plain, err := s.router.CreatePlainTransport(&mediasoup.PlainTransportOptions{
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol: mediasoup.UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		Comedia:   new(true),
		EnableBwe: new(false),
		AppData:   mediasoup.AppData{"name": "plain-transport"},
	})
	mustErr(err, "CreatePlainTransport")
	defer plain.Close()

	must(plain.Type() == "plain", "PlainTransport Type = %q", plain.Type())
	must(plain.AppData()["name"] == "plain-transport", "PlainTransport AppData = %v", plain.AppData())
	tuple := plain.Tuple()
	must(tuple.LocalPort != 0, "PlainTransport local port = 0")
	must(tuple.LocalIP != "" || tuple.LocalAddress != "", "PlainTransport local address is empty: %+v", tuple)
	must(plain.RTCPTuple() == nil, "PlainTransport RTCPTuple = %+v, want nil with rtcpMux", plain.RTCPTuple())
	must(plain.SCTPParameters() == nil, "PlainTransport SCTPParameters = %+v, want nil", plain.SCTPParameters())

	producer, err := plain.Produce(&mediasoup.ProducerOptions{
		Kind:          mediasoup.AudioMediaKind,
		RTPParameters: exampleAudioRtpParameters(examplePlainSSRC),
		AppData:       mediasoup.ProducerAppData{"transport": "plain"},
	})
	mustErr(err, "PlainTransport.Produce")

	// 创建一个真实 UDP 套接字作为远端，先调用 Connect()，然后发送 RTP 包。
	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(tuple.LocalPort)})
	mustErr(err, "DialUDP(plain sender)")
	defer sender.Close()
	localPort := uint16(sender.LocalAddr().(*net.UDPAddr).Port)
	mustErr(plain.Connect(&mediasoup.PlainTransportConnectParams{
		IP:   new("127.0.0.1"),
		Port: &localPort,
	}), "PlainTransport.Connect")

	for i := 0; i < 5; i++ {
		packet := rtpPacket(111, uint16(i+1), uint32(i)*960, examplePlainSSRC, []byte("mediasoupgo-plain-rtp"), i == 4)
		_, err = sender.Write(packet)
		mustErr(err, "plain sender.Write")
		time.Sleep(10 * time.Millisecond)
	}

	mustErr(waitProducerPackets(producer, 5, 2*time.Second), "wait plain producer packets")
	stats, err := producer.GetStats()
	mustErr(err, "plain producer.GetStats")
	plainInbound, ok := firstStatOf[mediasoup.InboundRtpStats](stats)
	must(ok && plainInbound.PacketsReceived >= 5 && plainInbound.BytesReceived > 0,
		"plain producer stats = %+v", stats)

	mustErr(waitFor(time.Second, "PlainTransport learns remote tuple", func() bool {
		t := plain.Tuple()
		return t.RemotePort != nil && *t.RemotePort == localPort
	}), "wait PlainTransport remote tuple")

	dump, err := plain.Dump()
	mustErr(err, "PlainTransport.Dump")
	must(dump.ID == plain.ID(), "PlainTransport Dump ID = %q", dump.ID)
	plainStats, err := plain.GetStats()
	mustErr(err, "PlainTransport.GetStats")
	must(len(plainStats) > 0, "PlainTransport stats is empty")
}

func (s *scenario) pipeTransport() {
	pipe, err := s.router.CreatePipeTransport(&mediasoup.PipeTransportOptions{
		ListenInfo: &mediasoup.TransportListenInfo{
			Protocol: mediasoup.UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		EnableSctp: new(true),
		AppData:    mediasoup.AppData{"name": "pipe-transport"},
	})
	mustErr(err, "CreatePipeTransport")
	defer pipe.Close()

	must(pipe.Type() == "pipe", "PipeTransport Type = %q", pipe.Type())
	must(pipe.Tuple().LocalPort != 0, "PipeTransport local port = 0")
	must(pipe.SCTPParameters() != nil, "PipeTransport SCTPParameters is nil")
	must(pipe.SCTPState() != nil, "PipeTransport SCTPState is nil")
	must(pipe.SRTPParameters() == nil, "PipeTransport SRTPParameters = %+v, want nil", pipe.SRTPParameters())
	mustErr(pipe.Connect(mediasoup.PipeTransportConnectParams{IP: "127.0.0.1", Port: 40001}), "PipeTransport.Connect")

	pipeConsumer, err := pipe.Consume(&mediasoup.ConsumerOptions{ProducerID: s.audioProducer.ID()})
	mustErr(err, "PipeTransport.Consume")
	must(pipeConsumer.Type() == mediasoup.PipeConsumerType, "pipe consumer Type = %q", pipeConsumer.Type())
	must(!pipeConsumer.Closed(), "pipe consumer should not be closed")

	pipeDump, err := pipe.Dump()
	mustErr(err, "PipeTransport.Dump")
	must(pipeDump.ID == pipe.ID(), "PipeTransport Dump ID = %q", pipeDump.ID)
	pipeStats, err := pipe.GetStats()
	mustErr(err, "PipeTransport.GetStats")
	must(len(pipeStats) > 0, "PipeTransport stats is empty")

	// PipeToRouter：在同一个 worker 内必须 KeepID=false。
	audioID := s.audioProducer.ID()
	result, err := s.router.PipeToRouter(&mediasoup.PipeToRouterOptions{
		ProducerID: &audioID,
		Router:     s.routerB,
		KeepID:     new(false),
	})
	mustErr(err, "PipeToRouter(audio)")
	must(result.PipeConsumer != nil && result.PipeProducer != nil,
		"PipeToRouter(audio) result = %+v", result)
	must(result.PipeProducer.Kind() == mediasoup.AudioMediaKind,
		"piped producer Kind = %q", result.PipeProducer.Kind())

	routerBDump, err := s.routerB.Dump(context.Background())
	mustErr(err, "routerB.Dump")
	must(routerBDump != nil && routerBDump.ID == s.routerB.Id(), "routerB Dump = %+v", routerBDump)
	must(len(routerBDump.TransportIDs) > 0, "routerB Dump has no pipe transports")
}

func (s *scenario) rtpObservers() {
	audioObserver, err := s.router.CreateAudioLevelObserver(&mediasoup.AudioLevelObserverOptions{
		MaxEntries: 2,
		Threshold:  -60,
		Interval:   500,
		AppData:    mediasoup.AudioLevelObserverAppData{"name": "audio-level"},
	})
	mustErr(err, "CreateAudioLevelObserver")
	defer audioObserver.Close()

	must(audioObserver.Type() == "audiolevel", "AudioLevelObserver Type = %q", audioObserver.Type())
	must(audioObserver.ID() != "", "AudioLevelObserver ID is empty")
	must(!audioObserver.Closed(), "AudioLevelObserver should not be closed")
	must(audioObserver.AppData()["name"] == "audio-level", "AudioLevelObserver AppData = %v", audioObserver.AppData())
	audioObserver.SetAppData(mediasoup.AudioLevelObserverAppData{"name": "audio-level-updated"})
	must(audioObserver.AppData()["name"] == "audio-level-updated", "AudioLevelObserver SetAppData did not update")

	var addCount, removeCount, pauseCount, resumeCount atomic.Int32
	audioObserver.Observer().On("addproducer", func(mediasoup.AudioLevelObserverObserverEvents) { addCount.Add(1) })
	audioObserver.Observer().On("removeproducer", func(mediasoup.AudioLevelObserverObserverEvents) { removeCount.Add(1) })
	audioObserver.Observer().On("pause", func(mediasoup.AudioLevelObserverObserverEvents) { pauseCount.Add(1) })
	audioObserver.Observer().On("resume", func(mediasoup.AudioLevelObserverObserverEvents) { resumeCount.Add(1) })

	ref := struct{ ProducerID string }{ProducerID: s.audioProducer.ID()}
	mustErr(audioObserver.AddProducer(ref), "AudioLevelObserver.AddProducer")
	must(addCount.Load() == 1, "AudioLevelObserver addproducer events = %d, want 1", addCount.Load())
	mustErr(audioObserver.Pause(), "AudioLevelObserver.Pause")
	must(audioObserver.Paused(), "AudioLevelObserver should be paused")
	must(pauseCount.Load() == 1, "AudioLevelObserver pause events = %d, want 1", pauseCount.Load())
	mustErr(audioObserver.Resume(), "AudioLevelObserver.Resume")
	must(!audioObserver.Paused(), "AudioLevelObserver should be resumed")
	must(resumeCount.Load() == 1, "AudioLevelObserver resume events = %d, want 1", resumeCount.Load())
	mustErr(audioObserver.RemoveProducer(ref), "AudioLevelObserver.RemoveProducer")
	must(removeCount.Load() == 1, "AudioLevelObserver removeproducer events = %d, want 1", removeCount.Load())
	audioObserver.Close()
	must(audioObserver.Closed(), "AudioLevelObserver should be closed")

	activeSpeaker, err := s.router.CreateActiveSpeakerObserver(&mediasoup.ActiveSpeakerObserverOptions{
		Interval: 300,
		AppData:  mediasoup.ActiveSpeakerObserverAppData{"name": "active-speaker"},
	})
	mustErr(err, "CreateActiveSpeakerObserver")
	defer activeSpeaker.Close()

	must(activeSpeaker.Type() == "activespeaker", "ActiveSpeakerObserver Type = %q", activeSpeaker.Type())
	must(activeSpeaker.ID() != "", "ActiveSpeakerObserver ID is empty")
	must(activeSpeaker.AppData()["name"] == "active-speaker", "ActiveSpeakerObserver AppData = %v", activeSpeaker.AppData())
	mustErr(activeSpeaker.AddProducer(ref), "ActiveSpeakerObserver.AddProducer")
	mustErr(activeSpeaker.Pause(), "ActiveSpeakerObserver.Pause")
	must(activeSpeaker.Paused(), "ActiveSpeakerObserver should be paused")
	mustErr(activeSpeaker.Resume(), "ActiveSpeakerObserver.Resume")
	must(!activeSpeaker.Paused(), "ActiveSpeakerObserver should be resumed")
	mustErr(activeSpeaker.RemoveProducer(ref), "ActiveSpeakerObserver.RemoveProducer")
	activeSpeaker.Close()
	must(activeSpeaker.Closed(), "ActiveSpeakerObserver should be closed")

	must(s.routerNewObserver.Load() >= 2,
		"router newrtpobserver events = %d, want >= 2", s.routerNewObserver.Load())
}

func (s *scenario) lifecycle() {
	// 1. 显式关闭一个临时 Router，验证 @close 事件与 Closed 状态。
	tempRouter, err := s.worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: exampleMediaCodecs(),
		AppData:     mediasoup.RouterAppData{"name": "temp-router"},
	})
	mustErr(err, "CreateRouter(temp)")
	var tempRouterClosed atomic.Int32
	tempRouter.On("@close", func(mediasoup.RouterEvents) { tempRouterClosed.Add(1) })
	tempRouter.Close()
	must(tempRouter.Closed(), "temp router should be closed")
	must(tempRouterClosed.Load() == 1, "temp router @close events = %d, want 1", tempRouterClosed.Load())
	must(!s.worker.Died(), "worker should still be alive after closing a router")

	// 2. 关闭 worker，验证级联关闭：Router/Transport/Producer/Consumer/
	//    DataProducer/DataConsumer/WebRtcServer 全部进入 closed 状态。
	var workerCloseEvents, transportRouterClose atomic.Int32
	s.router.On("workerclose", func(mediasoup.RouterEvents) { workerCloseEvents.Add(1) })
	s.transport.On("routerclose", func(mediasoup.WebRtcTransportEvents) { transportRouterClose.Add(1) })

	s.worker.Close()

	must(s.worker.Closed(), "worker should be closed")
	must(!s.worker.Died(), "worker closed gracefully should not be marked died")
	mustErr(waitFor(2*time.Second, "worker subprocess closed", func() bool {
		return s.worker.SubprocessClosed()
	}), "wait worker subprocess closed")

	must(s.router.Closed(), "router should be closed after worker close")
	must(workerCloseEvents.Load() >= 1, "router workerclose events = %d, want >= 1", workerCloseEvents.Load())
	must(s.transport.Closed(), "transport should be closed after worker close")
	must(transportRouterClose.Load() >= 1, "transport routerclose events = %d, want >= 1", transportRouterClose.Load())
	must(s.server.Closed(), "webRtcServer should be closed after worker close")
	must(s.audioProducer.Closed(), "audio producer should be closed after worker close")
	must(s.videoProducer.Closed(), "video producer should be closed after worker close")
	must(s.consumer.Closed(), "consumer should be closed after worker close")
	must(s.dataProducer.Closed(), "dataProducer should be closed after worker close")
	must(s.dataConsumer.Closed(), "dataConsumer should be closed after worker close")
}

func exampleMediaCodecs() []*mediasoup.RtpCodecCapability {
	return []*mediasoup.RtpCodecCapability{
		{
			Kind:      mediasoup.AudioMediaKind,
			MimeType:  "audio/opus",
			ClockRate: 48000,
			Channels:  new(byte(2)),
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "transport-cc"},
			},
		},
		{
			Kind:      mediasoup.VideoMediaKind,
			MimeType:  "video/VP8",
			ClockRate: 90000,
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "nack", Parameter: new("pli")},
				{Type: "transport-cc"},
			},
		},
	}
}

func exampleAudioRtpParameters(ssrc uint32) mediasoup.RtpParameters {
	return mediasoup.RtpParameters{
		MID: new("0"),
		Codecs: []*mediasoup.RtpCodecParameters{{
			MimeType:    "audio/opus",
			PayloadType: 111,
			ClockRate:   48000,
			Channels:    new(byte(2)),
			Parameters: map[string]any{
				"minptime":     10,
				"useinbandfec": 1,
			},
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "transport-cc"},
			},
		}},
		Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &ssrc}},
		RTCP: &mediasoup.RtcpParameters{
			CNAME:       new("example-audio"),
			ReducedSize: new(true),
		},
	}
}

func exampleVideoRtpParameters(ssrc uint32) mediasoup.RtpParameters {
	return mediasoup.RtpParameters{
		MID: new("1"),
		Codecs: []*mediasoup.RtpCodecParameters{{
			MimeType:    "video/VP8",
			PayloadType: 96,
			ClockRate:   90000,
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "nack", Parameter: new("pli")},
				{Type: "transport-cc"},
			},
		}},
		Encodings: []*mediasoup.RtpEncodingParameters{{SSRC: &ssrc}},
		RTCP: &mediasoup.RtcpParameters{
			CNAME:       new("example-video"),
			ReducedSize: new(true),
		},
	}
}

func sendRTPPackets(producer mediasoup.Producer, payloadType byte, ssrc uint32, count int) {
	for i := 0; i < count; i++ {
		packet := rtpPacket(
			payloadType,
			uint16(i+1),
			uint32(i)*960,
			ssrc,
			[]byte{0xf8, 0xff, 0xfe, byte(i), 0xaa, 0xbb, 0xcc, 0xdd},
			i == count-1,
		)
		producer.Send(packet)
		time.Sleep(10 * time.Millisecond)
	}
}

func rtpPacket(
	payloadType byte,
	seq uint16,
	timestamp uint32,
	ssrc uint32,
	payload []byte,
	marker bool,
) []byte {
	packet := make([]byte, 12+len(payload))
	packet[0] = 0x80
	packet[1] = payloadType & 0x7f
	if marker {
		packet[1] |= 0x80
	}
	binary.BigEndian.PutUint16(packet[2:4], seq)
	binary.BigEndian.PutUint32(packet[4:8], timestamp)
	binary.BigEndian.PutUint32(packet[8:12], ssrc)
	copy(packet[12:], payload)
	return packet
}

func waitProducerPackets(producer mediasoup.Producer, minPackets int, timeout time.Duration) error {
	var last []any
	err := waitFor(timeout, fmt.Sprintf("producer packet count >= %d", minPackets), func() bool {
		stats, err := producer.GetStats()
		if err != nil {
			return false
		}
		last = stats
		for _, stat := range stats {
			if inbound, ok := stat.(mediasoup.InboundRtpStats); ok &&
				int(inbound.PacketsReceived) >= minPackets {
				return true
			}
		}
		return false
	})
	if err != nil {
		return fmt.Errorf("%w (last stats: %+v)", err, last)
	}
	return nil
}

func waitFor(timeout time.Duration, description string, condition func() bool) error {
	deadline := time.Now().Add(timeout)
	for {
		if condition() {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("timed out after %s waiting for %s", timeout, description)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

// firstStatOf returns the first stat of type T in the list getStats() returned.
//
// Since 3.40 getStats() answers with a list of tagged stats objects whose
// members and order are decided by the worker, so a caller must not index
// stats[0] expecting a given type: it filters on the concrete type instead, the
// same way the Node.js client uses instanceof.
func firstStatOf[T any](stats []any) (T, bool) {
	var zero T
	for _, stat := range stats {
		if typed, ok := stat.(T); ok {
			return typed, true
		}
	}
	return zero, false
}

func must(condition bool, format string, args ...any) {
	if !condition {
		panic(fmt.Errorf("check failed: "+format, args...))
	}
}

func mustErr(err error, what string) {
	if err != nil {
		panic(fmt.Errorf("%s: %w", what, err))
	}
}
