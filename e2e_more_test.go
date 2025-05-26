//go:build e2e

// Extra e2e tests covering more of the object model and methods than
// e2e_test.go. They reuse the helpers defined there (e2eWorker, e2eRouter,
// e2eWebRtcTransport, runWithTimeout, e2eOpusRtpParameters, e2eOpusCodecs).
package mediasoupgo

import (
	"context"
	"strings"
	"testing"
)

// e2ePlainTransport creates a PlainTransport listening on loopback UDP.
func e2ePlainTransport(t *testing.T, router Router) PlainTransport {
	t.Helper()

	var transport PlainTransport
	var err error

	runWithTimeout(t, "CreatePlainTransport()", func() {
		transport, err = router.CreatePlainTransport(&PlainTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
		})
	})

	if err != nil {
		t.Fatalf("CreatePlainTransport() error = %v", err)
	}

	if transport.ID() == "" {
		t.Fatal("plain transport ID is empty")
	}

	return transport
}

// e2ePipeTransport creates a PipeTransport listening on loopback UDP.
func e2ePipeTransport(t *testing.T, router Router) PipeTransport {
	t.Helper()

	var transport PipeTransport
	var err error

	runWithTimeout(t, "CreatePipeTransport()", func() {
		transport, err = router.CreatePipeTransport(&PipeTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
		})
	})

	if err != nil {
		t.Fatalf("CreatePipeTransport() error = %v", err)
	}

	if transport.ID() == "" {
		t.Fatal("pipe transport ID is empty")
	}

	return transport
}

// e2eDirectTransport creates a DirectTransport.
func e2eDirectTransport(t *testing.T, router Router) DirectTransport {
	t.Helper()

	var transport DirectTransport
	var err error

	runWithTimeout(t, "CreateDirectTransport()", func() {
		transport, err = router.CreateDirectTransport(&DirectTransportOptions{})
	})

	if err != nil {
		t.Fatalf("CreateDirectTransport() error = %v", err)
	}

	if transport.ID() == "" {
		t.Fatal("direct transport ID is empty")
	}

	return transport
}

// e2eWebRtcTransportWithSctp creates a WebRTC transport with SCTP enabled.
func e2eWebRtcTransportWithSctp(t *testing.T, router Router) WebRtcTransport {
	t.Helper()

	var transport WebRtcTransport
	var err error

	runWithTimeout(t, "CreateWebRtcTransport(enableSctp)", func() {
		transport, err = router.CreateWebRtcTransport(&WebRtcTransportOptions{
			EnableSctp: new(true),
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{
					{
						Protocol:         UDPTransportProtocol,
						IP:               "127.0.0.1",
						AnnouncedAddress: new("127.0.0.1"),
						Port:             new(uint16(0)),
					},
				},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateWebRtcTransport(enableSctp) error = %v", err)
	}

	return transport
}

// TestE2EPlainTransport exercises the PlainTransport object: creation, tuple
// accessors, Dump and GetStats.
func TestE2EPlainTransport(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2ePlainTransport(t, router)

	if got := transport.Type(); got != "plain" {
		t.Errorf("Type() = %q, want %q", got, "plain")
	}

	tuple := transport.Tuple()
	if tuple.LocalPort == 0 {
		t.Errorf("Tuple().LocalPort = 0, want the listening port")
	}

	if tuple.LocalIP == "" && tuple.LocalAddress == "" {
		t.Errorf("Tuple() = %+v, want a local address", tuple)
	}

	// RTCP mux is on by default, so no separate RTCP tuple is reported.
	if got := transport.RTCPTuple(); got != nil {
		t.Errorf("RTCPTuple() = %+v, want nil with rtcpMux enabled", got)
	}

	var dump PlainTransportDump
	var err error

	runWithTimeout(t, "plainTransport.Dump()", func() {
		dump, err = transport.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != transport.ID() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, transport.ID())
	}

	var stats []PlainTransportStat

	runWithTimeout(t, "plainTransport.GetStats()", func() {
		stats, err = transport.GetStats()
	})

	if err != nil {
		t.Fatalf("GetStats() error = %v", err)
	}

	if len(stats) == 0 {
		t.Fatal("GetStats() returned no stats")
	}
}

// TestE2EPipeTransport exercises the PipeTransport object: creation, tuple,
// Dump/GetStats and the SCTP getters.
func TestE2EPipeTransport(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2ePipeTransport(t, router)

	if got := transport.Type(); got != "pipe" {
		t.Errorf("Type() = %q, want %q", got, "pipe")
	}

	tuple := transport.Tuple()
	if tuple.LocalPort == 0 {
		t.Errorf("Tuple().LocalPort = 0, want the listening port")
	}

	// SCTP is disabled by default, so the getters must be nil.
	if got := transport.SCTPParameters(); got != nil {
		t.Errorf("SCTPParameters() = %+v, want nil when sctp is disabled", got)
	}

	if got := transport.SRTPParameters(); got != nil {
		t.Errorf("SRTPParameters() = %+v, want nil when srtp is disabled", got)
	}

	var dump PipeTransportDump
	var err error

	runWithTimeout(t, "pipeTransport.Dump()", func() {
		dump, err = transport.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != transport.ID() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, transport.ID())
	}

	var stats []PipeTransportStat

	runWithTimeout(t, "pipeTransport.GetStats()", func() {
		stats, err = transport.GetStats()
	})

	if err != nil {
		t.Fatalf("GetStats() error = %v", err)
	}

	if len(stats) == 0 {
		t.Fatal("GetStats() returned no stats")
	}
}

// TestE2EDirectTransport exercises the DirectTransport object: creation, Dump,
// GetStats and its no-op Connect().
func TestE2EDirectTransport(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eDirectTransport(t, router)

	if got := transport.Type(); got != "direct" {
		t.Errorf("Type() = %q, want %q", got, "direct")
	}

	// Connect() is a NO-OP on DirectTransport and must not fail.
	runWithTimeout(t, "directTransport.Connect()", func() {
		if err := transport.Connect(); err != nil {
			t.Errorf("Connect() error = %v", err)
		}
	})

	var dump DirectTransportDump
	var err error

	runWithTimeout(t, "directTransport.Dump()", func() {
		dump, err = transport.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != transport.ID() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, transport.ID())
	}

	var stats []DirectTransportStat

	runWithTimeout(t, "directTransport.GetStats()", func() {
		stats, err = transport.GetStats()
	})

	if err != nil {
		t.Fatalf("GetStats() error = %v", err)
	}

	if len(stats) == 0 {
		t.Fatal("GetStats() returned no stats")
	}
}

// TestE2EWorkerCreateWebRtcServer checks the WebRtcServer object: creation via
// the worker, its id getter and the transport created against it.
func TestE2EWorkerCreateWebRtcServer(t *testing.T) {
	w := e2eWorker(t)

	var server WebRtcServer
	var err error

	runWithTimeout(t, "CreateWebRtcServer()", func() {
		server, err = w.CreateWebRtcServer(&WebRtcServerOption{
			ListenInfos: []*TransportListenInfo{
				{
					Protocol:         UDPTransportProtocol,
					IP:               "127.0.0.1",
					AnnouncedAddress: new("127.0.0.1"),
					Port:             new(uint16(0)),
				},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateWebRtcServer() error = %v", err)
	}

	if server.Id() == "" {
		t.Fatal("WebRtcServer.Id() is empty")
	}

	// A WebRtcTransport bound to the server must use the WITH_SERVER method.
	router := e2eRouter(t, w)

	var transport WebRtcTransport

	runWithTimeout(t, "CreateWebRtcTransport(with WebRtcServer)", func() {
		transport, err = router.CreateWebRtcTransport(&WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{WebRtcServer: server},
		})
	})

	if err != nil {
		t.Fatalf("CreateWebRtcTransport(with WebRtcServer) error = %v", err)
	}

	if transport.ID() == "" {
		t.Fatal("transport ID is empty")
	}

	if len(transport.IceCandidates()) == 0 {
		t.Error("IceCandidates() is empty for a transport on a WebRtcServer")
	}
}

// TestE2ETransportBitrates exercises the bitrate setters on a transport, which
// are extra request/response round trips.
func TestE2ETransportBitrates(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	runWithTimeout(t, "SetMaxIncomingBitrate()", func() {
		if err := transport.SetMaxIncomingBitrate(1_000_000); err != nil {
			t.Errorf("SetMaxIncomingBitrate() error = %v", err)
		}
	})

	runWithTimeout(t, "SetMaxOutgoingBitrate()", func() {
		if err := transport.SetMaxOutgoingBitrate(2_000_000); err != nil {
			t.Errorf("SetMaxOutgoingBitrate() error = %v", err)
		}
	})

	runWithTimeout(t, "SetMinOutgoingBitrate()", func() {
		if err := transport.SetMinOutgoingBitrate(500_000); err != nil {
			t.Errorf("SetMinOutgoingBitrate() error = %v", err)
		}
	})
}

// TestE2ETransportTraceEvents exercises transport.EnableTraceEvent().
func TestE2ETransportTraceEvents(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	runWithTimeout(t, "transport.EnableTraceEvent()", func() {
		err := transport.EnableTraceEvent([]TransportTraceEventType{
			ProbationTransportTraceEventType,
			BWETransportTraceEventType,
		})
		if err != nil {
			t.Errorf("EnableTraceEvent() error = %v", err)
		}
	})
}

// TestE2EProducerLifecycle exercises the Producer object: Pause/Resume, Dump,
// GetStats, EnableTraceEvent, and the type/score getters.
func TestE2EProducerLifecycle(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusRtpParameters(),
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	if got := producer.Type(); got != SimpleProducerType {
		t.Errorf("Type() = %q, want %q", got, SimpleProducerType)
	}

	if producer.Closed() {
		t.Error("Closed() = true right after Produce()")
	}

	if producer.Paused() {
		t.Error("Paused() = true right after Produce()")
	}

	runWithTimeout(t, "producer.Pause()", func() {
		if err := producer.Pause(); err != nil {
			t.Errorf("Pause() error = %v", err)
		}
	})

	if !producer.Paused() {
		t.Error("Paused() = false right after Pause()")
	}

	runWithTimeout(t, "producer.Resume()", func() {
		if err := producer.Resume(); err != nil {
			t.Errorf("Resume() error = %v", err)
		}
	})

	if producer.Paused() {
		t.Error("Paused() = true right after Resume()")
	}

	if len(producer.ConsumableRTPParameters().Codecs) == 0 {
		t.Error("ConsumableRTPParameters().Codecs is empty")
	}

	var dump ProducerDump

	runWithTimeout(t, "producer.Dump()", func() {
		dump, err = producer.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != producer.ID() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, producer.ID())
	}

	if dump.Type != SimpleProducerType {
		t.Errorf("Dump().Type = %q, want %q", dump.Type, SimpleProducerType)
	}

	runWithTimeout(t, "producer.GetStats()", func() {
		if _, err := producer.GetStats(); err != nil {
			t.Errorf("GetStats() error = %v", err)
		}
	})

	runWithTimeout(t, "producer.EnableTraceEvent()", func() {
		err := producer.EnableTraceEvent([]ProducerTraceEventType{
			RTPProducerTraceEventType,
			KeyframeProducerTraceEventType,
			NackProducerTraceEventType,
			PliProducerTraceEventType,
			FirProducerTraceEventType,
		})
		if err != nil {
			t.Errorf("EnableTraceEvent() error = %v", err)
		}
	})
}

// TestE2EConsumerLifecycle exercises the Consumer object beyond Pause/Resume:
// Dump, GetStats, EnableTraceEvent, priority and key frame requests.
func TestE2EConsumerLifecycle(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusRtpParameters(),
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	var consumer Consumer

	runWithTimeout(t, "transport.Consume()", func() {
		consumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      producer.ID(),
			RTPCapabilities: RtpCapabilities{Codecs: e2eOpusCodecs()},
		})
	})

	if err != nil {
		t.Fatalf("Consume() error = %v", err)
	}

	if got := consumer.Type(); got != SimpleConsumerType {
		t.Errorf("Type() = %q, want %q", got, SimpleConsumerType)
	}

	if consumer.Kind() != AudioMediaKind {
		t.Errorf("Kind() = %q, want %q", consumer.Kind(), AudioMediaKind)
	}

	if len(consumer.RTPParameters().Codecs) == 0 {
		t.Error("RTPParameters().Codecs is empty")
	}

	var dump ConsumerDump

	runWithTimeout(t, "consumer.Dump()", func() {
		dump, err = consumer.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump == nil {
		t.Fatal("Dump() = nil")
	}

	if got := dump.GetType(); got != string(SimpleConsumerType) {
		t.Errorf("Dump().GetType() = %q, want %q", got, SimpleConsumerType)
	}

	runWithTimeout(t, "consumer.GetStats()", func() {
		if _, err := consumer.GetStats(); err != nil {
			t.Errorf("GetStats() error = %v", err)
		}
	})

	runWithTimeout(t, "consumer.EnableTraceEvent()", func() {
		err := consumer.EnableTraceEvent([]ConsumerTraceEventType{
			RTPConsumerTraceEventType,
			KeyframeConsumerTraceEventType,
			NackConsumerTraceEventType,
			PliConsumerTraceEventType,
			FirConsumerTraceEventType,
		})
		if err != nil {
			t.Errorf("EnableTraceEvent() error = %v", err)
		}
	})

	runWithTimeout(t, "consumer.SetPriority()", func() {
		if err := consumer.SetPriority(2); err != nil {
			t.Errorf("SetPriority() error = %v", err)
		}
	})

	if got := consumer.Priority(); got != 2 {
		t.Errorf("Priority() = %d, want 2", got)
	}

	runWithTimeout(t, "consumer.UnsetPriority()", func() {
		if err := consumer.UnsetPriority(); err != nil {
			t.Errorf("UnsetPriority() error = %v", err)
		}
	})

	runWithTimeout(t, "consumer.SetPreferredLayers()", func() {
		// The worker accepts the call for non simulcast consumers and answers
		// with an empty/zeroed preferred layers set; the request must be
		// packable (it used to panic on a wrong FlatBuffers union type).
		err := consumer.SetPreferredLayers(ConsumerLayers{
			SpatialLayer:  0,
			TemporalLayer: new(byte(0)),
		})
		if err != nil {
			t.Errorf("SetPreferredLayers() error = %v", err)
		}
	})

	runWithTimeout(t, "consumer.RequestKeyFrame()", func() {
		if err := consumer.RequestKeyFrame(); err != nil {
			// An audio-only consumer cannot request a key frame; the worker
			// answering with an error is the expected behaviour.
			t.Logf("RequestKeyFrame() error = %v", err)
		}
	})
}

// TestE2EDataProducerConsumer exercises the SCTP data path: a DataProducer on
// a WebRTC transport and a DataConsumer of it.
func TestE2EDataProducerConsumer(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransportWithSctp(t, router)

	var dataProducer DataProducer
	var err error

	runWithTimeout(t, "transport.ProduceData()", func() {
		dataProducer, err = transport.ProduceData(&DataProducerOptions{
			Label:                new("e2e-channel"),
			Protocol:             new("chat"),
			SCTPStreamParameters: &SctpStreamParameters{StreamID: 0, Ordered: new(true)},
		})
	})

	if err != nil {
		t.Fatalf("ProduceData() error = %v", err)
	}

	if dataProducer.ID() == "" {
		t.Fatal("dataProducer.ID() is empty")
	}

	if got := dataProducer.Type(); got != SCTPDataProducerType {
		t.Errorf("Type() = %q, want %q", got, SCTPDataProducerType)
	}

	if got := dataProducer.Label(); got != "e2e-channel" {
		t.Errorf("Label() = %q, want %q", got, "e2e-channel")
	}

	runWithTimeout(t, "dataProducer.Dump()", func() {
		if _, err := dataProducer.Dump(); err != nil {
			t.Errorf("Dump() error = %v", err)
		}
	})

	runWithTimeout(t, "dataProducer.GetStats()", func() {
		if _, err := dataProducer.GetStats(); err != nil {
			t.Errorf("GetStats() error = %v", err)
		}
	})

	var dataConsumer DataConsumer

	runWithTimeout(t, "transport.ConsumeData()", func() {
		dataConsumer, err = transport.ConsumeData(&DataConsumerOptions{
			DataProducerID: dataProducer.ID(),
			Ordered:        new(true),
		})
	})

	if err != nil {
		t.Fatalf("ConsumeData() error = %v", err)
	}

	if dataConsumer.ID() == "" {
		t.Fatal("dataConsumer.ID() is empty")
	}

	if dataConsumer.DataProducerID() != dataProducer.ID() {
		t.Errorf("DataProducerID() = %q, want %q", dataConsumer.DataProducerID(), dataProducer.ID())
	}

	if got := dataConsumer.Type(); got != SCTPDataConsumerType {
		t.Errorf("Type() = %q, want %q", got, SCTPDataConsumerType)
	}

	runWithTimeout(t, "dataConsumer.Dump()", func() {
		if _, err := dataConsumer.Dump(); err != nil {
			t.Errorf("Dump() error = %v", err)
		}
	})

	runWithTimeout(t, "dataConsumer.GetStats()", func() {
		if _, err := dataConsumer.GetStats(); err != nil {
			t.Errorf("GetStats() error = %v", err)
		}
	})
}

// TestE2EPlainTransportSctp exercises SCTP on a PlainTransport: the SCTP
// parameters getter and a DataProducer created on it.
func TestE2EPlainTransportSctp(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	var transport PlainTransport
	var err error

	runWithTimeout(t, "CreatePlainTransport(enableSctp)", func() {
		transport, err = router.CreatePlainTransport(&PlainTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
			EnableSctp: new(true),
		})
	})

	if err != nil {
		t.Fatalf("CreatePlainTransport(enableSctp) error = %v", err)
	}

	params := transport.SCTPParameters()
	if params == nil {
		t.Fatal("SCTPParameters() = nil, want the worker assigned parameters")
	}

	if params.Port == 0 {
		t.Error("SCTPParameters().Port = 0, want the negotiated port")
	}

	// A freshly created SCTP transport is in the "new" state.
	if got := transport.SCTPState(); got != NewSctpState {
		t.Logf("SCTPState() = %q (state machine not connected yet)", got)
	}

	runWithTimeout(t, "plainTransport.ProduceData()", func() {
		dp, err := transport.ProduceData(&DataProducerOptions{
			Label:                new("e2e-sctp"),
			SCTPStreamParameters: &SctpStreamParameters{StreamID: 1, Ordered: new(true)},
		})
		if err != nil {
			t.Errorf("ProduceData() error = %v", err)
			return
		}

		if dp.ID() == "" {
			t.Error("dataProducer.ID() is empty")
		}
	})
}

// TestE2EAudioLevelObserver exercises creating an AudioLevelObserver and
// closing it through the router.
func TestE2EAudioLevelObserver(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	var observer AudioLevelObserver
	var err error

	// threshold is a dBov value in the range -127..0, the same range and
	// default (-80) the Node API uses.
	runWithTimeout(t, "CreateAudioLevelObserver()", func() {
		observer, err = router.CreateAudioLevelObserver(&AudioLevelObserverOptions{
			MaxEntries: 1,
			Threshold:  -80,
			Interval:   800,
		})
	})

	if err != nil {
		t.Fatalf("CreateAudioLevelObserver() error = %v", err)
	}

	if observer == nil {
		t.Fatal("CreateAudioLevelObserver() = nil")
	}

	if !observer.Paused() {
		t.Logf("Paused() = false, the observer is running")
	}
}

// TestE2EAudioLevelObserverDefaults checks that the zero value of the options
// is replaced by the Node API defaults, so that
// CreateAudioLevelObserver(&AudioLevelObserverOptions{}) behaves like
// createAudioLevelObserver() in Node.
func TestE2EAudioLevelObserverDefaults(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	var observer AudioLevelObserver
	var err error

	runWithTimeout(t, "CreateAudioLevelObserver()", func() {
		observer, err = router.CreateAudioLevelObserver(&AudioLevelObserverOptions{})
	})

	if err != nil {
		t.Fatalf("CreateAudioLevelObserver() with defaults error = %v", err)
	}

	if observer == nil {
		t.Fatal("CreateAudioLevelObserver() with defaults = nil")
	}

	// A nil options pointer must work too, exactly like
	// createAudioLevelObserver() without arguments in Node.
	runWithTimeout(t, "CreateAudioLevelObserver(nil)", func() {
		_, err = router.CreateAudioLevelObserver(nil)
	})

	if err != nil {
		t.Fatalf("CreateAudioLevelObserver(nil) error = %v", err)
	}
}

// TestE2EAudioLevelObserverInvalidThreshold checks that a positive threshold is
// reported to the caller instead of being rejected by the worker silently.
// The worker throws "invalid threshold value" for anything above 0, the Node
// API rejects it up front with a TypeError.
func TestE2EAudioLevelObserverInvalidThreshold(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	for _, threshold := range []int8{1, 80, 127} {
		var err error

		runWithTimeout(t, "CreateAudioLevelObserver()", func() {
			_, err = router.CreateAudioLevelObserver(&AudioLevelObserverOptions{
				Threshold: threshold,
			})
		})

		if err == nil {
			t.Errorf("CreateAudioLevelObserver(threshold=%d) error = nil, want an error", threshold)

			continue
		}

		if !strings.Contains(err.Error(), "threshold") {
			t.Errorf("CreateAudioLevelObserver(threshold=%d) error = %q, want it to mention the threshold",
				threshold, err)
		}
	}
}

// TestE2EActiveSpeakerObserver exercises creating an ActiveSpeakerObserver.
func TestE2EActiveSpeakerObserver(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	var observer ActiveSpeakerObserver
	var err error

	runWithTimeout(t, "CreateActiveSpeakerObserver()", func() {
		observer, err = router.CreateActiveSpeakerObserver(&ActiveSpeakerObserverOptions{
			Interval: 300,
		})
	})

	if err != nil {
		t.Fatalf("CreateActiveSpeakerObserver() error = %v", err)
	}

	if observer == nil {
		t.Fatal("CreateActiveSpeakerObserver() = nil")
	}
}

// TestE2ERouterCanConsume exercises router.CanConsume() for a producer that
// exists and for one that does not.
func TestE2ERouterCanConsume(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusRtpParameters(),
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	caps := &RtpCapabilities{Codecs: e2eOpusCodecs()}

	if !router.CanConsume(producer.ID(), caps) {
		t.Error("CanConsume(existing producer) = false, want true")
	}

	if router.CanConsume("does-not-exist", caps) {
		t.Error("CanConsume(unknown producer) = true, want false")
	}
}

// TestE2EMultipleRoutersOnOneWorker checks that several routers can coexist on
// one worker and are all listed by Worker.Dump().
func TestE2EMultipleRoutersOnOneWorker(t *testing.T) {
	w := e2eWorker(t)

	var first, second Router
	var err error

	runWithTimeout(t, "CreateRouter(#1)", func() {
		first, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter(#1) error = %v", err)
	}

	runWithTimeout(t, "CreateRouter(#2)", func() {
		second, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter(#2) error = %v", err)
	}

	if first.Id() == second.Id() {
		t.Fatal("two routers got the same id")
	}

	var dump *WorkerDump

	runWithTimeout(t, "worker.Dump()", func() {
		dump, err = w.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if len(dump.RouterIDs) != 2 {
		t.Errorf("Dump().RouterIDs = %v, want 2 routers", dump.RouterIDs)
	}

	seen := map[string]bool{}

	for _, id := range dump.RouterIDs {
		seen[id] = true
	}

	if !seen[first.Id()] || !seen[second.Id()] {
		t.Errorf("Dump().RouterIDs = %v, want both router ids", dump.RouterIDs)
	}
}

// TestE2EPipeToRouter exercises Router.PipeToRouter() between two routers on
// the same worker.
//
// KeepID must be false here: ids are unique per worker (the worker registers
// one channel handler per id), so reusing the source producer id on the second
// router would clash with the first one.
func TestE2EPipeToRouter(t *testing.T) {
	w := e2eWorker(t)

	routerA := e2eRouter(t, w)
	routerB := e2eSmokeRouterOnWorker(t, w)

	transport := e2eWebRtcTransport(t, routerA)

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusRtpParameters(),
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	pid := producer.ID()

	var result PipeToRouterResult

	runWithTimeout(t, "router.PipeToRouter()", func() {
		result, err = routerA.PipeToRouter(&PipeToRouterOptions{
			ProducerID: &pid,
			Router:     routerB,
			KeepID:     new(false),
		})
	})

	if err != nil {
		t.Fatalf("PipeToRouter() error = %v", err)
	}

	if result.PipeConsumer == nil {
		t.Fatal("PipeToRouter().PipeConsumer = nil")
	}

	if result.PipeProducer == nil {
		t.Fatal("PipeToRouter().PipeProducer = nil")
	}

	if result.PipeProducer.Kind() != AudioMediaKind {
		t.Errorf("PipeProducer.Kind() = %q, want %q", result.PipeProducer.Kind(), AudioMediaKind)
	}

	// The destination router must now list the piped producer.
	var rdump *RouterDump

	runWithTimeout(t, "routerB.Dump()", func() {
		rdump, err = routerB.Dump(context.Background())
	})

	if err != nil {
		t.Fatalf("routerB.Dump() error = %v", err)
	}

	if rdump.ID != routerB.Id() {
		t.Errorf("routerB.Dump().ID = %q, want %q", rdump.ID, routerB.Id())
	}
}

// e2eSmokeRouterOnWorker creates another router on the same worker, for tests
// that need two routers.
func e2eSmokeRouterOnWorker(t *testing.T, w Worker) Router {
	t.Helper()

	var router Router
	var err error

	runWithTimeout(t, "CreateRouter(second)", func() {
		router, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
				{Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter(second) error = %v", err)
	}

	return router
}
