//go:build e2e

// Extra e2e tests covering the methods that e2e_test.go and e2e_more_test.go do
// not exercise yet: the WebRtcTransport dump / stats / ICE restart, the
// DataConsumer send and subchannel API, the WebRtcServer dump, and the
// DirectTransport SendRtcp.
//
// They reuse the helpers defined in e2e_test.go and e2e_more_test.go
// (e2eWorker, e2eRouter, e2eWebRtcTransport, e2eWebRtcTransportWithSctp,
// runWithTimeout).
package mediasoup

import (
	"testing"
)

// TestE2EWebRtcTransportDumpAndStats exercises Dump() and GetStats() on a
// WebRtcTransport, which are two extra request / response round trips with a
// dump shape of their own.
func TestE2EWebRtcTransportDumpAndStats(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	var dump WebRtcTransportDump
	var err error

	runWithTimeout(t, "webrtcTransport.Dump()", func() {
		dump, err = transport.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != transport.ID() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, transport.ID())
	}

	// The transport is the controlled side, like upstream mediasoup.
	if got := transport.IceRole(); got != "controlled" {
		t.Errorf("IceRole() = %q, want controlled", got)
	}

	// A freshly created transport has not connected yet.
	if got := transport.IceState(); got == "" {
		t.Error("IceState() is empty, want the state the worker reported")
	}

	if got := transport.DtlsState(); got == "" {
		t.Error("DtlsState() is empty, want the state the worker reported")
	}

	// The DTLS parameters must carry the fingerprints the worker generated, so
	// that the client can connect.
	if params := transport.DtlsParameters(); len(params.Fingerprints) == 0 {
		t.Error("DtlsParameters().Fingerprints is empty, want the worker fingerprints")
	}

	var stats []any

	runWithTimeout(t, "webrtcTransport.GetStats()", func() {
		stats, err = transport.GetStats()
	})

	if err != nil {
		t.Fatalf("GetStats() error = %v", err)
	}

	transportStats, ok := e2eFirstStat[TransportStats](stats)
	if !ok {
		t.Fatalf("GetStats() = %+v, want a TransportStats", stats)
	}

	if transportStats.Type != "transport" {
		t.Errorf("TransportStats.Type = %q, want transport", transportStats.Type)
	}

	if transportStats.ID != "transport-"+transport.ID() {
		t.Errorf("TransportStats.ID = %q, want transport-%s", transportStats.ID, transport.ID())
	}

	if _, ok := e2eFirstStat[CertificateStats](stats); !ok {
		t.Errorf("GetStats() = %+v, want a CertificateStats", stats)
	}
}

// TestE2EWebRtcTransportRestartIce exercises RestartIce(), which returns the new
// ICE parameters the worker generated.
func TestE2EWebRtcTransportRestartIce(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	before := transport.IceParameters()

	var after IceParameters
	var err error

	runWithTimeout(t, "webrtcTransport.RestartIce()", func() {
		after, err = transport.RestartIce()
	})

	if err != nil {
		t.Fatalf("RestartIce() error = %v", err)
	}

	if after.UsernameFragment == "" {
		t.Error("RestartIce().UsernameFragment is empty, want the new ufrag")
	}

	if after.Password == "" {
		t.Error("RestartIce().Password is empty, want the new password")
	}

	// The new credentials must differ from the ones the transport was created
	// with, otherwise the ICE restart did nothing.
	if after.UsernameFragment == before.UsernameFragment &&
		after.Password == before.Password {
		t.Error("RestartIce() returned the same credentials, want new ones")
	}
}

// TestE2EDataConsumerSendAndSubchannels exercises the DataConsumer API that
// sends data and manages subchannels, which were never covered before.
func TestE2EDataConsumerSendAndSubchannels(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransportWithSctp(t, router)

	var dataProducer DataProducer
	var err error

	runWithTimeout(t, "transport.ProduceData()", func() {
		dataProducer, err = transport.ProduceData(&DataProducerOptions{
			Label:                new("e2e-send"),
			Protocol:             new("chat"),
			SCTPStreamParameters: &SctpStreamParameters{StreamID: 0, Ordered: new(true)},
		})
	})

	if err != nil {
		t.Fatalf("ProduceData() error = %v", err)
	}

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

	// GetBufferedAmount() is an extra round trip on its own handler.
	var buffered int

	runWithTimeout(t, "dataConsumer.GetBufferedAmount()", func() {
		buffered, err = dataConsumer.GetBufferedAmount()
	})

	if err != nil {
		t.Fatalf("GetBufferedAmount() error = %v", err)
	}

	if buffered < 0 {
		t.Errorf("GetBufferedAmount() = %d, want a non negative amount", buffered)
	}

	runWithTimeout(t, "dataConsumer.SetBufferedAmountLowThreshold()", func() {
		if err := dataConsumer.SetBufferedAmountLowThreshold(1024); err != nil {
			t.Errorf("SetBufferedAmountLowThreshold() error = %v", err)
		}
	})

	// Sending a string message: the PPID is resolved out of the message kind and
	// size, and the returned buffered amount must be a number.
	var sentBuffered uint32

	runWithTimeout(t, "dataConsumer.Send()", func() {
		sentBuffered, err = dataConsumer.Send([]byte("hello"), true, nil)
	})

	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}

	if sentBuffered < 0 {
		t.Errorf("Send() bufferedAmount = %d, want a non negative amount", sentBuffered)
	}

	// An empty message must be accepted too: the SDK replaces it with the 1 byte
	// payload the SCTP stack requires.
	runWithTimeout(t, "dataConsumer.Send(empty)", func() {
		if _, err := dataConsumer.Send([]byte{}, true, nil); err != nil {
			t.Errorf("Send(empty) error = %v", err)
		}
	})

	// Subchannels: set, add, remove. Each is its own request.
	runWithTimeout(t, "dataConsumer.SetSubchannels()", func() {
		if err := dataConsumer.SetSubchannels([]uint16{0, 1}); err != nil {
			t.Errorf("SetSubchannels() error = %v", err)
		}
	})

	runWithTimeout(t, "dataConsumer.AddSubchannel()", func() {
		if err := dataConsumer.AddSubchannel(2); err != nil {
			t.Errorf("AddSubchannel() error = %v", err)
		}
	})

	subchannels := dataConsumer.Subchannels()
	if len(subchannels) == 0 {
		t.Error("Subchannels() is empty, want the subchannels the worker reported")
	}

	runWithTimeout(t, "dataConsumer.RemoveSubchannel()", func() {
		if err := dataConsumer.RemoveSubchannel(2); err != nil {
			t.Errorf("RemoveSubchannel() error = %v", err)
		}
	})
}

// TestE2EDataProducerPauseResume exercises DataProducer.Pause() / Resume() and
// its appData accessors, which were not covered before.
func TestE2EDataProducerPauseResume(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransportWithSctp(t, router)

	var dataProducer DataProducer
	var err error

	runWithTimeout(t, "transport.ProduceData()", func() {
		dataProducer, err = transport.ProduceData(&DataProducerOptions{
			Label:                new("e2e-pause"),
			SCTPStreamParameters: &SctpStreamParameters{StreamID: 1, Ordered: new(true)},
			AppData:              AppData{"foo": "bar"},
		})
	})

	if err != nil {
		t.Fatalf("ProduceData() error = %v", err)
	}

	if got := dataProducer.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	dataProducer.SetAppData(AppData{"foo": "baz"})

	if got := dataProducer.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}

	if dataProducer.Paused() {
		t.Error("Paused() = true, want false on a fresh DataProducer")
	}

	runWithTimeout(t, "dataProducer.Pause()", func() {
		if err := dataProducer.Pause(); err != nil {
			t.Errorf("Pause() error = %v", err)
		}
	})

	if !dataProducer.Paused() {
		t.Error("Paused() = false, want true after Pause()")
	}

	runWithTimeout(t, "dataProducer.Resume()", func() {
		if err := dataProducer.Resume(); err != nil {
			t.Errorf("Resume() error = %v", err)
		}
	})

	if dataProducer.Paused() {
		t.Error("Paused() = true, want false after Resume()")
	}
}

// TestE2EWebRtcServerDump exercises WebRtcServer.Dump(), which reports the
// sockets the server listens on.
func TestE2EWebRtcServerDump(t *testing.T) {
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

	// A transport bound to the server must show up in its dump.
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

	var dump WebRtcServerDump

	runWithTimeout(t, "webRtcServer.Dump()", func() {
		dump, err = server.Dump()
	})

	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump.ID != server.Id() {
		t.Errorf("Dump().ID = %q, want %q", dump.ID, server.Id())
	}

	if len(dump.UDPSockets) == 0 {
		t.Error("Dump().UDPSockets is empty, want the listening socket")
	}

	found := false

	for _, id := range dump.WebRtcTransportIDs {
		if id == transport.ID() {
			found = true

			break
		}
	}

	if !found {
		t.Errorf(
			"Dump().WebRtcTransportIDs = %v, want it to contain %q",
			dump.WebRtcTransportIDs,
			transport.ID(),
		)
	}

	if len(dump.LocalIceUsernameFragments) == 0 {
		t.Error("Dump().LocalIceUsernameFragments is empty, want the transport ufrag")
	}
}

// TestE2EDirectTransportSendRtcp exercises DirectTransport.SendRtcp(), a
// notification-only method which had no coverage.
func TestE2EDirectTransportSendRtcp(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eDirectTransport(t, router)

	// A minimal RTCP Receiver Report: version 2, RR, length 1, SSRC 0.
	runWithTimeout(t, "directTransport.SendRtcp()", func() {
		transport.SendRtcp([]byte{0x80, 0xc9, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00})
	})
}

// TestE2EPlainTransportConnect exercises PlainTransport.Connect(), which binds
// the transport to the remote tuple. It is the counterpart of the PlainTransport
// test which only creates the transport.
func TestE2EPlainTransportConnect(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2ePlainTransport(t, router)

	tuple := transport.Tuple()

	// A PlainTransport with comedia false needs the remote tuple before it can
	// send anything, and Connect() returns the local one.
	var err error

	runWithTimeout(t, "plainTransport.Connect()", func() {
		err = transport.Connect(&PlainTransportConnectParams{
			IP:   new("127.0.0.1"),
			Port: new(uint16(40000)),
		})
	})

	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	if tuple.LocalPort == 0 {
		t.Error("Tuple().LocalPort = 0, want the listening port")
	}
}

// TestE2EPipeTransportConnect exercises PipeTransport.Connect(), which returns
// the tuple the other end must send to.
func TestE2EPipeTransportConnect(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2ePipeTransport(t, router)

	runWithTimeout(t, "pipeTransport.Connect()", func() {
		if err := transport.Connect(PipeTransportConnectParams{
			IP:   "127.0.0.1",
			Port: 40001,
		}); err != nil {
			t.Errorf("Connect() error = %v", err)
		}
	})

	if tuple := transport.Tuple(); tuple.LocalPort == 0 {
		t.Error("Tuple().LocalPort = 0, want the listening port")
	}
}

// TestE2ERouterAppDataAndObserver exercises the Router accessors and its
// observer, which were not covered before.
func TestE2ERouterAppDataAndObserver(t *testing.T) {
	w := e2eWorker(t)

	var router Router
	var err error

	runWithTimeout(t, "CreateRouter()", func() {
		router, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
			},
			AppData: RouterAppData{"foo": "bar"},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter() error = %v", err)
	}

	if got := router.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	router.SetAppData(RouterAppData{"foo": "baz"})

	if got := router.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}

	if router.Observer() == nil {
		t.Error("Observer() = nil, want an observer")
	}

	if router.Id() == "" {
		t.Error("Id() is empty, want the router id")
	}

	if router.Closed() {
		t.Error("Closed() = true, want false on a fresh router")
	}
}

// TestE2EProducerRtpParametersGetter exercises Producer.RTPParameters(), which
// returns the parameters the producer was created with.
func TestE2EProducerRtpParametersGetter(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	params := e2eOpusRtpParameters()

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: params,
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	got := producer.RTPParameters()
	if len(got.Codecs) == 0 {
		t.Fatal("RTPParameters().Codecs is empty, want the codec the producer was created with")
	}

	if got.Codecs[0].MimeType != "audio/opus" {
		t.Errorf("RTPParameters().Codecs[0].MimeType = %q, want audio/opus", got.Codecs[0].MimeType)
	}

	// The transport assigns the CNAME when the producer does not carry one.
	if got.RTCP == nil || got.RTCP.CNAME == nil || *got.RTCP.CNAME == "" {
		t.Error("RTPParameters().RTCP.CNAME is empty, want the one the transport assigned")
	}
}

// TestE2EWebRtcTransportConnect exercises WebRtcTransport.Connect(), which hands
// the client DTLS parameters to the worker. The worker answers with the local
// DTLS role it picked, which the transport then exposes through
// DtlsParameters().Role.
func TestE2EWebRtcTransportConnect(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	// The client side parameters: its own fingerprint and role.
	clientRole := DtlsRole("client")

	var err error

	runWithTimeout(t, "webrtcTransport.Connect()", func() {
		err = transport.Connect(DtlsParameters{
			Role: &clientRole,
			Fingerprints: []DtlsFingerprint{
				{
					Algorithm: SHA256FingerprintAlgorithm,
					Value:     "AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99",
				},
			},
		})
	})

	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	// The worker must have answered a role, so the transport now knows it.
	role := transport.DtlsParameters().Role
	if role == nil || *role == "" {
		t.Error("DtlsParameters().Role is empty, want the role the worker answered")
	}
}

// TestE2EWebRtcTransportConnectWithoutRole exercises the same call without any
// role, which is what the mediasoup client sends: the SDK must let the worker
// decide the DTLS role.
func TestE2EWebRtcTransportConnectWithoutRole(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	transport := e2eWebRtcTransport(t, router)

	var err error

	runWithTimeout(t, "webrtcTransport.Connect()", func() {
		err = transport.Connect(DtlsParameters{
			Fingerprints: []DtlsFingerprint{
				{Algorithm: SHA256FingerprintAlgorithm, Value: "AA:BB"},
			},
		})
	})

	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
}

// TestE2EPipeToRouterDataProducer exercises Router.PipeToRouter() with a
// DataProducer, which goes through pipeDataProducerTo() instead of
// pipeProducerTo(). Like the media variant, KeepID must be false: ids are
// unique per worker.
func TestE2EPipeToRouterDataProducer(t *testing.T) {
	w := e2eWorker(t)
	routerA := e2eRouter(t, w)
	routerB := e2eSmokeRouterOnWorker(t, w)

	transport := e2eWebRtcTransportWithSctp(t, routerA)

	var dataProducer DataProducer
	var err error

	runWithTimeout(t, "transport.ProduceData()", func() {
		dataProducer, err = transport.ProduceData(&DataProducerOptions{
			Label:                new("e2e-pipe"),
			Protocol:             new("chat"),
			SCTPStreamParameters: &SctpStreamParameters{StreamID: 0, Ordered: new(true)},
		})
	})

	if err != nil {
		t.Fatalf("ProduceData() error = %v", err)
	}

	dpid := dataProducer.ID()

	var result PipeToRouterResult

	runWithTimeout(t, "router.PipeToRouter(dataProducer)", func() {
		result, err = routerA.PipeToRouter(&PipeToRouterOptions{
			DataProducerID: &dpid,
			Router:         routerB,
			KeepID:         new(false),
			EnableSctp:     new(true),
		})
	})

	if err != nil {
		t.Fatalf("PipeToRouter(dataProducer) error = %v", err)
	}

	if result.PipeDataConsumer == nil {
		t.Fatal("PipeToRouter().PipeDataConsumer = nil")
	}

	if result.PipeDataProducer == nil {
		t.Fatal("PipeToRouter().PipeDataProducer = nil")
	}

	if result.PipeDataProducer.Label() != "e2e-pipe" {
		t.Errorf(
			"PipeDataProducer.Label() = %q, want e2e-pipe",
			result.PipeDataProducer.Label(),
		)
	}
}
