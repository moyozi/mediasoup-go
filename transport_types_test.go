package mediasoup

import (
	"testing"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	fbstransport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
	"github.com/moyozi/mediasoup/internal/events"
)

// These tests cover the four Transport flavours and the WebRtcServer without a
// worker: the objects are built directly so that their getters, their state
// machine and the notifications the worker sends can be checked in isolation.

// testWebRtcTransport builds a WebRtcTransport on the given channel.
func testWebRtcTransport(
	channel *Channel,
	transportId string,
	data *WebRtcTransportData,
) WebRtcTransport {
	if data == nil {
		data = &WebRtcTransportData{}
	}

	return NewWebRtcTransport(
		data,
		TransportInternal{transportId: transportId},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)
}

// TestWebRtcTransportGetters verifies that the getters of a WebRtcTransport
// reflect the data the worker gave when the transport was created.
func TestWebRtcTransportGetters(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", &WebRtcTransportData{
		iceRole:   ControlledIceRole,
		iceState:  NewIceState,
		dtlsState: NewDtlsState,
		iceParameters: IceParameters{
			UsernameFragment: "ufrag",
			Password:         "pwd",
		},
		iceCandidates: []*IceCandidate{{Foundation: "udpcandidate"}},
		dtlsParameters: DtlsParameters{
			Role:         new(DtlsRole("auto")),
			Fingerprints: []DtlsFingerprint{{Algorithm: "sha-256", Value: "AA:BB"}},
		},
		sctpParameters: &SctpParameters{Port: 5000},
		sctpState:      NewSctpState,
	})

	if got := transport.Type(); got != "webrtc" {
		t.Errorf("Type() = %q, want webrtc", got)
	}

	if got := transport.ID(); got != "webrtc-transport-id" {
		t.Errorf("ID() = %q, want webrtc-transport-id", got)
	}

	// A WebRtcTransport is always the controlled side.
	if got := transport.IceRole(); got != "controlled" {
		t.Errorf("IceRole() = %q, want controlled", got)
	}

	if got := transport.IceState(); got != NewIceState {
		t.Errorf("IceState() = %q, want %q", got, NewIceState)
	}

	if params := transport.IceParameters(); params.UsernameFragment != "ufrag" {
		t.Errorf("IceParameters() = %+v, want ufrag", params)
	}

	if candidates := transport.IceCandidates(); len(candidates) != 1 {
		t.Errorf("IceCandidates() = %d candidates, want 1", len(candidates))
	}

	if got := transport.DtlsState(); got != NewDtlsState {
		t.Errorf("DtlsState() = %q, want %q", got, NewDtlsState)
	}

	if params := transport.DtlsParameters(); len(params.Fingerprints) != 1 {
		t.Errorf("DtlsParameters() = %+v, want 1 fingerprint", params)
	}

	if params := transport.SctpParameters(); params == nil || params.Port != 5000 {
		t.Errorf("SctpParameters() = %+v, want port 5000", params)
	}

	if state := transport.SctpState(); state == nil || *state != NewSctpState {
		t.Errorf("SctpState() = %v, want %q", state, NewSctpState)
	}

	// No DTLS connection yet, so no remote certificate.
	if cert := transport.DtlsRemoteCert(); cert != nil {
		t.Errorf("DtlsRemoteCert() = %v, want nil before a DTLS connection", *cert)
	}

	// No ICE connection yet, so no selected tuple.
	if tuple := transport.IceSelectedTuple(); tuple != nil {
		t.Errorf("IceSelectedTuple() = %+v, want nil before an ICE connection", tuple)
	}

	if transport.Closed() {
		t.Error("Closed() = true, want false on a fresh transport")
	}
}

// TestWebRtcTransportClose verifies that Close() marks the transport closed and
// resets the ICE / DTLS / SCTP states, like the Node.js implementation.
func TestWebRtcTransportClose(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", &WebRtcTransportData{
		iceState:         NewIceState,
		dtlsState:        NewDtlsState,
		sctpState:        NewSctpState,
		iceSelectedTuple: &TransportTuple{LocalPort: 1234},
	})

	transport.Close()

	if !transport.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if got := transport.IceState(); got != "closed" {
		t.Errorf("IceState() = %q, want closed", got)
	}

	if got := transport.DtlsState(); got != "closed" {
		t.Errorf("DtlsState() = %q, want closed", got)
	}

	if state := transport.SctpState(); state == nil || *state != "closed" {
		t.Errorf("SctpState() = %v, want closed", state)
	}

	if tuple := transport.IceSelectedTuple(); tuple != nil {
		t.Errorf("IceSelectedTuple() = %+v, want nil after Close()", tuple)
	}
}

// TestWebRtcTransportListenServerClosed verifies the state a transport bound to
// a WebRtcServer ends up in when that server is closed.
func TestWebRtcTransportListenServerClosed(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", &WebRtcTransportData{
		iceState:  NewIceState,
		dtlsState: NewDtlsState,
	})

	listenServerClosed := 0
	transport.On("listenserverclose", func(WebRtcTransportEvents) { listenServerClosed++ })

	transport.ListenServerClosed()

	if !transport.Closed() {
		t.Error("Closed() = false, want true after ListenServerClosed()")
	}

	if listenServerClosed == 0 {
		t.Error("listenserverclose was not emitted")
	}

	if got := transport.IceState(); got != "closed" {
		t.Errorf("IceState() = %q, want closed", got)
	}
}

// TestWebRtcTransportIceStateChangeNotification verifies that the
// WEBRTCTRANSPORT_ICE_STATE_CHANGE notification updates the state and emits the
// event on both the transport and its observer.
func TestWebRtcTransportIceStateChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	var got IceState
	observerEmitted := 0

	transport.On("icestatechange", func(arg WebRtcTransportEvents) {
		if arg.IceStateChange != nil {
			got = arg.IceStateChange.Arg1
		}
	})
	transport.Observer().On("icestatechange", func(WebRtcTransportObserverEvents) {
		observerEmitted++
	})

	channel.Emit(events.EventName("webrtc-transport-id"), &Notification.NotificationT{
		HandlerId: "webrtc-transport-id",
		Event:     Notification.EventWEBRTCTRANSPORT_ICE_STATE_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyWebRtcTransport_IceStateChangeNotification,
			Value: &fbswebrtctransport.IceStateChangeNotificationT{
				IceState: fbswebrtctransport.IceStateCONNECTED,
			},
		},
	})

	if got != ConnectedIceState {
		t.Errorf("icestatechange = %q, want %q", got, ConnectedIceState)
	}

	if got := transport.IceState(); got != ConnectedIceState {
		t.Errorf("IceState() = %q, want %q", got, ConnectedIceState)
	}

	if observerEmitted != 1 {
		t.Errorf("observer icestatechange emitted %d times, want 1", observerEmitted)
	}
}

// TestWebRtcTransportDtlsStateChangeNotification verifies that the
// WEBRTCTRANSPORT_DTLS_STATE_CHANGE notification stores the remote certificate
// only once DTLS is connected, like the Node.js implementation.
func TestWebRtcTransportDtlsStateChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	channel.Emit(events.EventName("webrtc-transport-id"), &Notification.NotificationT{
		HandlerId: "webrtc-transport-id",
		Event:     Notification.EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyWebRtcTransport_DtlsStateChangeNotification,
			Value: &fbswebrtctransport.DtlsStateChangeNotificationT{
				DtlsState:  fbswebrtctransport.DtlsStateCONNECTING,
				RemoteCert: "cert",
			},
		},
	})

	if got := transport.DtlsState(); got != "connecting" {
		t.Errorf("DtlsState() = %q, want connecting", got)
	}

	// The certificate must not be stored while DTLS is only connecting.
	if cert := transport.DtlsRemoteCert(); cert != nil {
		t.Errorf("DtlsRemoteCert() = %v, want nil while connecting", *cert)
	}

	channel.Emit(events.EventName("webrtc-transport-id"), &Notification.NotificationT{
		HandlerId: "webrtc-transport-id",
		Event:     Notification.EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyWebRtcTransport_DtlsStateChangeNotification,
			Value: &fbswebrtctransport.DtlsStateChangeNotificationT{
				DtlsState:  fbswebrtctransport.DtlsStateCONNECTED,
				RemoteCert: "cert",
			},
		},
	})

	if got := transport.DtlsState(); got != ConnectedDtlsState {
		t.Errorf("DtlsState() = %q, want %q", got, ConnectedDtlsState)
	}

	cert := transport.DtlsRemoteCert()
	if cert == nil || *cert != "cert" {
		t.Errorf("DtlsRemoteCert() = %v, want cert once DTLS is connected", cert)
	}
}

// TestWebRtcTransportIceSelectedTupleChangeNotification verifies that the
// selected tuple notification is forwarded with the addresses the worker sent.
func TestWebRtcTransportIceSelectedTupleChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	var got *TransportTuple
	transport.On("iceselectedtuplechange", func(arg WebRtcTransportEvents) {
		if arg.IceSelectedTupleChange != nil {
			tuple := arg.IceSelectedTupleChange.Arg1
			got = &tuple
		}
	})

	channel.Emit(events.EventName("webrtc-transport-id"), &Notification.NotificationT{
		HandlerId: "webrtc-transport-id",
		Event:     Notification.EventWEBRTCTRANSPORT_ICE_SELECTED_TUPLE_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyWebRtcTransport_IceSelectedTupleChangeNotification,
			Value: &fbswebrtctransport.IceSelectedTupleChangeNotificationT{
				Tuple: &fbstransport.TupleT{
					LocalAddress: "10.0.0.1",
					LocalPort:    44444,
					RemoteIp:     "10.0.0.2",
					RemotePort:   55555,
					Protocol:     fbstransport.ProtocolUDP,
				},
			},
		},
	})

	if got == nil {
		t.Fatal("iceselectedtuplechange was not emitted")
	}

	if got.LocalIP != "10.0.0.1" || got.LocalPort != 44444 {
		t.Errorf("local tuple = %s:%d, want 10.0.0.1:44444", got.LocalIP, got.LocalPort)
	}

	if got.RemoteIP == nil || *got.RemoteIP != "10.0.0.2" {
		t.Errorf("RemoteIP = %v, want 10.0.0.2", got.RemoteIP)
	}

	if tuple := transport.IceSelectedTuple(); tuple == nil || tuple.LocalPort != 44444 {
		t.Errorf("IceSelectedTuple() = %+v, want the notified tuple", tuple)
	}
}

// TestWebRtcTransportSctpStateChangeNotification verifies the SCTP state
// notification, which is shared by every transport type.
func TestWebRtcTransportSctpStateChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	sctpStateChange := 0
	transport.On("sctpstatechange", func(WebRtcTransportEvents) { sctpStateChange++ })

	channel.Emit(events.EventName("webrtc-transport-id"), &Notification.NotificationT{
		HandlerId: "webrtc-transport-id",
		Event:     Notification.EventTRANSPORT_SCTP_STATE_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyTransport_SctpStateChangeNotification,
			Value: &fbstransport.SctpStateChangeNotificationT{
				SctpState: fbssctpassociation.SctpStateCONNECTED,
			},
		},
	})

	if sctpStateChange != 1 {
		t.Errorf("sctpstatechange emitted %d times, want 1", sctpStateChange)
	}

	if state := transport.SctpState(); state == nil || *state != ConnectedSctpState {
		t.Errorf("SctpState() = %v, want %q", state, ConnectedSctpState)
	}
}

// TestWebRtcTransportAppData verifies the appData accessors of a Transport.
func TestWebRtcTransportAppData(t *testing.T) {
	channel := lifecycleChannel()
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	transport.SetAppData(TransportAppData{"foo": "bar"})

	if got := transport.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}
}

// TestPlainTransportGetters verifies the PlainTransport specific getters.
func TestPlainTransportGetters(t *testing.T) {
	channel := lifecycleChannel()
	transport := NewPlainTransport(
		&PlainTransportData{
			tuple:          TransportTuple{LocalPort: 1234, Protocol: UDPTransportProtocol},
			rtcpTuple:      &TransportTuple{LocalPort: 1235, Protocol: UDPTransportProtocol},
			sctpParameters: &SctpParameters{Port: 5000},
			sctpState:      NewSctpState,
			srtpParameters: &SrtpParameters{CryptoSuite: "AES_CM_128_HMAC_SHA1_80"},
		},
		TransportInternal{transportId: "plain-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	if got := transport.Type(); got != "plain" {
		t.Errorf("Type() = %q, want plain", got)
	}

	if tuple := transport.Tuple(); tuple.LocalPort != 1234 {
		t.Errorf("Tuple() = %+v, want local port 1234", tuple)
	}

	if tuple := transport.RTCPTuple(); tuple == nil || tuple.LocalPort != 1235 {
		t.Errorf("RTCPTuple() = %+v, want local port 1235", tuple)
	}

	if params := transport.SCTPParameters(); params == nil || params.Port != 5000 {
		t.Errorf("SCTPParameters() = %+v, want port 5000", params)
	}

	if got := transport.SCTPState(); got != NewSctpState {
		t.Errorf("SCTPState() = %q, want %q", got, NewSctpState)
	}

	if params := transport.SRTPParameters(); params == nil ||
		params.CryptoSuite != "AES_CM_128_HMAC_SHA1_80" {
		t.Errorf("SRTPParameters() = %+v, want the SRTP parameters", params)
	}
}

// TestPlainTransportCloseSetsSctpStateClosed verifies that closing a
// PlainTransport reports the SCTP state as closed, like the Node.js code.
func TestPlainTransportCloseSetsSctpStateClosed(t *testing.T) {
	channel := lifecycleChannel()
	transport := NewPlainTransport(
		&PlainTransportData{sctpState: NewSctpState},
		TransportInternal{transportId: "plain-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	transport.Close()

	if !transport.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if got := transport.SCTPState(); got != ClosedSctpState {
		t.Errorf("SCTPState() = %q, want %q", got, ClosedSctpState)
	}
}

// TestPipeTransportGetters verifies the PipeTransport specific getters.
func TestPipeTransportGetters(t *testing.T) {
	channel := lifecycleChannel()
	transport := NewPipeTransport(
		&PipeTransportData{
			tuple:                      TransportTuple{LocalPort: 2234, Protocol: UDPTransportProtocol},
			sctpParameters:             &SctpParameters{Port: 5000},
			sctpState:                  NewSctpState,
			srtpParameters:             &SrtpParameters{CryptoSuite: "AES_CM_128_HMAC_SHA1_80"},
			sctpNegotiatedCapabilities: &SctpNegotiatedCapabilities{NegotiatedMaxOutboundStreams: 1024},
		},
		TransportInternal{transportId: "pipe-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
	)

	if got := transport.Type(); got != "pipe" {
		t.Errorf("Type() = %q, want pipe", got)
	}

	if tuple := transport.Tuple(); tuple.LocalPort != 2234 {
		t.Errorf("Tuple() = %+v, want local port 2234", tuple)
	}

	if params := transport.SCTPParameters(); params == nil || params.Port != 5000 {
		t.Errorf("SCTPParameters() = %+v, want port 5000", params)
	}

	if state := transport.SCTPState(); state == nil || *state != NewSctpState {
		t.Errorf("SCTPState() = %v, want %q", state, NewSctpState)
	}

	if params := transport.SRTPParameters(); params == nil ||
		params.CryptoSuite != "AES_CM_128_HMAC_SHA1_80" {
		t.Errorf("SRTPParameters() = %+v, want the SRTP parameters", params)
	}

	capabilities := transport.SCTPNegotiatedCapabilities()
	if capabilities == nil || capabilities.NegotiatedMaxOutboundStreams != 1024 {
		t.Errorf("SCTPNegotiatedCapabilities() = %+v, want 1024 outbound streams", capabilities)
	}

	// The getter must return a copy, as the notification may overwrite the
	// stored value later.
	capabilities.NegotiatedMaxOutboundStreams = 1

	if again := transport.SCTPNegotiatedCapabilities(); again.NegotiatedMaxOutboundStreams != 1024 {
		t.Errorf("SCTPNegotiatedCapabilities() = %+v, want the stored value", again)
	}
}

// TestDirectTransportGetters verifies the DirectTransport specific getters and
// its no-op Connect().
func TestDirectTransportGetters(t *testing.T) {
	channel := lifecycleChannel()
	transport := NewDirectTransport(
		&DirectTransportData{},
		TransportInternal{transportId: "direct-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
	)

	if got := transport.Type(); got != "direct" {
		t.Errorf("Type() = %q, want direct", got)
	}

	// Connect() is a no-op on a DirectTransport, which has no ICE nor DTLS.
	if err := transport.Connect(); err != nil {
		t.Errorf("Connect() error = %v, want nil", err)
	}

	if transport.Observer() == nil {
		t.Error("Observer() = nil, want an observer")
	}
}

// TestDirectTransportClose verifies that Close() emits "@close" once.
func TestDirectTransportClose(t *testing.T) {
	channel := lifecycleChannel()
	transport := NewDirectTransport(
		&DirectTransportData{},
		TransportInternal{transportId: "direct-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
	)

	closeEvents := 0
	transport.On("@close", func(DirectTransportEvents) { closeEvents++ })

	transport.Close()
	transport.Close()

	if !transport.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if closeEvents != 1 {
		t.Errorf("@close emitted %d times, want 1", closeEvents)
	}
}

// TestWebRtcServerLifecycle verifies the WebRtcServer accessors and the events
// its Close() emits.
func TestWebRtcServerLifecycle(t *testing.T) {
	channel := lifecycleChannel()
	server := NewWebRtcServer("webrtc-server-id", channel, WebRtcServerAppData{"foo": "bar"})

	if got := server.Id(); got != "webrtc-server-id" {
		t.Errorf("Id() = %q, want webrtc-server-id", got)
	}

	if got := server.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	server.SetAppData(WebRtcServerAppData{"foo": "baz"})

	if got := server.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}

	if server.Closed() {
		t.Error("Closed() = true, want false on a fresh server")
	}

	atClose, observerClose := 0, 0
	server.On("@close", func(WebRtcServerEvents) { atClose++ })
	server.Observer().On("close", func(WebRtcServerObserverEvents) { observerClose++ })

	server.Close()
	server.Close()

	if !server.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if atClose != 1 {
		t.Errorf("@close emitted %d times, want 1", atClose)
	}

	if observerClose != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerClose)
	}
}

// TestWebRtcServerWorkerClosed verifies that a worker close closes the server
// and emits the workerclose event, without sending any request.
func TestWebRtcServerWorkerClosed(t *testing.T) {
	channel := lifecycleChannel()
	server := NewWebRtcServer("webrtc-server-id", channel, WebRtcServerAppData{})

	workerClose := 0
	server.On("workerclose", func(WebRtcServerEvents) { workerClose++ })

	server.WorkerClosed()
	server.WorkerClosed()

	if !server.Closed() {
		t.Error("Closed() = false, want true after WorkerClosed()")
	}

	if workerClose != 1 {
		t.Errorf("workerclose emitted %d times, want 1", workerClose)
	}
}

// TestWebRtcServerHandleWebRtcTransport verifies that a transport bound to the
// server is tracked: the server emits webrtctransporthandled when it is added
// and webrtctransportunhandled when it closes.
func TestWebRtcServerHandleWebRtcTransport(t *testing.T) {
	channel := lifecycleChannel()
	server := NewWebRtcServer("webrtc-server-id", channel, WebRtcServerAppData{})
	transport := testWebRtcTransport(channel, "webrtc-transport-id", nil)

	handled, unhandled := 0, 0
	server.Observer().On("webrtctransporthandled", func(WebRtcServerObserverEvents) { handled++ })
	server.Observer().On("webrtctransportunhandled", func(WebRtcServerObserverEvents) { unhandled++ })

	server.HandleWebRtcTransport(transport)

	if handled != 1 {
		t.Errorf("webrtctransporthandled emitted %d times, want 1", handled)
	}

	// Closing the transport makes the server forget about it.
	transport.Close()

	if unhandled != 1 {
		t.Errorf("webrtctransportunhandled emitted %d times, want 1", unhandled)
	}
}
