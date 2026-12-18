package mediasoup

import (
	"testing"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	"github.com/moyozi/mediasoup/internal/events"
)

// newTestChannel builds a Channel without sockets, just enough to dispatch
// notifications to the listeners registered by handleWorkerNotifications().
func newTestChannel() *Channel {
	return &Channel{EventEmmiter: events.New[*Notification.NotificationT]()}
}

// sctpNegotiatedCapabilitiesNotification builds the notification the worker
// sends on TRANSPORT_SCTP_NEGOTIATED_CAPABILITIES.
func sctpNegotiatedCapabilitiesNotification(
	outbound uint16,
	inbound uint16,
) *Notification.NotificationT {
	return &Notification.NotificationT{
		Event: Notification.EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES,
		Body: &Notification.BodyT{
			Type: Notification.BodyTransport_SctpNegotiatedCapabilitiesNotification,
			Value: &transport.SctpNegotiatedCapabilitiesNotificationT{
				NegotiatedCapabilities: &fbssctpassociation.SctpNegotiatedCapabilitiesT{
					NegotiatedMaxOutboundStreams: outbound,
					NegotiatedMaxInboundStreams:  inbound,
				},
			},
		},
	}
}

// TestWebRtcTransportHandlesSctpNegotiatedCapabilities verifies that the
// WebRtcTransport stores the negotiated capabilities announced by the worker
// and exposes them through SctpNegotiatedCapabilities(), mirroring the Node.js
// WebRtcTransport TRANSPORT_SCTP_NEGOTIATED_CAPABILITIES handling.
func TestWebRtcTransportHandlesSctpNegotiatedCapabilities(t *testing.T) {
	channel := newTestChannel()

	tr := NewWebRtcTransport(
		&WebRtcTransportData{},
		TransportInternal{transportId: "webrtc-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	if got := tr.SctpNegotiatedCapabilities(); got != nil {
		t.Fatalf("SctpNegotiatedCapabilities() = %+v, want nil before any notification", got)
	}

	channel.Emit(
		events.EventName("webrtc-transport-id"),
		sctpNegotiatedCapabilitiesNotification(1024, 65535),
	)

	got := tr.SctpNegotiatedCapabilities()
	if got == nil {
		t.Fatal("SctpNegotiatedCapabilities() = nil, want the notified capabilities")
	}

	if got.NegotiatedMaxOutboundStreams != 1024 {
		t.Errorf(
			"NegotiatedMaxOutboundStreams = %d, want 1024",
			got.NegotiatedMaxOutboundStreams,
		)
	}

	if got.NegotiatedMaxInboundStreams != 65535 {
		t.Errorf(
			"NegotiatedMaxInboundStreams = %d, want 65535",
			got.NegotiatedMaxInboundStreams,
		)
	}
}

// TestPlainTransportHandlesSctpNegotiatedCapabilities verifies the same for
// PlainTransport.
func TestPlainTransportHandlesSctpNegotiatedCapabilities(t *testing.T) {
	channel := newTestChannel()

	tr := NewPlainTransport(
		&PlainTransportData{},
		TransportInternal{transportId: "plain-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	if got := tr.SCTPNegotiatedCapabilities(); got != nil {
		t.Fatalf("SCTPNegotiatedCapabilities() = %+v, want nil before any notification", got)
	}

	channel.Emit(
		events.EventName("plain-transport-id"),
		sctpNegotiatedCapabilitiesNotification(512, 1024),
	)

	got := tr.SCTPNegotiatedCapabilities()
	if got == nil {
		t.Fatal("SCTPNegotiatedCapabilities() = nil, want the notified capabilities")
	}

	if got.NegotiatedMaxOutboundStreams != 512 {
		t.Errorf(
			"NegotiatedMaxOutboundStreams = %d, want 512",
			got.NegotiatedMaxOutboundStreams,
		)
	}

	if got.NegotiatedMaxInboundStreams != 1024 {
		t.Errorf(
			"NegotiatedMaxInboundStreams = %d, want 1024",
			got.NegotiatedMaxInboundStreams,
		)
	}
}

// TestPipeTransportHandlesSctpNegotiatedCapabilities verifies the same for
// PipeTransport.
func TestPipeTransportHandlesSctpNegotiatedCapabilities(t *testing.T) {
	channel := newTestChannel()

	tr := NewPipeTransport(
		&PipeTransportData{},
		TransportInternal{transportId: "pipe-transport-id"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
	)

	if got := tr.SCTPNegotiatedCapabilities(); got != nil {
		t.Fatalf("SCTPNegotiatedCapabilities() = %+v, want nil before any notification", got)
	}

	channel.Emit(
		events.EventName("pipe-transport-id"),
		sctpNegotiatedCapabilitiesNotification(2048, 4096),
	)

	got := tr.SCTPNegotiatedCapabilities()
	if got == nil {
		t.Fatal("SCTPNegotiatedCapabilities() = nil, want the notified capabilities")
	}

	if got.NegotiatedMaxOutboundStreams != 2048 {
		t.Errorf(
			"NegotiatedMaxOutboundStreams = %d, want 2048",
			got.NegotiatedMaxOutboundStreams,
		)
	}

	if got.NegotiatedMaxInboundStreams != 4096 {
		t.Errorf(
			"NegotiatedMaxInboundStreams = %d, want 4096",
			got.NegotiatedMaxInboundStreams,
		)
	}
}

// TestHandleSctpNegotiatedCapabilitiesStoresMaxOutboundStreams verifies that
// the transport feeds the allocator, mirroring the Node.js
// handleSctpNegotiatedCapabilities() which stores the max outbound streams.
func TestHandleSctpNegotiatedCapabilitiesStoresMaxOutboundStreams(t *testing.T) {
	channel := newTestChannel()

	tr := NewWebRtcTransport(
		&WebRtcTransportData{},
		TransportInternal{transportId: "webrtc-transport-id-2"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	).(*webRtcTransportImpl)

	if got := tr.sctpStreamIds.negotiatedMaxOutbound(); got != 0 {
		t.Fatalf("negotiatedMaxOutbound() = %d, want 0 before any notification", got)
	}

	channel.Emit(
		events.EventName("webrtc-transport-id-2"),
		sctpNegotiatedCapabilitiesNotification(16, 32),
	)

	if got := tr.sctpStreamIds.negotiatedMaxOutbound(); got != 16 {
		t.Errorf("negotiatedMaxOutbound() = %d, want 16", got)
	}
}

// TestSctpNegotiatedCapabilitiesGetterReturnsAClone verifies the getter does
// not expose the internal value, mirroring the Node.js utils.clone() usage.
func TestSctpNegotiatedCapabilitiesGetterReturnsAClone(t *testing.T) {
	channel := newTestChannel()

	tr := NewWebRtcTransport(
		&WebRtcTransportData{},
		TransportInternal{transportId: "webrtc-transport-id-3"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	channel.Emit(
		events.EventName("webrtc-transport-id-3"),
		sctpNegotiatedCapabilitiesNotification(8, 8),
	)

	first := tr.SctpNegotiatedCapabilities()
	first.NegotiatedMaxOutboundStreams = 12345

	second := tr.SctpNegotiatedCapabilities()
	if second.NegotiatedMaxOutboundStreams != 8 {
		t.Errorf(
			"SctpNegotiatedCapabilities() returned %d after mutating a previous result, want 8",
			second.NegotiatedMaxOutboundStreams,
		)
	}
}

// TestSctpNegotiatedCapabilitiesWithoutCapabilities verifies that a
// notification with no negotiatedCapabilities table does not panic and yields
// zeroed capabilities.
func TestSctpNegotiatedCapabilitiesWithoutCapabilities(t *testing.T) {
	channel := newTestChannel()

	tr := NewWebRtcTransport(
		&WebRtcTransportData{},
		TransportInternal{transportId: "webrtc-transport-id-4"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	channel.Emit(
		events.EventName("webrtc-transport-id-4"),
		&Notification.NotificationT{
			Event: Notification.EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES,
			Body: &Notification.BodyT{
				Type:  Notification.BodyTransport_SctpNegotiatedCapabilitiesNotification,
				Value: &transport.SctpNegotiatedCapabilitiesNotificationT{},
			},
		},
	)

	got := tr.SctpNegotiatedCapabilities()
	if got == nil {
		t.Fatal("SctpNegotiatedCapabilities() = nil, want zeroed capabilities")
	}

	if got.NegotiatedMaxOutboundStreams != 0 || got.NegotiatedMaxInboundStreams != 0 {
		t.Errorf("SctpNegotiatedCapabilities() = %+v, want zero value", got)
	}
}

// TestSctpNegotiatedCapabilitiesDoesNotBreakOtherNotifications verifies that
// adding the new notification branch keeps the existing ones working (the
// SCTP state change notification is handled as before).
func TestSctpNegotiatedCapabilitiesDoesNotBreakOtherNotifications(t *testing.T) {
	channel := newTestChannel()

	tr := NewWebRtcTransport(
		&WebRtcTransportData{},
		TransportInternal{transportId: "webrtc-transport-id-5"},
		channel,
		TransportAppData{},
		func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil },
		func(string) DataProducer { return nil },
		true,
	)

	channel.Emit(
		events.EventName("webrtc-transport-id-5"),
		&Notification.NotificationT{
			Event: Notification.EventTRANSPORT_SCTP_STATE_CHANGE,
			Body: &Notification.BodyT{
				Type: Notification.BodyTransport_SctpStateChangeNotification,
				Value: &transport.SctpStateChangeNotificationT{
					SctpState: fbssctpassociation.SctpStateCONNECTED,
				},
			},
		},
	)

	sctpState := tr.SctpState()
	if sctpState == nil || *sctpState != ConnectedSctpState {
		t.Errorf("SctpState() = %v, want %q", sctpState, ConnectedSctpState)
	}
}
