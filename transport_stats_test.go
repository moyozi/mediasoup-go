package mediasoup

import (
	"testing"

	fbsdirecttransport "github.com/moyozi/mediasoup/internal/FBS/DirectTransport"
	fbspipetransport "github.com/moyozi/mediasoup/internal/FBS/PipeTransport"
	fbsplaintransport "github.com/moyozi/mediasoup/internal/FBS/PlainTransport"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
)

// TestParseBaseTransportStats verifies every field of the FBS Transport.Stats
// is copied into BaseTransportStats, mirroring parseBaseTransportStats() of the
// Node.js Transport module.
func TestParseBaseTransportStats(t *testing.T) {
	fbsStats := &transport.StatsT{
		TransportId:              "transport-id",
		Timestamp:                1234567890,
		SctpState:                new(fbssctpassociation.SctpStateCONNECTED),
		BytesReceived:            1,
		RecvBitrate:              2,
		BytesSent:                3,
		SendBitrate:              4,
		RtpBytesReceived:         5,
		RtpRecvBitrate:           6,
		RtpBytesSent:             7,
		RtpSendBitrate:           8,
		RtxBytesReceived:         9,
		RtxRecvBitrate:           10,
		RtxBytesSent:             11,
		RtxSendBitrate:           12,
		ProbationBytesSent:       13,
		ProbationSendBitrate:     14,
		AvailableOutgoingBitrate: new(uint64(15)),
		AvailableIncomingBitrate: new(uint64(16)),
		MaxIncomingBitrate:       new(uint64(17)),
		MaxOutgoingBitrate:       new(uint64(18)),
		MinOutgoingBitrate:       new(uint64(19)),
		RoundTripTime:            new(float32(20.5)),
	}

	stats := parseBaseTransportStats(fbsStats)

	if stats.TransportID != "transport-id" {
		t.Errorf("TransportID = %q, want transport-id", stats.TransportID)
	}

	if stats.Timestamp != 1234567890 {
		t.Errorf("Timestamp = %d, want 1234567890", stats.Timestamp)
	}

	if stats.SCTPState == nil {
		t.Fatal("SCTPState = nil, want connected")
	}

	if *stats.SCTPState != ConnectedSctpState {
		t.Errorf("SCTPState = %q, want %q", *stats.SCTPState, ConnectedSctpState)
	}

	if stats.BytesReceived != 1 || stats.RecvBitrate != 2 ||
		stats.BytesSent != 3 || stats.SendBitrate != 4 {
		t.Errorf("bytes/bitrate fields not mapped: %+v", stats)
	}

	if stats.RTPBytesReceived != 5 || stats.RTPRecvBitrate != 6 ||
		stats.RTPBytesSent != 7 || stats.RTPSendBitrate != 8 {
		t.Errorf("rtp fields not mapped: %+v", stats)
	}

	if stats.RTXBytesReceived != 9 || stats.RTXRecvBitrate != 10 ||
		stats.RTXBytesSent != 11 || stats.RTXSendBitrate != 12 {
		t.Errorf("rtx fields not mapped: %+v", stats)
	}

	if stats.ProbationBytesSent != 13 || stats.ProbationSendBitrate != 14 {
		t.Errorf("probation fields not mapped: %+v", stats)
	}

	if stats.AvailableOutgoingBitrate == nil || *stats.AvailableOutgoingBitrate != 15 {
		t.Errorf("AvailableOutgoingBitrate = %v, want 15", stats.AvailableOutgoingBitrate)
	}

	if stats.AvailableIncomingBitrate == nil || *stats.AvailableIncomingBitrate != 16 {
		t.Errorf("AvailableIncomingBitrate = %v, want 16", stats.AvailableIncomingBitrate)
	}

	if stats.MaxIncomingBitrate == nil || *stats.MaxIncomingBitrate != 17 {
		t.Errorf("MaxIncomingBitrate = %v, want 17", stats.MaxIncomingBitrate)
	}

	if stats.MaxOutgoingBitrate == nil || *stats.MaxOutgoingBitrate != 18 {
		t.Errorf("MaxOutgoingBitrate = %v, want 18", stats.MaxOutgoingBitrate)
	}

	if stats.MinOutgoingBitrate == nil || *stats.MinOutgoingBitrate != 19 {
		t.Errorf("MinOutgoingBitrate = %v, want 19", stats.MinOutgoingBitrate)
	}

	if stats.RoundTripTime == nil {
		t.Fatal("RoundTripTime = nil, want 20.5")
	}

	if *stats.RoundTripTime != 20.5 {
		t.Errorf("RoundTripTime = %v, want 20.5", *stats.RoundTripTime)
	}
}

// TestParseBaseTransportStatsWithNilOptionals verifies that optional fields
// are left nil when absent in the FBS table.
func TestParseBaseTransportStatsWithNilOptionals(t *testing.T) {
	stats := parseBaseTransportStats(&transport.StatsT{TransportId: "id"})

	if stats.SCTPState != nil {
		t.Errorf("SCTPState = %v, want nil", stats.SCTPState)
	}

	if stats.RoundTripTime != nil {
		t.Errorf("RoundTripTime = %v, want nil", stats.RoundTripTime)
	}

	if stats.AvailableOutgoingBitrate != nil {
		t.Errorf("AvailableOutgoingBitrate = %v, want nil", stats.AvailableOutgoingBitrate)
	}
}

// TestParseBaseTransportStatsNilStats verifies the nil safety of
// parseBaseTransportStats().
func TestParseBaseTransportStatsNilStats(t *testing.T) {
	stats := parseBaseTransportStats(nil)

	if stats.TransportID != "" {
		t.Errorf("TransportID = %q, want empty", stats.TransportID)
	}
}

// TestToTransportTuple verifies the FBS Tuple to TransportTuple conversion,
// including the deprecated localIp mirrored from localAddress.
func TestToTransportTuple(t *testing.T) {
	tuple := toTransportTuple(&transport.TupleT{
		LocalAddress: "10.0.0.1",
		LocalPort:    44444,
		RemoteIp:     "10.0.0.2",
		RemotePort:   55555,
		Protocol:     transport.ProtocolUDP,
	})

	if tuple == nil {
		t.Fatal("toTransportTuple() = nil, want a tuple")
	}

	if tuple.LocalIP != "10.0.0.1" || tuple.LocalAddress != "10.0.0.1" {
		t.Errorf("local address fields not mapped: %+v", tuple)
	}

	if tuple.LocalPort != 44444 {
		t.Errorf("LocalPort = %d, want 44444", tuple.LocalPort)
	}

	if tuple.RemoteIP == nil || *tuple.RemoteIP != "10.0.0.2" {
		t.Errorf("RemoteIP = %v, want 10.0.0.2", tuple.RemoteIP)
	}

	if tuple.RemotePort == nil || *tuple.RemotePort != 55555 {
		t.Errorf("RemotePort = %v, want 55555", tuple.RemotePort)
	}

	if tuple.Protocol != UDPTransportProtocol {
		t.Errorf("Protocol = %q, want %q", tuple.Protocol, UDPTransportProtocol)
	}

	if toTransportTuple(nil) != nil {
		t.Error("toTransportTuple(nil) != nil")
	}
}

// TestParseWebRtcTransportGetStatsResponse verifies the WebRtcTransport stats
// parsing, mirroring the Node.js WebRtcTransport parseGetStatsResponse().
func TestParseWebRtcTransportGetStatsResponse(t *testing.T) {
	stat := parseWebRtcTransportGetStatsResponse(&fbswebrtctransport.GetStatsResponseT{
		Base:     &transport.StatsT{TransportId: "webrtc-id"},
		IceRole:  fbswebrtctransport.IceRoleCONTROLLED,
		IceState: fbswebrtctransport.IceStateCONNECTED,
		IceSelectedTuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44444,
			RemoteIp:     "10.0.0.2",
			RemotePort:   55555,
			Protocol:     transport.ProtocolUDP,
		},
		DtlsState: fbswebrtctransport.DtlsStateCONNECTED,
	})

	if stat.Type != "webrtc-transport" {
		t.Errorf("Type = %q, want webrtc-transport", stat.Type)
	}

	if stat.TransportID != "webrtc-id" {
		t.Errorf("TransportID = %q, want webrtc-id", stat.TransportID)
	}

	if stat.IceRole != "controlled" {
		t.Errorf("IceRole = %q, want controlled", stat.IceRole)
	}

	if stat.IceState != ConnectedIceState {
		t.Errorf("IceState = %q, want %q", stat.IceState, ConnectedIceState)
	}

	if stat.DtlsState != ConnectedDtlsState {
		t.Errorf("DtlsState = %q, want %q", stat.DtlsState, ConnectedDtlsState)
	}

	if stat.IceSelectedTuple == nil || stat.IceSelectedTuple.LocalPort != 44444 {
		t.Errorf("IceSelectedTuple = %+v, want local port 44444", stat.IceSelectedTuple)
	}
}

// TestParseWebRtcTransportGetStatsResponseWithoutSelectedTuple verifies that a
// missing iceSelectedTuple stays nil.
func TestParseWebRtcTransportGetStatsResponseWithoutSelectedTuple(t *testing.T) {
	stat := parseWebRtcTransportGetStatsResponse(&fbswebrtctransport.GetStatsResponseT{})

	if stat.IceSelectedTuple != nil {
		t.Errorf("IceSelectedTuple = %+v, want nil", stat.IceSelectedTuple)
	}
}

// TestParsePlainTransportGetStatsResponse verifies the PlainTransport stats
// parsing.
func TestParsePlainTransportGetStatsResponse(t *testing.T) {
	stat := parsePlainTransportGetStatsResponse(&fbsplaintransport.GetStatsResponseT{
		Base:    &transport.StatsT{TransportId: "plain-id"},
		RtcpMux: true,
		Comedia: true,
		Tuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44444,
			Protocol:     transport.ProtocolUDP,
		},
		RtcpTuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44445,
			Protocol:     transport.ProtocolUDP,
		},
	})

	if stat.Type != "plain-rtp-transport" {
		t.Errorf("Type = %q, want plain-rtp-transport", stat.Type)
	}

	if !stat.RTCPMux || !stat.Comedia {
		t.Errorf("rtcpMux/comedia = %v/%v, want true/true", stat.RTCPMux, stat.Comedia)
	}

	if stat.Tuple.LocalPort != 44444 {
		t.Errorf("Tuple.LocalPort = %d, want 44444", stat.Tuple.LocalPort)
	}

	if stat.RTCPTuple == nil || stat.RTCPTuple.LocalPort != 44445 {
		t.Errorf("RTCPTuple = %+v, want local port 44445", stat.RTCPTuple)
	}
}

// TestParsePlainTransportGetStatsResponseWithoutRtcpTuple verifies that a
// missing rtcpTuple stays nil.
func TestParsePlainTransportGetStatsResponseWithoutRtcpTuple(t *testing.T) {
	stat := parsePlainTransportGetStatsResponse(&fbsplaintransport.GetStatsResponseT{})

	if stat.RTCPTuple != nil {
		t.Errorf("RTCPTuple = %+v, want nil", stat.RTCPTuple)
	}
}

// TestParsePipeTransportGetStatsResponse verifies the PipeTransport stats
// parsing.
func TestParsePipeTransportGetStatsResponse(t *testing.T) {
	stat := parsePipeTransportGetStatsResponse(&fbspipetransport.GetStatsResponseT{
		Base: &transport.StatsT{TransportId: "pipe-id"},
		Tuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44444,
			Protocol:     transport.ProtocolUDP,
		},
	})

	if stat.Type != "pipe-transport" {
		t.Errorf("Type = %q, want pipe-transport", stat.Type)
	}

	if stat.TransportID != "pipe-id" {
		t.Errorf("TransportID = %q, want pipe-id", stat.TransportID)
	}

	if stat.Tuple.LocalPort != 44444 {
		t.Errorf("Tuple.LocalPort = %d, want 44444", stat.Tuple.LocalPort)
	}
}

// TestParseDirectTransportGetStatsResponse verifies the DirectTransport stats
// parsing.
func TestParseDirectTransportGetStatsResponse(t *testing.T) {
	stat := parseDirectTransportGetStatsResponse(&fbsdirecttransport.GetStatsResponseT{
		Base: &transport.StatsT{TransportId: "direct-id", SendBitrate: 42},
	})

	if stat.Type != "direct-transport" {
		t.Errorf("Type = %q, want direct-transport", stat.Type)
	}

	if stat.TransportID != "direct-id" {
		t.Errorf("TransportID = %q, want direct-id", stat.TransportID)
	}

	if stat.SendBitrate != 42 {
		t.Errorf("SendBitrate = %d, want 42", stat.SendBitrate)
	}
}
