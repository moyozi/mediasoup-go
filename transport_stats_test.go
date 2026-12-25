package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	dtlstypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DTLS/Types"
	icetypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ICE/Types"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
)

// TestParseTransportStats verifies every field of the FBS TransportStats is
// copied into TransportStats, mirroring statsFromFbs() of the Node.js
// fbsConversions module.
func TestParseTransportStats(t *testing.T) {
	fbsStats := &rtc.TransportStatsT{
		Id:                            "transport-id",
		Timestamp:                     1234567890,
		PacketsReceived:               100,
		PacketsSent:                   200,
		BytesReceived:                 1,
		BytesSent:                     3,
		RecvBitrate:                   2,
		SendBitrate:                   4,
		RtpBytesReceived:              5,
		RtpBytesSent:                  7,
		RecvRtpBitrate:                6,
		SendRtpBitrate:                8,
		RetransmittedRtpBytesReceived: 9,
		RetransmittedRtpBytesSent:     11,
		RecvRetransmittedRtpBitrate:   10,
		SendRetransmittedRtpBitrate:   12,
		ProbationRtpBytesSent:         13,
		SendProbationRtpBitrate:       14,
		AvailableOutgoingBitrate:      new(uint64(15)),
		AvailableIncomingBitrate:      new(uint64(16)),
		RoundTripTime:                 new(20.5),
		IceRole:                       new(icetypes.IceRoleCONTROLLED),
		IceState:                      new(icetypes.IceStateCONNECTED),
		DtlsState:                     new(dtlstypes.DtlsStateCONNECTED),
		SctpState:                     new(sctptypes.SctpStateCONNECTED),
		SelectedTupleChanges:          new(uint32(3)),
		IceLocalUsernameFragment:      "ufrag",
		SelectedTupleId:               "tuple-id",
		DtlsRole:                      "client",
		TlsVersion:                    "DTLS1.2",
		DtlsCipher:                    "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256",
		TlsGroup:                      "X25519",
		LocalCertificateId:            "local-cert",
		RemoteCertificateId:           "remote-cert",
		SrtpCipher:                    "AES_CM_128_HMAC_SHA1_80",
	}

	stats := parseTransportStats(fbsStats)

	if stats.ID != "transport-id" {
		t.Errorf("ID = %q, want transport-id", stats.ID)
	}

	if stats.Type != "transport" {
		t.Errorf("Type = %q, want transport", stats.Type)
	}

	if stats.Timestamp != 1234567890 {
		t.Errorf("Timestamp = %d, want 1234567890", stats.Timestamp)
	}

	if stats.BytesReceived != 1 || stats.RecvBitrate != 2 ||
		stats.BytesSent != 3 || stats.SendBitrate != 4 {
		t.Errorf("bytes/bitrate fields not mapped: %+v", stats)
	}

	if stats.RtpBytesReceived != 5 || stats.RecvRtpBitrate != 6 ||
		stats.RtpBytesSent != 7 || stats.SendRtpBitrate != 8 {
		t.Errorf("rtp fields not mapped: %+v", stats)
	}

	if stats.RetransmittedRtpBytesReceived != 9 || stats.RecvRetransmittedRtpBitrate != 10 ||
		stats.RetransmittedRtpBytesSent != 11 || stats.SendRetransmittedRtpBitrate != 12 {
		t.Errorf("rtx fields not mapped: %+v", stats)
	}

	if stats.ProbationRtpBytesSent != 13 || stats.SendProbationRtpBitrate != 14 {
		t.Errorf("probation fields not mapped: %+v", stats)
	}

	if stats.AvailableOutgoingBitrate == nil || *stats.AvailableOutgoingBitrate != 15 {
		t.Errorf("AvailableOutgoingBitrate = %v, want 15", stats.AvailableOutgoingBitrate)
	}

	if stats.AvailableIncomingBitrate == nil || *stats.AvailableIncomingBitrate != 16 {
		t.Errorf("AvailableIncomingBitrate = %v, want 16", stats.AvailableIncomingBitrate)
	}

	if stats.RoundTripTime == nil || *stats.RoundTripTime != 20.5 {
		t.Errorf("RoundTripTime = %v, want 20.5", stats.RoundTripTime)
	}

	if stats.SelectedTupleChanges == nil || *stats.SelectedTupleChanges != 3 {
		t.Errorf("SelectedTupleChanges = %v, want 3", stats.SelectedTupleChanges)
	}

	if stats.IceRole == nil || *stats.IceRole != ControlledIceRole {
		t.Errorf("IceRole = %v, want %q", *stats.IceRole, ControlledIceRole)
	}

	if stats.IceState == nil || *stats.IceState != ConnectedIceState {
		t.Errorf("IceState = %v, want %q", *stats.IceState, ConnectedIceState)
	}

	if stats.DtlsState == nil || *stats.DtlsState != ConnectedDtlsState {
		t.Errorf("DtlsState = %v, want %q", *stats.DtlsState, ConnectedDtlsState)
	}

	if stats.SctpState == nil || *stats.SctpState != ConnectedSctpState {
		t.Errorf("SctpState = %v, want %q", *stats.SctpState, ConnectedSctpState)
	}

	if stats.IceLocalUsernameFragment == nil || *stats.IceLocalUsernameFragment != "ufrag" {
		t.Errorf("IceLocalUsernameFragment = %v, want ufrag", stats.IceLocalUsernameFragment)
	}

	if stats.SelectedTupleID == nil || *stats.SelectedTupleID != "tuple-id" {
		t.Errorf("SelectedTupleID = %v, want tuple-id", stats.SelectedTupleID)
	}

	if stats.SrtpCipher == nil || *stats.SrtpCipher != "AES_CM_128_HMAC_SHA1_80" {
		t.Errorf("SrtpCipher = %v, want AES_CM_128_HMAC_SHA1_80", stats.SrtpCipher)
	}
}

// TestParseTransportStatsWithNilOptionals verifies that optional fields are
// left nil when absent in the FBS table, and that an empty string is not
// turned into a pointer.
func TestParseTransportStatsWithNilOptionals(t *testing.T) {
	stats := parseTransportStats(&rtc.TransportStatsT{Id: "id"})

	if stats.IceRole != nil {
		t.Errorf("IceRole = %v, want nil", stats.IceRole)
	}

	if stats.IceState != nil {
		t.Errorf("IceState = %v, want nil", stats.IceState)
	}

	if stats.DtlsState != nil {
		t.Errorf("DtlsState = %v, want nil", stats.DtlsState)
	}

	if stats.SctpState != nil {
		t.Errorf("SctpState = %v, want nil", stats.SctpState)
	}

	if stats.RoundTripTime != nil {
		t.Errorf("RoundTripTime = %v, want nil", stats.RoundTripTime)
	}

	if stats.AvailableOutgoingBitrate != nil {
		t.Errorf("AvailableOutgoingBitrate = %v, want nil", stats.AvailableOutgoingBitrate)
	}

	// An empty FBS string must not become a non-nil pointer to "".
	if stats.DtlsRole != nil {
		t.Errorf("DtlsRole = %v, want nil for an empty string", *stats.DtlsRole)
	}

	if stats.IceLocalUsernameFragment != nil {
		t.Errorf("IceLocalUsernameFragment = %v, want nil", *stats.IceLocalUsernameFragment)
	}
}

// TestToTransportTuple verifies the FBS Tuple to TransportTuple conversion,
// including the deprecated localIp mirrored from localAddress.
func TestToTransportTuple(t *testing.T) {
	tuple := toTransportTuple(&rtc.TransportTupleT{
		LocalAddress: "10.0.0.1",
		LocalPort:    44444,
		RemoteIp:     "10.0.0.2",
		RemotePort:   new(uint16(55555)),
		Protocol:     transporttypes.ProtocolUDP,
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

// TestStatsFromFbsDispatchesOnUnionTag verifies that statsFromFbs() picks the
// parser from the StatsCollectorStatsData union tag and skips members it does
// not know, like the Node.js client does.
func TestStatsFromFbsDispatchesOnUnionTag(t *testing.T) {
	response := &rtc.StatsCollectorGetStatsResponseT{
		Stats: []*rtc.StatsCollectorStatsT{
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type:  rtc.StatsCollectorStatsDataTransportStats,
					Value: &rtc.TransportStatsT{Id: "transport-id"},
				},
			},
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type:  rtc.StatsCollectorStatsDataTransportTupleStats,
					Value: &rtc.TransportTupleStatsT{Id: "tuple-id"},
				},
			},
			// A nil entry and an unknown member must be skipped, not panic.
			nil,
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type:  rtc.StatsCollectorStatsDataNONE,
					Value: nil,
				},
			},
		},
	}

	stats := statsFromFbs(response)

	if len(stats) != 2 {
		t.Fatalf("statsFromFbs() = %d entries, want 2", len(stats))
	}

	if transport, ok := stats[0].(TransportStats); !ok || transport.ID != "transport-id" {
		t.Errorf("stats[0] = %+v, want a TransportStats with id transport-id", stats[0])
	}

	if tuple, ok := stats[1].(TupleStats); !ok || tuple.ID != "tuple-id" {
		t.Errorf("stats[1] = %+v, want a TupleStats with id tuple-id", stats[1])
	}
}

// TestStatsFromFbsNilResponse verifies the nil safety of statsFromFbs().
func TestStatsFromFbsNilResponse(t *testing.T) {
	if got := statsFromFbs(nil); got != nil {
		t.Errorf("statsFromFbs(nil) = %v, want nil", got)
	}
}
