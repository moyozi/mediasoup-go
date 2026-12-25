package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	dtlstypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DTLS/Types"
	rtp "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
)

func statsUnionItem(statType rtc.StatsCollectorStatsData, value any) *rtc.StatsCollectorStatsT {
	return &rtc.StatsCollectorStatsT{
		Data: &rtc.StatsCollectorStatsDataT{Type: statType, Value: value},
	}
}

// TestParseInboundRtpStats verifies every field of FBS InboundRtpStats is
// copied into InboundRtpStats, mirroring statsFromFbs() of the Node.js
// fbsConversions module.
func TestParseInboundRtpStats(t *testing.T) {
	fbs := &rtp.InboundRtpStatsT{
		Id:                           "inbound-rtp-1",
		Timestamp:                    100,
		TransportId:                  "transport-1",
		CodecId:                      "codec-1",
		Ssrc:                         0x11223344,
		Kind:                         rtptypes.MediaKindAUDIO,
		RemoteId:                     "remote-outbound-1",
		Mid:                          "0",
		Rid:                          "r0",
		RtxSsrc:                      new(uint32(0x55667788)),
		PacketsReceived:              5,
		BytesReceived:                6,
		HeaderBytesReceived:          7,
		PacketsLost:                  8,
		FractionLost:                 0.25,
		Jitter:                       0.01,
		PacketsDiscarded:             9,
		PacketsFailedDecryption:      10,
		RetransmittedPacketsReceived: new(uint64(11)),
		RetransmittedBytesReceived:   new(uint64(12)),
		PacketsRepaired:              13,
		NackCount:                    14,
		PliCount:                     15,
		FirCount:                     16,
		LastPacketReceivedTimestamp:  new(int64(17)),
		VoiceActivityFlag:            new(true),
		Score:                        18,
		RecvBitrate:                  19,
		RecvBitrateByLayer: []*rtp.BitrateByLayerT{
			{Layer: "s0t0", Bitrate: 100},
			{Layer: "s1t0", Bitrate: 200},
		},
	}

	stats := parseInboundRtpStats(fbs)

	if stats.ID != "inbound-rtp-1" || stats.Type != "inbound-rtp" || stats.Timestamp != 100 {
		t.Errorf("identity fields = %+v", stats)
	}
	if stats.TransportID != "transport-1" || stats.CodecID != "codec-1" ||
		stats.RemoteID == nil || *stats.RemoteID != "remote-outbound-1" ||
		stats.MID == nil || *stats.MID != "0" || stats.RID == nil || *stats.RID != "r0" {
		t.Errorf("linking fields = %+v", stats)
	}
	if stats.Ssrc != 0x11223344 || stats.Kind != AudioMediaKind ||
		stats.RtxSsrc == nil || *stats.RtxSsrc != 0x55667788 {
		t.Errorf("stream fields = %+v", stats)
	}
	if stats.PacketsReceived != 5 || stats.BytesReceived != 6 ||
		stats.HeaderBytesReceived != 7 || stats.PacketsLost != 8 ||
		stats.FractionLost != 0.25 || stats.Jitter != 0.01 ||
		stats.PacketsDiscarded != 9 || stats.PacketsFailedDecryption != 10 ||
		stats.PacketsRepaired != 13 {
		t.Errorf("packet fields = %+v", stats)
	}
	if stats.RetransmittedPacketsReceived == nil || *stats.RetransmittedPacketsReceived != 11 ||
		stats.RetransmittedBytesReceived == nil || *stats.RetransmittedBytesReceived != 12 {
		t.Errorf("retransmission fields = %+v", stats)
	}
	if stats.NackCount != 14 || stats.PliCount != 15 || stats.FirCount != 16 ||
		stats.LastPacketReceivedTimestamp == nil || *stats.LastPacketReceivedTimestamp != 17 ||
		stats.VoiceActivityFlag == nil || !*stats.VoiceActivityFlag ||
		stats.Score != 18 || stats.RecvBitrate != 19 {
		t.Errorf("feedback fields = %+v", stats)
	}
	if len(stats.RecvBitrateByLayer) != 2 ||
		stats.RecvBitrateByLayer["s0t0"] != 100 ||
		stats.RecvBitrateByLayer["s1t0"] != 200 {
		t.Errorf("RecvBitrateByLayer = %v", stats.RecvBitrateByLayer)
	}
}

// TestParseInboundRtpStatsOptionalFieldsAbsent verifies optional inbound fields
// stay nil when absent and an empty recvBitrateByLayer stays nil (omitted in
// Node.js stats).
func TestParseInboundRtpStatsOptionalFieldsAbsent(t *testing.T) {
	stats := parseInboundRtpStats(&rtp.InboundRtpStatsT{Id: "id"})

	if stats.RemoteID != nil || stats.MID != nil || stats.RID != nil {
		t.Errorf("optional strings = remote:%v mid:%v rid:%v, want all nil",
			stats.RemoteID, stats.MID, stats.RID)
	}
	if stats.RtxSsrc != nil || stats.RetransmittedPacketsReceived != nil ||
		stats.RetransmittedBytesReceived != nil ||
		stats.LastPacketReceivedTimestamp != nil || stats.VoiceActivityFlag != nil {
		t.Errorf("optional fields not nil: %+v", stats)
	}
	if stats.RecvBitrateByLayer != nil {
		t.Errorf("RecvBitrateByLayer = %v, want nil for an empty vector", stats.RecvBitrateByLayer)
	}
}

// TestParseOutboundRtpStats verifies every field of FBS OutboundRtpStats.
func TestParseOutboundRtpStats(t *testing.T) {
	fbs := &rtp.OutboundRtpStatsT{
		Id:                       "outbound-rtp-1",
		Timestamp:                100,
		TransportId:              "transport-1",
		CodecId:                  "codec-1",
		Ssrc:                     0x01020304,
		Kind:                     rtptypes.MediaKindVIDEO,
		RemoteId:                 "remote-inbound-1",
		Mid:                      "1",
		Rid:                      "r1",
		RtxSsrc:                  new(uint32(0x05060708)),
		Active:                   true,
		ScalabilityMode:          "L1T3",
		LastPacketSentTimestamp:  new(int64(20)),
		VoiceActivityFlag:        new(false),
		PacketsSent:              21,
		BytesSent:                22,
		HeaderBytesSent:          23,
		RetransmittedPacketsSent: 24,
		RetransmittedBytesSent:   25,
		PacketsDiscardedOnSend:   26,
		BytesDiscardedOnSend:     27,
		NackCount:                28,
		PliCount:                 29,
		FirCount:                 30,
		Score:                    9,
		SendBitrate:              31,
	}

	stats := parseOutboundRtpStats(fbs)

	if stats.ID != "outbound-rtp-1" || stats.Type != "outbound-rtp" ||
		stats.Timestamp != 100 || stats.TransportID != "transport-1" ||
		stats.CodecID != "codec-1" || stats.Ssrc != 0x01020304 ||
		stats.Kind != VideoMediaKind {
		t.Errorf("identity fields = %+v", stats)
	}
	if stats.RemoteID == nil || *stats.RemoteID != "remote-inbound-1" ||
		stats.MID == nil || *stats.MID != "1" || stats.RID == nil || *stats.RID != "r1" ||
		stats.RtxSsrc == nil || *stats.RtxSsrc != 0x05060708 ||
		!stats.Active || stats.ScalabilityMode == nil || *stats.ScalabilityMode != "L1T3" {
		t.Errorf("stream fields = %+v", stats)
	}
	if stats.LastPacketSentTimestamp == nil || *stats.LastPacketSentTimestamp != 20 ||
		stats.VoiceActivityFlag == nil || *stats.VoiceActivityFlag {
		t.Errorf("optional timestamp/voice fields = %+v", stats)
	}
	if stats.PacketsSent != 21 || stats.BytesSent != 22 || stats.HeaderBytesSent != 23 ||
		stats.RetransmittedPacketsSent != 24 || stats.RetransmittedBytesSent != 25 ||
		stats.PacketsDiscardedOnSend != 26 || stats.BytesDiscardedOnSend != 27 ||
		stats.NackCount != 28 || stats.PliCount != 29 || stats.FirCount != 30 ||
		stats.Score != 9 || stats.SendBitrate != 31 {
		t.Errorf("counters = %+v", stats)
	}
}

// TestParseRemoteInboundRtpStats verifies every field of
// FBS RemoteInboundRtpStats.
func TestParseRemoteInboundRtpStats(t *testing.T) {
	fbs := &rtp.RemoteInboundRtpStatsT{
		Id:                        "remote-inbound-1",
		Timestamp:                 100,
		TransportId:               "transport-1",
		CodecId:                   "codec-1",
		Ssrc:                      0x11111111,
		Kind:                      rtptypes.MediaKindAUDIO,
		LocalId:                   "outbound-rtp-1",
		PacketsReceived:           1,
		PacketsLost:               2,
		FractionLost:              0.5,
		ReportsReceived:           3,
		Jitter:                    0.25,
		RoundTripTime:             new(0.1),
		TotalRoundTripTime:        new(0.3),
		RoundTripTimeMeasurements: new(uint64(3)),
	}

	stats := parseRemoteInboundRtpStats(fbs)

	if stats.ID != "remote-inbound-1" || stats.Type != "remote-inbound-rtp" ||
		stats.TransportID != "transport-1" || stats.CodecID != "codec-1" ||
		stats.LocalID != "outbound-rtp-1" || stats.Ssrc != 0x11111111 ||
		stats.Kind != AudioMediaKind {
		t.Errorf("identity fields = %+v", stats)
	}
	if stats.PacketsReceived != 1 || stats.PacketsLost != 2 ||
		stats.FractionLost != 0.5 || stats.ReportsReceived != 3 || stats.Jitter != 0.25 {
		t.Errorf("counter fields = %+v", stats)
	}
	if stats.RoundTripTime == nil || *stats.RoundTripTime != 0.1 ||
		stats.TotalRoundTripTime == nil || *stats.TotalRoundTripTime != 0.3 ||
		stats.RoundTripTimeMeasurements == nil || *stats.RoundTripTimeMeasurements != 3 {
		t.Errorf("round trip fields = %+v", stats)
	}
}

// TestParseRemoteOutboundRtpStats verifies every field of
// FBS RemoteOutboundRtpStats.
func TestParseRemoteOutboundRtpStats(t *testing.T) {
	fbs := &rtp.RemoteOutboundRtpStatsT{
		Id:                        "remote-outbound-1",
		Timestamp:                 100,
		TransportId:               "transport-1",
		CodecId:                   "codec-1",
		Ssrc:                      0x22222222,
		Kind:                      rtptypes.MediaKindVIDEO,
		LocalId:                   "inbound-rtp-1",
		PacketsSent:               4,
		BytesSent:                 5,
		RemoteTimestamp:           new(int64(6)),
		ReportsSent:               7,
		RoundTripTime:             new(0.2),
		TotalRoundTripTime:        new(0.4),
		RoundTripTimeMeasurements: new(uint64(2)),
	}

	stats := parseRemoteOutboundRtpStats(fbs)

	if stats.ID != "remote-outbound-1" || stats.Type != "remote-outbound-rtp" ||
		stats.TransportID != "transport-1" || stats.CodecID != "codec-1" ||
		stats.LocalID != "inbound-rtp-1" || stats.Ssrc != 0x22222222 ||
		stats.Kind != VideoMediaKind {
		t.Errorf("identity fields = %+v", stats)
	}
	if stats.PacketsSent != 4 || stats.BytesSent != 5 || stats.ReportsSent != 7 ||
		stats.RemoteTimestamp == nil || *stats.RemoteTimestamp != 6 {
		t.Errorf("counter fields = %+v", stats)
	}
	if stats.RoundTripTime == nil || *stats.RoundTripTime != 0.2 ||
		stats.TotalRoundTripTime == nil || *stats.TotalRoundTripTime != 0.4 ||
		stats.RoundTripTimeMeasurements == nil || *stats.RoundTripTimeMeasurements != 2 {
		t.Errorf("round trip fields = %+v", stats)
	}
}

// TestParseCodecStats verifies every field of FBS CodecStats.
func TestParseCodecStats(t *testing.T) {
	stats := parseCodecStats(&rtptypes.CodecStatsT{
		Id:          "codec-1",
		Timestamp:   100,
		TransportId: "transport-1",
		PayloadType: 100,
		MimeType:    "audio/opus",
		ClockRate:   48000,
		Channels:    new(byte(2)),
		SdpFmtpLine: "useinbandfec=1",
	})

	if stats.ID != "codec-1" || stats.Type != "codec" || stats.Timestamp != 100 ||
		stats.TransportID != "transport-1" || stats.PayloadType != 100 ||
		stats.MimeType != "audio/opus" || stats.ClockRate != 48000 ||
		stats.Channels == nil || *stats.Channels != 2 ||
		stats.SdpFmtpLine == nil || *stats.SdpFmtpLine != "useinbandfec=1" {
		t.Errorf("stats = %+v", stats)
	}

	empty := parseCodecStats(&rtptypes.CodecStatsT{Id: "codec-2"})
	if empty.Channels != nil || empty.SdpFmtpLine != nil {
		t.Errorf("optional codec fields = %+v, want nil", empty)
	}
}

// TestParseSctpTransportStats verifies every field of FBS SctpTransportStats.
func TestParseSctpTransportStats(t *testing.T) {
	stats := parseSctpTransportStats(&rtc.SctpTransportStatsT{
		Id:                       "sctp-1",
		Timestamp:                100,
		TransportId:              "transport-1",
		State:                    sctptypes.SctpStateCONNECTED,
		SmoothedRoundTripTime:    new(0.05),
		CongestionWindow:         1,
		ReceiverWindow:           2,
		Mtu:                      3,
		UnackData:                4,
		PacketsSent:              5,
		PacketsReceived:          6,
		MessagesSent:             7,
		MessagesReceived:         8,
		RetransmittedPacketsSent: 9,
		RetransmittedBytesSent:   10,
	})

	if stats.ID != "sctp-1" || stats.Type != "sctp-transport" || stats.Timestamp != 100 ||
		stats.TransportID != "transport-1" || stats.SctpState != ConnectedSctpState {
		t.Errorf("identity fields = %+v", stats)
	}
	if stats.SmoothedRoundTripTime == nil || *stats.SmoothedRoundTripTime != 0.05 ||
		stats.CongestionWindow != 1 || stats.ReceiverWindow != 2 || stats.MTU != 3 ||
		stats.UnackData != 4 || stats.PacketsSent != 5 || stats.PacketsReceived != 6 ||
		stats.MessagesSent != 7 || stats.MessagesReceived != 8 ||
		stats.RetransmittedPacketsSent != 9 || stats.RetransmittedBytesSent != 10 {
		t.Errorf("counter fields = %+v", stats)
	}
}

// TestParseTupleAndCertificateStats verifies the tuple and DTLS certificate
// stats parsers.
func TestParseTupleAndCertificateStats(t *testing.T) {
	tuple := parseTupleStats(&rtc.TransportTupleStatsT{
		Id:           "tuple-1",
		Timestamp:    100,
		TransportId:  "transport-1",
		LocalAddress: "127.0.0.1",
		LocalPort:    4444,
		RemoteIp:     "1.2.3.4",
		RemotePort:   5555,
		Protocol:     transporttypes.ProtocolTCP,
		Rtcp:         new(true),
	})
	if tuple.ID != "tuple-1" || tuple.Type != "tuple" || tuple.Timestamp != 100 ||
		tuple.TransportID != "transport-1" || tuple.LocalAddress != "127.0.0.1" ||
		tuple.LocalPort != 4444 || tuple.RemoteIP != "1.2.3.4" || tuple.RemotePort != 5555 ||
		tuple.Protocol != TCPTransportProtocol || tuple.RTCP == nil || !*tuple.RTCP {
		t.Errorf("tuple stats = %+v", tuple)
	}

	cert := parseCertificateStats(&dtlstypes.DtlsCertificateStatsT{
		Id:                   "cert-1",
		Timestamp:            100,
		Fingerprint:          "AA:BB",
		FingerprintAlgorithm: dtlstypes.DtlsFingerprintAlgorithmSHA256,
		Base64Certificate:    "base64",
	})
	if cert.ID != "cert-1" || cert.Type != "certificate" || cert.Timestamp != 100 ||
		cert.Fingerprint != "AA:BB" || cert.FingerprintAlgorithm != SHA256FingerprintAlgorithm ||
		cert.Base64Certificate != "base64" {
		t.Errorf("certificate stats = %+v", cert)
	}
}

// TestParseDataProducerAndConsumerStats verifies the data channel stats
// parsers, including the optional SCTP stream id/state fields.
func TestParseDataProducerAndConsumerStats(t *testing.T) {
	producer := parseDataProducerStatsFromFbs(&rtc.DataProducerStatsT{
		Id:               "data-producer-1",
		Timestamp:        100,
		Label:            "chat",
		Protocol:         "chat",
		SctpStreamId:     new(uint16(3)),
		SctpState:        new(sctptypes.SctpStateCONNECTED),
		MessagesReceived: 4,
		BytesReceived:    5,
	})
	if producer.ID != "data-producer-1" || producer.Type != "data-producer" ||
		producer.Timestamp != 100 || producer.Label != "chat" || producer.Protocol != "chat" ||
		producer.SctpStreamID == nil || *producer.SctpStreamID != 3 ||
		producer.SctpState == nil || *producer.SctpState != ConnectedSctpState ||
		producer.MessagesReceived != 4 || producer.BytesReceived != 5 {
		t.Errorf("data producer stats = %+v", producer)
	}

	consumer := parseDataConsumerStatsFromFbs(&rtc.DataConsumerStatsT{
		Id:             "data-consumer-1",
		Timestamp:      100,
		Label:          "chat",
		Protocol:       "chat",
		SctpStreamId:   new(uint16(4)),
		SctpState:      new(sctptypes.SctpStateCLOSED),
		MessagesSent:   6,
		BytesSent:      7,
		BufferedAmount: 8,
	})
	if consumer.ID != "data-consumer-1" || consumer.Type != "data-consumer" ||
		consumer.Timestamp != 100 || consumer.Label != "chat" || consumer.Protocol != "chat" ||
		consumer.SctpStreamID == nil || *consumer.SctpStreamID != 4 ||
		consumer.SctpState == nil || *consumer.SctpState != ClosedSctpState ||
		consumer.MessagesSent != 6 || consumer.BytesSent != 7 || consumer.BufferedAmount != 8 {
		t.Errorf("data consumer stats = %+v", consumer)
	}

	producerNoSctp := parseDataProducerStatsFromFbs(&rtc.DataProducerStatsT{Id: "dp"})
	if producerNoSctp.SctpStreamID != nil || producerNoSctp.SctpState != nil {
		t.Errorf("data producer optional SCTP fields = %+v, want nil", producerNoSctp)
	}
	consumerNoSctp := parseDataConsumerStatsFromFbs(&rtc.DataConsumerStatsT{Id: "dc"})
	if consumerNoSctp.SctpStreamID != nil || consumerNoSctp.SctpState != nil {
		t.Errorf("data consumer optional SCTP fields = %+v, want nil", consumerNoSctp)
	}
}

// TestStatsFromFbsAllUnionTypes verifies dispatch of every 3.40 stats union
// member and that each concrete stats type comes back in the input order.
func TestStatsFromFbsAllUnionTypes(t *testing.T) {
	response := &rtc.StatsCollectorGetStatsResponseT{
		Stats: []*rtc.StatsCollectorStatsT{
			statsUnionItem(rtc.StatsCollectorStatsDataTransportStats, &rtc.TransportStatsT{Id: "transport"}),
			statsUnionItem(rtc.StatsCollectorStatsDataTransportTupleStats, &rtc.TransportTupleStatsT{Id: "tuple"}),
			statsUnionItem(rtc.StatsCollectorStatsDataDtlsCertificateStats, &dtlstypes.DtlsCertificateStatsT{Id: "cert"}),
			statsUnionItem(rtc.StatsCollectorStatsDataSctpTransportStats, &rtc.SctpTransportStatsT{Id: "sctp"}),
			statsUnionItem(rtc.StatsCollectorStatsDataInboundRtpStats, &rtp.InboundRtpStatsT{Id: "inbound"}),
			statsUnionItem(rtc.StatsCollectorStatsDataRemoteOutboundRtpStats, &rtp.RemoteOutboundRtpStatsT{Id: "remote-out"}),
			statsUnionItem(rtc.StatsCollectorStatsDataOutboundRtpStats, &rtp.OutboundRtpStatsT{Id: "outbound"}),
			statsUnionItem(rtc.StatsCollectorStatsDataRemoteInboundRtpStats, &rtp.RemoteInboundRtpStatsT{Id: "remote-in"}),
			statsUnionItem(rtc.StatsCollectorStatsDataCodecStats, &rtptypes.CodecStatsT{Id: "codec"}),
			statsUnionItem(rtc.StatsCollectorStatsDataDataProducerStats, &rtc.DataProducerStatsT{Id: "data-producer"}),
			statsUnionItem(rtc.StatsCollectorStatsDataDataConsumerStats, &rtc.DataConsumerStatsT{Id: "data-consumer"}),
		},
	}

	stats := statsFromFbs(response)
	if len(stats) != 11 {
		t.Fatalf("statsFromFbs() = %d entries, want 11", len(stats))
	}

	// Verify concrete types and ids in order.
	if s, ok := stats[0].(TransportStats); !ok || s.ID != "transport" {
		t.Errorf("stats[0] = %#v, want TransportStats/transport", stats[0])
	}
	if s, ok := stats[1].(TupleStats); !ok || s.ID != "tuple" {
		t.Errorf("stats[1] = %#v, want TupleStats/tuple", stats[1])
	}
	if s, ok := stats[2].(CertificateStats); !ok || s.ID != "cert" {
		t.Errorf("stats[2] = %#v, want CertificateStats/cert", stats[2])
	}
	if s, ok := stats[3].(SctpTransportStats); !ok || s.ID != "sctp" {
		t.Errorf("stats[3] = %#v, want SctpTransportStats/sctp", stats[3])
	}
	if s, ok := stats[4].(InboundRtpStats); !ok || s.ID != "inbound" {
		t.Errorf("stats[4] = %#v, want InboundRtpStats/inbound", stats[4])
	}
	if s, ok := stats[5].(RemoteOutboundRtpStats); !ok || s.ID != "remote-out" {
		t.Errorf("stats[5] = %#v, want RemoteOutboundRtpStats/remote-out", stats[5])
	}
	if s, ok := stats[6].(OutboundRtpStats); !ok || s.ID != "outbound" {
		t.Errorf("stats[6] = %#v, want OutboundRtpStats/outbound", stats[6])
	}
	if s, ok := stats[7].(RemoteInboundRtpStats); !ok || s.ID != "remote-in" {
		t.Errorf("stats[7] = %#v, want RemoteInboundRtpStats/remote-in", stats[7])
	}
	if s, ok := stats[8].(CodecStats); !ok || s.ID != "codec" {
		t.Errorf("stats[8] = %#v, want CodecStats/codec", stats[8])
	}
	if s, ok := stats[9].(DataProducerStats); !ok || s.ID != "data-producer" {
		t.Errorf("stats[9] = %#v, want DataProducerStats/data-producer", stats[9])
	}
	if s, ok := stats[10].(DataConsumerStats); !ok || s.ID != "data-consumer" {
		t.Errorf("stats[10] = %#v, want DataConsumerStats/data-consumer", stats[10])
	}
}
