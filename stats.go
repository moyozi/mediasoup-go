package mediasoup

import (
	"strings"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	dtlstypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DTLS/Types"
	icettypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ICE/Types"
	rtp "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
)

// Stats objects returned by getStats().
//
// Since 3.40 the worker answers getStats() with a single
// StatsCollectorGetStatsResponse carrying a vector of tagged stats objects
// (TransportStats, InboundRtpStats, CodecStats, ...) instead of the pre-3.40
// per-entity response with its own stats table. Which members come back is
// decided by the worker, so every getStats() consumer filters on the concrete
// type (the Node.js client does the same with `instanceof`/`type`).
//
// The field names follow the Node.js statsTypes.ts ones.

// TransportStats is the stats of a transport.
type TransportStats struct {
	ID                            string
	Type                          string
	Timestamp                     int64
	PacketsReceived               uint64
	PacketsSent                   uint64
	BytesReceived                 uint64
	BytesSent                     uint64
	RecvBitrate                   uint64
	SendBitrate                   uint64
	RtpBytesReceived              uint64
	RtpBytesSent                  uint64
	RecvRtpBitrate                uint64
	SendRtpBitrate                uint64
	RetransmittedRtpBytesReceived uint64
	RetransmittedRtpBytesSent     uint64
	RecvRetransmittedRtpBitrate   uint64
	SendRetransmittedRtpBitrate   uint64
	ProbationRtpBytesSent         uint64
	SendProbationRtpBitrate       uint64
	AvailableOutgoingBitrate      *uint64
	AvailableIncomingBitrate      *uint64
	RoundTripTime                 *float64
	IceRole                       *IceRole
	IceLocalUsernameFragment      *string
	IceState                      *IceState
	SelectedTupleID               *string
	SelectedTupleChanges          *uint32
	DtlsState                     *DtlsState
	DtlsRole                      *string
	TLSVersion                    *string
	DtlsCipher                    *string
	TLSGroup                      *string
	LocalCertificateID            *string
	RemoteCertificateID           *string
	SrtpCipher                    *string
	SctpState                     *SctpState
}

// TupleStats is the stats of a transport tuple.
type TupleStats struct {
	ID           string
	Type         string
	Timestamp    int64
	TransportID  string
	LocalAddress string
	LocalPort    uint16
	RemoteIP     string
	RemotePort   uint16
	Protocol     TransportProtocol
	RTCP         *bool
}

// CertificateStats is the stats of a DTLS certificate.
type CertificateStats struct {
	ID                   string
	Type                 string
	Timestamp            int64
	Fingerprint          string
	FingerprintAlgorithm FingerprintAlgorithm
	Base64Certificate    string
}

// SctpTransportStats is the stats of the SCTP association of a transport.
type SctpTransportStats struct {
	ID                       string
	Type                     string
	Timestamp                int64
	TransportID              string
	SctpState                SctpState
	SmoothedRoundTripTime    *float64
	CongestionWindow         uint64
	ReceiverWindow           uint32
	MTU                      uint32
	UnackData                uint64
	PacketsSent              uint64
	PacketsReceived          uint64
	MessagesSent             uint64
	MessagesReceived         uint64
	RetransmittedPacketsSent uint64
	RetransmittedBytesSent   uint64
}

// InboundRtpStats is the stats of an inbound RTP stream (a Producer).
type InboundRtpStats struct {
	ID                           string
	Type                         string
	Timestamp                    int64
	Ssrc                         uint32
	Kind                         MediaKind
	TransportID                  string
	CodecID                      string
	RemoteID                     *string
	MID                          *string
	RID                          *string
	RtxSsrc                      *uint32
	PacketsReceived              uint64
	BytesReceived                uint64
	HeaderBytesReceived          uint64
	PacketsLost                  int64
	FractionLost                 float64
	Jitter                       float64
	PacketsDiscarded             uint64
	PacketsFailedDecryption      uint64
	RetransmittedPacketsReceived *uint64
	RetransmittedBytesReceived   *uint64
	PacketsRepaired              uint64
	NackCount                    uint64
	PliCount                     uint64
	FirCount                     uint64
	LastPacketReceivedTimestamp  *int64
	VoiceActivityFlag            *bool
	Score                        byte
	RecvBitrate                  uint64
	RecvBitrateByLayer           map[string]float64
}

// RemoteOutboundRtpStats is the stats the remote endpoint reports for an
// outbound RTP stream.
type RemoteOutboundRtpStats struct {
	ID                        string
	Type                      string
	Timestamp                 int64
	Ssrc                      uint32
	Kind                      MediaKind
	TransportID               string
	CodecID                   string
	LocalID                   string
	PacketsSent               uint64
	BytesSent                 uint64
	RemoteTimestamp           *int64
	ReportsSent               uint64
	RoundTripTime             *float64
	TotalRoundTripTime        *float64
	RoundTripTimeMeasurements *uint64
}

// OutboundRtpStats is the stats of an outbound RTP stream (a Consumer).
type OutboundRtpStats struct {
	ID                       string
	Type                     string
	Timestamp                int64
	Ssrc                     uint32
	Kind                     MediaKind
	TransportID              string
	CodecID                  string
	RemoteID                 *string
	MID                      *string
	RID                      *string
	RtxSsrc                  *uint32
	Active                   bool
	ScalabilityMode          *string
	LastPacketSentTimestamp  *int64
	VoiceActivityFlag        *bool
	PacketsSent              uint64
	BytesSent                uint64
	HeaderBytesSent          uint64
	RetransmittedPacketsSent uint64
	RetransmittedBytesSent   uint64
	PacketsDiscardedOnSend   uint64
	BytesDiscardedOnSend     uint64
	NackCount                uint64
	PliCount                 uint64
	FirCount                 uint64
	Score                    byte
	SendBitrate              uint64
}

// RemoteInboundRtpStats is the stats the remote endpoint reports for an
// inbound RTP stream.
type RemoteInboundRtpStats struct {
	ID                        string
	Type                      string
	Timestamp                 int64
	Ssrc                      uint32
	Kind                      MediaKind
	TransportID               string
	CodecID                   string
	LocalID                   string
	PacketsReceived           uint64
	PacketsLost               int64
	FractionLost              float64
	ReportsReceived           uint64
	Jitter                    float64
	RoundTripTime             *float64
	TotalRoundTripTime        *float64
	RoundTripTimeMeasurements *uint64
}

// CodecStats is the stats of a codec.
type CodecStats struct {
	ID          string
	Type        string
	Timestamp   int64
	TransportID string
	PayloadType byte
	MimeType    string
	ClockRate   uint32
	Channels    *byte
	SdpFmtpLine *string
}

// DataProducerStats is the stats of a DataProducer.
type DataProducerStats struct {
	ID               string
	Type             string
	Timestamp        int64
	Label            string
	Protocol         string
	SctpStreamID     *uint16
	SctpState        *SctpState
	MessagesReceived uint64
	BytesReceived    uint64
}

// DataConsumerStats is the stats of a DataConsumer.
type DataConsumerStats struct {
	ID             string
	Type           string
	Timestamp      int64
	Label          string
	Protocol       string
	SctpStreamID   *uint16
	SctpState      *SctpState
	MessagesSent   uint64
	BytesSent      uint64
	BufferedAmount uint32
}

// statsFromFbs parses every stats object in a getStats() response.
//
// It mirrors statsFromFbs() of the Node.js fbsConversions module: the union
// member decides the concrete stats type, and a member this SDK does not know
// is skipped (the Node.js client throws) so the rest of the response stays
// usable.
func statsFromFbs(binary *rtc.StatsCollectorGetStatsResponseT) []any {
	if binary == nil {
		return nil
	}

	stats := make([]any, 0, len(binary.Stats))

	for _, item := range binary.Stats {
		if item == nil || item.Data == nil {
			continue
		}

		switch item.Data.Type {
		case rtc.StatsCollectorStatsDataTransportStats:
			stat, ok := item.Data.Value.(*rtc.TransportStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseTransportStats(stat))

		case rtc.StatsCollectorStatsDataTransportTupleStats:
			stat, ok := item.Data.Value.(*rtc.TransportTupleStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseTupleStats(stat))

		case rtc.StatsCollectorStatsDataDtlsCertificateStats:
			stat, ok := item.Data.Value.(*dtlstypes.DtlsCertificateStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseCertificateStats(stat))

		case rtc.StatsCollectorStatsDataSctpTransportStats:
			stat, ok := item.Data.Value.(*rtc.SctpTransportStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseSctpTransportStats(stat))

		case rtc.StatsCollectorStatsDataInboundRtpStats:
			stat, ok := item.Data.Value.(*rtp.InboundRtpStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseInboundRtpStats(stat))

		case rtc.StatsCollectorStatsDataRemoteOutboundRtpStats:
			stat, ok := item.Data.Value.(*rtp.RemoteOutboundRtpStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseRemoteOutboundRtpStats(stat))

		case rtc.StatsCollectorStatsDataOutboundRtpStats:
			stat, ok := item.Data.Value.(*rtp.OutboundRtpStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseOutboundRtpStats(stat))

		case rtc.StatsCollectorStatsDataRemoteInboundRtpStats:
			stat, ok := item.Data.Value.(*rtp.RemoteInboundRtpStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseRemoteInboundRtpStats(stat))

		case rtc.StatsCollectorStatsDataCodecStats:
			stat, ok := item.Data.Value.(*rtptypes.CodecStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseCodecStats(stat))

		case rtc.StatsCollectorStatsDataDataProducerStats:
			stat, ok := item.Data.Value.(*rtc.DataProducerStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseDataProducerStatsFromFbs(stat))

		case rtc.StatsCollectorStatsDataDataConsumerStats:
			stat, ok := item.Data.Value.(*rtc.DataConsumerStatsT)
			if !ok || stat == nil {
				continue
			}
			stats = append(stats, parseDataConsumerStatsFromFbs(stat))
		}
	}

	return stats
}

func parseTransportStats(stat *rtc.TransportStatsT) TransportStats {
	out := TransportStats{
		ID:                            stat.Id,
		Type:                          "transport",
		Timestamp:                     stat.Timestamp,
		PacketsReceived:               stat.PacketsReceived,
		PacketsSent:                   stat.PacketsSent,
		BytesReceived:                 stat.BytesReceived,
		BytesSent:                     stat.BytesSent,
		RecvBitrate:                   stat.RecvBitrate,
		SendBitrate:                   stat.SendBitrate,
		RtpBytesReceived:              stat.RtpBytesReceived,
		RtpBytesSent:                  stat.RtpBytesSent,
		RecvRtpBitrate:                stat.RecvRtpBitrate,
		SendRtpBitrate:                stat.SendRtpBitrate,
		RetransmittedRtpBytesReceived: stat.RetransmittedRtpBytesReceived,
		RetransmittedRtpBytesSent:     stat.RetransmittedRtpBytesSent,
		RecvRetransmittedRtpBitrate:   stat.RecvRetransmittedRtpBitrate,
		SendRetransmittedRtpBitrate:   stat.SendRetransmittedRtpBitrate,
		ProbationRtpBytesSent:         stat.ProbationRtpBytesSent,
		SendProbationRtpBitrate:       stat.SendProbationRtpBitrate,
		AvailableOutgoingBitrate:      stat.AvailableOutgoingBitrate,
		AvailableIncomingBitrate:      stat.AvailableIncomingBitrate,
		RoundTripTime:                 stat.RoundTripTime,
		SelectedTupleChanges:          stat.SelectedTupleChanges,
		IceLocalUsernameFragment:      nonEmptyString(stat.IceLocalUsernameFragment),
		SelectedTupleID:               nonEmptyString(stat.SelectedTupleId),
		DtlsRole:                      nonEmptyString(stat.DtlsRole),
		TLSVersion:                    nonEmptyString(stat.TlsVersion),
		DtlsCipher:                    nonEmptyString(stat.DtlsCipher),
		TLSGroup:                      nonEmptyString(stat.TlsGroup),
		LocalCertificateID:            nonEmptyString(stat.LocalCertificateId),
		RemoteCertificateID:           nonEmptyString(stat.RemoteCertificateId),
		SrtpCipher:                    nonEmptyString(stat.SrtpCipher),
	}

	if stat.IceRole != nil {
		role := IceRole(strings.ToLower(icettypes.EnumNamesIceRole[*stat.IceRole]))
		out.IceRole = &role
	}

	if stat.IceState != nil {
		state := IceState(strings.ToLower(icettypes.EnumNamesIceState[*stat.IceState]))
		out.IceState = &state
	}

	if stat.DtlsState != nil {
		state := DtlsState(strings.ToLower(dtlstypes.EnumNamesDtlsState[*stat.DtlsState]))
		out.DtlsState = &state
	}

	if stat.SctpState != nil {
		state := SctpState(strings.ToLower(sctptypes.EnumNamesSctpState[*stat.SctpState]))
		out.SctpState = &state
	}

	return out
}

func parseTupleStats(stat *rtc.TransportTupleStatsT) TupleStats {
	return TupleStats{
		ID:           stat.Id,
		Type:         "tuple",
		Timestamp:    stat.Timestamp,
		TransportID:  stat.TransportId,
		LocalAddress: stat.LocalAddress,
		LocalPort:    stat.LocalPort,
		RemoteIP:     stat.RemoteIp,
		RemotePort:   stat.RemotePort,
		Protocol: TransportProtocol(
			strings.ToLower(transporttypes.EnumNamesProtocol[stat.Protocol]),
		),
		RTCP: stat.Rtcp,
	}
}

func parseCertificateStats(
	stat *dtlstypes.DtlsCertificateStatsT,
) CertificateStats {
	// The flatbuffers enum names are SHA1/SHA224/... while the public API uses
	// the IANA names sha-1/sha-224/..., so a plain ToLower is not enough.
	var algorithm FingerprintAlgorithm
	switch stat.FingerprintAlgorithm {
	case dtlstypes.DtlsFingerprintAlgorithmSHA1:
		algorithm = SHA1FingerprintAlgorithm
	case dtlstypes.DtlsFingerprintAlgorithmSHA224:
		algorithm = SHA224FingerprintAlgorithm
	case dtlstypes.DtlsFingerprintAlgorithmSHA256:
		algorithm = SHA256FingerprintAlgorithm
	case dtlstypes.DtlsFingerprintAlgorithmSHA384:
		algorithm = SHA384FingerprintAlgorithm
	case dtlstypes.DtlsFingerprintAlgorithmSHA512:
		algorithm = SHA512FingerprintAlgorithm
	default:
		algorithm = FingerprintAlgorithm(
			strings.ToLower(dtlstypes.EnumNamesDtlsFingerprintAlgorithm[stat.FingerprintAlgorithm]),
		)
	}

	return CertificateStats{
		ID:                   stat.Id,
		Type:                 "certificate",
		Timestamp:            stat.Timestamp,
		Fingerprint:          stat.Fingerprint,
		FingerprintAlgorithm: algorithm,
		Base64Certificate:    stat.Base64Certificate,
	}
}

func parseSctpTransportStats(stat *rtc.SctpTransportStatsT) SctpTransportStats {
	return SctpTransportStats{
		ID:                       stat.Id,
		Type:                     "sctp-transport",
		Timestamp:                stat.Timestamp,
		TransportID:              stat.TransportId,
		SctpState:                SctpState(strings.ToLower(sctptypes.EnumNamesSctpState[stat.State])),
		SmoothedRoundTripTime:    stat.SmoothedRoundTripTime,
		CongestionWindow:         stat.CongestionWindow,
		ReceiverWindow:           stat.ReceiverWindow,
		MTU:                      stat.Mtu,
		UnackData:                stat.UnackData,
		PacketsSent:              stat.PacketsSent,
		PacketsReceived:          stat.PacketsReceived,
		MessagesSent:             stat.MessagesSent,
		MessagesReceived:         stat.MessagesReceived,
		RetransmittedPacketsSent: stat.RetransmittedPacketsSent,
		RetransmittedBytesSent:   stat.RetransmittedBytesSent,
	}
}

func parseInboundRtpStats(stat *rtp.InboundRtpStatsT) InboundRtpStats {
	out := InboundRtpStats{
		ID:                           stat.Id,
		Type:                         "inbound-rtp",
		Timestamp:                    stat.Timestamp,
		Ssrc:                         stat.Ssrc,
		Kind:                         mediaKindFromFbs(stat.Kind),
		TransportID:                  stat.TransportId,
		CodecID:                      stat.CodecId,
		RemoteID:                     nonEmptyString(stat.RemoteId),
		MID:                          nonEmptyString(stat.Mid),
		RID:                          nonEmptyString(stat.Rid),
		RtxSsrc:                      stat.RtxSsrc,
		PacketsReceived:              stat.PacketsReceived,
		BytesReceived:                stat.BytesReceived,
		HeaderBytesReceived:          stat.HeaderBytesReceived,
		PacketsLost:                  stat.PacketsLost,
		FractionLost:                 stat.FractionLost,
		Jitter:                       stat.Jitter,
		PacketsDiscarded:             stat.PacketsDiscarded,
		PacketsFailedDecryption:      stat.PacketsFailedDecryption,
		RetransmittedPacketsReceived: stat.RetransmittedPacketsReceived,
		RetransmittedBytesReceived:   stat.RetransmittedBytesReceived,
		PacketsRepaired:              stat.PacketsRepaired,
		NackCount:                    stat.NackCount,
		PliCount:                     stat.PliCount,
		FirCount:                     stat.FirCount,
		LastPacketReceivedTimestamp:  stat.LastPacketReceivedTimestamp,
		VoiceActivityFlag:            stat.VoiceActivityFlag,
		Score:                        stat.Score,
		RecvBitrate:                  stat.RecvBitrate,
	}

	if len(stat.RecvBitrateByLayer) > 0 {
		out.RecvBitrateByLayer = make(map[string]float64, len(stat.RecvBitrateByLayer))
		for _, entry := range stat.RecvBitrateByLayer {
			if entry == nil {
				continue
			}
			out.RecvBitrateByLayer[entry.Layer] = float64(entry.Bitrate)
		}
	}

	return out
}

func parseRemoteOutboundRtpStats(
	stat *rtp.RemoteOutboundRtpStatsT,
) RemoteOutboundRtpStats {
	return RemoteOutboundRtpStats{
		ID:                        stat.Id,
		Type:                      "remote-outbound-rtp",
		Timestamp:                 stat.Timestamp,
		Ssrc:                      stat.Ssrc,
		Kind:                      mediaKindFromFbs(stat.Kind),
		TransportID:               stat.TransportId,
		CodecID:                   stat.CodecId,
		LocalID:                   stat.LocalId,
		PacketsSent:               stat.PacketsSent,
		BytesSent:                 stat.BytesSent,
		RemoteTimestamp:           stat.RemoteTimestamp,
		ReportsSent:               stat.ReportsSent,
		RoundTripTime:             stat.RoundTripTime,
		TotalRoundTripTime:        stat.TotalRoundTripTime,
		RoundTripTimeMeasurements: stat.RoundTripTimeMeasurements,
	}
}

func parseOutboundRtpStats(stat *rtp.OutboundRtpStatsT) OutboundRtpStats {
	return OutboundRtpStats{
		ID:                       stat.Id,
		Type:                     "outbound-rtp",
		Timestamp:                stat.Timestamp,
		Ssrc:                     stat.Ssrc,
		Kind:                     mediaKindFromFbs(stat.Kind),
		TransportID:              stat.TransportId,
		CodecID:                  stat.CodecId,
		RemoteID:                 nonEmptyString(stat.RemoteId),
		MID:                      nonEmptyString(stat.Mid),
		RID:                      nonEmptyString(stat.Rid),
		RtxSsrc:                  stat.RtxSsrc,
		Active:                   stat.Active,
		ScalabilityMode:          nonEmptyString(stat.ScalabilityMode),
		LastPacketSentTimestamp:  stat.LastPacketSentTimestamp,
		VoiceActivityFlag:        stat.VoiceActivityFlag,
		PacketsSent:              stat.PacketsSent,
		BytesSent:                stat.BytesSent,
		HeaderBytesSent:          stat.HeaderBytesSent,
		RetransmittedPacketsSent: stat.RetransmittedPacketsSent,
		RetransmittedBytesSent:   stat.RetransmittedBytesSent,
		PacketsDiscardedOnSend:   stat.PacketsDiscardedOnSend,
		BytesDiscardedOnSend:     stat.BytesDiscardedOnSend,
		NackCount:                stat.NackCount,
		PliCount:                 stat.PliCount,
		FirCount:                 stat.FirCount,
		Score:                    stat.Score,
		SendBitrate:              stat.SendBitrate,
	}
}

func parseRemoteInboundRtpStats(
	stat *rtp.RemoteInboundRtpStatsT,
) RemoteInboundRtpStats {
	return RemoteInboundRtpStats{
		ID:                        stat.Id,
		Type:                      "remote-inbound-rtp",
		Timestamp:                 stat.Timestamp,
		Ssrc:                      stat.Ssrc,
		Kind:                      mediaKindFromFbs(stat.Kind),
		TransportID:               stat.TransportId,
		CodecID:                   stat.CodecId,
		LocalID:                   stat.LocalId,
		PacketsReceived:           stat.PacketsReceived,
		PacketsLost:               stat.PacketsLost,
		FractionLost:              stat.FractionLost,
		ReportsReceived:           stat.ReportsReceived,
		Jitter:                    stat.Jitter,
		RoundTripTime:             stat.RoundTripTime,
		TotalRoundTripTime:        stat.TotalRoundTripTime,
		RoundTripTimeMeasurements: stat.RoundTripTimeMeasurements,
	}
}

func parseCodecStats(stat *rtptypes.CodecStatsT) CodecStats {
	return CodecStats{
		ID:          stat.Id,
		Type:        "codec",
		Timestamp:   stat.Timestamp,
		TransportID: stat.TransportId,
		PayloadType: stat.PayloadType,
		MimeType:    stat.MimeType,
		ClockRate:   stat.ClockRate,
		Channels:    stat.Channels,
		SdpFmtpLine: nonEmptyString(stat.SdpFmtpLine),
	}
}

func parseDataProducerStatsFromFbs(stat *rtc.DataProducerStatsT) DataProducerStats {
	out := DataProducerStats{
		ID:               stat.Id,
		Type:             "data-producer",
		Timestamp:        stat.Timestamp,
		Label:            stat.Label,
		Protocol:         stat.Protocol,
		SctpStreamID:     stat.SctpStreamId,
		MessagesReceived: stat.MessagesReceived,
		BytesReceived:    stat.BytesReceived,
	}

	if stat.SctpState != nil {
		state := SctpState(strings.ToLower(sctptypes.EnumNamesSctpState[*stat.SctpState]))
		out.SctpState = &state
	}

	return out
}

func parseDataConsumerStatsFromFbs(stat *rtc.DataConsumerStatsT) DataConsumerStats {
	out := DataConsumerStats{
		ID:             stat.Id,
		Type:           "data-consumer",
		Timestamp:      stat.Timestamp,
		Label:          stat.Label,
		Protocol:       stat.Protocol,
		SctpStreamID:   stat.SctpStreamId,
		MessagesSent:   stat.MessagesSent,
		BytesSent:      stat.BytesSent,
		BufferedAmount: stat.BufferedAmount,
	}

	if stat.SctpState != nil {
		state := SctpState(strings.ToLower(sctptypes.EnumNamesSctpState[*stat.SctpState]))
		out.SctpState = &state
	}

	return out
}

// nonEmptyString returns a pointer to the given string, or nil when it is
// empty. The FlatBuffers Go API cannot tell an unset string from an empty one,
// so this reproduces the Node.js `x() ?? undefined` for the optional strings.
func nonEmptyString(value string) *string {
	if value == "" {
		return nil
	}

	return &value
}
