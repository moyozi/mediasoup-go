package mediasoup

import (
	"strings"

	common "github.com/moyozi/mediasoup/internal/FBS/Common"
	fbsdirecttransport "github.com/moyozi/mediasoup/internal/FBS/DirectTransport"
	fbspipetransport "github.com/moyozi/mediasoup/internal/FBS/PipeTransport"
	fbsplaintransport "github.com/moyozi/mediasoup/internal/FBS/PlainTransport"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
)

// parseBaseTransportStats mirrors parseBaseTransportStats() of the Node.js
// Transport module.
func parseBaseTransportStats(stats *transport.StatsT) BaseTransportStats {
	base := BaseTransportStats{}

	if stats == nil {
		return base
	}

	base.TransportID = stats.TransportId
	base.Timestamp = stats.Timestamp

	if stats.SctpState != nil {
		sctpState := SctpState(
			strings.ToLower(fbssctpassociation.EnumNamesSctpState[*stats.SctpState]),
		)
		base.SCTPState = &sctpState
	}

	base.BytesReceived = stats.BytesReceived
	base.RecvBitrate = stats.RecvBitrate
	base.BytesSent = stats.BytesSent
	base.SendBitrate = stats.SendBitrate
	base.RTPBytesReceived = stats.RtpBytesReceived
	base.RTPRecvBitrate = stats.RtpRecvBitrate
	base.RTPBytesSent = stats.RtpBytesSent
	base.RTPSendBitrate = stats.RtpSendBitrate
	base.RTXBytesReceived = stats.RtxBytesReceived
	base.RTXRecvBitrate = stats.RtxRecvBitrate
	base.RTXBytesSent = stats.RtxBytesSent
	base.RTXSendBitrate = stats.RtxSendBitrate
	base.ProbationBytesSent = stats.ProbationBytesSent
	base.ProbationSendBitrate = stats.ProbationSendBitrate
	base.AvailableOutgoingBitrate = stats.AvailableOutgoingBitrate
	base.AvailableIncomingBitrate = stats.AvailableIncomingBitrate
	base.MaxIncomingBitrate = stats.MaxIncomingBitrate
	base.MaxOutgoingBitrate = stats.MaxOutgoingBitrate
	base.MinOutgoingBitrate = stats.MinOutgoingBitrate

	if stats.RoundTripTime != nil {
		roundTripTime := float64(*stats.RoundTripTime)
		base.RoundTripTime = &roundTripTime
	}

	return base
}

// toTransportTuple converts a FBS Transport.Tuple into a TransportTuple.
func toTransportTuple(tuple *transport.TupleT) *TransportTuple {
	if tuple == nil {
		return nil
	}

	return &TransportTuple{
		LocalIP:      tuple.LocalAddress,
		LocalAddress: tuple.LocalAddress,
		LocalPort:    tuple.LocalPort,
		RemoteIP:     &tuple.RemoteIp,
		RemotePort:   &tuple.RemotePort,
		Protocol: TransportProtocol(
			strings.ToLower(tuple.Protocol.String()),
		),
	}
}

// parseWebRtcTransportGetStatsResponse mirrors parseGetStatsResponse() of the
// Node.js WebRtcTransport module.
func parseWebRtcTransportGetStatsResponse(
	binary *fbswebrtctransport.GetStatsResponseT,
) WebRtcTransportStat {
	stat := WebRtcTransportStat{
		BaseTransportStats: parseBaseTransportStats(binary.Base),
		Type:               "webrtc-transport",
		IceRole:            strings.ToLower(binary.IceRole.String()),
		IceState:           IceState(strings.ToLower(binary.IceState.String())),
		IceSelectedTuple:   toTransportTuple(binary.IceSelectedTuple),
		DtlsState:          DtlsState(strings.ToLower(binary.DtlsState.String())),
	}

	return stat
}

// parsePlainTransportGetStatsResponse mirrors parseGetStatsResponse() of the
// Node.js PlainTransport module.
func parsePlainTransportGetStatsResponse(
	binary *fbsplaintransport.GetStatsResponseT,
) PlainTransportStat {
	stat := PlainTransportStat{
		BaseTransportStats: parseBaseTransportStats(binary.Base),
		Type:               "plain-rtp-transport",
		RTCPMux:            binary.RtcpMux,
		Comedia:            binary.Comedia,
		RTCPTuple:          toTransportTuple(binary.RtcpTuple),
	}

	if tuple := toTransportTuple(binary.Tuple); tuple != nil {
		stat.Tuple = *tuple
	}

	return stat
}

// parsePipeTransportGetStatsResponse mirrors parseGetStatsResponse() of the
// Node.js PipeTransport module.
func parsePipeTransportGetStatsResponse(
	binary *fbspipetransport.GetStatsResponseT,
) PipeTransportStat {
	stat := PipeTransportStat{
		BaseTransportStats: parseBaseTransportStats(binary.Base),
		Type:               "pipe-transport",
	}

	if tuple := toTransportTuple(binary.Tuple); tuple != nil {
		stat.Tuple = *tuple
	}

	return stat
}

// parseDirectTransportGetStatsResponse mirrors parseGetStatsResponse() of the
// Node.js DirectTransport module.
func parseDirectTransportGetStatsResponse(
	binary *fbsdirecttransport.GetStatsResponseT,
) DirectTransportStat {
	return DirectTransportStat{
		BaseTransportStats: parseBaseTransportStats(binary.Base),
		Type:               "direct-transport",
	}
}

// traceDirection converts a FBS TraceDirection into the "in"/"out" strings the
// Node.js implementation exposes.
func traceDirection(direction common.TraceDirection) string {
	if direction == common.TraceDirectionDIRECTION_IN {
		return "in"
	}

	return "out"
}
