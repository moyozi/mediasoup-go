package mediasoup

import (
	fbsrtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
	fbsrtpstream "github.com/moyozi/mediasoup/internal/FBS/RtpStream"
)

// parseRtpStreamStats mirrors parseRtpStreamStats() of the Node.js
// rtpStreamStatsFbsUtils module.
func parseRtpStreamStats(
	binary *fbsrtpstream.StatsT,
) any {
	if binary == nil || binary.Data == nil {
		return nil
	}

	if binary.Data.Type == fbsrtpstream.StatsDataRecvStats {
		return parseRtpStreamRecvStats(binary)
	}

	return parseSendStreamStats(binary)
}

// parseRtpStreamRecvStats mirrors parseRtpStreamRecvStats() of the Node.js
// rtpStreamStatsFbsUtils module.
func parseRtpStreamRecvStats(binary *fbsrtpstream.StatsT) RtpStreamRecvStats {
	var data *fbsrtpstream.RecvStatsT

	if binary.Data != nil {
		if recvStats, ok := binary.Data.Value.(*fbsrtpstream.RecvStatsT); ok {
			data = recvStats
		}
	}

	stats := RtpStreamRecvStats{
		Type:           "inbound-rtp",
		BitrateByLayer: BitrateByLayer{},
	}

	if data == nil {
		return stats
	}

	stats.BaseRtpStreamStats = parseBaseStreamStats(baseStatsOf(data.Base))
	stats.PacketCount = data.PacketCount
	stats.ByteCount = data.ByteCount
	stats.Bitrate = data.Bitrate

	for _, layer := range data.BitrateByLayer {
		if layer == nil {
			continue
		}

		stats.BitrateByLayer[layer.Layer] = float64(layer.Bitrate)
	}

	return stats
}

// parseSendStreamStats mirrors parseSendStreamStats() of the Node.js
// rtpStreamStatsFbsUtils module.
func parseSendStreamStats(binary *fbsrtpstream.StatsT) RtpStreamSendStats {
	var data *fbsrtpstream.SendStatsT

	if binary.Data != nil {
		if sendStats, ok := binary.Data.Value.(*fbsrtpstream.SendStatsT); ok {
			data = sendStats
		}
	}

	stats := RtpStreamSendStats{Type: "outbound-rtp"}

	if data == nil {
		return stats
	}

	stats.BaseRtpStreamStats = parseBaseStreamStats(baseStatsOf(data.Base))
	stats.PacketCount = data.PacketCount
	stats.ByteCount = data.ByteCount
	stats.Bitrate = data.Bitrate

	return stats
}

// baseStatsOf unwraps the FBS RtpStream.Stats union into its BaseStats member.
func baseStatsOf(stats *fbsrtpstream.StatsT) *fbsrtpstream.BaseStatsT {
	if stats == nil || stats.Data == nil {
		return nil
	}

	baseStats, _ := stats.Data.Value.(*fbsrtpstream.BaseStatsT)

	return baseStats
}

// parseBaseStreamStats mirrors parseBaseStreamStats() of the Node.js
// rtpStreamStatsFbsUtils module.
func parseBaseStreamStats(binary *fbsrtpstream.BaseStatsT) BaseRtpStreamStats {
	if binary == nil {
		return BaseRtpStreamStats{}
	}

	kind := "video"
	if binary.Kind == fbsrtpparameters.MediaKindAUDIO {
		kind = "audio"
	}

	stats := BaseRtpStreamStats{
		Timestamp:            binary.Timestamp,
		Ssrc:                 binary.Ssrc,
		RtxSsrc:              binary.RtxSsrc,
		Kind:                 kind,
		MimeType:             binary.MimeType,
		PacketsLost:          binary.PacketsLost,
		FractionLost:         binary.FractionLost,
		Jitter:               binary.Jitter,
		PacketsDiscarded:     binary.PacketsDiscarded,
		PacketsRetransmitted: binary.PacketsRetransmitted,
		PacketsRepaired:      binary.PacketsRepaired,
		NackCount:            binary.NackCount,
		NackPacketCount:      binary.NackPacketCount,
		PliCount:             binary.PliCount,
		FirCount:             binary.FirCount,
		RtxPacketsDiscarded:  binary.RtxPacketsDiscarded,
		Score:                binary.Score,
	}

	if binary.Rid != "" {
		rid := binary.Rid
		stats.Rid = &rid
	}

	if binary.RoundTripTime != nil {
		roundTripTime := float64(*binary.RoundTripTime)
		stats.RoundTripTime = &roundTripTime
	}

	return stats
}
