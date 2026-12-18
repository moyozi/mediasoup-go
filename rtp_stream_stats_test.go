package mediasoup

import (
	"testing"

	fbsrtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
	fbsrtpstream "github.com/moyozi/mediasoup/internal/FBS/RtpStream"
)

// newBaseStats builds a FBS RtpStream.Stats wrapper holding the given
// BaseStats, mirroring how the worker nests it inside a RecvStats/SendStats.
func newBaseStats(base *fbsrtpstream.BaseStatsT) *fbsrtpstream.StatsT {
	return &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type:  fbsrtpstream.StatsDataBaseStats,
			Value: base,
		},
	}
}

// TestParseRtpStreamStatsRecvStats verifies the RecvStats parsing, mirroring
// parseRtpStreamRecvStats() of the Node.js rtpStreamStatsFbsUtils module.
func TestParseRtpStreamStatsRecvStats(t *testing.T) {
	binary := &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type: fbsrtpstream.StatsDataRecvStats,
			Value: &fbsrtpstream.RecvStatsT{
				Base: newBaseStats(&fbsrtpstream.BaseStatsT{
					Timestamp:            1,
					Ssrc:                 2,
					Kind:                 fbsrtpparameters.MediaKindAUDIO,
					MimeType:             "audio/opus",
					PacketsLost:          3,
					FractionLost:         4,
					Jitter:               5,
					PacketsDiscarded:     6,
					PacketsRetransmitted: 7,
					PacketsRepaired:      8,
					NackCount:            9,
					NackPacketCount:      10,
					PliCount:             11,
					FirCount:             12,
					Rid:                  "r0",
					RtxSsrc:              new(uint32(13)),
					RtxPacketsDiscarded:  14,
					RoundTripTime:        new(float32(15.5)),
					Score:                16,
				}),
				PacketCount: 17,
				ByteCount:   18,
				Bitrate:     19,
				BitrateByLayer: []*fbsrtpstream.BitrateByLayerT{
					{Layer: "0", Bitrate: 100},
					{Layer: "1", Bitrate: 200},
				},
			},
		},
	}

	parsed := parseRtpStreamStats(binary)

	stats, ok := parsed.(RtpStreamRecvStats)
	if !ok {
		t.Fatalf("parseRtpStreamStats() = %T, want RtpStreamRecvStats", parsed)
	}

	if stats.Type != "inbound-rtp" {
		t.Errorf("Type = %q, want inbound-rtp", stats.Type)
	}

	if stats.PacketCount != 17 || stats.ByteCount != 18 || stats.Bitrate != 19 {
		t.Errorf("recv counters not mapped: %+v", stats)
	}

	if stats.Kind != "audio" {
		t.Errorf("Kind = %q, want audio", stats.Kind)
	}

	if stats.Timestamp != 1 || stats.Ssrc != 2 || stats.MimeType != "audio/opus" {
		t.Errorf("base identity fields not mapped: %+v", stats.BaseRtpStreamStats)
	}

	if stats.PacketsLost != 3 || stats.FractionLost != 4 || stats.Jitter != 5 {
		t.Errorf("loss/jitter fields not mapped: %+v", stats.BaseRtpStreamStats)
	}

	if stats.PacketsDiscarded != 6 || stats.PacketsRetransmitted != 7 ||
		stats.PacketsRepaired != 8 {
		t.Errorf("packet counters not mapped: %+v", stats.BaseRtpStreamStats)
	}

	if stats.NackCount != 9 || stats.NackPacketCount != 10 ||
		stats.PliCount != 11 || stats.FirCount != 12 {
		t.Errorf("feedback counters not mapped: %+v", stats.BaseRtpStreamStats)
	}

	if stats.Rid == nil || *stats.Rid != "r0" {
		t.Errorf("Rid = %v, want r0", stats.Rid)
	}

	if stats.RtxSsrc == nil || *stats.RtxSsrc != 13 {
		t.Errorf("RtxSsrc = %v, want 13", stats.RtxSsrc)
	}

	if stats.RtxPacketsDiscarded != 14 {
		t.Errorf("RtxPacketsDiscarded = %d, want 14", stats.RtxPacketsDiscarded)
	}

	if stats.RoundTripTime == nil || *stats.RoundTripTime != 15.5 {
		t.Errorf("RoundTripTime = %v, want 15.5", stats.RoundTripTime)
	}

	if stats.Score != 16 {
		t.Errorf("Score = %d, want 16", stats.Score)
	}

	if len(stats.BitrateByLayer) != 2 {
		t.Fatalf("BitrateByLayer = %v, want 2 entries", stats.BitrateByLayer)
	}

	if stats.BitrateByLayer["0"] != 100 || stats.BitrateByLayer["1"] != 200 {
		t.Errorf("BitrateByLayer = %v, want {0:100 1:200}", stats.BitrateByLayer)
	}
}

// TestParseRtpStreamStatsSendStats verifies the SendStats parsing.
func TestParseRtpStreamStatsSendStats(t *testing.T) {
	binary := &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type: fbsrtpstream.StatsDataSendStats,
			Value: &fbsrtpstream.SendStatsT{
				Base: newBaseStats(&fbsrtpstream.BaseStatsT{
					Timestamp: 1,
					Ssrc:      2,
					Kind:      fbsrtpparameters.MediaKindVIDEO,
					MimeType:  "video/VP8",
				}),
				PacketCount: 3,
				ByteCount:   4,
				Bitrate:     5,
			},
		},
	}

	parsed := parseRtpStreamStats(binary)

	stats, ok := parsed.(RtpStreamSendStats)
	if !ok {
		t.Fatalf("parseRtpStreamStats() = %T, want RtpStreamSendStats", parsed)
	}

	if stats.Type != "outbound-rtp" {
		t.Errorf("Type = %q, want outbound-rtp", stats.Type)
	}

	if stats.PacketCount != 3 || stats.ByteCount != 4 || stats.Bitrate != 5 {
		t.Errorf("send counters not mapped: %+v", stats)
	}

	if stats.Kind != "video" {
		t.Errorf("Kind = %q, want video", stats.Kind)
	}
}

// TestParseRtpStreamStatsDefaults verifies the undefined-safe behaviours
// mirrored from the Node.js implementation: empty rid becomes nil and absent
// optionals stay nil.
func TestParseRtpStreamStatsDefaults(t *testing.T) {
	binary := &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type: fbsrtpstream.StatsDataSendStats,
			Value: &fbsrtpstream.SendStatsT{
				Base: newBaseStats(&fbsrtpstream.BaseStatsT{Rid: ""}),
			},
		},
	}

	stats := parseRtpStreamStats(binary).(RtpStreamSendStats)

	if stats.Rid != nil {
		t.Errorf("Rid = %v, want nil for empty rid", stats.Rid)
	}

	if stats.RtxSsrc != nil {
		t.Errorf("RtxSsrc = %v, want nil", stats.RtxSsrc)
	}

	if stats.RoundTripTime != nil {
		t.Errorf("RoundTripTime = %v, want nil", stats.RoundTripTime)
	}
}

// TestParseRtpStreamStatsEmptyBitrateByLayer verifies that an empty
// bitrate_by_layer vector results in an empty (non nil) map, as Node returns {}.
func TestParseRtpStreamStatsEmptyBitrateByLayer(t *testing.T) {
	binary := &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type: fbsrtpstream.StatsDataRecvStats,
			Value: &fbsrtpstream.RecvStatsT{
				Base: newBaseStats(&fbsrtpstream.BaseStatsT{}),
			},
		},
	}

	stats := parseRtpStreamStats(binary).(RtpStreamRecvStats)

	if stats.BitrateByLayer == nil {
		t.Fatal("BitrateByLayer = nil, want an empty map")
	}

	if len(stats.BitrateByLayer) != 0 {
		t.Errorf("BitrateByLayer = %v, want empty", stats.BitrateByLayer)
	}
}

// TestParseRtpStreamStatsNilSafety verifies that nil inputs do not panic.
func TestParseRtpStreamStatsNilSafety(t *testing.T) {
	if parseRtpStreamStats(nil) != nil {
		t.Error("parseRtpStreamStats(nil) != nil")
	}

	if parseRtpStreamStats(&fbsrtpstream.StatsT{}) != nil {
		t.Error("parseRtpStreamStats(empty) != nil")
	}

	if baseStatsOf(nil) != nil {
		t.Error("baseStatsOf(nil) != nil")
	}
}

// TestParseRtpStreamStatsWholeVector verifies a nil Base inside RecvStats does
// not panic and yields zeroed base stats.
func TestParseRtpStreamStatsWithoutBase(t *testing.T) {
	binary := &fbsrtpstream.StatsT{
		Data: &fbsrtpstream.StatsDataT{
			Type:  fbsrtpstream.StatsDataRecvStats,
			Value: &fbsrtpstream.RecvStatsT{PacketCount: 7},
		},
	}

	stats := parseRtpStreamStats(binary).(RtpStreamRecvStats)

	if stats.PacketCount != 7 {
		t.Errorf("PacketCount = %d, want 7", stats.PacketCount)
	}

	if stats.Ssrc != 0 {
		t.Errorf("Ssrc = %d, want 0", stats.Ssrc)
	}
}
