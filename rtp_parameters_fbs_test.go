package mediasoup

import (
	"testing"

	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

// TestToFBSHeaderExtensionUri verifies every RtpHeaderExtensionUri maps to its
// FBS counterpart after the fbs sync (FrameMarking/TimeOffset removed,
// DependencyDescriptor/MediasoupPacketId added, AudioLevel renamed).
func TestToFBSHeaderExtensionUri(t *testing.T) {
	cases := []struct {
		uri  RtpHeaderExtensionUri
		want rtptypes.RtpHeaderExtensionUriType
	}{
		{MIDRtpHeaderExtensionUri, rtptypes.RtpHeaderExtensionUriTypeMID},
		{RTPStreamIDRtpHeaderExtensionUri, rtptypes.RtpHeaderExtensionUriTypeRTP_STREAM_ID},
		{
			RepairedRTPStreamIDRtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeREPAIRED_RTP_STREAM_ID,
		},
		{SSRCAudioLevelRtpHeaderExtensionUri, rtptypes.RtpHeaderExtensionUriTypeSSRC_AUDIO_LEVEL},
		{
			DependencyDescriptorRtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeDEPENDENCY_DESCRIPTOR,
		},
		{
			VideoOrientationRtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeVIDEO_ORIENTATION,
		},
		{
			TransportWideCC01RtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeTRANSPORT_WIDE_CC_01,
		},
		{AbsSendTimeRtpHeaderExtensionUri, rtptypes.RtpHeaderExtensionUriTypeABS_SEND_TIME},
		{
			AbsCaptureTimeRtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeABS_CAPTURE_TIME,
		},
		{PlayoutDelayRtpHeaderExtensionUri, rtptypes.RtpHeaderExtensionUriTypePLAYOUT_DELAY},
		{
			MediasoupPacketIDRtpHeaderExtensionUri,
			rtptypes.RtpHeaderExtensionUriTypeMEDIASOUP_PACKET_ID,
		},
	}

	for _, c := range cases {
		if got := ToFBSHeaderExtensionUri(c.uri); got != c.want {
			t.Errorf("ToFBSHeaderExtensionUri(%q) = %v, want %v", c.uri, got, c.want)
		}
	}
}

// TestRtpHeaderExtensionUriConstantsMatchNode verifies the URI strings against
// the Node.js rtpParametersFbsUtils ones.
func TestRtpHeaderExtensionUriConstantsMatchNode(t *testing.T) {
	cases := []struct {
		uri  RtpHeaderExtensionUri
		want string
	}{
		{MIDRtpHeaderExtensionUri, "urn:ietf:params:rtp-hdrext:sdes:mid"},
		{
			RTPStreamIDRtpHeaderExtensionUri,
			"urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id",
		},
		{
			RepairedRTPStreamIDRtpHeaderExtensionUri,
			"urn:ietf:params:rtp-hdrext:sdes:repaired-rtp-stream-id",
		},
		{SSRCAudioLevelRtpHeaderExtensionUri, "urn:ietf:params:rtp-hdrext:ssrc-audio-level"},
		{
			DependencyDescriptorRtpHeaderExtensionUri,
			"https://aomediacodec.github.io/av1-rtp-spec/#dependency-descriptor-rtp-header-extension",
		},
		{VideoOrientationRtpHeaderExtensionUri, "urn:3gpp:video-orientation"},
		{
			TransportWideCC01RtpHeaderExtensionUri,
			"http://www.ietf.org/id/draft-holmer-rmcat-transport-wide-cc-extensions-01",
		},
		{
			AbsSendTimeRtpHeaderExtensionUri,
			"http://www.webrtc.org/experiments/rtp-hdrext/abs-send-time",
		},
		{
			AbsCaptureTimeRtpHeaderExtensionUri,
			"http://www.webrtc.org/experiments/rtp-hdrext/abs-capture-time",
		},
		{
			PlayoutDelayRtpHeaderExtensionUri,
			"http://www.webrtc.org/experiments/rtp-hdrext/playout-delay",
		},
		{MediasoupPacketIDRtpHeaderExtensionUri, "urn:mediasoup:params:rtp-hdrext:packet-id"},
	}

	for _, c := range cases {
		if string(c.uri) != c.want {
			t.Errorf("URI constant = %q, want %q", c.uri, c.want)
		}
	}
}

// TestToFBSParametersSupportedTypes verifies the FBS Value union members that
// still exist after the sync: Integer32, Double and String.
func TestToFBSParametersSupportedTypes(t *testing.T) {
	params := ToFBSParameters(map[string]any{
		"int":   10,
		"float": 1.5,
		"str":   "abc",
	})

	if len(params) != 3 {
		t.Fatalf("ToFBSParameters() returned %d parameters, want 3", len(params))
	}

	byName := make(map[string]*rtptypes.KeyValueParametersEntryT, len(params))
	for _, param := range params {
		byName[param.Key] = param
	}

	if got := byName["int"]; got == nil || got.Value.Type != rtptypes.KeyValueParametersValueKeyValueParametersInteger {
		t.Errorf("int parameter = %+v, want ValueInteger32", got)
	} else if v, ok := got.Value.Value.(*rtptypes.KeyValueParametersIntegerT); !ok || v.Value != 10 {
		t.Errorf("int parameter value = %v, want 10", got.Value.Value)
	}

	if got := byName["float"]; got == nil || got.Value.Type != rtptypes.KeyValueParametersValueKeyValueParametersDouble {
		t.Errorf("float parameter = %+v, want ValueDouble", got)
	} else if v, ok := got.Value.Value.(*rtptypes.KeyValueParametersDoubleT); !ok || v.Value != 1.5 {
		t.Errorf("float parameter value = %v, want 1.5", got.Value.Value)
	}

	if got := byName["str"]; got == nil || got.Value.Type != rtptypes.KeyValueParametersValueKeyValueParametersString {
		t.Errorf("str parameter = %+v, want ValueString", got)
	} else if v, ok := got.Value.Value.(*rtptypes.KeyValueParametersStringT); !ok || v.Value != "abc" {
		t.Errorf("str parameter value = %v, want abc", got.Value.Value)
	}
}

// TestToFBSParametersUnsupportedTypesAreSkipped verifies that bool and array
// values (removed from the FBS Value union) are skipped instead of packing an
// empty union member, which would crash the worker.
func TestToFBSParametersUnsupportedTypesAreSkipped(t *testing.T) {
	params := ToFBSParameters(map[string]any{
		"bool":   true,
		"ints":   []int{1, 2},
		"int32s": []int32{1, 2},
		"int64s": []int64{1, 2},
		"valid":  "keep",
	})

	if len(params) != 1 {
		t.Fatalf(
			"ToFBSParameters() returned %d parameters, want 1 (only the valid one)",
			len(params),
		)
	}

	if params[0].Key != "valid" {
		t.Errorf("kept parameter = %q, want valid", params[0].Key)
	}
}

// TestToFbsRtpParametersMaxBitrateIsUint64 verifies the max_bitrate field of
// the FBS RtpEncodingParameters is now uint64 after the fbs sync.
func TestToFbsRtpParametersMaxBitrateIsUint64(t *testing.T) {
	params := ToFbsRtpParameters(&RtpParameters{
		Codecs:           []*RtpCodecParameters{},
		HeaderExtensions: []*RtpHeaderExtensionParameters{},
		Encodings: []*RtpEncodingParameters{
			{
				SSRC:       new(uint32(1111)),
				MaxBitrate: new(uint64(2312312312)),
			},
		},
		RTCP: &RtcpParameters{},
	})

	if len(params.Encodings) != 1 {
		t.Fatalf("toFbsRtpParameters() returned %d encodings, want 1", len(params.Encodings))
	}

	if params.Encodings[0].MaxBitrate == nil {
		t.Fatal("MaxBitrate = nil, want 2312312312")
	}

	if *params.Encodings[0].MaxBitrate != 2312312312 {
		t.Errorf("MaxBitrate = %d, want 2312312312", *params.Encodings[0].MaxBitrate)
	}
}

// TestSerializeRtpMappingOmitsScalabilityMode verifies that the removed
// FBS.RtpParameters.EncodingMapping.scalability_mode field is no longer
// serialized (upstream #1910), while rid and ssrc are still mapped.
func TestSerializeRtpMappingOmitsScalabilityMode(t *testing.T) {
	mapping := SerializeRtpMapping(&RtpCodecsEncodingsMapping{
		Codecs: []struct {
			PayloadType       byte
			MappedPayloadType byte
		}{
			{PayloadType: 111, MappedPayloadType: 100},
		},
		Encodings: []struct {
			Ssrc            *uint32
			Rid             *string
			ScalabilityMode *string
			MappedSsrc      uint32
		}{
			{Rid: new("r0"), Ssrc: new(uint32(1234)), MappedSsrc: 5678},
		},
	})

	if len(mapping.Codecs) != 1 {
		t.Fatalf("toFbsRtpMapping() returned %d codecs, want 1", len(mapping.Codecs))
	}

	if mapping.Codecs[0].PayloadType != 111 || mapping.Codecs[0].MappedPayloadType != 100 {
		t.Errorf("codec mapping = %+v, want 111 -> 100", mapping.Codecs[0])
	}

	if len(mapping.Encodings) != 1 {
		t.Fatalf("toFbsRtpMapping() returned %d encodings, want 1", len(mapping.Encodings))
	}

	encoding := mapping.Encodings[0]

	if encoding.Rid != "r0" {
		t.Errorf("Rid = %q, want r0", encoding.Rid)
	}

	if encoding.Ssrc == nil || *encoding.Ssrc != 1234 {
		t.Errorf("Ssrc = %v, want 1234", encoding.Ssrc)
	}

	if encoding.MappedSsrc != 5678 {
		t.Errorf("MappedSsrc = %d, want 5678", encoding.MappedSsrc)
	}
}

// TestToFBSParametersJSONNumbers verifies that integral float64 values, which
// is what encoding/json produces for every JSON number, are sent as Integer32.
// An RTX codec's "apt" parameter must be an integer or the worker rejects it.
func TestToFBSParametersJSONNumbers(t *testing.T) {
	params := ToFBSParameters(map[string]any{
		"apt":   float64(96),
		"scale": float64(1.5),
	})

	byName := make(map[string]*rtptypes.KeyValueParametersEntryT, len(params))
	for _, param := range params {
		byName[param.Key] = param
	}

	if got := byName["apt"]; got == nil || got.Value.Type != rtptypes.KeyValueParametersValueKeyValueParametersInteger {
		t.Errorf("apt parameter = %+v, want ValueInteger32", got)
	} else if v, ok := got.Value.Value.(*rtptypes.KeyValueParametersIntegerT); !ok || v.Value != 96 {
		t.Errorf("apt parameter value = %v, want 96", got.Value.Value)
	}

	if got := byName["scale"]; got == nil || got.Value.Type != rtptypes.KeyValueParametersValueKeyValueParametersDouble {
		t.Errorf("scale parameter = %+v, want ValueDouble", got)
	}
}

// TestFBSValueEnumMatchesWorker guards the FlatBuffers union numbering against
// the mediasoup-worker binary. The 3.40 schema keeps only NONE, Integer, Double
// and String: bool and the integer array members are gone.
func TestFBSValueEnumMatchesWorker(t *testing.T) {
	if rtptypes.KeyValueParametersValueNONE != 0 ||
		rtptypes.KeyValueParametersValueKeyValueParametersInteger != 1 ||
		rtptypes.KeyValueParametersValueKeyValueParametersDouble != 2 ||
		rtptypes.KeyValueParametersValueKeyValueParametersString != 3 {
		t.Fatalf(
			"FBS RtpParameters.Value enum does not match worker: %v",
			[]rtptypes.KeyValueParametersValue{
				rtptypes.KeyValueParametersValueNONE,
				rtptypes.KeyValueParametersValueKeyValueParametersInteger,
				rtptypes.KeyValueParametersValueKeyValueParametersDouble,
				rtptypes.KeyValueParametersValueKeyValueParametersString,
			},
		)
	}
}

// TestToFbsRtpParametersKeepsRtcpFeedback verifies codec RTCP feedback is not
// silently dropped while converting RtpParameters.
func TestToFbsRtpParametersKeepsRtcpFeedback(t *testing.T) {
	params := ToFbsRtpParameters(&RtpParameters{
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "video/VP8",
				PayloadType: 96,
				ClockRate:   90000,
				RTCPFeedback: []*RtcpFeedback{
					{Type: "nack"},
					{Type: "nack", Parameter: new("pli")},
				},
			},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{},
		Encodings:        []*RtpEncodingParameters{},
	})

	if len(params.Codecs) != 1 {
		t.Fatalf("ToFbsRtpParameters() returned %d codecs, want 1", len(params.Codecs))
	}
	if got := len(params.Codecs[0].RtcpFeedback); got != 2 {
		t.Fatalf("RtcpFeedback length = %d, want 2", got)
	}
	if params.Codecs[0].RtcpFeedback[1].Parameter != "pli" {
		t.Errorf("second feedback parameter = %q, want pli", params.Codecs[0].RtcpFeedback[1].Parameter)
	}
}
