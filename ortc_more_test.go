package mediasoup

import (
	"strings"
	"testing"
)

// testVP8CodecCapability is the minimal video codec capability used by the
// tests below.
func testVP8CodecCapability() *RtpCodecCapability {
	return &RtpCodecCapability{
		Kind:      VideoMediaKind,
		MimeType:  "video/VP8",
		ClockRate: 90000,
	}
}

// TestValidateRtpCapabilitiesNil verifies the nil guard of
// ValidateRtpCapabilities().
func TestValidateRtpCapabilitiesNil(t *testing.T) {
	if err := ValidateRtpCapabilities(nil); err == nil {
		t.Fatal("ValidateRtpCapabilities(nil) = nil, want an error")
	}
}

// TestValidateRtpCapabilitiesInitializesEmptySlices verifies that the
// validator replaces nil slices with empty ones, as the Node.js one does, so
// that the FlatBuffers packer never sees a nil vector.
func TestValidateRtpCapabilitiesInitializesEmptySlices(t *testing.T) {
	caps := &RtpCapabilities{}

	if err := ValidateRtpCapabilities(caps); err != nil {
		t.Fatalf("ValidateRtpCapabilities() error = %v", err)
	}

	if caps.Codecs == nil {
		t.Error("caps.Codecs = nil, want an empty slice")
	}

	if caps.HeaderExtensions == nil {
		t.Error("caps.HeaderExtensions = nil, want an empty slice")
	}
}

// TestValidateRtpCapabilitiesValidatesHeaderExtensions verifies that an invalid
// header extension is reported.
func TestValidateRtpCapabilitiesValidatesHeaderExtensions(t *testing.T) {
	caps := &RtpCapabilities{
		HeaderExtensions: []*RtpHeaderExtension{
			{Kind: VideoMediaKind, URI: "", PreferredID: 1},
		},
	}

	if err := ValidateRtpCapabilities(caps); err == nil {
		t.Fatal("ValidateRtpCapabilities() = nil, want an error for an empty uri")
	}
}

// TestValidateRtpCodecCapabilityMimeType verifies the mime type parsing: the
// media kind is derived from it and a bogus mime type is rejected.
func TestValidateRtpCodecCapabilityMimeType(t *testing.T) {
	codec := &RtpCodecCapability{MimeType: "video/VP8", ClockRate: 90000}

	if err := ValidateRtpCodecCapability(codec); err != nil {
		t.Fatalf("ValidateRtpCodecCapability() error = %v", err)
	}

	if codec.Kind != VideoMediaKind {
		t.Errorf("Kind = %q, want %q", codec.Kind, VideoMediaKind)
	}

	// A video codec never carries channels.
	if codec.Channels != nil {
		t.Errorf("Channels = %v, want nil for a video codec", *codec.Channels)
	}

	bogus := &RtpCodecCapability{MimeType: "not-a-mime-type", ClockRate: 90000}
	if err := ValidateRtpCodecCapability(bogus); err == nil {
		t.Error("ValidateRtpCodecCapability(bogus mimeType) = nil, want an error")
	}
}

// TestValidateRtpCodecCapabilityAudioDefaultsToOneChannel verifies that an audio
// codec without channels gets 1 channel, like the Node.js implementation.
func TestValidateRtpCodecCapabilityAudioDefaultsToOneChannel(t *testing.T) {
	codec := &RtpCodecCapability{MimeType: "audio/opus", ClockRate: 48000}

	if err := ValidateRtpCodecCapability(codec); err != nil {
		t.Fatalf("ValidateRtpCodecCapability() error = %v", err)
	}

	if codec.Channels == nil || *codec.Channels != 1 {
		t.Fatalf("Channels = %v, want 1", codec.Channels)
	}

	if codec.Kind != AudioMediaKind {
		t.Errorf("Kind = %q, want %q", codec.Kind, AudioMediaKind)
	}
}

// TestValidateRtpCodecCapabilityParameters verifies the codec parameter checks:
// non string / non numeric values are rejected, nil values become "".
func TestValidateRtpCodecCapabilityParameters(t *testing.T) {
	codec := &RtpCodecCapability{
		MimeType:   "audio/opus",
		ClockRate:  48000,
		Parameters: map[string]interface{}{"useinbandfec": nil, "minptime": 10},
	}

	if err := ValidateRtpCodecCapability(codec); err != nil {
		t.Fatalf("ValidateRtpCodecCapability() error = %v", err)
	}

	if got := codec.Parameters["useinbandfec"]; got != "" {
		t.Errorf("nil parameter = %v, want the empty string", got)
	}

	bad := &RtpCodecCapability{
		MimeType:   "audio/opus",
		ClockRate:  48000,
		Parameters: map[string]interface{}{"whatever": []string{"a"}},
	}

	if err := ValidateRtpCodecCapability(bad); err == nil {
		t.Error("ValidateRtpCodecCapability(bad parameter) = nil, want an error")
	}
}

// TestValidateRtpCodecCapabilityAptMustBeNumeric verifies the special check on
// the "apt" parameter, which links an RTX codec to its media codec.
func TestValidateRtpCodecCapabilityAptMustBeNumeric(t *testing.T) {
	codec := &RtpCodecCapability{
		MimeType:   "video/rtx",
		ClockRate:  90000,
		Parameters: map[string]interface{}{"apt": "not-a-number"},
	}

	err := ValidateRtpCodecCapability(codec)
	if err == nil {
		t.Fatal("ValidateRtpCodecCapability(apt as string) = nil, want an error")
	}

	if !strings.Contains(err.Error(), "apt") {
		t.Errorf("error = %v, want it to mention apt", err)
	}
}

// TestValidateRtpCodecCapabilityValidatesFeedback verifies that the RTCP
// feedback entries are validated too.
func TestValidateRtpCodecCapabilityValidatesFeedback(t *testing.T) {
	codec := &RtpCodecCapability{
		MimeType:     "video/VP8",
		ClockRate:    90000,
		RTCPFeedback: []*RtcpFeedback{{Type: "nack"}, nil},
	}

	if err := ValidateRtpCodecCapability(codec); err == nil {
		t.Fatal("ValidateRtpCodecCapability(nil feedback) = nil, want an error")
	}
}

// TestValidateRtcpFeedbackDefaultsParameter verifies that a feedback without a
// parameter gets the empty string.
func TestValidateRtcpFeedbackDefaultsParameter(t *testing.T) {
	fb := &RtcpFeedback{Type: "nack"}

	if err := ValidateRtcpFeedback(fb); err != nil {
		t.Fatalf("ValidateRtcpFeedback() error = %v", err)
	}

	if fb.Parameter == nil || *fb.Parameter != "" {
		t.Errorf("Parameter = %v, want the empty string", fb.Parameter)
	}

	if err := ValidateRtcpFeedback(nil); err == nil {
		t.Error("ValidateRtcpFeedback(nil) = nil, want an error")
	}
}

// TestValidateRtpHeaderExtension verifies the header extension checks and the
// "sendrecv" default direction.
func TestValidateRtpHeaderExtension(t *testing.T) {
	ext := &RtpHeaderExtension{
		Kind:        VideoMediaKind,
		URI:         MIDRtpHeaderExtensionUri,
		PreferredID: 1,
	}

	if err := ValidateRtpHeaderExtension(ext); err != nil {
		t.Fatalf("ValidateRtpHeaderExtension() error = %v", err)
	}

	if ext.Direction == nil || *ext.Direction != RtpHeaderExtensionDirection("sendrecv") {
		t.Errorf("Direction = %v, want sendrecv", ext.Direction)
	}

	tests := []struct {
		name string
		ext  *RtpHeaderExtension
	}{
		{name: "nil", ext: nil},
		{name: "bad kind", ext: &RtpHeaderExtension{Kind: "bogus", URI: "x", PreferredID: 1}},
		{name: "missing uri", ext: &RtpHeaderExtension{Kind: VideoMediaKind, PreferredID: 1}},
		{name: "missing preferred id", ext: &RtpHeaderExtension{Kind: VideoMediaKind, URI: "x"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateRtpHeaderExtension(tc.ext); err == nil {
				t.Error("ValidateRtpHeaderExtension() = nil, want an error")
			}
		})
	}
}

// TestValidateRtpParametersRequiresCodecs verifies that RTP parameters without
// codecs are rejected.
func TestValidateRtpParametersRequiresCodecs(t *testing.T) {
	if err := ValidateRtpParameters(nil); err == nil {
		t.Fatal("ValidateRtpParameters(nil) = nil, want an error")
	}

	params := &RtpParameters{}

	if err := ValidateRtpParameters(params); err == nil {
		t.Fatal("ValidateRtpParameters() = nil, want an error for missing codecs")
	}

	params.Codecs = []*RtpCodecParameters{
		{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
	}

	if err := ValidateRtpParameters(params); err != nil {
		t.Fatalf("ValidateRtpParameters() error = %v", err)
	}

	// The validator fills in the optional collections so that the packer never
	// sees a nil vector.
	if params.HeaderExtensions == nil {
		t.Error("params.HeaderExtensions = nil, want an empty slice")
	}

	if params.Encodings == nil {
		t.Error("params.Encodings = nil, want an empty slice")
	}

	if params.RTCP == nil {
		t.Error("params.RTCP = nil, want the default rtcp parameters")
	}
}

// TestValidateRtpEncodingParametersDefaultsDtx verifies that an encoding
// without DTX gets false, and that the nil entry is reported.
func TestValidateRtpEncodingParametersDefaultsDtx(t *testing.T) {
	encoding := &RtpEncodingParameters{}

	if err := ValidateRtpEncodingParameters(encoding); err != nil {
		t.Fatalf("ValidateRtpEncodingParameters() error = %v", err)
	}

	if encoding.DTX == nil || *encoding.DTX {
		t.Errorf("DTX = %v, want false", encoding.DTX)
	}

	if err := ValidateRtpEncodingParameters(nil); err == nil {
		t.Error("ValidateRtpEncodingParameters(nil) = nil, want an error")
	}
}

// TestValidateRtcpParametersDefaultsReducedSize verifies that the reduced size
// flag defaults to true, like in the Node.js implementation.
func TestValidateRtcpParametersDefaultsReducedSize(t *testing.T) {
	rtcp := &RtcpParameters{}

	if err := ValidateRtcpParameters(rtcp); err != nil {
		t.Fatalf("ValidateRtcpParameters() error = %v", err)
	}

	if rtcp.ReducedSize == nil || !*rtcp.ReducedSize {
		t.Errorf("ReducedSize = %v, want true", rtcp.ReducedSize)
	}

	if err := ValidateRtcpParameters(nil); err == nil {
		t.Error("ValidateRtcpParameters(nil) = nil, want an error")
	}
}

// TestValidateSctpStreamParameters covers the ordered / retransmission
// combinations ValidateSctpStreamParameters() must accept or reject.
func TestValidateSctpStreamParameters(t *testing.T) {
	t.Run("nil", func(t *testing.T) {
		if err := ValidateSctpStreamParameters(nil); err == nil {
			t.Error("ValidateSctpStreamParameters(nil) = nil, want an error")
		}
	})

	t.Run("ordered defaults to true", func(t *testing.T) {
		params := &SctpStreamParameters{StreamID: 0}

		if err := ValidateSctpStreamParameters(params); err != nil {
			t.Fatalf("ValidateSctpStreamParameters() error = %v", err)
		}

		if params.Ordered == nil || !*params.Ordered {
			t.Errorf("Ordered = %v, want true", params.Ordered)
		}
	})

	t.Run("both lifetime and retransmits", func(t *testing.T) {
		params := &SctpStreamParameters{
			MaxPacketLifeTime: new(uint16(1000)),
			MaxRetransmits:    new(uint16(3)),
		}

		if err := ValidateSctpStreamParameters(params); err == nil {
			t.Error("ValidateSctpStreamParameters() = nil, want an error")
		}
	})

	t.Run("ordered with retransmits", func(t *testing.T) {
		params := &SctpStreamParameters{
			Ordered:           new(true),
			MaxRetransmits:    new(uint16(3)),
			MaxPacketLifeTime: nil,
		}

		if err := ValidateSctpStreamParameters(params); err == nil {
			t.Error("ValidateSctpStreamParameters() = nil, want an error")
		}
	})

	t.Run("no ordered given with retransmits forces unordered", func(t *testing.T) {
		params := &SctpStreamParameters{MaxRetransmits: new(uint16(3))}

		if err := ValidateSctpStreamParameters(params); err != nil {
			t.Fatalf("ValidateSctpStreamParameters() error = %v", err)
		}

		if params.Ordered == nil || *params.Ordered {
			t.Errorf("Ordered = %v, want false", params.Ordered)
		}
	})
}

// TestGenerateRouterRtpCapabilities covers the router capability generation:
// payload types are allocated, a video codec gets its RTX codec and an unknown
// codec is reported.
func TestGenerateRouterRtpCapabilities(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		{MimeType: "video/VP8", ClockRate: 90000},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	var hasVP8, hasRtx, hasOpus bool

	for _, codec := range caps.Codecs {
		switch codec.MimeType {
		case "video/VP8":
			hasVP8 = true

			if codec.PreferredPayloadType == nil {
				t.Error("VP8 codec has no preferred payload type")
			}
		case "video/rtx":
			hasRtx = true

			if codec.Parameters["apt"] == nil {
				t.Error("RTX codec has no apt parameter")
			}
		case "audio/opus":
			hasOpus = true
		}
	}

	if !hasVP8 || !hasOpus {
		t.Errorf("generated codecs: %v, want VP8 and opus", codecMimeTypes(caps.Codecs))
	}

	if !hasRtx {
		t.Errorf("generated codecs: %v, want an RTX codec for VP8", codecMimeTypes(caps.Codecs))
	}

	if len(caps.HeaderExtensions) == 0 {
		t.Error("HeaderExtensions is empty, want the supported header extensions")
	}

	// A codec the router doesn't support must be reported rather than silently
	// dropped. video/H265 *is* supported by mediasoup, so use a made up one.
	_, err = GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/H266", ClockRate: 90000},
	})
	if err == nil {
		t.Error("GenerateRouterRtpCapabilities(H266) = nil, want an error")
	}
}

// TestGenerateRouterRtpCapabilitiesAcceptsH264MediaCodecWithParameters verifies
// that H264 media codecs carrying a packetization-mode and profile-level-id are
// matched against the supported H264 capability non-strictly, like Node.js
// generateRouterRtpCapabilities() does. Strict matching happens later when a
// Producer's RTP parameters are negotiated.
func TestGenerateRouterRtpCapabilitiesAcceptsH264MediaCodecWithParameters(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{
			MimeType:  "video/H264",
			ClockRate: 90000,
			Parameters: map[string]any{
				"packetization-mode":      1,
				"profile-level-id":        "42e01f",
				"level-asymmetry-allowed": 1,
			},
		},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities(H264) error = %v", err)
	}

	if len(caps.Codecs) == 0 || !strings.EqualFold(caps.Codecs[0].MimeType, "video/H264") {
		t.Fatalf("generated codecs = %v, want video/H264", codecMimeTypes(caps.Codecs))
	}
}

// TestGenerateRouterRtpCapabilitiesPreferredPayloadType verifies that a codec
// with a preferred payload type keeps it and does not consume another one.
func TestGenerateRouterRtpCapabilitiesPreferredPayloadType(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000, PreferredPayloadType: new(byte(120))},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	if got := *caps.Codecs[0].PreferredPayloadType; got != 120 {
		t.Errorf("PreferredPayloadType = %d, want 120", got)
	}
}

// TestGenerateRouterRtpCapabilitiesDuplicatedPayloadType verifies that two
// codecs asking for the same payload type are reported.
func TestGenerateRouterRtpCapabilitiesDuplicatedPayloadType(t *testing.T) {
	_, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000, PreferredPayloadType: new(byte(120))},
		{MimeType: "video/VP9", ClockRate: 90000, PreferredPayloadType: new(byte(120))},
	})
	if err == nil {
		t.Fatal("GenerateRouterRtpCapabilities() = nil, want a duplicated payload type error")
	}

	if !strings.Contains(err.Error(), "preferredPayloadType") {
		t.Errorf("error = %v, want it to mention preferredPayloadType", err)
	}
}

// TestGetProducerRtpParametersMapping covers the producer mapping: the payload
// types of the negotiated capabilities are mapped, and an unsupported codec is
// reported.
func TestGetProducerRtpParametersMapping(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	params := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: new(uint32(1111)), RID: new("r0")},
			{SSRC: new(uint32(2222))},
		},
	}

	mapping, err := GetProducerRtpParametersMapping(params, caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	if len(mapping.Codecs) != 1 {
		t.Fatalf("mapped codecs = %d, want 1", len(mapping.Codecs))
	}

	if mapping.Codecs[0].PayloadType != 100 {
		t.Errorf("mapped payload type = %d, want 100", mapping.Codecs[0].PayloadType)
	}

	if len(mapping.Encodings) != 2 {
		t.Fatalf("mapped encodings = %d, want 2", len(mapping.Encodings))
	}

	if mapping.Encodings[0].Rid == nil || *mapping.Encodings[0].Rid != "r0" {
		t.Errorf("mapped rid = %v, want r0", mapping.Encodings[0].Rid)
	}

	// The mapped SSRCs must be distinct, and increasing.
	if mapping.Encodings[0].MappedSsrc == mapping.Encodings[1].MappedSsrc {
		t.Error("mapped SSRCs are equal, want distinct values")
	}

	// A codec the router doesn't support must be reported.
	unsupported := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP9", PayloadType: 101, ClockRate: 90000},
		},
	}

	if _, err := GetProducerRtpParametersMapping(unsupported, caps); err == nil {
		t.Error("GetProducerRtpParametersMapping(VP9) = nil, want an error")
	}
}

// TestGetProducerRtpParametersMappingRtx verifies that an RTX codec of the
// producer is mapped to the RTX codec of the capabilities.
func TestGetProducerRtpParametersMappingRtx(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	params := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
			{
				MimeType:    "video/rtx",
				PayloadType: 101,
				ClockRate:   90000,
				Parameters:  map[string]interface{}{"apt": 100},
			},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
	}

	mapping, err := GetProducerRtpParametersMapping(params, caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	if len(mapping.Codecs) != 2 {
		t.Fatalf("mapped codecs = %d, want 2 (VP8 and its RTX)", len(mapping.Codecs))
	}
}

// TestGetProducerRtpParametersMappingRtxWithoutApt verifies that an RTX codec
// without the apt parameter is reported.
func TestGetProducerRtpParametersMappingRtxWithoutApt(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	params := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
			{MimeType: "video/rtx", PayloadType: 101, ClockRate: 90000},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
	}

	if _, err := GetProducerRtpParametersMapping(params, caps); err == nil {
		t.Error("GetProducerRtpParametersMapping(rtx without apt) = nil, want an error")
	}
}

// TestGetConsumableRtpParameters verifies the consumable RTP parameters: the
// mappings are applied, the RTX codec is added and the encodings are rewritten.
func TestGetConsumableRtpParameters(t *testing.T) {
	caps, err := GenerateRouterRtpCapabilities([]*RtpCodecCapability{
		{MimeType: "video/VP8", ClockRate: 90000},
	})
	if err != nil {
		t.Fatalf("GenerateRouterRtpCapabilities() error = %v", err)
	}

	params := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: new(uint32(1111)), RID: new("r0")},
		},
		RTCP: &RtcpParameters{CNAME: new("cname")},
	}

	mapping, err := GetProducerRtpParametersMapping(&params, caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	consumable := GetConsumableRtpParameters(string(VideoMediaKind), params, *caps, *mapping)

	if consumable == nil {
		t.Fatal("GetConsumableRtpParameters() = nil")
	}

	if len(consumable.Codecs) == 0 {
		t.Fatal("consumable Codecs is empty")
	}

	// The RID of the producer encoding must not leak into the consumable one.
	if len(consumable.Encodings) != 1 {
		t.Fatalf("consumable Encodings = %d, want 1", len(consumable.Encodings))
	}

	if consumable.Encodings[0].RID != nil {
		t.Errorf("consumable encoding RID = %v, want nil", *consumable.Encodings[0].RID)
	}

	if consumable.Encodings[0].SSRC == nil ||
		*consumable.Encodings[0].SSRC != mapping.Encodings[0].MappedSsrc {
		t.Errorf(
			"consumable encoding SSRC = %v, want the mapped one %d",
			consumable.Encodings[0].SSRC,
			mapping.Encodings[0].MappedSsrc,
		)
	}

	if consumable.RTCP == nil || consumable.RTCP.CNAME == nil ||
		*consumable.RTCP.CNAME != "cname" {
		t.Errorf("consumable RTCP CNAME = %v, want cname", consumable.RTCP)
	}

	if consumable.RTCP.ReducedSize == nil || !*consumable.RTCP.ReducedSize {
		t.Error("consumable RTCP ReducedSize should default to true")
	}

	if len(consumable.HeaderExtensions) == 0 {
		t.Error("consumable HeaderExtensions is empty")
	}
}

// TestCanConsume covers the CanConsume() helper: a matching codec means the
// producer can be consumed, a non matching one means it cannot.
func TestCanConsume(t *testing.T) {
	caps := &RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000},
		},
		HeaderExtensions: []*RtpHeaderExtension{},
	}

	consumable := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
	}

	can, err := CanConsume(consumable, caps)
	if err != nil {
		t.Fatalf("CanConsume() error = %v", err)
	}

	if !can {
		t.Error("CanConsume() = false, want true for a matching codec")
	}

	// A codec the client doesn't support cannot be consumed.
	otherCaps := &RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		},
		HeaderExtensions: []*RtpHeaderExtension{},
	}

	can, err = CanConsume(consumable, otherCaps)
	if err != nil {
		t.Fatalf("CanConsume() error = %v", err)
	}

	if can {
		t.Error("CanConsume() = true, want false for a non matching codec")
	}

	// Only an RTX codec matching means it cannot be consumed.
	rtxOnly := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/rtx", PayloadType: 101, ClockRate: 90000,
				Parameters: map[string]interface{}{"apt": 100}},
		},
	}

	rtxCaps := &RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{Kind: VideoMediaKind, MimeType: "video/rtx", ClockRate: 90000,
				Parameters: map[string]interface{}{"apt": 100}},
		},
		HeaderExtensions: []*RtpHeaderExtension{},
	}

	can, err = CanConsume(rtxOnly, rtxCaps)
	if err != nil {
		t.Fatalf("CanConsume() error = %v", err)
	}

	if can {
		t.Error("CanConsume() = true, want false when only an RTX codec matches")
	}

	// Nil capabilities are reported.
	if _, err := CanConsume(consumable, nil); err == nil {
		t.Error("CanConsume(nil caps) = nil, want an error")
	}
}

// TestIsRtxCodec verifies the RTX detection, which is case insensitive and only
// applies to the codec types it knows about.
func TestIsRtxCodec(t *testing.T) {
	if !IsRtxCodec(&RtpCodecCapability{MimeType: "video/rtx"}) {
		t.Error("IsRtxCodec(video/rtx) = false, want true")
	}

	if !IsRtxCodec(&RtpCodecParameters{MimeType: "VIDEO/RTX"}) {
		t.Error("IsRtxCodec(VIDEO/RTX) = false, want true")
	}

	if IsRtxCodec(&RtpCodecParameters{MimeType: "video/VP8"}) {
		t.Error("IsRtxCodec(video/VP8) = true, want false")
	}

	// An unsupported type is never an RTX codec.
	if IsRtxCodec("video/rtx") {
		t.Error("IsRtxCodec(string) = true, want false")
	}
}

// TestMatchCodecs covers codec matching: the mime type, the clock rate and the
// channels must match, and a nil input is never a match.
func TestMatchCodecs(t *testing.T) {
	vp8 := &RtpCodecCapability{MimeType: "video/VP8", ClockRate: 90000}
	vp8Params := &RtpCodecParameters{MimeType: "video/vp8", ClockRate: 90000}

	if !MatchCodecs(vp8, vp8Params, true, false) {
		t.Error("MatchCodecs(VP8, vp8) = false, want true")
	}

	if MatchCodecs(vp8, &RtpCodecParameters{MimeType: "video/VP8", ClockRate: 48000}, true, false) {
		t.Error("MatchCodecs() = true, want false for a different clock rate")
	}

	opus := &RtpCodecCapability{MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))}
	if MatchCodecs(opus, &RtpCodecParameters{MimeType: "audio/opus", ClockRate: 48000}, true, false) {
		t.Error("MatchCodecs() = true, want false when only one codec has channels")
	}

	if !MatchCodecs(
		opus,
		&RtpCodecParameters{MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		true, false,
	) {
		t.Error("MatchCodecs() = false, want true for equal codecs")
	}

	if MatchCodecs(nil, vp8Params, true, false) {
		t.Error("MatchCodecs(nil, ...) = true, want false")
	}
}

// TestMatchCodecsVp9Profile verifies the strict profile check of a VP9 codec.
func TestMatchCodecsVp9Profile(t *testing.T) {
	a := &RtpCodecCapability{
		MimeType:   "video/VP9",
		ClockRate:  90000,
		Parameters: map[string]interface{}{"profile-id": 0},
	}
	b := &RtpCodecCapability{
		MimeType:   "video/VP9",
		ClockRate:  90000,
		Parameters: map[string]interface{}{"profile-id": 2},
	}

	if MatchCodecs(a, b, true, false) {
		t.Error("MatchCodecs(VP9 profile 0, profile 2) = true, want false in strict mode")
	}

	if !MatchCodecs(a, b, false, false) {
		t.Error("MatchCodecs(VP9 profile 0, profile 2) = false, want true in non strict mode")
	}

	// Browser RTP parameters arrive via JSON, where numbers are float64.
	c := &RtpCodecCapability{
		MimeType:   "video/VP9",
		ClockRate:  90000,
		Parameters: map[string]interface{}{"profile-id": float64(0)},
	}

	if !MatchCodecs(c, a, true, false) {
		t.Error("MatchCodecs(VP9 float64 profile 0, int profile 0) = false, want true")
	}
}

// TestMatchCodecsMultiopusStreams verifies the audio/multiopus stream check.
func TestMatchCodecsMultiopusStreams(t *testing.T) {
	a := &RtpCodecCapability{
		MimeType:   "audio/multiopus",
		ClockRate:  48000,
		Channels:   new(byte(6)),
		Parameters: map[string]interface{}{"num_streams": 4, "coupled_streams": 2},
	}
	b := &RtpCodecCapability{
		MimeType:   "audio/multiopus",
		ClockRate:  48000,
		Channels:   new(byte(6)),
		Parameters: map[string]interface{}{"num_streams": 3, "coupled_streams": 2},
	}

	if MatchCodecs(a, b, true, false) {
		t.Error("MatchCodecs(different num_streams) = true, want false")
	}
}

// TestSerializeRtpMapping verifies the FlatBuffers serialization of the
// mapping, including the optional rid.
func TestSerializeRtpMapping(t *testing.T) {
	mapping := &RtpCodecsEncodingsMapping{
		Codecs: []struct {
			PayloadType       byte
			MappedPayloadType byte
		}{{PayloadType: 100, MappedPayloadType: 101}},
		Encodings: []struct {
			Ssrc            *uint32
			Rid             *string
			ScalabilityMode *string
			MappedSsrc      uint32
		}{
			{Ssrc: new(uint32(1111)), Rid: new("r0"), MappedSsrc: 2222},
			{Ssrc: new(uint32(3333)), MappedSsrc: 4444},
		},
	}

	serialized := SerializeRtpMapping(mapping)

	if len(serialized.Codecs) != 1 {
		t.Fatalf("serialized codecs = %d, want 1", len(serialized.Codecs))
	}

	if serialized.Codecs[0].PayloadType != 100 || serialized.Codecs[0].MappedPayloadType != 101 {
		t.Errorf("serialized codec = %+v, want 100 -> 101", serialized.Codecs[0])
	}

	if len(serialized.Encodings) != 2 {
		t.Fatalf("serialized encodings = %d, want 2", len(serialized.Encodings))
	}

	if serialized.Encodings[0].Rid != "r0" {
		t.Errorf("serialized rid = %q, want r0", serialized.Encodings[0].Rid)
	}

	if serialized.Encodings[1].Rid != "" {
		t.Errorf("serialized rid = %q, want the empty string", serialized.Encodings[1].Rid)
	}

	if serialized.Encodings[0].MappedSsrc != 2222 {
		t.Errorf("serialized MappedSsrc = %d, want 2222", serialized.Encodings[0].MappedSsrc)
	}
}

// TestToUint8 verifies the numeric conversion helper used to read the codec
// parameters out of the FlatBuffers decoded maps.
func TestToUint8(t *testing.T) {
	valid := []interface{}{
		uint8(7), int8(7), int(7), int32(7), int64(7),
		uint(7), uint16(7), uint32(7), uint64(7),
		float32(7), float64(7),
	}

	for _, v := range valid {
		got, err := toUint8(v)
		if err != nil {
			t.Errorf("toUint8(%v) error = %v", v, err)

			continue
		}

		if got != 7 {
			t.Errorf("toUint8(%v) = %d, want 7", v, got)
		}
	}

	invalid := []interface{}{
		-1, int64(-1), uint(256), int(256), float64(7.5), "7", nil,
	}

	for _, v := range invalid {
		if _, err := toUint8(v); err == nil {
			t.Errorf("toUint8(%v) = nil, want an error", v)
		}
	}
}

// codecMimeTypes returns the mime types of the given capabilities, for error
// messages.
func codecMimeTypes(codecs []*RtpCodecCapability) []string {
	mimeTypes := make([]string, 0, len(codecs))

	for _, codec := range codecs {
		mimeTypes = append(mimeTypes, codec.MimeType)
	}

	return mimeTypes
}
