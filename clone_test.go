package mediasoup

import "testing"

// The hand-written clones in clone.go replaced a gob round trip that cost
// ~70µs and ~19KB per call on the Produce/Consume hot path. They must copy
// just as deeply, so mutating the copy never touches the source.
func TestCloneRtpParametersIsDeep(t *testing.T) {
	source := RtpParameters{
		MID:  new("0"),
		MSID: "stream",
		Codecs: []*RtpCodecParameters{{
			MimeType:    "audio/opus",
			PayloadType: 111,
			ClockRate:   48000,
			Channels:    new(byte(2)),
			Parameters:  map[string]any{"minptime": 10},
			RTCPFeedback: []*RtcpFeedback{
				{Type: "nack", Parameter: new("")},
			},
		}},
		HeaderExtensions: []*RtpHeaderExtensionParameters{{
			URI:        MIDRtpHeaderExtensionUri,
			ID:         1,
			Encrypt:    new(true),
			Parameters: map[string]any{"x": 1},
		}},
		Encodings: []*RtpEncodingParameters{{
			SSRC:                  new(uint32(1111)),
			RID:                   new("r0"),
			CodecPayloadType:      new(byte(111)),
			RTX:                   &RTX{SSRC: 2222},
			DTX:                   new(true),
			ScalabilityMode:       new("L1T3"),
			ScaleResolutionDownBy: new(float64(2)),
			MaxBitrate:            new(uint64(3000000)),
		}},
		RTCP: &RtcpParameters{CNAME: new("cname"), ReducedSize: new(true)},
	}

	cloned := CloneRtpParameters(source)

	// Mutate every pointer and container in the copy.
	*cloned.MID = "1"
	*cloned.RTCP.CNAME = "other"
	*cloned.RTCP.ReducedSize = false
	cloned.Codecs[0].Channels = new(byte(1))
	cloned.Codecs[0].Parameters["minptime"] = 20
	*cloned.Codecs[0].RTCPFeedback[0].Parameter = "x"
	cloned.Codecs[0].RTCPFeedback[0].Type = "fir"
	*cloned.HeaderExtensions[0].Encrypt = false
	cloned.HeaderExtensions[0].Parameters["x"] = 2
	*cloned.Encodings[0].SSRC = 9999
	*cloned.Encodings[0].RID = "r9"
	*cloned.Encodings[0].CodecPayloadType = 1
	*cloned.Encodings[0].DTX = false
	*cloned.Encodings[0].ScalabilityMode = "L1T1"
	*cloned.Encodings[0].ScaleResolutionDownBy = 1
	*cloned.Encodings[0].MaxBitrate = 1
	cloned.Encodings[0].RTX.SSRC = 1

	if *source.MID != "0" {
		t.Errorf("source MID = %q, want 0", *source.MID)
	}
	if *source.RTCP.CNAME != "cname" {
		t.Errorf("source CNAME = %q, want cname", *source.RTCP.CNAME)
	}
	if *source.RTCP.ReducedSize != true {
		t.Error("source ReducedSize was mutated")
	}
	if *source.Codecs[0].Channels != 2 {
		t.Errorf("source Channels = %d, want 2", *source.Codecs[0].Channels)
	}
	if source.Codecs[0].Parameters["minptime"] != 10 {
		t.Errorf("source minptime = %v, want 10", source.Codecs[0].Parameters["minptime"])
	}
	if *source.Codecs[0].RTCPFeedback[0].Parameter != "" {
		t.Error("source rtcp feedback parameter was mutated")
	}
	if source.Codecs[0].RTCPFeedback[0].Type != "nack" {
		t.Error("source rtcp feedback type was mutated")
	}
	if *source.HeaderExtensions[0].Encrypt != true {
		t.Error("source Encrypt was mutated")
	}
	if source.HeaderExtensions[0].Parameters["x"] != 1 {
		t.Error("source header extension parameters were mutated")
	}
	if *source.Encodings[0].SSRC != 1111 {
		t.Errorf("source SSRC = %d, want 1111", *source.Encodings[0].SSRC)
	}
	if *source.Encodings[0].RID != "r0" {
		t.Errorf("source RID = %q, want r0", *source.Encodings[0].RID)
	}
	if *source.Encodings[0].DTX != true {
		t.Error("source DTX was mutated")
	}
	if *source.Encodings[0].ScalabilityMode != "L1T3" {
		t.Errorf("source ScalabilityMode = %q, want L1T3", *source.Encodings[0].ScalabilityMode)
	}
	if *source.Encodings[0].MaxBitrate != 3000000 {
		t.Errorf("source MaxBitrate = %d, want 3000000", *source.Encodings[0].MaxBitrate)
	}
	if source.Encodings[0].RTX.SSRC != 2222 {
		t.Errorf("source RTX SSRC = %d, want 2222", source.Encodings[0].RTX.SSRC)
	}
}

// A nil input must clone to nil, so an unset field stays distinguishable from
// an empty one (the Node.js `?? []` behavior depends on it).
func TestCloneRtpParametersKeepsNil(t *testing.T) {
	cloned := CloneRtpParameters(RtpParameters{})

	if cloned.Codecs != nil {
		t.Error("nil Codecs became non-nil")
	}
	if cloned.HeaderExtensions != nil {
		t.Error("nil HeaderExtensions became non-nil")
	}
	if cloned.Encodings != nil {
		t.Error("nil Encodings became non-nil")
	}
	if cloned.RTCP != nil {
		t.Error("nil RTCP became non-nil")
	}
	if cloned.MID != nil {
		t.Error("nil MID became non-nil")
	}
}

func TestCloneRtpCapabilitiesIsDeep(t *testing.T) {
	source := RtpCapabilities{
		Codecs: []*RtpCodecCapability{{
			MimeType:             "video/VP8",
			Kind:                 VideoMediaKind,
			PreferredPayloadType: new(byte(100)),
			ClockRate:            90000,
			Channels:             new(byte(1)),
			Parameters:           map[string]any{"profile-id": 0},
			RTCPFeedback:         []*RtcpFeedback{{Type: "nack"}},
		}},
		HeaderExtensions: []*RtpHeaderExtension{{
			Kind:             VideoMediaKind,
			URI:              MIDRtpHeaderExtensionUri,
			PreferredID:      1,
			PreferredEncrypt: new(false),
			Direction:        new(SendRecvRtpHeaderExtensionDirection),
		}},
	}

	cloned := CloneRtpCapabilities(source)

	*cloned.Codecs[0].PreferredPayloadType = 99
	*cloned.Codecs[0].Channels = 2
	cloned.Codecs[0].Parameters["profile-id"] = 2
	*cloned.HeaderExtensions[0].PreferredEncrypt = true
	*cloned.HeaderExtensions[0].Direction = RecvOnlyRtpHeaderExtensionDirection

	if *source.Codecs[0].PreferredPayloadType != 100 {
		t.Errorf("source preferredPayloadType = %d, want 100",
			*source.Codecs[0].PreferredPayloadType)
	}
	if *source.Codecs[0].Channels != 1 {
		t.Errorf("source Channels = %d, want 1", *source.Codecs[0].Channels)
	}
	if source.Codecs[0].Parameters["profile-id"] != 0 {
		t.Errorf("source profile-id = %v, want 0", source.Codecs[0].Parameters["profile-id"])
	}
	if *source.HeaderExtensions[0].PreferredEncrypt != false {
		t.Error("source PreferredEncrypt was mutated")
	}
	if *source.HeaderExtensions[0].Direction != SendRecvRtpHeaderExtensionDirection {
		t.Errorf("source Direction = %q, want sendrecv",
			*source.HeaderExtensions[0].Direction)
	}
}

// A nil element inside a slice must stay nil, not be turned into a zero value.
func TestCloneRtpCapabilitiesKeepsNilElements(t *testing.T) {
	source := RtpCapabilities{
		Codecs:           []*RtpCodecCapability{nil},
		HeaderExtensions: []*RtpHeaderExtension{nil},
	}

	cloned := CloneRtpCapabilities(source)

	if cloned.Codecs[0] != nil {
		t.Error("a nil codec element became non-nil")
	}
	if cloned.HeaderExtensions[0] != nil {
		t.Error("a nil header extension element became non-nil")
	}
}

// CloneRtpEncodingParameters/CloneRtpCodecParameters are what the ortc hot path
// uses; a nil slice must stay nil so `len(x) == 0` checks keep working.
func TestCloneRtpSliceHelpersKeepNil(t *testing.T) {
	if got := CloneRtpEncodingParameters(nil); got != nil {
		t.Error("CloneRtpEncodingParameters(nil) is non-nil")
	}
	if got := CloneRtpCodecParameters(nil); got != nil {
		t.Error("CloneRtpCodecParameters(nil) is non-nil")
	}
}
