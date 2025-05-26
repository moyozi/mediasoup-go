package mediasoupgo

import (
	"testing"
)

// testCapabilities builds a RtpCapabilities matching the given codec mime types
// and header extensions.
func testCapabilities(
	codecs []*RtpCodecCapability,
	headerExtensions []*RtpHeaderExtension,
) RtpCapabilities {
	return RtpCapabilities{
		Codecs:           codecs,
		HeaderExtensions: headerExtensions,
	}
}

// TestGetConsumerRtpParametersEnableMid verifies that a Consumer without MID
// must not announce the MID header extension, mirroring the Node.js
// getConsumerRtpParameters().
func TestGetConsumerRtpParametersEnableMid(t *testing.T) {
	consumable := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: MIDRtpHeaderExtensionUri, ID: 1},
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, ID: 6},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
		RTCP:      &RtcpParameters{},
	}

	caps := testCapabilities(
		[]*RtpCodecCapability{
			{MimeType: "video/VP8", ClockRate: 90000},
		},
		[]*RtpHeaderExtension{
			{URI: MIDRtpHeaderExtensionUri, PreferredID: 1},
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, PreferredID: 6},
		},
	)

	withMid, err := GetConsumerRtpParameters(consumable, caps, false, true, true, true)
	if err != nil {
		t.Fatalf("GetConsumerRtpParameters() returned error: %v", err)
	}

	if !containsHeaderExtensionURI(withMid.HeaderExtensions, MIDRtpHeaderExtensionUri) {
		t.Error("MID header extension missing when enableMid is true")
	}

	withoutMid, err := GetConsumerRtpParameters(consumable, caps, false, false, true, true)
	if err != nil {
		t.Fatalf("GetConsumerRtpParameters() returned error: %v", err)
	}

	if containsHeaderExtensionURI(withoutMid.HeaderExtensions, MIDRtpHeaderExtensionUri) {
		t.Error("MID header extension present when enableMid is false")
	}

	if !containsHeaderExtensionURI(
		withoutMid.HeaderExtensions,
		SSRCAudioLevelRtpHeaderExtensionUri,
	) {
		t.Error("non MID header extensions were dropped when enableMid is false")
	}
}

// TestGetConsumerRtpParametersEnableBwe verifies that a transport that doesn't
// run bandwidth estimation must not negotiate its header extensions.
func TestGetConsumerRtpParametersEnableBwe(t *testing.T) {
	consumable := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: AbsSendTimeRtpHeaderExtensionUri, ID: 4},
			{URI: TransportWideCC01RtpHeaderExtensionUri, ID: 5},
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, ID: 6},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
		RTCP:      &RtcpParameters{},
	}

	caps := testCapabilities(
		[]*RtpCodecCapability{
			{MimeType: "video/VP8", ClockRate: 90000},
		},
		[]*RtpHeaderExtension{
			{URI: AbsSendTimeRtpHeaderExtensionUri, PreferredID: 4},
			{URI: TransportWideCC01RtpHeaderExtensionUri, PreferredID: 5},
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, PreferredID: 6},
		},
	)

	withBwe, err := GetConsumerRtpParameters(consumable, caps, false, true, true, true)
	if err != nil {
		t.Fatalf("GetConsumerRtpParameters() returned error: %v", err)
	}

	if !containsHeaderExtensionURI(
		withBwe.HeaderExtensions,
		TransportWideCC01RtpHeaderExtensionUri,
	) {
		t.Error("transport-cc header extension missing when enableBwe is true")
	}

	withoutBwe, err := GetConsumerRtpParameters(consumable, caps, false, true, true, false)
	if err != nil {
		t.Fatalf("GetConsumerRtpParameters() returned error: %v", err)
	}

	if containsHeaderExtensionURI(
		withoutBwe.HeaderExtensions,
		TransportWideCC01RtpHeaderExtensionUri,
	) {
		t.Error("transport-cc header extension present when enableBwe is false")
	}

	if containsHeaderExtensionURI(
		withoutBwe.HeaderExtensions,
		AbsSendTimeRtpHeaderExtensionUri,
	) {
		t.Error("abs-send-time header extension present when enableBwe is false")
	}

	if !containsHeaderExtensionURI(
		withoutBwe.HeaderExtensions,
		SSRCAudioLevelRtpHeaderExtensionUri,
	) {
		t.Error("non BWE header extensions were dropped when enableBwe is false")
	}
}

// TestGetConsumerRtpParametersMsid verifies the msid is copied from the
// consumable RTP parameters.
func TestGetConsumerRtpParametersMsid(t *testing.T) {
	consumable := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
		RTCP:      &RtcpParameters{},
		MSID:      "stream-id",
	}

	caps := testCapabilities(
		[]*RtpCodecCapability{{MimeType: "video/VP8", ClockRate: 90000}},
		nil,
	)

	params, err := GetConsumerRtpParameters(consumable, caps, false, true, true, true)
	if err != nil {
		t.Fatalf("GetConsumerRtpParameters() returned error: %v", err)
	}

	if params.MSID != "stream-id" {
		t.Errorf("MSID = %q, want stream-id", params.MSID)
	}
}

// TestGetPipeConsumerRtpParametersEncodings verifies the encodings of a pipe
// Consumer, which were never serialized before the DeepCopyGob bug fix.
func TestGetPipeConsumerRtpParametersEncodings(t *testing.T) {
	consumable := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, ID: 6},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: new(uint32(1111))},
			{SSRC: new(uint32(2222))},
		},
		RTCP: &RtcpParameters{},
		MSID: "stream-id",
	}

	params := GetPipeConsumerRtpParameters(consumable, false)

	if len(params.Encodings) != 2 {
		t.Fatalf("Encodings = %d, want 2", len(params.Encodings))
	}

	if params.Encodings[0].SSRC == nil || params.Encodings[1].SSRC == nil {
		t.Fatal("encoding SSRCs not set")
	}

	if *params.Encodings[0].SSRC+1 != *params.Encodings[1].SSRC {
		t.Errorf(
			"encoding SSRCs are not sequential: %d, %d",
			*params.Encodings[0].SSRC,
			*params.Encodings[1].SSRC,
		)
	}

	// The consumable encodings must not be mutated.
	if *consumable.Encodings[0].SSRC != 1111 {
		t.Errorf(
			"consumable encoding SSRC = %d, want 1111 (input must not be modified)",
			*consumable.Encodings[0].SSRC,
		)
	}
}

// TestGetPipeConsumerRtpParametersDropsBweFeedback verifies the RTCP feedback
// filtering of a pipe Consumer, mirroring the Node.js one.
func TestGetPipeConsumerRtpParametersDropsBweFeedback(t *testing.T) {
	consumable := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "video/VP8",
				PayloadType: 100,
				ClockRate:   90000,
				RTCPFeedback: []*RtcpFeedback{
					{Type: "nack"},
					{Type: "nack", Parameter: new("pli")},
					{Type: "ccm", Parameter: new("fir")},
					{Type: "goog-remb"},
					{Type: "transport-cc"},
				},
			},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
		RTCP:      &RtcpParameters{},
	}

	// enableRtx false: the generic nack is dropped too.
	params := GetPipeConsumerRtpParameters(consumable, false)
	feedback := params.Codecs[0].RTCPFeedback

	if hasFeedbackType(feedback, "goog-remb") || hasFeedbackType(feedback, "transport-cc") {
		t.Errorf("bandwidth estimation feedback was kept: %v", rtcpFeedbackTypes(feedback))
	}

	if hasUnparameterizedNack(feedback) {
		t.Errorf("generic nack was kept without RTX: %v", rtcpFeedbackTypes(feedback))
	}

	if !hasParameterizedNackPli(feedback) {
		t.Errorf("nack pli was dropped: %v", rtcpFeedbackTypes(feedback))
	}

	// enableRtx true: the generic nack is kept.
	paramsWithRtx := GetPipeConsumerRtpParameters(consumable, true)
	if !hasUnparameterizedNack(paramsWithRtx.Codecs[0].RTCPFeedback) {
		t.Errorf(
			"generic nack was dropped with RTX enabled: %v",
			rtcpFeedbackTypes(paramsWithRtx.Codecs[0].RTCPFeedback),
		)
	}
}

// TestDisableBweInRtpParameters verifies that disableBweInRtpParameters() drops
// the BWE header extensions and RTCP feedback.
func TestDisableBweInRtpParameters(t *testing.T) {
	params := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{
				MimeType: "video/VP8",
				RTCPFeedback: []*RtcpFeedback{
					{Type: "nack"},
					{Type: "goog-remb"},
					{Type: "transport-cc"},
				},
			},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: AbsSendTimeRtpHeaderExtensionUri, ID: 4},
			{URI: TransportWideCC01RtpHeaderExtensionUri, ID: 5},
			{URI: SSRCAudioLevelRtpHeaderExtensionUri, ID: 6},
		},
	}

	disableBweInRtpParameters(params)

	if containsHeaderExtensionURI(params.HeaderExtensions, AbsSendTimeRtpHeaderExtensionUri) {
		t.Error("abs-send-time header extension was kept")
	}

	if containsHeaderExtensionURI(
		params.HeaderExtensions,
		TransportWideCC01RtpHeaderExtensionUri,
	) {
		t.Error("transport-cc header extension was kept")
	}

	if !containsHeaderExtensionURI(params.HeaderExtensions, SSRCAudioLevelRtpHeaderExtensionUri) {
		t.Error("non BWE header extension was dropped")
	}

	feedback := params.Codecs[0].RTCPFeedback

	if hasFeedbackType(feedback, "goog-remb") || hasFeedbackType(feedback, "transport-cc") {
		t.Errorf("BWE feedback was kept: %v", rtcpFeedbackTypes(feedback))
	}

	if !hasFeedbackType(feedback, "nack") {
		t.Errorf("nack feedback was dropped: %v", rtcpFeedbackTypes(feedback))
	}
}

// containsHeaderExtensionURI tells whether the given URI is in the extensions.
func containsHeaderExtensionURI(
	exts []*RtpHeaderExtensionParameters,
	uri RtpHeaderExtensionUri,
) bool {
	for _, ext := range exts {
		if ext.URI == uri {
			return true
		}
	}

	return false
}

// hasFeedbackType tells whether the given feedback type is in the list.
func hasFeedbackType(feedback []*RtcpFeedback, feedbackType string) bool {
	for _, fb := range feedback {
		if fb.Type == feedbackType {
			return true
		}
	}

	return false
}

// hasUnparameterizedNack tells whether a generic (non parameterized) nack is
// in the list.
func hasUnparameterizedNack(feedback []*RtcpFeedback) bool {
	for _, fb := range feedback {
		if fb.Type == "nack" && fb.Parameter == nil {
			return true
		}
	}

	return false
}

// hasParameterizedNackPli tells whether a "nack pli" is in the list.
func hasParameterizedNackPli(feedback []*RtcpFeedback) bool {
	for _, fb := range feedback {
		if fb.Type == "nack" && fb.Parameter != nil && *fb.Parameter == "pli" {
			return true
		}
	}

	return false
}

// rtcpFeedbackTypes returns the feedback types of the given list, for error
// messages.
func rtcpFeedbackTypes(feedback []*RtcpFeedback) []string {
	types := make([]string, 0, len(feedback))

	for _, fb := range feedback {
		if fb.Parameter != nil {
			types = append(types, fb.Type+" "+*fb.Parameter)

			continue
		}

		types = append(types, fb.Type)
	}

	return types
}
