package mediasoup

import "testing"

// MatchCodecs with strict=true must compare the H264 packetization-mode and
// profile. Go does not fall through an empty switch case, so an empty
// `case "video/h264":` used to exit the switch and skip the whole H264 check,
// making every H264 codec pair match.
func TestMatchCodecsH264StrictComparesParameters(t *testing.T) {
	a := &RtpCodecCapability{
		MimeType:  "video/H264",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 1,
			"profile-level-id":   "42e01f",
		},
	}
	b := &RtpCodecCapability{
		MimeType:  "video/H264",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 0,
			"profile-level-id":   "42e01f",
		},
	}

	if MatchCodecs(a, b, true, false) {
		t.Error("MatchCodecs(strict) = true for different packetization-mode, want false")
	}
}

// Same packetization-mode and profile must still match.
func TestMatchCodecsH264StrictAcceptsSameProfile(t *testing.T) {
	a := &RtpCodecCapability{
		MimeType:  "video/H264",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 1,
			"profile-level-id":   "42e01f",
		},
	}
	b := &RtpCodecCapability{
		MimeType:  "video/H264",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 1,
			"profile-level-id":   "42e01f",
		},
	}

	if !MatchCodecs(a, b, true, false) {
		t.Error("MatchCodecs(strict) = false for the same H264 profile, want true")
	}
}

// video/h264-svc must behave the same as video/h264.
func TestMatchCodecsH264SvcStrictComparesParameters(t *testing.T) {
	a := &RtpCodecCapability{
		MimeType:  "video/H264-SVC",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 1,
			"profile-level-id":   "42e01f",
		},
	}
	b := &RtpCodecCapability{
		MimeType:  "video/H264-SVC",
		ClockRate: 90000,
		Parameters: map[string]any{
			"packetization-mode": 0,
			"profile-level-id":   "42e01f",
		},
	}

	if MatchCodecs(a, b, true, false) {
		t.Error("MatchCodecs(strict) = true for different SVC packetization-mode, want false")
	}
}
