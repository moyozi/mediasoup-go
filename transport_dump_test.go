package mediasoup

import (
	"testing"

	common "github.com/moyozi/mediasoup/internal/FBS/Common"
	fbsplaintransport "github.com/moyozi/mediasoup/internal/FBS/PlainTransport"
	rtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
	fbsrtstream "github.com/moyozi/mediasoup/internal/FBS/RtpStream"
	fbssrtpparameters "github.com/moyozi/mediasoup/internal/FBS/SrtpParameters"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
)

// TestToFbsRtpParametersAlwaysSerializesRequiredVectors asserts that codecs,
// header_extensions and encodings are never left nil, since they are `required`
// in the fbs schema and the worker dereferences them.
func TestToFbsRtpParametersAlwaysSerializesRequiredVectors(t *testing.T) {
	params := ToFbsRtpParameters(&RtpParameters{})

	if params.Codecs == nil {
		t.Error("Codecs = nil, want an empty slice")
	}

	if params.HeaderExtensions == nil {
		t.Error("HeaderExtensions = nil, want an empty slice")
	}

	if params.Encodings == nil {
		t.Error("Encodings = nil, want an empty slice")
	}
}

// TestToFBSRtpEncodingParametersAlwaysReturnsASlice asserts that the
// consumable_rtp_encodings vector is never nil, since it is `required` in the
// fbs ConsumeRequest.
func TestToFBSRtpEncodingParametersAlwaysReturnsASlice(t *testing.T) {
	if got := ToFBSRtpEncodingParameters(nil); got == nil {
		t.Error("ToFBSRtpEncodingParameters(nil) = nil, want an empty slice")
	}

	if got := ToFBSRtpEncodingParameters([]*RtpEncodingParameters{}); got == nil {
		t.Error("ToFBSRtpEncodingParameters(empty) = nil, want an empty slice")
	}
}

// TestTraceDirection verifies the "in"/"out" strings exposed for the trace
// direction, mirroring the Node.js implementation.
func TestTraceDirection(t *testing.T) {
	if got := traceDirection(common.TraceDirectionDIRECTION_IN); got != "in" {
		t.Errorf("traceDirection(IN) = %q, want in", got)
	}

	if got := traceDirection(common.TraceDirectionDIRECTION_OUT); got != "out" {
		t.Errorf("traceDirection(OUT) = %q, want out", got)
	}
}

// TestParseRtpStreamParametersRidAndRtx verifies the rid/rtx fields handling of
// parseRtpStreamParameters().
func TestParseRtpStreamParametersRidAndRtx(t *testing.T) {
	params := parseRtpStreamParameters(&fbsrtstream.ParamsT{
		Rid:            "r0",
		RtxSsrc:        new(uint32(2222)),
		RtxPayloadType: new(byte(112)),
	})

	if params.RID == nil || *params.RID != "r0" {
		t.Errorf("RID = %v, want r0", params.RID)
	}

	if params.RTXSSRC == nil || *params.RTXSSRC != 2222 {
		t.Errorf("RTXSSRC = %v, want 2222", params.RTXSSRC)
	}

	if params.RTXPayloadType == nil || *params.RTXPayloadType != 112 {
		t.Errorf("RTXPayloadType = %v, want 112", params.RTXPayloadType)
	}
}

// fbsPlainTransportDumpFixture builds the PlainTransport DumpResponse used by
// the parsePlainTransportDump() test.
type fbsPlainTransportDumpFixture = fbsplaintransport.DumpResponseT

func newPlainTransportDumpFixture() *fbsplaintransport.DumpResponseT {
	return &fbsplaintransport.DumpResponseT{
		Base:    transportDumpFixture{}.dump(),
		RtcpMux: true,
		Comedia: true,
		Tuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44444,
			Protocol:     transport.ProtocolUDP,
		},
		RtcpTuple: &transport.TupleT{
			LocalAddress: "10.0.0.1",
			LocalPort:    44445,
			Protocol:     transport.ProtocolUDP,
		},
		SrtpParameters: &fbssrtpparameters.SrtpParametersT{
			CryptoSuite: fbssrtpparameters.SrtpCryptoSuiteAES_CM_128_HMAC_SHA1_80,
			KeyBase64:   "key",
		},
	}
}

// TestParseWebRtcTransportDump verifies the WebRtcTransport dump parsing, which
// was an empty stub before.
func TestParseWebRtcTransportDump(t *testing.T) {
	dump := parseWebRtcTransportDump(&fbswebrtctransport.DumpResponseT{
		Base:     transportDumpFixture{}.dump(),
		IceState: fbswebrtctransport.IceStateCONNECTED,
		IceParameters: &fbswebrtctransport.IceParametersT{
			UsernameFragment: "ufrag",
			Password:         "pwd",
			IceLite:          true,
		},
		IceCandidates: []*fbswebrtctransport.IceCandidateT{
			{
				Foundation: "udpcandidate",
				Priority:   1,
				Address:    "10.0.0.1",
				Protocol:   transport.ProtocolUDP,
				Port:       44444,
				Type:       fbswebrtctransport.IceCandidateTypeHOST,
				TcpType:    new(fbswebrtctransport.IceCandidateTcpTypePASSIVE),
			},
		},
		DtlsParameters: &fbswebrtctransport.DtlsParametersT{
			Role: fbswebrtctransport.DtlsRoleCLIENT,
			Fingerprints: []*fbswebrtctransport.FingerprintT{
				{
					Algorithm: fbswebrtctransport.FingerprintAlgorithmSHA256,
					Value:     "AA:BB",
				},
			},
		},
		DtlsState: fbswebrtctransport.DtlsStateCONNECTED,
	})

	if dump.IceRole != ControlledIceRole {
		t.Errorf("IceRole = %q, want %q", dump.IceRole, ControlledIceRole)
	}

	if dump.IceState != ConnectedIceState {
		t.Errorf("IceState = %q, want %q", dump.IceState, ConnectedIceState)
	}

	if dump.ID != "transport-id" {
		t.Errorf("ID = %q, want transport-id", dump.ID)
	}

	if dump.IceParameters.UsernameFragment != "ufrag" {
		t.Errorf("UsernameFragment = %q, want ufrag", dump.IceParameters.UsernameFragment)
	}

	if dump.IceParameters.IceLite == nil || !*dump.IceParameters.IceLite {
		t.Error("IceLite = false, want true")
	}

	if len(dump.IceCandidates) != 1 {
		t.Fatalf("IceCandidates = %d, want 1", len(dump.IceCandidates))
	}

	candidate := dump.IceCandidates[0]

	if candidate.IP != "10.0.0.1" || candidate.Address != "10.0.0.1" {
		t.Errorf("candidate addresses not mapped: %+v", candidate)
	}

	if candidate.Protocol != UDPTransportProtocol {
		t.Errorf("candidate protocol = %q, want %q", candidate.Protocol, UDPTransportProtocol)
	}

	if candidate.TCPType == nil {
		t.Error("candidate TCPType = nil, want passive")
	}

	if dump.DtlsParameters.Role == nil || *dump.DtlsParameters.Role != ClientDtlsRole {
		t.Errorf("DTLS role = %v, want %q", dump.DtlsParameters.Role, ClientDtlsRole)
	}

	if len(dump.DtlsParameters.Fingerprints) != 1 {
		t.Fatalf("fingerprints = %d, want 1", len(dump.DtlsParameters.Fingerprints))
	}

	if dump.DtlsParameters.Fingerprints[0].Algorithm != SHA256FingerprintAlgorithm {
		t.Errorf(
			"fingerprint algorithm = %q, want %q",
			dump.DtlsParameters.Fingerprints[0].Algorithm,
			SHA256FingerprintAlgorithm,
		)
	}
}

// TestParsePlainTransportDump verifies the PlainTransport dump parsing.
func TestParsePlainTransportDump(t *testing.T) {
	dump := parsePlainTransportDump(newPlainTransportDumpFixture())

	if dump.ID != "transport-id" {
		t.Errorf("ID = %q, want transport-id", dump.ID)
	}

	if !dump.RTCPMux || !dump.Comedia {
		t.Errorf("rtcpMux/comedia = %v/%v, want true/true", dump.RTCPMux, dump.Comedia)
	}

	if dump.Tuple.LocalPort != 44444 {
		t.Errorf("Tuple.LocalPort = %d, want 44444", dump.Tuple.LocalPort)
	}

	if dump.RTCPTuple == nil || dump.RTCPTuple.LocalPort != 44445 {
		t.Errorf("RTCPTuple = %+v, want local port 44445", dump.RTCPTuple)
	}

	if dump.SRTPParameters == nil || dump.SRTPParameters.KeyBase64 != "key" {
		t.Errorf("SRTPParameters = %+v, want key = key", dump.SRTPParameters)
	}
}

// TestParseRtpMappingCodecs verifies the codec mapping parsing, which the
// Producer dump relies on.
func TestParseRtpMappingCodecs(t *testing.T) {
	mapping := parseRtpMapping(&rtpparameters.RtpMappingT{
		Codecs: []*rtpparameters.CodecMappingT{
			{PayloadType: 111, MappedPayloadType: 100},
		},
	})

	if len(mapping.Codecs) != 1 {
		t.Fatalf("Codecs = %d, want 1", len(mapping.Codecs))
	}

	if mapping.Codecs[0].PayloadType != 111 || mapping.Codecs[0].MappedPayloadType != 100 {
		t.Errorf("codec mapping = %+v, want 111 -> 100", mapping.Codecs[0])
	}
}
