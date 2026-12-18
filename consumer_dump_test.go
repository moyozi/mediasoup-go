package mediasoup

import (
	"testing"

	common "github.com/moyozi/mediasoup/internal/FBS/Common"
	fbsconsumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	fbsproducer "github.com/moyozi/mediasoup/internal/FBS/Producer"
	rtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
	fbsrtstream "github.com/moyozi/mediasoup/internal/FBS/RtpStream"
	fbsrtxstream "github.com/moyozi/mediasoup/internal/FBS/RtxStream"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	sctpparameters "github.com/moyozi/mediasoup/internal/FBS/SctpParameters"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
)

// newFbsRtpStreamDump builds a RtpStream.DumpT with the given ssrc/rid.
func newFbsRtpStreamDump(ssrc uint32, rid string) *fbsrtstream.DumpT {
	return &fbsrtstream.DumpT{
		Params: &fbsrtstream.ParamsT{
			EncodingIdx: 1,
			Ssrc:        ssrc,
			PayloadType: 111,
			MimeType:    "video/VP8",
			ClockRate:   90000,
			Rid:         rid,
			Cname:       "cname",
		},
		Score: 10,
	}
}

// TestParseRtpStream verifies parseRtpStream() against the Node.js one.
func TestParseRtpStream(t *testing.T) {
	stream := parseRtpStream(newFbsRtpStreamDump(1111, "r0"))

	if stream == nil {
		t.Fatal("parseRtpStream() = nil, want a dump")
	}

	if stream.Score != 10 {
		t.Errorf("Score = %d, want 10", stream.Score)
	}

	if stream.Params.SSRC != 1111 {
		t.Errorf("Params.SSRC = %d, want 1111", stream.Params.SSRC)
	}

	if stream.Params.RID == nil || *stream.Params.RID != "r0" {
		t.Errorf("Params.RID = %v, want r0", stream.Params.RID)
	}

	if stream.Params.PayloadType != 111 || stream.Params.ClockRate != 90000 {
		t.Errorf("rtp stream params not mapped: %+v", stream.Params)
	}

	if stream.RTXStream != nil {
		t.Errorf("RTXStream = %+v, want nil", stream.RTXStream)
	}
}

// TestParseRtpStreamEmptyRid verifies an empty rid becomes nil, as in Node.js
// (`rid: data.rid()!.length > 0 ? data.rid()! : undefined`).
func TestParseRtpStreamEmptyRid(t *testing.T) {
	stream := parseRtpStream(newFbsRtpStreamDump(1111, ""))

	if stream.Params.RID != nil {
		t.Errorf("Params.RID = %v, want nil for empty rid", stream.Params.RID)
	}
}

// TestParseRtpStreamWithRtxStream verifies the RTX stream is parsed.
func TestParseRtpStreamWithRtxStream(t *testing.T) {
	dump := newFbsRtpStreamDump(1111, "r0")
	dump.RtxStream = &fbsrtxstream.RtxDumpT{
		Params: &fbsrtxstream.ParamsT{
			Ssrc:        2222,
			PayloadType: 112,
			MimeType:    "video/rtx",
			ClockRate:   90000,
			Rrid:        "r0",
			Cname:       "cname",
		},
	}

	stream := parseRtpStream(dump)

	if stream.RTXStream == nil {
		t.Fatal("RTXStream = nil, want a dump")
	}

	if stream.RTXStream.Params.SSRC != 2222 {
		t.Errorf("RTX ssrc = %d, want 2222", stream.RTXStream.Params.SSRC)
	}

	if stream.RTXStream.Params.RRID == nil || *stream.RTXStream.Params.RRID != "r0" {
		t.Errorf("RTX rrid = %v, want r0", stream.RTXStream.Params.RRID)
	}
}

// TestParseRtxStreamEmptyRrid verifies an empty rrid becomes nil.
func TestParseRtxStreamEmptyRrid(t *testing.T) {
	stream := parseRtxStream(&fbsrtxstream.RtxDumpT{
		Params: &fbsrtxstream.ParamsT{Rrid: ""},
	})

	if stream.Params.RRID != nil {
		t.Errorf("RRID = %v, want nil for empty rrid", stream.Params.RRID)
	}
}

// TestParseRtpParameters verifies parseRtpParameters() against the Node.js
// one.
func TestParseRtpParameters(t *testing.T) {
	params := parseRtpParameters(&rtpparameters.RtpParametersT{
		Mid: "0",
		Codecs: []*rtpparameters.RtpCodecParametersT{
			{
				MimeType:    "video/VP8",
				PayloadType: 111,
				ClockRate:   90000,
				Channels:    new(byte(2)),
				Parameters: []*rtpparameters.ParameterT{
					{
						Name: "x-google-start-bitrate",
						Value: &rtpparameters.ValueT{
							Type:  rtpparameters.ValueInteger32,
							Value: &rtpparameters.Integer32T{Value: 1000},
						},
					},
				},
				RtcpFeedback: []*rtpparameters.RtcpFeedbackT{
					{Type: "nack"},
					{Type: "nack", Parameter: "pli"},
				},
			},
		},
		HeaderExtensions: []*rtpparameters.RtpHeaderExtensionParametersT{
			{Uri: rtpparameters.RtpHeaderExtensionUriMid, Id: 1, Encrypt: false},
		},
		Encodings: []*rtpparameters.RtpEncodingParametersT{
			{Ssrc: new(uint32(1111)), Rid: "r0", Dtx: true},
		},
		Rtcp: &rtpparameters.RtcpParametersT{Cname: "cname", ReducedSize: true},
		Msid: "msid",
	})

	if params.MID == nil || *params.MID != "0" {
		t.Errorf("MID = %v, want 0", params.MID)
	}

	if params.MSID != "msid" {
		t.Errorf("MSID = %q, want msid", params.MSID)
	}

	if len(params.Codecs) != 1 {
		t.Fatalf("Codecs = %d entries, want 1", len(params.Codecs))
	}

	codec := params.Codecs[0]

	if codec.MimeType != "video/VP8" || codec.PayloadType != 111 {
		t.Errorf("codec not mapped: %+v", codec)
	}

	if codec.Parameters["x-google-start-bitrate"] != int32(1000) {
		t.Errorf(
			"codec parameter = %v, want 1000",
			codec.Parameters["x-google-start-bitrate"],
		)
	}

	if len(codec.RTCPFeedback) != 2 {
		t.Fatalf("RTCPFeedback = %d entries, want 2", len(codec.RTCPFeedback))
	}

	if codec.RTCPFeedback[0].Parameter != nil {
		t.Errorf("feedback parameter = %v, want nil", codec.RTCPFeedback[0].Parameter)
	}

	if codec.RTCPFeedback[1].Parameter == nil || *codec.RTCPFeedback[1].Parameter != "pli" {
		t.Errorf("feedback parameter = %v, want pli", codec.RTCPFeedback[1].Parameter)
	}

	if len(params.HeaderExtensions) != 1 {
		t.Fatalf("HeaderExtensions = %d entries, want 1", len(params.HeaderExtensions))
	}

	if params.HeaderExtensions[0].URI != MIDRtpHeaderExtensionUri {
		t.Errorf(
			"header extension URI = %q, want %q",
			params.HeaderExtensions[0].URI,
			MIDRtpHeaderExtensionUri,
		)
	}

	if len(params.Encodings) != 1 {
		t.Fatalf("Encodings = %d entries, want 1", len(params.Encodings))
	}

	if params.Encodings[0].RID == nil || *params.Encodings[0].RID != "r0" {
		t.Errorf("encoding RID = %v, want r0", params.Encodings[0].RID)
	}

	if params.RTCP == nil || params.RTCP.CNAME == nil || *params.RTCP.CNAME != "cname" {
		t.Errorf("RTCP cname = %+v, want cname", params.RTCP)
	}
}

// TestParseParameters verifies the Value union parsing, which after the fbs
// sync only holds Integer32, Double and String.
func TestParseParameters(t *testing.T) {
	parameters := parseParameters([]*rtpparameters.ParameterT{
		{
			Name: "int",
			Value: &rtpparameters.ValueT{
				Type:  rtpparameters.ValueInteger32,
				Value: &rtpparameters.Integer32T{Value: 7},
			},
		},
		{
			Name: "double",
			Value: &rtpparameters.ValueT{
				Type:  rtpparameters.ValueDouble,
				Value: &rtpparameters.DoubleT{Value: 1.5},
			},
		},
		{
			Name: "string",
			Value: &rtpparameters.ValueT{
				Type:  rtpparameters.ValueString,
				Value: &rtpparameters.StringT{Value: "abc"},
			},
		},
		nil,
		{Name: "empty"},
	})

	if len(parameters) != 3 {
		t.Fatalf("parseParameters() = %d entries, want 3", len(parameters))
	}

	if parameters["int"] != int32(7) {
		t.Errorf("int = %v, want 7", parameters["int"])
	}

	if parameters["double"] != 1.5 {
		t.Errorf("double = %v, want 1.5", parameters["double"])
	}

	if parameters["string"] != "abc" {
		t.Errorf("string = %v, want abc", parameters["string"])
	}
}

// TestParseConsumerDumpResponseSimple verifies the SIMPLE Consumer dump parsing.
func TestParseConsumerDumpResponseSimple(t *testing.T) {
	dump := parseConsumerDumpResponse(&fbsconsumer.DumpResponseT{
		Data: &fbsconsumer.ConsumerDumpT{
			Base: &fbsconsumer.BaseConsumerDumpT{
				Id:                         "consumer-id",
				Type:                       rtpparameters.TypeSIMPLE,
				ProducerId:                 "producer-id",
				Kind:                       rtpparameters.MediaKindAUDIO,
				Paused:                     true,
				Priority:                   1,
				SupportedCodecPayloadTypes: []byte{111, 112},
				TraceEventTypes: []fbsconsumer.TraceEventType{
					fbsconsumer.TraceEventTypeKEYFRAME,
					fbsconsumer.TraceEventTypePLI,
				},
			},
			RtpStreams: []*fbsrtstream.DumpT{newFbsRtpStreamDump(1111, "r0")},
		},
	})

	simple, ok := dump.(SimpleConsumerDump)
	if !ok {
		t.Fatalf("parseConsumerDumpResponse() = %T, want SimpleConsumerDump", dump)
	}

	if simple.Type != "simple" {
		t.Errorf("Type = %q, want simple", simple.Type)
	}

	if simple.ID != "consumer-id" {
		t.Errorf("ID = %q, want consumer-id", simple.ID)
	}

	if simple.Kind != AudioMediaKind {
		t.Errorf("Kind = %q, want %q", simple.Kind, AudioMediaKind)
	}

	if !simple.Paused {
		t.Error("Paused = false, want true")
	}

	if simple.Priority != 1 {
		t.Errorf("Priority = %d, want 1", simple.Priority)
	}

	if len(simple.SupportedCodecPayloadTypes) != 2 ||
		simple.SupportedCodecPayloadTypes[0] != 111 {
		t.Errorf(
			"SupportedCodecPayloadTypes = %v, want [111 112]",
			simple.SupportedCodecPayloadTypes,
		)
	}

	if len(simple.TraceEventTypes) != 2 ||
		simple.TraceEventTypes[0] != "keyframe" ||
		simple.TraceEventTypes[1] != "pli" {
		t.Errorf("TraceEventTypes = %v, want [keyframe pli]", simple.TraceEventTypes)
	}

	if simple.RTPStream.Params.SSRC != 1111 {
		t.Errorf("RTPStream.SSRC = %d, want 1111", simple.RTPStream.Params.SSRC)
	}
}

// TestParseConsumerDumpResponseSimulcast verifies the SIMULCAST Consumer dump
// parsing, including the layers fields.
func TestParseConsumerDumpResponseSimulcast(t *testing.T) {
	preferred := int16(2)
	target := int16(1)
	current := int16(0)
	preferredTemporal := int16(2)
	targetTemporal := int16(1)
	currentTemporal := int16(0)

	dump := parseConsumerDumpResponse(&fbsconsumer.DumpResponseT{
		Data: &fbsconsumer.ConsumerDumpT{
			Base: &fbsconsumer.BaseConsumerDumpT{
				Id:   "consumer-id",
				Type: rtpparameters.TypeSIMULCAST,
				Kind: rtpparameters.MediaKindVIDEO,
			},
			RtpStreams:             []*fbsrtstream.DumpT{newFbsRtpStreamDump(1111, "")},
			PreferredSpatialLayer:  &preferred,
			TargetSpatialLayer:     &target,
			CurrentSpatialLayer:    &current,
			PreferredTemporalLayer: &preferredTemporal,
			TargetTemporalLayer:    &targetTemporal,
			CurrentTemporalLayer:   &currentTemporal,
		},
	})

	simulcast, ok := dump.(SimulcastConsumerDump)
	if !ok {
		t.Fatalf("parseConsumerDumpResponse() = %T, want SimulcastConsumerDump", dump)
	}

	if simulcast.Type != "simulcast" {
		t.Errorf("Type = %q, want simulcast", simulcast.Type)
	}

	if simulcast.PreferredSpatialLayer != 2 || simulcast.TargetSpatialLayer != 1 ||
		simulcast.CurrentSpatialLayer != 0 {
		t.Errorf("spatial layers not mapped: %+v", simulcast)
	}

	if simulcast.PreferredTemporalLayer != 2 || simulcast.TargetTemporalLayer != 1 ||
		simulcast.CurrentTemporalLayer != 0 {
		t.Errorf("temporal layers not mapped: %+v", simulcast)
	}
}

// TestParseConsumerDumpResponseSvcIsSimulcastWithType verifies that an SVC dump
// is a Simulcast one with the "svc" type, as in Node.js.
func TestParseConsumerDumpResponseSvcIsSimulcastWithType(t *testing.T) {
	dump := parseConsumerDumpResponse(&fbsconsumer.DumpResponseT{
		Data: &fbsconsumer.ConsumerDumpT{
			Base: &fbsconsumer.BaseConsumerDumpT{
				Id:   "consumer-id",
				Type: rtpparameters.TypeSVC,
				Kind: rtpparameters.MediaKindVIDEO,
			},
		},
	})

	simulcast, ok := dump.(SimulcastConsumerDump)
	if !ok {
		t.Fatalf("parseConsumerDumpResponse() = %T, want SimulcastConsumerDump", dump)
	}

	if simulcast.Type != "svc" {
		t.Errorf("Type = %q, want svc", simulcast.Type)
	}
}

// TestParseConsumerDumpResponsePipe verifies the PIPE Consumer dump parsing.
func TestParseConsumerDumpResponsePipe(t *testing.T) {
	dump := parseConsumerDumpResponse(&fbsconsumer.DumpResponseT{
		Data: &fbsconsumer.ConsumerDumpT{
			Base: &fbsconsumer.BaseConsumerDumpT{
				Id:   "consumer-id",
				Type: rtpparameters.TypePIPE,
				Kind: rtpparameters.MediaKindVIDEO,
			},
			RtpStreams: []*fbsrtstream.DumpT{
				newFbsRtpStreamDump(1111, "r0"),
				newFbsRtpStreamDump(2222, "r1"),
			},
		},
	})

	pipe, ok := dump.(PipeConsumerDump)
	if !ok {
		t.Fatalf("parseConsumerDumpResponse() = %T, want PipeConsumerDump", dump)
	}

	if pipe.Type != "pipe" {
		t.Errorf("Type = %q, want pipe", pipe.Type)
	}

	if len(pipe.RTPStreams) != 2 {
		t.Fatalf("RTPStreams = %d entries, want 2", len(pipe.RTPStreams))
	}

	if pipe.RTPStreams[1].Params.SSRC != 2222 {
		t.Errorf("RTPStreams[1].SSRC = %d, want 2222", pipe.RTPStreams[1].Params.SSRC)
	}
}

// TestParseConsumerDumpResponseNilSafety verifies the nil safety of
// parseConsumerDumpResponse().
func TestParseConsumerDumpResponseNilSafety(t *testing.T) {
	if parseConsumerDumpResponse(nil) != nil {
		t.Error("parseConsumerDumpResponse(nil) != nil")
	}

	if parseConsumerDumpResponse(&fbsconsumer.DumpResponseT{}) != nil {
		t.Error("parseConsumerDumpResponse(empty) != nil")
	}
}

// TestParseProducerDump verifies parseProducerDump() against the Node.js one.
func TestParseProducerDump(t *testing.T) {
	dump := parseProducerDump(&fbsproducer.DumpResponseT{
		Id:   "producer-id",
		Kind: rtpparameters.MediaKindVIDEO,
		Type: rtpparameters.TypeSIMULCAST,
		RtpParameters: &rtpparameters.RtpParametersT{
			Codecs: []*rtpparameters.RtpCodecParametersT{},
		},
		RtpMapping: &rtpparameters.RtpMappingT{
			Codecs: []*rtpparameters.CodecMappingT{
				{PayloadType: 111, MappedPayloadType: 100},
			},
			Encodings: []*rtpparameters.EncodingMappingT{
				{Rid: "r0", Ssrc: new(uint32(1111)), MappedSsrc: 2222},
			},
		},
		RtpStreams: []*fbsrtstream.DumpT{newFbsRtpStreamDump(1111, "r0")},
		TraceEventTypes: []fbsproducer.TraceEventType{
			fbsproducer.TraceEventTypeRTP,
			fbsproducer.TraceEventTypeSR,
		},
		Paused: true,
	})

	if dump.ID != "producer-id" {
		t.Errorf("ID = %q, want producer-id", dump.ID)
	}

	if dump.Kind != VideoMediaKind {
		t.Errorf("Kind = %q, want %q", dump.Kind, VideoMediaKind)
	}

	if dump.Type != SimulcastProducerType {
		t.Errorf("Type = %q, want %q", dump.Type, SimulcastProducerType)
	}

	if !dump.Paused {
		t.Error("Paused = false, want true")
	}

	if len(dump.RTPStreams) != 1 || dump.RTPStreams[0].Params.SSRC != 1111 {
		t.Errorf("RTPStreams not mapped: %+v", dump.RTPStreams)
	}

	if len(dump.TraceEventTypes) != 2 ||
		dump.TraceEventTypes[0] != "rtp" ||
		dump.TraceEventTypes[1] != "sr" {
		t.Errorf("TraceEventTypes = %v, want [rtp sr]", dump.TraceEventTypes)
	}

	if len(dump.RTPMapping.Codecs) != 1 ||
		dump.RTPMapping.Codecs[0].PayloadType != 111 ||
		dump.RTPMapping.Codecs[0].MappedPayloadType != 100 {
		t.Errorf("RTPMapping codecs not mapped: %+v", dump.RTPMapping.Codecs)
	}

	if len(dump.RTPMapping.Encodings) != 1 {
		t.Fatalf("RTPMapping encodings = %d, want 1", len(dump.RTPMapping.Encodings))
	}

	encoding := dump.RTPMapping.Encodings[0]

	if encoding.Rid == nil || *encoding.Rid != "r0" {
		t.Errorf("RTPMapping rid = %v, want r0", encoding.Rid)
	}

	if encoding.MappedSsrc != 2222 {
		t.Errorf("RTPMapping mapped ssrc = %d, want 2222", encoding.MappedSsrc)
	}
}

// TestParseProducerDumpAudioKind verifies the audio kind mapping.
func TestParseProducerDumpAudioKind(t *testing.T) {
	dump := parseProducerDump(&fbsproducer.DumpResponseT{
		Id:   "producer-id",
		Kind: rtpparameters.MediaKindAUDIO,
	})

	if dump.Kind != AudioMediaKind {
		t.Errorf("Kind = %q, want %q", dump.Kind, AudioMediaKind)
	}
}

// TestParseRtpMappingEmptyRid verifies that an empty rid is left nil, as in
// Node.js (`rid: encoding.rid() || undefined`).
func TestParseRtpMappingEmptyRid(t *testing.T) {
	mapping := parseRtpMapping(&rtpparameters.RtpMappingT{
		Encodings: []*rtpparameters.EncodingMappingT{
			{Rid: "", MappedSsrc: 2222},
		},
	})

	if len(mapping.Encodings) != 1 {
		t.Fatalf("Encodings = %d, want 1", len(mapping.Encodings))
	}

	if mapping.Encodings[0].Rid != nil {
		t.Errorf("Rid = %v, want nil for empty rid", mapping.Encodings[0].Rid)
	}
}

// TestParseRtpMappingNilSafety verifies the nil safety of parseRtpMapping().
func TestParseRtpMappingNilSafety(t *testing.T) {
	_ = parseRtpMapping(&rtpparameters.RtpMappingT{
		Codecs:    []*rtpparameters.CodecMappingT{nil},
		Encodings: []*rtpparameters.EncodingMappingT{nil},
	})
}

// TestProducerTraceEventTypeFromFbs verifies every producer trace event type
// mapping, including the unknown fallback.
func TestProducerTraceEventTypeFromFbs(t *testing.T) {
	cases := []struct {
		traceType fbsproducer.TraceEventType
		want      string
	}{
		{fbsproducer.TraceEventTypeKEYFRAME, "keyframe"},
		{fbsproducer.TraceEventTypeFIR, "fir"},
		{fbsproducer.TraceEventTypeNACK, "nack"},
		{fbsproducer.TraceEventTypePLI, "pli"},
		{fbsproducer.TraceEventTypeRTP, "rtp"},
		{fbsproducer.TraceEventTypeSR, "sr"},
		{fbsproducer.TraceEventType(99), ""},
	}

	for _, c := range cases {
		if got := producerTraceEventTypeFromFbs(c.traceType); got != c.want {
			t.Errorf("producerTraceEventTypeFromFbs(%v) = %q, want %q", c.traceType, got, c.want)
		}
	}
}

// TestTraceEventTypeFromFbs verifies every consumer trace event type mapping.
func TestTraceEventTypeFromFbs(t *testing.T) {
	cases := []struct {
		traceType fbsconsumer.TraceEventType
		want      string
	}{
		{fbsconsumer.TraceEventTypeKEYFRAME, "keyframe"},
		{fbsconsumer.TraceEventTypeFIR, "fir"},
		{fbsconsumer.TraceEventTypeNACK, "nack"},
		{fbsconsumer.TraceEventTypePLI, "pli"},
		{fbsconsumer.TraceEventTypeRTP, "rtp"},
		{fbsconsumer.TraceEventType(99), ""},
	}

	for _, c := range cases {
		if got := traceEventTypeFromFbs(c.traceType); got != c.want {
			t.Errorf("traceEventTypeFromFbs(%v) = %q, want %q", c.traceType, got, c.want)
		}
	}
}

// TestParseBaseTransportDump asserts the base transport dump fields, including
// the ones added by the fbs sync (maxSendMessageSize/maxReceiveMessageSize and
// sctpNegotiatedCapabilities).
func TestParseBaseTransportDump(t *testing.T) {
	dump := parseBaseTransportDump(transportDumpFixture{}.dump())

	if dump.ID != "transport-id" {
		t.Errorf("ID = %q, want transport-id", dump.ID)
	}

	if dump.MaxSendMessageSize != 262144 || dump.MaxReceiveMessageSize != 131072 {
		t.Errorf(
			"max message sizes = %d/%d, want 262144/131072",
			dump.MaxSendMessageSize,
			dump.MaxReceiveMessageSize,
		)
	}

	if dump.SCTPNegotiatedCapabilities == nil {
		t.Fatal("SCTPNegotiatedCapabilities = nil, want a value")
	}

	if dump.SCTPNegotiatedCapabilities.NegotiatedMaxOutboundStreams != 1024 {
		t.Errorf(
			"negotiated max outbound streams = %d, want 1024",
			dump.SCTPNegotiatedCapabilities.NegotiatedMaxOutboundStreams,
		)
	}

	if len(dump.TraceEventTypes) != 2 ||
		dump.TraceEventTypes[0] != "probation" ||
		dump.TraceEventTypes[1] != "bwe" {
		t.Errorf("TraceEventTypes = %v, want [probation bwe]", dump.TraceEventTypes)
	}

	if dump.SCTPState == nil || *dump.SCTPState != ConnectedSctpState {
		t.Errorf("SCTPState = %v, want %q", dump.SCTPState, ConnectedSctpState)
	}
}

// TestParseBaseTransportDumpNilSafety verifies the nil safety of
// parseBaseTransportDump().
func TestParseBaseTransportDumpNilSafety(t *testing.T) {
	dump := parseBaseTransportDump(nil)

	if dump.ID != "" {
		t.Errorf("ID = %q, want empty", dump.ID)
	}

	if dump.SCTPParameters != nil || dump.SCTPListener != nil {
		t.Errorf("unexpected non nil fields: %+v", dump)
	}
}

// TestMidTableKeyToUint32 verifies the mid/rid table key conversion.
func TestMidTableKeyToUint32(t *testing.T) {
	if got := midTableKeyToUint32("42"); got != 42 {
		t.Errorf("midTableKeyToUint32(\"42\") = %d, want 42", got)
	}

	if got := midTableKeyToUint32("not-a-number"); got != 0 {
		t.Errorf("midTableKeyToUint32(\"not-a-number\") = %d, want 0", got)
	}

	// Use the Common package here to keep it imported in the test file.
	_ = common.Uint32StringT{}
}

// transportDumpFixture builds the FBS Transport.Dump table used by the
// parseBaseTransportDump() test.
type transportDumpFixture struct{}

func (transportDumpFixture) dump() *transport.DumpT {
	return &transport.DumpT{
		Id:                    "transport-id",
		ProducerIds:           []string{"producer-1"},
		ConsumerIds:           []string{"consumer-1"},
		DataProducerIds:       []string{"data-producer-1"},
		DataConsumerIds:       []string{"data-consumer-1"},
		MaxSendMessageSize:    262144,
		MaxReceiveMessageSize: 131072,
		SctpState:             new(fbssctpassociation.SctpStateCONNECTED),
		SctpNegotiatedCapabilities: &fbssctpassociation.SctpNegotiatedCapabilitiesT{
			NegotiatedMaxOutboundStreams: 1024,
			NegotiatedMaxInboundStreams:  65535,
		},
		TraceEventTypes: []transport.TraceEventType{
			transport.TraceEventTypePROBATION,
			transport.TraceEventTypeBWE,
		},
		MapSsrcConsumerId: []*common.Uint32StringT{
			{Key: 1111, Value: "consumer-1"},
		},
		RecvRtpHeaderExtensions: &transport.RecvRtpHeaderExtensionsT{
			Mid: new(byte(1)),
		},
		RtpListener: &transport.RtpListenerT{
			SsrcTable: []*common.Uint32StringT{{Key: 1111, Value: "producer-1"}},
			MidTable:  []*common.StringStringT{{Key: "0", Value: "producer-1"}},
			RidTable:  []*common.StringStringT{{Key: "1", Value: "producer-1"}},
		},
		SctpParameters: &sctpparameters.SctpParametersT{
			Port:                        5000,
			MaxSendMessageSize:          262144,
			MaxReceiveMessageSize:       131072,
			SendBufferSize:              2000000,
			PerStreamSendQueueLimit:     2000000,
			MaxReceiverWindowBufferSize: 5242880,
			IsDataChannel:               true,
		},
		SctpListener: &transport.SctpListenerT{
			StreamIdTable: []*common.Uint16StringT{{Key: 0, Value: "data-producer-1"}},
		},
	}
}
