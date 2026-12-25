package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	consumertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ConsumerTypes"
	producertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ProducerTypes"
	rtp "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
)

// newFbsRtpStreamDump builds a RtpStream.DumpT with the given ssrc/rid.
func newFbsRtpStreamDump(ssrc uint32, rid string) *rtp.RtpStreamDumpT {
	return &rtp.RtpStreamDumpT{
		Params: &rtp.RtpStreamParamsT{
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

}

// TestParseRtpStreamEmptyRid verifies an empty rid becomes nil, as in Node.js
// (`rid: data.rid()!.length > 0 ? data.rid()! : undefined`).
func TestParseRtpStreamEmptyRid(t *testing.T) {
	stream := parseRtpStream(newFbsRtpStreamDump(1111, ""))

	if stream.Params.RID != nil {
		t.Errorf("Params.RID = %v, want nil for empty rid", stream.Params.RID)
	}
}

// TestParseRtpParameters verifies parseRtpParameters() against the Node.js
// one.
func TestParseRtpParameters(t *testing.T) {
	params := parseRtpParameters(&rtptypes.RtpParametersT{
		Mid: "0",
		Codecs: []*rtptypes.RtpCodecParametersT{
			{
				MimeType:    "video/VP8",
				PayloadType: 111,
				ClockRate:   90000,
				Channels:    new(byte(2)),
				Parameters: []*rtptypes.KeyValueParametersEntryT{
					{
						Key: "x-google-start-bitrate",
						Value: &rtptypes.KeyValueParametersValueT{
							Type:  rtptypes.KeyValueParametersValueKeyValueParametersInteger,
							Value: &rtptypes.KeyValueParametersIntegerT{Value: 1000},
						},
					},
				},
				RtcpFeedback: []*rtptypes.RtcpFeedbackT{
					{Type: "nack"},
					{Type: "nack", Parameter: "pli"},
				},
			},
		},
		HeaderExtensions: []*rtptypes.RtpHeaderExtensionParametersT{
			{Uri: rtptypes.RtpHeaderExtensionUriTypeMID, Id: 1, Encrypt: false},
		},
		Encodings: []*rtptypes.RtpEncodingParametersT{
			{Ssrc: new(uint32(1111)), Rid: "r0", Dtx: true},
		},
		Rtcp: &rtptypes.RtcpParametersT{Cname: "cname", ReducedSize: true},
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
	parameters := parseParameters([]*rtptypes.KeyValueParametersEntryT{
		{
			Key: "int",
			Value: &rtptypes.KeyValueParametersValueT{
				Type:  rtptypes.KeyValueParametersValueKeyValueParametersInteger,
				Value: &rtptypes.KeyValueParametersIntegerT{Value: 7},
			},
		},
		{
			Key: "double",
			Value: &rtptypes.KeyValueParametersValueT{
				Type:  rtptypes.KeyValueParametersValueKeyValueParametersDouble,
				Value: &rtptypes.KeyValueParametersDoubleT{Value: 1.5},
			},
		},
		{
			Key: "string",
			Value: &rtptypes.KeyValueParametersValueT{
				Type:  rtptypes.KeyValueParametersValueKeyValueParametersString,
				Value: &rtptypes.KeyValueParametersStringT{Value: "abc"},
			},
		},
		nil,
		{Key: "empty"},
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

// TestParseConsumerDumpResponse verifies the Consumer dump parsing.
//
// Since 3.40 the schema has a single ConsumerDump table carrying every field
// (the pre-3.40 one had a table per consumer type), so there is one result type
// and the consumer type is just a field.
func TestParseConsumerDumpResponse(t *testing.T) {
	dump := parseConsumerDumpResponse(&rtc.ConsumerDumpT{
		Id:                         "consumer-id",
		Type:                       rtptypes.RtpParametersTypeSIMPLE,
		ProducerId:                 "producer-id",
		Kind:                       rtptypes.MediaKindAUDIO,
		Paused:                     true,
		Priority:                   1,
		SupportedCodecPayloadTypes: []byte{111, 112},
		TraceEventTypes: []consumertypes.TraceEventType{
			consumertypes.TraceEventTypeKEYFRAME,
			consumertypes.TraceEventTypePLI,
		},
		RtpStreams: []*rtp.RtpStreamDumpT{newFbsRtpStreamDump(1111, "r0")},
	})

	if dump.Type != "simple" {
		t.Errorf("Type = %q, want simple", dump.Type)
	}

	if dump.ID != "consumer-id" {
		t.Errorf("ID = %q, want consumer-id", dump.ID)
	}

	if dump.ProducerID != "producer-id" {
		t.Errorf("ProducerID = %q, want producer-id", dump.ProducerID)
	}

	if dump.Kind != AudioMediaKind {
		t.Errorf("Kind = %q, want %q", dump.Kind, AudioMediaKind)
	}

	if !dump.Paused {
		t.Error("Paused = false, want true")
	}

	if dump.Priority != 1 {
		t.Errorf("Priority = %d, want 1", dump.Priority)
	}

	if len(dump.SupportedCodecPayloadTypes) != 2 ||
		dump.SupportedCodecPayloadTypes[0] != 111 {
		t.Errorf(
			"SupportedCodecPayloadTypes = %v, want [111 112]",
			dump.SupportedCodecPayloadTypes,
		)
	}

	if len(dump.TraceEventTypes) != 2 ||
		dump.TraceEventTypes[0] != "keyframe" ||
		dump.TraceEventTypes[1] != "pli" {
		t.Errorf("TraceEventTypes = %v, want [keyframe pli]", dump.TraceEventTypes)
	}

	if len(dump.RTPStreams) != 1 || dump.RTPStreams[0].Params.SSRC != 1111 {
		t.Errorf("RTPStreams = %+v, want one stream with SSRC 1111", dump.RTPStreams)
	}
}

// TestParseConsumerDumpResponseSimulcast verifies the simulcast fields.
func TestParseConsumerDumpResponseSimulcast(t *testing.T) {
	dump := parseConsumerDumpResponse(&rtc.ConsumerDumpT{
		Id:                     "consumer-id",
		Type:                   rtptypes.RtpParametersTypeSIMULCAST,
		Kind:                   rtptypes.MediaKindVIDEO,
		RtpStreams:             []*rtp.RtpStreamDumpT{newFbsRtpStreamDump(1111, "")},
		PreferredSpatialLayer:  2,
		TargetSpatialLayer:     1,
		CurrentSpatialLayer:    0,
		PreferredTemporalLayer: 2,
		TargetTemporalLayer:    1,
		CurrentTemporalLayer:   0,
	})

	if dump.Type != "simulcast" {
		t.Errorf("Type = %q, want simulcast", dump.Type)
	}

	if dump.PreferredSpatialLayer != 2 || dump.TargetSpatialLayer != 1 ||
		dump.CurrentSpatialLayer != 0 {
		t.Errorf("spatial layers not mapped: %+v", dump)
	}

	if dump.PreferredTemporalLayer != 2 || dump.TargetTemporalLayer != 1 ||
		dump.CurrentTemporalLayer != 0 {
		t.Errorf("temporal layers not mapped: %+v", dump)
	}
}

// TestParseConsumerDumpResponseSvcType verifies an SVC dump reports the "svc"
// consumer type, as in Node.js.
func TestParseConsumerDumpResponseSvcType(t *testing.T) {
	dump := parseConsumerDumpResponse(&rtc.ConsumerDumpT{
		Id:   "consumer-id",
		Type: rtptypes.RtpParametersTypeSVC,
		Kind: rtptypes.MediaKindVIDEO,
	})

	if dump.Type != "svc" {
		t.Errorf("Type = %q, want svc", dump.Type)
	}
}

// TestParseConsumerDumpResponsePipe verifies the pipe Consumer dump parsing.
func TestParseConsumerDumpResponsePipe(t *testing.T) {
	dump := parseConsumerDumpResponse(&rtc.ConsumerDumpT{
		Id:   "consumer-id",
		Type: rtptypes.RtpParametersTypePIPE,
		Kind: rtptypes.MediaKindVIDEO,
		RtpStreams: []*rtp.RtpStreamDumpT{
			newFbsRtpStreamDump(1111, "r0"),
			newFbsRtpStreamDump(2222, "r1"),
		},
	})

	if dump.Type != "pipe" {
		t.Errorf("Type = %q, want pipe", dump.Type)
	}

	if len(dump.RTPStreams) != 2 {
		t.Fatalf("RTPStreams = %d entries, want 2", len(dump.RTPStreams))
	}

	if dump.RTPStreams[1].Params.SSRC != 2222 {
		t.Errorf("RTPStreams[1].SSRC = %d, want 2222", dump.RTPStreams[1].Params.SSRC)
	}
}

// TestParseConsumerDumpResponseNilSafety verifies the nil safety of
// parseConsumerDumpResponse().
func TestParseConsumerDumpResponseNilSafety(t *testing.T) {
	if got := parseConsumerDumpResponse(nil); got.ID != "" || got.Type != "" {
		t.Errorf("parseConsumerDumpResponse(nil) = %+v, want the zero value", got)
	}

	if got := parseConsumerDumpResponse(&rtc.ConsumerDumpT{}); got.ID != "" {
		t.Errorf("parseConsumerDumpResponse(empty) = %+v, want the zero value", got)
	}
}

// TestParseProducerDump verifies parseProducerDump() against the Node.js one.
func TestParseProducerDump(t *testing.T) {
	dump := parseProducerDump(&rtc.ProducerDumpT{
		Id:   "producer-id",
		Kind: rtptypes.MediaKindVIDEO,
		Type: rtptypes.RtpParametersTypeSIMULCAST,
		RtpParameters: &rtptypes.RtpParametersT{
			Codecs: []*rtptypes.RtpCodecParametersT{},
		},
		RtpMapping: &rtc.ProducerRtpMappingT{
			Codecs: []*rtc.ProducerRtpCodecMappingT{
				{PayloadType: 111, MappedPayloadType: 100},
			},
			Encodings: []*rtc.ProducerRtpEncodingMappingT{
				{Rid: "r0", Ssrc: new(uint32(1111)), MappedSsrc: 2222},
			},
		},
		RtpStreams: []*rtp.RtpStreamDumpT{newFbsRtpStreamDump(1111, "r0")},
		TraceEventTypes: []producertypes.TraceEventType{
			producertypes.TraceEventTypeRTP,
			producertypes.TraceEventTypeSR,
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
	dump := parseProducerDump(&rtc.ProducerDumpT{
		Id:   "producer-id",
		Kind: rtptypes.MediaKindAUDIO,
	})

	if dump.Kind != AudioMediaKind {
		t.Errorf("Kind = %q, want %q", dump.Kind, AudioMediaKind)
	}
}

// TestParseRtpMappingEmptyRid verifies that an empty rid is left nil, as in
// Node.js (`rid: encoding.rid() || undefined`).
func TestParseRtpMappingEmptyRid(t *testing.T) {
	mapping := parseRtpMapping(&rtc.ProducerRtpMappingT{
		Encodings: []*rtc.ProducerRtpEncodingMappingT{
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
	_ = parseRtpMapping(&rtc.ProducerRtpMappingT{
		Codecs:    []*rtc.ProducerRtpCodecMappingT{nil},
		Encodings: []*rtc.ProducerRtpEncodingMappingT{nil},
	})
}

// TestProducerTraceEventTypeFromFbs verifies every producer trace event type
// mapping, including the unknown fallback.
func TestProducerTraceEventTypeFromFbs(t *testing.T) {
	cases := []struct {
		traceType producertypes.TraceEventType
		want      string
	}{
		{producertypes.TraceEventTypeKEYFRAME, "keyframe"},
		{producertypes.TraceEventTypeFIR, "fir"},
		{producertypes.TraceEventTypeNACK, "nack"},
		{producertypes.TraceEventTypePLI, "pli"},
		{producertypes.TraceEventTypeRTP, "rtp"},
		{producertypes.TraceEventTypeSR, "sr"},
		{producertypes.TraceEventType(99), ""},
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
		traceType consumertypes.TraceEventType
		want      string
	}{
		{consumertypes.TraceEventTypeKEYFRAME, "keyframe"},
		{consumertypes.TraceEventTypeFIR, "fir"},
		{consumertypes.TraceEventTypeNACK, "nack"},
		{consumertypes.TraceEventTypePLI, "pli"},
		{consumertypes.TraceEventTypeRTP, "rtp"},
		{consumertypes.TraceEventType(99), ""},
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
	_ = rtptypes.KeyValueParametersEntryT{}
}

// transportDumpFixture builds the FBS Transport.Dump table used by the
// parseBaseTransportDump() test.
type transportDumpFixture struct{}

func (transportDumpFixture) dump() *rtc.TransportBaseDumpT {
	return &rtc.TransportBaseDumpT{
		Id:                    "transport-id",
		ProducerIds:           []string{"producer-1"},
		ConsumerIds:           []string{"consumer-1"},
		DataProducerIds:       []string{"data-producer-1"},
		DataConsumerIds:       []string{"data-consumer-1"},
		MaxSendMessageSize:    262144,
		MaxReceiveMessageSize: 131072,
		SctpState:             new(sctptypes.SctpStateCONNECTED),
		SctpNegotiatedCapabilities: &sctptypes.SctpNegotiatedCapabilitiesT{
			NegotiatedMaxOutboundStreams: 1024,
			NegotiatedMaxInboundStreams:  65535,
		},
		TraceEventTypes: []transporttypes.TraceEventType{
			transporttypes.TraceEventTypePROBATION,
			transporttypes.TraceEventTypeBWE,
		},
		MapSsrcConsumerId: []*rtc.TransportSsrcConsumerEntryT{
			{Ssrc: 1111, ConsumerId: "consumer-1"},
		},
		RecvRtpExtensionMapping: &rtptypes.ExtensionMappingT{
			Mid: new(byte(1)),
		},
		RtpListener: &rtc.RtpListenerDumpT{
			SsrcTable: []*rtc.RtpListenerSsrcEntryT{{Ssrc: 1111, ProducerId: "producer-1"}},
			MidTable:  []*rtc.RtpListenerMidEntryT{{Mid: "0", ProducerId: "producer-1"}},
			RidTable:  []*rtc.RtpListenerRidEntryT{{Rid: "1", ProducerId: "producer-1"}},
		},
		SctpParameters: &sctptypes.SctpParametersT{
			Port:                        5000,
			MaxSendMessageSize:          262144,
			MaxReceiveMessageSize:       131072,
			SendBufferSize:              2000000,
			PerStreamSendQueueLimit:     2000000,
			MaxReceiverWindowBufferSize: 5242880,
			IsDataChannel:               true,
		},
		SctpListener: &rtc.SctpListenerDumpT{
			StreamIdTable: []*rtc.SctpListenerStreamIdEntryT{{StreamId: 0, DataProducerId: "data-producer-1"}},
		},
	}
}
