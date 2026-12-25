package mediasoup

import (
	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	consumertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ConsumerTypes"
	rtp "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

// parseConsumerDumpResponse mirrors consumerDumpFromFbs() of the Node.js
// fbsConversions module.
//
// Since 3.40 the schema has a single ConsumerDump table carrying every field
// (the pre-3.40 one had a table per consumer type), so there is one parser and
// one result type: which fields are meaningful depends on Type.
func parseConsumerDumpResponse(data *rtc.ConsumerDumpT) ConsumerDump {
	if data == nil {
		return ConsumerDump{}
	}

	dump := ConsumerDump{
		ID:                         data.Id,
		Type:                       consumerTypeFromFbs(data.Type),
		ProducerID:                 data.ProducerId,
		Kind:                       mediaKindFromFbs(data.Kind),
		SupportedCodecPayloadTypes: []int{},
		TraceEventTypes:            []string{},
		Paused:                     data.Paused,
		ProducerPaused:             data.ProducerPaused,
		Priority:                   int(data.Priority),
		RTPStreams:                 []RtpStreamDump{},
		PreferredSpatialLayer:      int(data.PreferredSpatialLayer),
		TargetSpatialLayer:         int(data.TargetSpatialLayer),
		CurrentSpatialLayer:        int(data.CurrentSpatialLayer),
		PreferredTemporalLayer:     int(data.PreferredTemporalLayer),
		TargetTemporalLayer:        int(data.TargetTemporalLayer),
		CurrentTemporalLayer:       int(data.CurrentTemporalLayer),
	}

	if data.RtpParameters != nil {
		dump.RTPParameters = parseRtpParameters(data.RtpParameters)
	}

	for _, encoding := range data.ConsumableRtpEncodings {
		if encoding == nil {
			continue
		}

		dump.ConsumableRTPEncodings = append(
			dump.ConsumableRTPEncodings,
			RtpEncodingParameters{
				SSRC:             encoding.Ssrc,
				CodecPayloadType: encoding.CodecPayloadType,
				DTX:              new(encoding.Dtx),
				MaxBitrate:       encoding.MaxBitrate,
				ScalabilityMode:  new(encoding.ScalabilityMode),
			},
		)
	}

	for _, pt := range data.SupportedCodecPayloadTypes {
		dump.SupportedCodecPayloadTypes = append(
			dump.SupportedCodecPayloadTypes,
			int(pt),
		)
	}

	for _, traceEventType := range data.TraceEventTypes {
		dump.TraceEventTypes = append(
			dump.TraceEventTypes,
			traceEventTypeFromFbs(traceEventType),
		)
	}

	for _, stream := range data.RtpStreams {
		if stream == nil {
			continue
		}

		dump.RTPStreams = append(dump.RTPStreams, *parseRtpStream(stream))
	}

	return dump
}

// consumerTypeFromFbs converts a FBS RtpParametersType into the consumer type
// string, mirroring consumerTypeFromFbs() of the Node.js fbsConversions module.
func consumerTypeFromFbs(typ rtptypes.RtpParametersType) string {
	switch typ {
	case rtptypes.RtpParametersTypeSIMPLE:
		return "simple"
	case rtptypes.RtpParametersTypeSIMULCAST:
		return "simulcast"
	case rtptypes.RtpParametersTypeSVC:
		return "svc"
	case rtptypes.RtpParametersTypePIPE:
		return "pipe"
	default:
		return ""
	}
}

// mediaKindFromFbs converts a FBS MediaKind into a MediaKind.
func mediaKindFromFbs(kind rtptypes.MediaKind) MediaKind {
	if kind == rtptypes.MediaKindAUDIO {
		return AudioMediaKind
	}

	return VideoMediaKind
}

// traceEventTypeFromFbs converts a FBS transporttypes.TraceEventType into the lower
// case string used by the Node.js implementation.
func traceEventTypeFromFbs(traceType consumertypes.TraceEventType) string {
	switch traceType {
	case consumertypes.TraceEventTypeKEYFRAME:
		return "keyframe"
	case consumertypes.TraceEventTypeFIR:
		return "fir"
	case consumertypes.TraceEventTypeNACK:
		return "nack"
	case consumertypes.TraceEventTypePLI:
		return "pli"
	case consumertypes.TraceEventTypeRTP:
		return "rtp"
	default:
		return ""
	}
}

// parseRtpStream mirrors parseRtpStream() of the Node.js rtpStreamFbsUtils
// module.
func parseRtpStream(data *rtp.RtpStreamDumpT) *RtpStreamDump {
	if data == nil {
		return nil
	}

	dump := &RtpStreamDump{
		Score: int(data.Score),
	}

	if data.Params != nil {
		dump.Params = parseRtpStreamParameters(data.Params)
	}

	return dump
}

// parseRtpStreamParameters mirrors parseRtpStreamParameters() of the Node.js
// rtpStreamFbsUtils module.
func parseRtpStreamParameters(data *rtp.RtpStreamParamsT) RtpStreamParametersDump {
	dump := RtpStreamParametersDump{
		EncodingIdx:    int(data.EncodingIdx),
		SSRC:           int(data.Ssrc),
		PayloadType:    int(data.PayloadType),
		MimeType:       data.MimeType,
		ClockRate:      int(data.ClockRate),
		Cname:          data.Cname,
		UseNack:        data.UseNack,
		UsePli:         data.UsePli,
		UseFir:         data.UseFir,
		UseInBandFec:   data.UseInBandFec,
		UseDtx:         data.UseDtx,
		SpatialLayers:  int(data.SpatialLayers),
		TemporalLayers: int(data.TemporalLayers),
	}

	// An empty rid means "undefined" in the Node.js implementation.
	if data.Rid != "" {
		rid := data.Rid
		dump.RID = &rid
	}

	if data.RtxSsrc != nil {
		rtxSsrc := int(*data.RtxSsrc)
		dump.RTXSSRC = &rtxSsrc
	}

	if data.RtxPayloadType != nil {
		rtxPayloadType := int(*data.RtxPayloadType)
		dump.RTXPayloadType = &rtxPayloadType
	}

	return dump
}

// parseRtpParameters mirrors parseRtpParameters() of the Node.js
// rtpParametersFbsUtils module.
func parseRtpParameters(data *rtptypes.RtpParametersT) RtpParameters {
	params := RtpParameters{
		MSID: data.Msid,
	}

	if data.Mid != "" {
		mid := data.Mid
		params.MID = &mid
	}

	for _, codec := range data.Codecs {
		if codec == nil {
			continue
		}

		codecParameters := &RtpCodecParameters{
			MimeType:    codec.MimeType,
			PayloadType: codec.PayloadType,
			ClockRate:   codec.ClockRate,
			Channels:    codec.Channels,
		}

		if codec.Parameters != nil {
			codecParameters.Parameters = parseParameters(codec.Parameters)
		}

		for _, fb := range codec.RtcpFeedback {
			if fb == nil {
				continue
			}

			feedback := &RtcpFeedback{Type: fb.Type}

			if fb.Parameter != "" {
				parameter := fb.Parameter
				feedback.Parameter = &parameter
			}

			codecParameters.RTCPFeedback = append(codecParameters.RTCPFeedback, feedback)
		}

		params.Codecs = append(params.Codecs, codecParameters)
	}

	for _, ext := range data.HeaderExtensions {
		if ext == nil {
			continue
		}

		headerExtension := &RtpHeaderExtensionParameters{
			URI:     rtpHeaderExtensionUriFromFbs(ext.Uri),
			ID:      ext.Id,
			Encrypt: &ext.Encrypt,
		}

		if ext.Parameters != nil {
			headerExtension.Parameters = parseParameters(ext.Parameters)
		}

		params.HeaderExtensions = append(params.HeaderExtensions, headerExtension)
	}

	for _, encoding := range data.Encodings {
		if encoding == nil {
			continue
		}

		rtpEncoding := &RtpEncodingParameters{
			SSRC:             encoding.Ssrc,
			RID:              &encoding.Rid,
			CodecPayloadType: encoding.CodecPayloadType,
			DTX:              &encoding.Dtx,
			MaxBitrate:       encoding.MaxBitrate,
			ScalabilityMode:  &encoding.ScalabilityMode,
		}

		if encoding.Rtx != nil {
			rtpEncoding.RTX = &RTX{SSRC: encoding.Rtx.Ssrc}
		}

		params.Encodings = append(params.Encodings, rtpEncoding)
	}

	if data.Rtcp != nil {
		rtcp := &RtcpParameters{ReducedSize: &data.Rtcp.ReducedSize}

		if data.Rtcp.Cname != "" {
			cname := data.Rtcp.Cname
			rtcp.CNAME = &cname
		}

		params.RTCP = rtcp
	}

	return params
}

// parseParameters mirrors parseParameters() of the Node.js
// rtpParametersFbsUtils module.
func parseParameters(data []*rtptypes.KeyValueParametersEntryT) map[string]any {
	parameters := map[string]any{}

	for _, parameter := range data {
		if parameter == nil || parameter.Value == nil {
			continue
		}

		switch parameter.Value.Type {
		case rtptypes.KeyValueParametersValueKeyValueParametersInteger:
			if value, ok := parameter.Value.Value.(*rtptypes.KeyValueParametersIntegerT); ok {
				parameters[parameter.Key] = value.Value
			}
		case rtptypes.KeyValueParametersValueKeyValueParametersDouble:
			if value, ok := parameter.Value.Value.(*rtptypes.KeyValueParametersDoubleT); ok {
				parameters[parameter.Key] = value.Value
			}
		case rtptypes.KeyValueParametersValueKeyValueParametersString:
			if value, ok := parameter.Value.Value.(*rtptypes.KeyValueParametersStringT); ok {
				parameters[parameter.Key] = value.Value
			}
		}
	}

	return parameters
}

// rtpHeaderExtensionUriFromFbs converts a FBS RtpHeaderExtensionUri into the
// URI string, mirroring rtpHeaderExtensionUriFromFbs() of the Node.js
// rtpParametersFbsUtils module.
func rtpHeaderExtensionUriFromFbs(uri rtptypes.RtpHeaderExtensionUriType) RtpHeaderExtensionUri {
	switch uri {
	case rtptypes.RtpHeaderExtensionUriTypeMID:
		return MIDRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeRTP_STREAM_ID:
		return RTPStreamIDRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeREPAIRED_RTP_STREAM_ID:
		return RepairedRTPStreamIDRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeABS_SEND_TIME:
		return AbsSendTimeRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeTRANSPORT_WIDE_CC_01:
		return TransportWideCC01RtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeSSRC_AUDIO_LEVEL:
		return SSRCAudioLevelRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeDEPENDENCY_DESCRIPTOR:
		return DependencyDescriptorRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeVIDEO_ORIENTATION:
		return VideoOrientationRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeABS_CAPTURE_TIME:
		return AbsCaptureTimeRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypePLAYOUT_DELAY:
		return PlayoutDelayRtpHeaderExtensionUri
	case rtptypes.RtpHeaderExtensionUriTypeMEDIASOUP_PACKET_ID:
		return MediasoupPacketIDRtpHeaderExtensionUri
	default:
		return ""
	}
}
