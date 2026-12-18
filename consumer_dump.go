package mediasoup

import (
	fbsconsumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	rtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
	fbsrtstream "github.com/moyozi/mediasoup/internal/FBS/RtpStream"
	fbsrtxstream "github.com/moyozi/mediasoup/internal/FBS/RtxStream"
)

// parseConsumerDumpResponse mirrors parseConsumerDumpResponse() of the Node.js
// Consumer module.
func parseConsumerDumpResponse(data *fbsconsumer.DumpResponseT) ConsumerDump {
	if data == nil || data.Data == nil || data.Data.Base == nil {
		return nil
	}

	switch data.Data.Base.Type {
	case rtpparameters.TypeSIMPLE:
		return parseSimpleConsumerDump(data.Data)
	case rtpparameters.TypeSIMULCAST:
		return parseSimulcastConsumerDump(data.Data)
	case rtpparameters.TypeSVC:
		dump := parseSimulcastConsumerDump(data.Data)
		dump.Type = "svc"

		return dump
	case rtpparameters.TypePIPE:
		return parsePipeConsumerDump(data.Data)
	default:
		return nil
	}
}

// parseSimpleConsumerDump mirrors parseSimpleConsumerDump() of the Node.js
// Consumer module.
func parseSimpleConsumerDump(data *fbsconsumer.ConsumerDumpT) SimpleConsumerDump {
	base := parseBaseConsumerDump(data.Base)

	dump := SimpleConsumerDump{
		BaseConsumerDump: base,
		Type:             "simple",
	}

	if len(data.RtpStreams) > 0 {
		dump.RTPStream = *parseRtpStream(data.RtpStreams[0])
	}

	return dump
}

// parseSimulcastConsumerDump mirrors parseSimulcastConsumerDump() of the
// Node.js Consumer module.
func parseSimulcastConsumerDump(data *fbsconsumer.ConsumerDumpT) SimulcastConsumerDump {
	base := parseBaseConsumerDump(data.Base)

	dump := SimulcastConsumerDump{
		BaseConsumerDump: base,
		Type:             "simulcast",
	}

	if len(data.RtpStreams) > 0 {
		dump.RTPStream = *parseRtpStream(data.RtpStreams[0])
	}

	if data.PreferredSpatialLayer != nil {
		dump.PreferredSpatialLayer = int(*data.PreferredSpatialLayer)
	}

	if data.TargetSpatialLayer != nil {
		dump.TargetSpatialLayer = int(*data.TargetSpatialLayer)
	}

	if data.CurrentSpatialLayer != nil {
		dump.CurrentSpatialLayer = int(*data.CurrentSpatialLayer)
	}

	if data.PreferredTemporalLayer != nil {
		dump.PreferredTemporalLayer = int(*data.PreferredTemporalLayer)
	}

	if data.TargetTemporalLayer != nil {
		dump.TargetTemporalLayer = int(*data.TargetTemporalLayer)
	}

	if data.CurrentTemporalLayer != nil {
		dump.CurrentTemporalLayer = int(*data.CurrentTemporalLayer)
	}

	return dump
}

// parsePipeConsumerDump mirrors parsePipeConsumerDump() of the Node.js
// Consumer module.
func parsePipeConsumerDump(data *fbsconsumer.ConsumerDumpT) PipeConsumerDump {
	base := parseBaseConsumerDump(data.Base)

	dump := PipeConsumerDump{
		BaseConsumerDump: base,
		Type:             "pipe",
		RTPStreams:       []RtpStreamDump{},
	}

	for _, stream := range data.RtpStreams {
		dump.RTPStreams = append(dump.RTPStreams, *parseRtpStream(stream))
	}

	return dump
}

// parseBaseConsumerDump mirrors parseBaseConsumerDump() of the Node.js
// Consumer module.
func parseBaseConsumerDump(data *fbsconsumer.BaseConsumerDumpT) BaseConsumerDump {
	dump := BaseConsumerDump{
		ID:             data.Id,
		ProducerID:     data.ProducerId,
		Kind:           MediaKind("video"),
		Paused:         data.Paused,
		ProducerPaused: data.ProducerPaused,
		Priority:       int(data.Priority),
	}

	if data.Kind == rtpparameters.MediaKindAUDIO {
		dump.Kind = AudioMediaKind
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
				RID:              &encoding.Rid,
				CodecPayloadType: encoding.CodecPayloadType,
				DTX:              &encoding.Dtx,
				MaxBitrate:       encoding.MaxBitrate,
				ScalabilityMode:  &encoding.ScalabilityMode,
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
			string(ConsumerTraceEventType(
				traceEventTypeFromFbs(fbsconsumer.TraceEventType(traceEventType)),
			)),
		)
	}

	return dump
}

// traceEventTypeFromFbs converts a FBS fbsconsumer.TraceEventType into the lower
// case string used by the Node.js implementation.
func traceEventTypeFromFbs(traceType fbsconsumer.TraceEventType) string {
	switch traceType {
	case fbsconsumer.TraceEventTypeKEYFRAME:
		return "keyframe"
	case fbsconsumer.TraceEventTypeFIR:
		return "fir"
	case fbsconsumer.TraceEventTypeNACK:
		return "nack"
	case fbsconsumer.TraceEventTypePLI:
		return "pli"
	case fbsconsumer.TraceEventTypeRTP:
		return "rtp"
	default:
		return ""
	}
}

// parseRtpStream mirrors parseRtpStream() of the Node.js rtpStreamFbsUtils
// module.
func parseRtpStream(data *fbsrtstream.DumpT) *RtpStreamDump {
	if data == nil {
		return nil
	}

	dump := &RtpStreamDump{
		Score: int(data.Score),
	}

	if data.Params != nil {
		dump.Params = parseRtpStreamParameters(data.Params)
	}

	if data.RtxStream != nil {
		dump.RTXStream = parseRtxStream(data.RtxStream)
	}

	return dump
}

// parseRtpStreamParameters mirrors parseRtpStreamParameters() of the Node.js
// rtpStreamFbsUtils module.
func parseRtpStreamParameters(data *fbsrtstream.ParamsT) RtpStreamParametersDump {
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

// parseRtxStream mirrors parseRtxStream() of the Node.js rtpStreamFbsUtils
// module.
func parseRtxStream(data *fbsrtxstream.RtxDumpT) *RtxStreamDump {
	if data == nil {
		return nil
	}

	stream := &RtxStreamDump{}

	if data.Params != nil {
		stream.Params = parseRtxStreamParameters(data.Params)
	}

	return stream
}

// parseRtxStreamParameters mirrors parseRtxStreamParameters() of the Node.js
// rtpStreamFbsUtils module.
func parseRtxStreamParameters(data *fbsrtxstream.ParamsT) RtxStreamParameters {
	params := RtxStreamParameters{
		SSRC:        int(data.Ssrc),
		PayloadType: int(data.PayloadType),
		MimeType:    data.MimeType,
		ClockRate:   int(data.ClockRate),
		Cname:       data.Cname,
	}

	// An empty rrid means "undefined" in the Node.js implementation.
	if data.Rrid != "" {
		rrid := data.Rrid
		params.RRID = &rrid
	}

	return params
}

// parseRtpParameters mirrors parseRtpParameters() of the Node.js
// rtpParametersFbsUtils module.
func parseRtpParameters(data *rtpparameters.RtpParametersT) RtpParameters {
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
func parseParameters(data []*rtpparameters.ParameterT) map[string]any {
	parameters := map[string]any{}

	for _, parameter := range data {
		if parameter == nil || parameter.Value == nil {
			continue
		}

		switch parameter.Value.Type {
		case rtpparameters.ValueInteger32:
			if value, ok := parameter.Value.Value.(*rtpparameters.Integer32T); ok {
				parameters[parameter.Name] = value.Value
			}
		case rtpparameters.ValueDouble:
			if value, ok := parameter.Value.Value.(*rtpparameters.DoubleT); ok {
				parameters[parameter.Name] = value.Value
			}
		case rtpparameters.ValueString:
			if value, ok := parameter.Value.Value.(*rtpparameters.StringT); ok {
				parameters[parameter.Name] = value.Value
			}
		}
	}

	return parameters
}

// rtpHeaderExtensionUriFromFbs converts a FBS RtpHeaderExtensionUri into the
// URI string, mirroring rtpHeaderExtensionUriFromFbs() of the Node.js
// rtpParametersFbsUtils module.
func rtpHeaderExtensionUriFromFbs(uri rtpparameters.RtpHeaderExtensionUri) RtpHeaderExtensionUri {
	switch uri {
	case rtpparameters.RtpHeaderExtensionUriMid:
		return MIDRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriRtpStreamId:
		return RTPStreamIDRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriRepairRtpStreamId:
		return RepairedRTPStreamIDRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriAbsSendTime:
		return AbsSendTimeRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriTransportWideCcDraft01:
		return TransportWideCC01RtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriSsrcAudioLevel:
		return SSRCAudioLevelRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriDependencyDescriptor:
		return DependencyDescriptorRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriVideoOrientation:
		return VideoOrientationRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriAbsCaptureTime:
		return AbsCaptureTimeRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriPlayoutDelay:
		return PlayoutDelayRtpHeaderExtensionUri
	case rtpparameters.RtpHeaderExtensionUriMediasoupPacketId:
		return MediasoupPacketIDRtpHeaderExtensionUri
	default:
		return ""
	}
}
