package mediasoup

import (
	"strings"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	producertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ProducerTypes"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

// parseProducerDump mirrors parseProducerDump() of the Node.js Producer module.
func parseProducerDump(data *rtc.ProducerDumpT) ProducerDump {
	dump := ProducerDump{
		ID:     data.Id,
		Kind:   MediaKind("video"),
		Type:   ProducerType(strings.ToLower(data.Type.String())),
		Paused: data.Paused,
	}

	if data.Kind == rtptypes.MediaKindAUDIO {
		dump.Kind = AudioMediaKind
	}

	if data.RtpParameters != nil {
		dump.RTPParameters = parseRtpParameters(data.RtpParameters)
	}

	if data.RtpMapping != nil {
		dump.RTPMapping = parseRtpMapping(data.RtpMapping)
	}

	for _, stream := range data.RtpStreams {
		dump.RTPStreams = append(dump.RTPStreams, *parseRtpStream(stream))
	}

	for _, traceEventType := range data.TraceEventTypes {
		dump.TraceEventTypes = append(
			dump.TraceEventTypes,
			producerTraceEventTypeFromFbs(producertypes.TraceEventType(traceEventType)),
		)
	}

	return dump
}

// parseRtpMapping mirrors parseRtpMapping() of the Node.js
// rtpMappingFbsUtils module.
func parseRtpMapping(data *rtc.ProducerRtpMappingT) RtpCodecsEncodingsMapping {
	mapping := RtpCodecsEncodingsMapping{}

	for _, codec := range data.Codecs {
		if codec == nil {
			continue
		}

		mapping.Codecs = append(mapping.Codecs, struct {
			PayloadType       byte
			MappedPayloadType byte
		}{
			PayloadType:       codec.PayloadType,
			MappedPayloadType: codec.MappedPayloadType,
		})
	}

	for _, encoding := range data.Encodings {
		if encoding == nil {
			continue
		}

		mapped := struct {
			Ssrc            *uint32
			Rid             *string
			ScalabilityMode *string
			MappedSsrc      uint32
		}{
			Ssrc:       encoding.Ssrc,
			MappedSsrc: encoding.MappedSsrc,
		}

		// An empty rid means "undefined" in the Node.js implementation.
		if encoding.Rid != "" {
			rid := encoding.Rid
			mapped.Rid = &rid
		}

		mapping.Encodings = append(mapping.Encodings, mapped)
	}

	return mapping
}

// producerTraceEventTypeFromFbs converts a FBS Producer.TraceEventType into the
// lower case string used by the Node.js implementation.
func producerTraceEventTypeFromFbs(traceType producertypes.TraceEventType) string {
	switch traceType {
	case producertypes.TraceEventTypeKEYFRAME:
		return "keyframe"
	case producertypes.TraceEventTypeFIR:
		return "fir"
	case producertypes.TraceEventTypeNACK:
		return "nack"
	case producertypes.TraceEventTypePLI:
		return "pli"
	case producertypes.TraceEventTypeRTP:
		return "rtp"
	case producertypes.TraceEventTypeSR:
		return "sr"
	default:
		return ""
	}
}
