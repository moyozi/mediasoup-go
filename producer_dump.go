package mediasoup

import (
	"strings"

	fbsproducer "github.com/moyozi/mediasoup/internal/FBS/Producer"
	rtpparameters "github.com/moyozi/mediasoup/internal/FBS/RtpParameters"
)

// parseProducerDump mirrors parseProducerDump() of the Node.js Producer module.
func parseProducerDump(data *fbsproducer.DumpResponseT) ProducerDump {
	dump := ProducerDump{
		ID:     data.Id,
		Kind:   MediaKind("video"),
		Type:   ProducerType(strings.ToLower(data.Type.String())),
		Paused: data.Paused,
	}

	if data.Kind == rtpparameters.MediaKindAUDIO {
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
			producerTraceEventTypeFromFbs(fbsproducer.TraceEventType(traceEventType)),
		)
	}

	return dump
}

// parseRtpMapping mirrors parseRtpMapping() of the Node.js
// rtpMappingFbsUtils module.
func parseRtpMapping(data *rtpparameters.RtpMappingT) RtpCodecsEncodingsMapping {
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
func producerTraceEventTypeFromFbs(traceType fbsproducer.TraceEventType) string {
	switch traceType {
	case fbsproducer.TraceEventTypeKEYFRAME:
		return "keyframe"
	case fbsproducer.TraceEventTypeFIR:
		return "fir"
	case fbsproducer.TraceEventTypeNACK:
		return "nack"
	case fbsproducer.TraceEventTypePLI:
		return "pli"
	case fbsproducer.TraceEventTypeRTP:
		return "rtp"
	case fbsproducer.TraceEventTypeSR:
		return "sr"
	default:
		return ""
	}
}
