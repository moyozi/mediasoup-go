package mediasoup

import (
	"log/slog"
	"math"
	"slices"
	"strings"

	dtlstypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DTLS/Types"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

func ToFbsRtpParameters(a *RtpParameters) *rtptypes.RtpParametersT {
	// codecs, header_extensions and encodings are `required` in the fbs schema,
	// so they must always be serialized as a vector, even when empty.
	ret := &rtptypes.RtpParametersT{
		Codecs:           []*rtptypes.RtpCodecParametersT{},
		HeaderExtensions: []*rtptypes.RtpHeaderExtensionParametersT{},
		Encodings:        []*rtptypes.RtpEncodingParametersT{},
	}
	if a.MID != nil {
		ret.Mid = *a.MID
	}
	ret.Msid = a.MSID
	for _, v := range a.Codecs {
		var rtcfeedbacks []*rtptypes.RtcpFeedbackT
		for _, x := range v.RTCPFeedback {
			fb := &rtptypes.RtcpFeedbackT{
				Type: x.Type,
			}
			if x.Parameter != nil {
				fb.Parameter = *x.Parameter
			}
			rtcfeedbacks = append(rtcfeedbacks, fb)
		}
		c := &rtptypes.RtpCodecParametersT{
			MimeType:     v.MimeType,
			PayloadType:  v.PayloadType,
			ClockRate:    v.ClockRate,
			Channels:     v.Channels,
			Parameters:   ToFBSParameters(v.Parameters),
			RtcpFeedback: rtcfeedbacks,
		}

		ret.Codecs = append(ret.Codecs, c)
	}
	if a.RTCP != nil {
		ret.Rtcp = &rtptypes.RtcpParametersT{}
		if a.RTCP.CNAME != nil {
			ret.Rtcp.Cname = *a.RTCP.CNAME
		}
		if a.RTCP.ReducedSize != nil {
			ret.Rtcp.ReducedSize = *a.RTCP.ReducedSize
		}
	}
	for _, v := range a.HeaderExtensions {
		header := &rtptypes.RtpHeaderExtensionParametersT{
			Uri:        ToFBSHeaderExtensionUri(v.URI),
			Id:         v.ID,
			Parameters: ToFBSParameters(v.Parameters),
		}
		if v.Encrypt != nil {
			header.Encrypt = *v.Encrypt
		}
		ret.HeaderExtensions = append(ret.HeaderExtensions, header)

	}
	for _, v := range a.Encodings {
		enc := &rtptypes.RtpEncodingParametersT{
			Ssrc:             v.SSRC,
			CodecPayloadType: v.CodecPayloadType,
			MaxBitrate:       v.MaxBitrate,
		}
		if v.RID != nil {
			enc.Rid = *v.RID
		}
		if v.DTX != nil {
			enc.Dtx = *v.DTX
		}
		if v.ScalabilityMode != nil {
			enc.ScalabilityMode = *v.ScalabilityMode
		}
		if v.RTX != nil {
			enc.Rtx = &rtptypes.RtpRtxParametersT{Ssrc: v.RTX.SSRC}
		}
		ret.Encodings = append(ret.Encodings, enc)
	}
	return ret
}

func ToFBSRtpEncodingParameters(p []*RtpEncodingParameters) []*rtptypes.RtpEncodingParametersT {
	// consumable_rtp_encodings is `required` in the fbs schema, so it must
	// always be serialized as a vector, even when empty.
	ret := []*rtptypes.RtpEncodingParametersT{}
	for _, v := range p {
		item := &rtptypes.RtpEncodingParametersT{
			Ssrc:             v.SSRC,
			CodecPayloadType: v.CodecPayloadType,
			MaxBitrate:       v.MaxBitrate,
		}
		if v.RID != nil {
			item.Rid = *v.RID
		}
		if v.RTX != nil {
			item.Rtx = &rtptypes.RtpRtxParametersT{Ssrc: v.RTX.SSRC}
		}
		if v.DTX != nil {
			item.Dtx = *v.DTX
		}
		if v.ScalabilityMode != nil {
			item.ScalabilityMode = *v.ScalabilityMode
		}
		ret = append(ret, item)
	}
	return ret
}

func ToFBSParameters(p map[string]any) []*rtptypes.KeyValueParametersEntryT {
	var ret []*rtptypes.KeyValueParametersEntryT

	// Go randomizes map iteration order, so serializing a parameter map
	// directly produces a different byte sequence for the same input on every
	// call. Sorting by key makes the serialization deterministic: the same RTP
	// parameters then encode to the same bytes, which keeps dumps, negotiated
	// parameters and test expectations comparable between runs.
	keys := make([]string, 0, len(p))
	for k := range p {
		keys = append(keys, k)
	}
	slices.Sort(keys)

	for _, k := range keys {
		v := p[k]

		value := &rtptypes.KeyValueParametersValueT{}

		switch val := v.(type) {
		case int:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case int8:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case int16:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case int32:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case int64:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case uint:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case uint8:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case uint16:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case uint32:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case uint64:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
			value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
		case float32:
			f := float64(val)
			if isIntegralInt32(f) {
				value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
				value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(f)}
			} else {
				value.Type = rtptypes.KeyValueParametersValueKeyValueParametersDouble
				value.Value = &rtptypes.KeyValueParametersDoubleT{Value: f}
			}
		case float64:
			// encoding/json decodes every JSON number into float64. Values such
			// as an RTX codec's "apt" parameter must still be sent to the worker
			// as Integer32, otherwise mediasoup rejects the codec parameter.
			if isIntegralInt32(val) {
				value.Type = rtptypes.KeyValueParametersValueKeyValueParametersInteger
				value.Value = &rtptypes.KeyValueParametersIntegerT{Value: int32(val)}
			} else {
				value.Type = rtptypes.KeyValueParametersValueKeyValueParametersDouble
				value.Value = &rtptypes.KeyValueParametersDoubleT{Value: val}
			}
		case string:
			value.Type = rtptypes.KeyValueParametersValueKeyValueParametersString
			value.Value = &rtptypes.KeyValueParametersStringT{Value: val}
		default:
			// FBS.RtpParameters.KeyValueParametersValue only carries integer,
			// double and string, so a bool/array/slice cannot be sent. Dropping
			// it is the only option (packing an empty union member would crash
			// the worker), but unlike a silent drop the Node.js client throws
			// "invalid parameter type", so it is logged here to keep a silently
			// altered negotiation from going unnoticed.
			slog.Warn(
				"toFBSParameters() | unsupported parameter value type, skipped",
				slog.String("key", k),
				slog.Any("value", v),
			)

			continue
		}
		i := &rtptypes.KeyValueParametersEntryT{
			Key:   k,
			Value: value,
		}
		ret = append(ret, i)
	}
	return ret
}

func isIntegralInt32(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0) &&
		v == math.Trunc(v) && v >= math.MinInt32 && v <= math.MaxInt32
}

func ToFBSHeaderExtensionUri(uri RtpHeaderExtensionUri) rtptypes.RtpHeaderExtensionUriType {
	switch uri {
	case MIDRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeMID

	case RTPStreamIDRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeRTP_STREAM_ID

	case RepairedRTPStreamIDRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeREPAIRED_RTP_STREAM_ID

	case SSRCAudioLevelRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeSSRC_AUDIO_LEVEL

	case DependencyDescriptorRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeDEPENDENCY_DESCRIPTOR

	case VideoOrientationRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeVIDEO_ORIENTATION

	case TransportWideCC01RtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeTRANSPORT_WIDE_CC_01

	case AbsSendTimeRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeABS_SEND_TIME

	case AbsCaptureTimeRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeABS_CAPTURE_TIME

	case PlayoutDelayRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypePLAYOUT_DELAY

	case MediasoupPacketIDRtpHeaderExtensionUri:
		return rtptypes.RtpHeaderExtensionUriTypeMEDIASOUP_PACKET_ID

	default:
		return rtptypes.EnumValuesRtpHeaderExtensionUriType[string(uri)]
	}
}

func ToFbsDtlsFingerprint(item DtlsFingerprint) *dtlstypes.DtlsFingerprintT {
	var algorithm dtlstypes.DtlsFingerprintAlgorithm

	switch item.Algorithm {
	case "sha-1":
		algorithm = dtlstypes.DtlsFingerprintAlgorithmSHA1

	case "sha-224":
		algorithm = dtlstypes.DtlsFingerprintAlgorithmSHA224

	case "sha-256":
		algorithm = dtlstypes.DtlsFingerprintAlgorithmSHA256

	case "sha-384":
		algorithm = dtlstypes.DtlsFingerprintAlgorithmSHA384

	case "sha-512":
		algorithm = dtlstypes.DtlsFingerprintAlgorithmSHA512

	default:
		key := strings.ToUpper(strings.Join(strings.Split(string(item.Algorithm), "-"), ""))
		algorithm = dtlstypes.EnumValuesDtlsFingerprintAlgorithm[key]
	}

	// avoid mediasoup crash
	if len(item.Value) == 0 {
		item.Value = "unknown"
	}

	return &dtlstypes.DtlsFingerprintT{
		Algorithm: algorithm,
		Value:     item.Value,
	}
}

func ToDtlsFingerprint(item *dtlstypes.DtlsFingerprintT) DtlsFingerprint {
	var algorithm string

	switch item.Algorithm {
	case dtlstypes.DtlsFingerprintAlgorithmSHA1:
		algorithm = "sha-1"

	case dtlstypes.DtlsFingerprintAlgorithmSHA224:
		algorithm = "sha-224"

	case dtlstypes.DtlsFingerprintAlgorithmSHA256:
		algorithm = "sha-256"

	case dtlstypes.DtlsFingerprintAlgorithmSHA384:
		algorithm = "sha-384"

	case dtlstypes.DtlsFingerprintAlgorithmSHA512:
		algorithm = "sha-512"

	default:
		algorithm = "sha-" + strings.TrimPrefix(item.Algorithm.String(), "SHA")
	}

	return DtlsFingerprint{
		Algorithm: FingerprintAlgorithm(algorithm),
		Value:     item.Value,
	}
}
