package mediasoup

// Hand-written deep copies for the RTP data model.
//
// The generic Clone/CloneSlice helpers in utils.go go through gob, which costs
// ~70µs and ~19KB of allocations per call and sits on the Produce/Consume hot
// path (every call clones the consumable codecs and encodings). These functions
// do the same job with a plain field-by-field copy: same semantics, no
// reflection, no serialization.

// cloneBytes copies a byte slice, keeping nil as nil so an unset field stays
// distinguishable from an empty one.
func cloneBytes(v *byte) *byte {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

func cloneBool(v *bool) *bool {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

func cloneString(v *string) *string {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

func cloneUint32(v *uint32) *uint32 {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

func cloneUint64(v *uint64) *uint64 {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

func cloneFloat64(v *float64) *float64 {
	if v == nil {
		return nil
	}

	out := *v

	return &out
}

// cloneRtpParametersMap copies a codec/extension parameters map. The values are
// only ever numbers, strings and nil (the flatbuffers union has no other
// member), so a shallow copy of the map is a deep copy of the data.
func cloneRtpParametersMap(v map[string]any) map[string]any {
	if v == nil {
		return nil
	}

	out := make(map[string]any, len(v))
	for k, value := range v {
		out[k] = value
	}

	return out
}

func cloneRtcpFeedback(v *RtcpFeedback) *RtcpFeedback {
	if v == nil {
		return nil
	}

	out := *v
	out.Parameter = cloneString(v.Parameter)

	return &out
}

func cloneRtcpFeedbackSlice(v []*RtcpFeedback) []*RtcpFeedback {
	if v == nil {
		return nil
	}

	out := make([]*RtcpFeedback, len(v))
	for i, item := range v {
		out[i] = cloneRtcpFeedback(item)
	}

	return out
}

func cloneRtpCodecCapabilityPtr(v *RtpCodecCapability) *RtpCodecCapability {
	if v == nil {
		return nil
	}

	out := *v
	out.PreferredPayloadType = cloneBytes(v.PreferredPayloadType)
	out.Channels = cloneBytes(v.Channels)
	out.Parameters = cloneRtpParametersMap(v.Parameters)
	out.RTCPFeedback = cloneRtcpFeedbackSlice(v.RTCPFeedback)

	return &out
}

func cloneRtpHeaderExtension(v *RtpHeaderExtension) *RtpHeaderExtension {
	if v == nil {
		return nil
	}

	out := *v
	out.PreferredEncrypt = cloneBool(v.PreferredEncrypt)
	if v.Direction != nil {
		direction := *v.Direction
		out.Direction = &direction
	}

	return &out
}

// CloneRtpCapabilities deep copies the given capabilities, mirroring the
// Node.js utils.clone() the Router and the ortc module rely on.
func CloneRtpCapabilities(caps RtpCapabilities) RtpCapabilities {
	out := RtpCapabilities{}

	if caps.Codecs != nil {
		out.Codecs = make([]*RtpCodecCapability, len(caps.Codecs))
		for i, codec := range caps.Codecs {
			out.Codecs[i] = cloneRtpCodecCapabilityPtr(codec)
		}
	}

	if caps.HeaderExtensions != nil {
		out.HeaderExtensions = make([]*RtpHeaderExtension, len(caps.HeaderExtensions))
		for i, ext := range caps.HeaderExtensions {
			out.HeaderExtensions[i] = cloneRtpHeaderExtension(ext)
		}
	}

	return out
}

func cloneRtpCodecParameters(v *RtpCodecParameters) *RtpCodecParameters {
	if v == nil {
		return nil
	}

	out := *v
	out.Channels = cloneBytes(v.Channels)
	out.Parameters = cloneRtpParametersMap(v.Parameters)
	out.RTCPFeedback = cloneRtcpFeedbackSlice(v.RTCPFeedback)

	return &out
}

func cloneRtpHeaderExtensionParameters(
	v *RtpHeaderExtensionParameters,
) *RtpHeaderExtensionParameters {
	if v == nil {
		return nil
	}

	out := *v
	out.Encrypt = cloneBool(v.Encrypt)
	out.Parameters = cloneRtpParametersMap(v.Parameters)

	return &out
}

func cloneRtcpParameters(v *RtcpParameters) *RtcpParameters {
	if v == nil {
		return nil
	}

	out := *v
	out.CNAME = cloneString(v.CNAME)
	out.ReducedSize = cloneBool(v.ReducedSize)

	return &out
}

func cloneRtpEncodingParameters(v *RtpEncodingParameters) *RtpEncodingParameters {
	if v == nil {
		return nil
	}

	out := *v
	out.SSRC = cloneUint32(v.SSRC)
	out.RID = cloneString(v.RID)
	out.CodecPayloadType = cloneBytes(v.CodecPayloadType)
	out.DTX = cloneBool(v.DTX)
	out.ScalabilityMode = cloneString(v.ScalabilityMode)
	out.ScaleResolutionDownBy = cloneFloat64(v.ScaleResolutionDownBy)
	out.MaxBitrate = cloneUint64(v.MaxBitrate)

	if v.RTX != nil {
		rtx := *v.RTX
		out.RTX = &rtx
	}

	return &out
}

// CloneRtpParameters deep copies the given RTP parameters.
func CloneRtpParameters(params RtpParameters) RtpParameters {
	out := params

	out.MID = cloneString(params.MID)
	out.RTCP = cloneRtcpParameters(params.RTCP)

	if params.Codecs != nil {
		out.Codecs = make([]*RtpCodecParameters, len(params.Codecs))
		for i, codec := range params.Codecs {
			out.Codecs[i] = cloneRtpCodecParameters(codec)
		}
	}

	if params.HeaderExtensions != nil {
		out.HeaderExtensions = make([]*RtpHeaderExtensionParameters, len(params.HeaderExtensions))
		for i, ext := range params.HeaderExtensions {
			out.HeaderExtensions[i] = cloneRtpHeaderExtensionParameters(ext)
		}
	}

	if params.Encodings != nil {
		out.Encodings = make([]*RtpEncodingParameters, len(params.Encodings))
		for i, encoding := range params.Encodings {
			out.Encodings[i] = cloneRtpEncodingParameters(encoding)
		}
	}

	return out
}

// CloneRtpEncodingParameters deep copies a slice of encoding parameters,
// keeping a nil input as nil.
func CloneRtpEncodingParameters(v []*RtpEncodingParameters) []*RtpEncodingParameters {
	if v == nil {
		return nil
	}

	out := make([]*RtpEncodingParameters, len(v))
	for i, encoding := range v {
		out[i] = cloneRtpEncodingParameters(encoding)
	}

	return out
}

// CloneRtpCodecParameters deep copies a slice of codec parameters, keeping a
// nil input as nil.
func CloneRtpCodecParameters(v []*RtpCodecParameters) []*RtpCodecParameters {
	if v == nil {
		return nil
	}

	out := make([]*RtpCodecParameters, len(v))
	for i, codec := range v {
		out[i] = cloneRtpCodecParameters(codec)
	}

	return out
}
