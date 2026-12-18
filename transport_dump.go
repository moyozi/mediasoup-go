package mediasoup

import (
	"strconv"
	"strings"

	common "github.com/moyozi/mediasoup/internal/FBS/Common"
	fbsdirecttransport "github.com/moyozi/mediasoup/internal/FBS/DirectTransport"
	fbspipetransport "github.com/moyozi/mediasoup/internal/FBS/PipeTransport"
	fbsplaintransport "github.com/moyozi/mediasoup/internal/FBS/PlainTransport"
	fbssctpassociation "github.com/moyozi/mediasoup/internal/FBS/SctpAssociation"
	fbssctpparameters "github.com/moyozi/mediasoup/internal/FBS/SctpParameters"
	fbssrtpparameters "github.com/moyozi/mediasoup/internal/FBS/SrtpParameters"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	fbswebrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
)

// parseBaseTransportDump mirrors parseBaseTransportDump() of the Node.js
// Transport module.
func parseBaseTransportDump(binary *transport.DumpT) BaseTransportDump {
	dump := BaseTransportDump{}

	if binary == nil {
		return dump
	}

	dump.ID = binary.Id
	dump.ProducerIDs = binary.ProducerIds
	dump.ConsumerIDs = binary.ConsumerIds
	dump.DataProducerIDs = binary.DataProducerIds
	dump.DataConsumerIDs = binary.DataConsumerIds

	for _, kv := range binary.MapSsrcConsumerId {
		if kv == nil {
			continue
		}

		dump.MapSSRCConsumerID = append(
			dump.MapSSRCConsumerID,
			struct {
				Key   int
				Value string
			}{Key: int(kv.Key), Value: kv.Value},
		)
	}

	for _, kv := range binary.MapRtxSsrcConsumerId {
		if kv == nil {
			continue
		}

		dump.MapRTXSSRCConsumerID = append(
			dump.MapRTXSSRCConsumerID,
			struct {
				Key   int
				Value string
			}{Key: int(kv.Key), Value: kv.Value},
		)
	}

	dump.RecvRTPHeaderExtensions = parseRecvRtpHeaderExtensions(
		binary.RecvRtpHeaderExtensions,
	)
	dump.RTPListener = parseRtpListenerDump(binary.RtpListener)
	dump.MaxSendMessageSize = binary.MaxSendMessageSize
	dump.MaxReceiveMessageSize = binary.MaxReceiveMessageSize

	dump.SCTPParameters = toSctpParameters(binary.SctpParameters)

	if binary.SctpState != nil {
		sctpState := SctpState(
			strings.ToLower(fbssctpassociation.EnumNamesSctpState[*binary.SctpState]),
		)
		dump.SCTPState = &sctpState
	}

	if binary.SctpListener != nil {
		listener := &SctpListenerDump{}

		for _, kv := range binary.SctpListener.StreamIdTable {
			if kv == nil {
				continue
			}

			listener.StreamIDTable = append(
				listener.StreamIDTable,
				struct {
					Key   int
					Value string
				}{Key: int(kv.Key), Value: kv.Value},
			)
		}

		dump.SCTPListener = listener
	}

	if binary.SctpNegotiatedCapabilities != nil {
		dump.SCTPNegotiatedCapabilities = &SctpNegotiatedCapabilities{
			NegotiatedMaxOutboundStreams: binary.SctpNegotiatedCapabilities.NegotiatedMaxOutboundStreams,
			NegotiatedMaxInboundStreams:  binary.SctpNegotiatedCapabilities.NegotiatedMaxInboundStreams,
		}
	}

	for _, traceEventType := range binary.TraceEventTypes {
		dump.TraceEventTypes = append(
			dump.TraceEventTypes,
			strings.ToLower(transport.EnumNamesTraceEventType[traceEventType]),
		)
	}

	return dump
}

// toSctpParameters converts a FBS SctpParameters into the public type.
func toSctpParameters(
	params *fbssctpparameters.SctpParametersT,
) *SctpParameters {
	if params == nil {
		return nil
	}

	return &SctpParameters{
		Port:                        params.Port,
		MaxSendMessageSize:          params.MaxSendMessageSize,
		MaxReceiveMessageSize:       params.MaxReceiveMessageSize,
		SendBufferSize:              params.SendBufferSize,
		PerStreamSendQueueLimit:     params.PerStreamSendQueueLimit,
		MaxReceiverWindowBufferSize: params.MaxReceiverWindowBufferSize,
		IsDataChannel:               params.IsDataChannel,
	}
}

// parseRecvRtpHeaderExtensions mirrors parseRecvRtpHeaderExtensions() of the
// Node.js Transport module.
func parseRecvRtpHeaderExtensions(
	binary *transport.RecvRtpHeaderExtensionsT,
) RecvRtpHeaderExtensions {
	extensions := RecvRtpHeaderExtensions{}

	if binary == nil {
		return extensions
	}

	if binary.Mid != nil {
		mid := int(*binary.Mid)
		extensions.MID = &mid
	}

	if binary.Rid != nil {
		rid := int(*binary.Rid)
		extensions.RID = &rid
	}

	if binary.Rrid != nil {
		rrid := int(*binary.Rrid)
		extensions.RRID = &rrid
	}

	if binary.AbsSendTime != nil {
		absSendTime := int(*binary.AbsSendTime)
		extensions.AbsSendTime = &absSendTime
	}

	if binary.TransportWideCc01 != nil {
		transportWideCc01 := int(*binary.TransportWideCc01)
		extensions.TransportWideCc01 = &transportWideCc01
	}

	return extensions
}

// parseRtpListenerDump mirrors parseRtpListenerDump() of the Node.js Transport
// module.
func parseRtpListenerDump(binary *transport.RtpListenerT) RtpListenerDump {
	dump := RtpListenerDump{}

	if binary == nil {
		return dump
	}

	for _, kv := range binary.SsrcTable {
		if kv == nil {
			continue
		}

		dump.SSRCTable = append(dump.SSRCTable, struct {
			Key   int
			Value string
		}{Key: int(kv.Key), Value: kv.Value})
	}

	for _, kv := range binary.MidTable {
		if kv == nil {
			continue
		}

		dump.MIDTable = append(dump.MIDTable, struct {
			Key   int
			Value string
		}{Key: int(midTableKeyToUint32(kv.Key)), Value: kv.Value})
	}

	for _, kv := range binary.RidTable {
		if kv == nil {
			continue
		}

		dump.RIDTable = append(dump.RIDTable, struct {
			Key   int
			Value string
		}{Key: int(midTableKeyToUint32(kv.Key)), Value: kv.Value})
	}

	return dump
}

// midTableKeyToUint32 converts the string key of a Common.StringString table
// entry into the number exposed by the Node.js implementation, which parses
// those tables with parseUint32StringVector().
func midTableKeyToUint32(key string) uint32 {
	value, err := strconv.ParseUint(key, 10, 32)
	if err != nil {
		return 0
	}

	return uint32(value)
}

// parseWebRtcTransportDump mirrors parseWebRtcTransportDumpResponse() of the
// Node.js WebRtcTransport module.
func parseWebRtcTransportDump(binary *fbswebrtctransport.DumpResponseT) WebRtcTransportDump {
	dump := WebRtcTransportDump{
		BaseTransportDump: parseBaseTransportDump(binary.Base),
		// Always "controlled".
		IceRole:   ControlledIceRole,
		IceState:  IceState(strings.ToLower(binary.IceState.String())),
		DtlsState: DtlsState(strings.ToLower(binary.DtlsState.String())),
	}

	if binary.IceParameters != nil {
		dump.IceParameters = IceParameters{
			UsernameFragment: binary.IceParameters.UsernameFragment,
			Password:         binary.IceParameters.Password,
			IceLite:          &binary.IceParameters.IceLite,
		}
	}

	for _, candidate := range binary.IceCandidates {
		if candidate == nil {
			continue
		}

		iceCandidate := IceCandidate{
			Foundation: candidate.Foundation,
			Priority:   candidate.Priority,
			IP:         candidate.Address,
			Address:    candidate.Address,
			Protocol: TransportProtocol(
				strings.ToLower(candidate.Protocol.String()),
			),
			Port: candidate.Port,
			Type: IceCandidateType(strings.ToLower(candidate.Type.String())),
		}

		if candidate.TcpType != nil {
			tcpType := IceCandidateTcpType(strings.ToLower(candidate.TcpType.String()))
			iceCandidate.TCPType = &tcpType
		}

		dump.IceCandidates = append(dump.IceCandidates, iceCandidate)
	}

	if binary.DtlsParameters != nil {
		dump.DtlsParameters = DtlsParameters{}

		// The fbs DtlsRole has no null value: AUTO is the default one.
		role := DtlsRole(strings.ToLower(binary.DtlsParameters.Role.String()))
		dump.DtlsParameters.Role = &role

		for _, fingerprint := range binary.DtlsParameters.Fingerprints {
			if fingerprint == nil {
				continue
			}

			dump.DtlsParameters.Fingerprints = append(
				dump.DtlsParameters.Fingerprints,
				ToDtlsFingerprint(fingerprint),
			)
		}
	}

	return dump
}

// parsePlainTransportDump mirrors parsePlainTransportDumpResponse() of the
// Node.js PlainTransport module.
func parsePlainTransportDump(binary *fbsplaintransport.DumpResponseT) PlainTransportDump {
	dump := PlainTransportDump{
		BaseTransportDump: parseBaseTransportDump(binary.Base),
		RTCPMux:           binary.RtcpMux,
		Comedia:           binary.Comedia,
		RTCPTuple:         toTransportTuple(binary.RtcpTuple),
	}

	if tuple := toTransportTuple(binary.Tuple); tuple != nil {
		dump.Tuple = *tuple
	}

	if binary.SrtpParameters != nil {
		dump.SRTPParameters = toSrtpParameters(binary.SrtpParameters)
	}

	return dump
}

// parsePipeTransportDump mirrors parsePipeTransportDumpResponse() of the
// Node.js PipeTransport module.
func parsePipeTransportDump(binary *fbspipetransport.DumpResponseT) PipeTransportDump {
	dump := PipeTransportDump{
		BaseTransportDump: parseBaseTransportDump(binary.Base),
		RTX:               binary.Rtx,
	}

	if tuple := toTransportTuple(binary.Tuple); tuple != nil {
		dump.Tuple = *tuple
	}

	if binary.SrtpParameters != nil {
		dump.SRTPParameters = toSrtpParameters(binary.SrtpParameters)
	}

	return dump
}

// parseDirectTransportDump mirrors parseDirectTransportDumpResponse() of the
// Node.js DirectTransport module.
func parseDirectTransportDump(binary *fbsdirecttransport.DumpResponseT) DirectTransportDump {
	return DirectTransportDump{
		BaseTransportDump: parseBaseTransportDump(binary.Base),
	}
}

// toSrtpParameters converts a FBS SrtpParameters into SrtpParameters.
func toSrtpParameters(
	parameters *fbssrtpparameters.SrtpParametersT,
) *SrtpParameters {
	if parameters == nil {
		return nil
	}

	return &SrtpParameters{
		CryptoSuite: SrtpCryptoSuite(
			fbssrtpparameters.EnumNamesSrtpCryptoSuite[parameters.CryptoSuite],
		),
		KeyBase64: parameters.KeyBase64,
	}
}

// Ensure the Common package stays imported, since parseBaseTransportDump reads
// Common.Uint32String / Common.StringString tables.
var _ = common.Uint32StringT{}
