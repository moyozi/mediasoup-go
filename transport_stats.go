package mediasoup

import (
	"strings"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
)

// toTransportTuple converts a FBS Transport.Tuple into a TransportTuple.
func toTransportTuple(tuple *rtc.TransportTupleT) *TransportTuple {
	if tuple == nil {
		return nil
	}

	return &TransportTuple{
		LocalIP:      tuple.LocalAddress,
		LocalAddress: tuple.LocalAddress,
		LocalPort:    tuple.LocalPort,
		RemoteIP:     &tuple.RemoteIp,
		RemotePort:   tuple.RemotePort,
		Protocol: TransportProtocol(
			strings.ToLower(tuple.Protocol.String()),
		),
	}
}

// traceDirection converts a FBS TraceDirection into the "in"/"out" strings the
// Node.js implementation exposes.
//
// The value is taken as a byte because the schema declares a separate
// TraceDirection enum per namespace (Consumer, Producer, Transport) that all
// share the same numbering; every caller passes one of them.
func traceDirection(direction byte) string {
	if direction == byte(transporttypes.TraceDirectionDIRECTION_IN) {
		return "in"
	}

	return "out"
}
