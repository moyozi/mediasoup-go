package mediasoup

import (
	"github.com/moyozi/mediasoup/internal/events"
)

type DirectTransportOptions struct {
	MaxSendMessageSize    *uint32
	MaxReceiveMessageSize *uint32
	AppData               AppData
}

type DirectTransportDump struct {
	BaseTransportDump
}

type DirectTransportStat struct {
	BaseTransportStats
	Type string
}

type DirectTransportEvents struct {
	TransportEvents
	RTCP *events.Event1[[]byte]
}

type DirectTransportObserver events.EventEmmiter[DirectTransportObserverEvents]

type DirectTransportObserverEvents struct {
	TransportObserverEvents
	// RTCP is a pointer like every other observer event field, so a listener
	// can tell "no payload" from an empty packet by checking the field.
	RTCP *events.Event1[[]byte]
}

// DirectTransport interface definition
type DirectTransport interface {
	events.EventEmmiter[DirectTransportEvents]
	Transport
	// Embeds all methods from Transport interface

	// Transport type
	// Override: always returns "direct"
	Type() string

	// Observer
	// Override: returns DirectTransportObserver
	Observer() DirectTransportObserver

	// Dump DirectTransport
	// Override
	Dump() (DirectTransportDump, error)

	// Get DirectTransport stats
	// Override
	GetStats() ([]any, error)

	// NO-OP method in DirectTransport
	// Override
	Connect() error

	// Send RTCP packet
	SendRtcp(rtcpPacket []byte)
}
