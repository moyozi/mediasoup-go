package mediasoup

import (
	"github.com/moyozi/mediasoup/internal/events"
)

// TransportType and other types remain unchanged
type TransportType string

const (
	WebRTCTransportType TransportType = "webrtc"
	PlainTransportType  TransportType = "plain"
	PipeTransportType   TransportType = "pipe"
	DirectTransportType TransportType = "direct"
)

type TransportListenInfo struct {
	Protocol               TransportProtocol
	IP                     string
	AnnouncedIP            *string
	AnnouncedAddress       *string
	ExposeInternalIP       *bool
	Port                   *uint16
	PortRange              *TransportPortRange
	Flags                  *TransportSocketFlags
	SendBufferSize         *uint32
	RecvBufferSize         *uint32
	TCPValidationTimeoutMs *uint32
}

type TransportListenIp struct {
	IP          string
	AnnouncedIP *string
}

type TransportProtocol string

const (
	UDPTransportProtocol TransportProtocol = "udp"
	TCPTransportProtocol TransportProtocol = "tcp"
)

type TransportPortRange struct {
	Min uint16
	Max uint16
}

type TransportSocketFlags struct {
	IPV6Only     bool
	UDPReusePort bool
}

type TransportTuple struct {
	LocalIP      string
	LocalAddress string
	LocalPort    uint16
	RemoteIP     *string
	RemotePort   *uint16
	Protocol     TransportProtocol
}

type SctpState string

const (
	NewSctpState        SctpState = "new"
	ConnectingSctpState SctpState = "connecting"
	ConnectedSctpState  SctpState = "connected"
	FailedSctpState     SctpState = "failed"
	ClosedSctpState     SctpState = "closed"
)

// SctpZeroChecksum indicates whether SCTP packets are sent with zero checksum.
type SctpZeroChecksum string

const (
	SctpOverDtlsZeroChecksum   SctpZeroChecksum = "sctp-over-dtls"
	TrustedNetworkZeroChecksum SctpZeroChecksum = "trusted-network"
	NoneZeroChecksum           SctpZeroChecksum = "none"
)

type RtpListenerDump struct {
	SSRCTable []struct {
		Key   int
		Value string
	}
	MIDTable []struct {
		Key   int
		Value string
	}
	RIDTable []struct {
		Key   int
		Value string
	}
}

type SctpListenerDump struct {
	StreamIDTable []struct {
		Key   int
		Value string
	}
}

type RecvRtpHeaderExtensions struct {
	MID               *int
	RID               *int
	RRID              *int
	AbsSendTime       *int
	TransportWideCc01 *int
}

type BaseTransportDump struct {
	ID                string
	ProducerIDs       []string
	ConsumerIDs       []string
	MapSSRCConsumerID []struct {
		Key   int
		Value string
	}
	MapRTXSSRCConsumerID []struct {
		Key   int
		Value string
	}
	RecvRTPHeaderExtensions    RecvRtpHeaderExtensions
	RTPListener                RtpListenerDump
	MaxSendMessageSize         uint32
	MaxReceiveMessageSize      uint32
	DataProducerIDs            []string
	DataConsumerIDs            []string
	SCTPParameters             *SctpParameters
	SCTPState                  *SctpState
	SCTPListener               *SctpListenerDump
	SCTPNegotiatedCapabilities *SctpNegotiatedCapabilities
	TraceEventTypes            []string
}

type BaseTransportStats struct {
	TransportID              string
	Timestamp                uint64
	SCTPState                *SctpState
	BytesReceived            uint64
	RecvBitrate              uint64
	BytesSent                uint64
	SendBitrate              uint64
	RTPBytesReceived         uint64
	RTPRecvBitrate           uint64
	RTPBytesSent             uint64
	RTPSendBitrate           uint64
	RTXBytesReceived         uint64
	RTXRecvBitrate           uint64
	RTXBytesSent             uint64
	RTXSendBitrate           uint64
	ProbationBytesSent       uint64
	ProbationSendBitrate     uint64
	AvailableOutgoingBitrate *uint64
	AvailableIncomingBitrate *uint64
	MaxIncomingBitrate       *uint64
	MaxOutgoingBitrate       *uint64
	MinOutgoingBitrate       *uint64
	RoundTripTime            *float64
}

type TransportTraceEventType string

const (
	ProbationTransportTraceEventType TransportTraceEventType = "probation"
	BWETransportTraceEventType       TransportTraceEventType = "bwe"
)

type TransportTraceEventData struct {
	Type      TransportTraceEventType
	Timestamp uint64
	Direction string
	Info      any
}

// Supporting types (these would need to be defined based on your specific needs)
type (
	TransportAppData AppData

	TransportObserver events.EventEmmiter[TransportObserverEvents]

	TransportObserverEvents struct {
		Close           struct{}
		Newproducer     *events.Event1[Producer]
		Newconsumer     *events.Event1[Consumer]
		Newdataproducer *events.Event1[DataProducer]
		Newdataconsumer *events.Event1[DataConsumer]
		Trace           *events.Event1[TransportTraceEventData]
	}
	TransportEvents struct {
		Routerclose       struct{}
		Listrnserverclose struct{}
		Trace             *events.Event1[TransportTraceEventData]
		Close             struct{}

		Newproducer       *events.Event1[Producer]
		Producerclose     *events.Event1[Producer]
		Newdataproducer   *events.Event1[DataProducer]
		Dataproducerclose *events.Event1[DataProducer]
		Listenserverclose struct{}
	}
)

type Transport interface {
	ID() string
	Closed() bool
	AppData() TransportAppData
	SetAppData(appData TransportAppData)
	Close()
	RouterClosed()
	ListenServerClosed()
	SetMaxIncomingBitrate(bitrate int) error
	SetMaxOutgoingBitrate(bitrate int) error
	SetMinOutgoingBitrate(bitrate int) error
	Produce(options *ProducerOptions) (Producer, error)
	Consume(options *ConsumerOptions) (Consumer, error)
	ProduceData(options *DataProducerOptions) (DataProducer, error)
	ConsumeData(options *DataConsumerOptions) (DataConsumer, error)
	EnableTraceEvent(types []TransportTraceEventType) error
}
