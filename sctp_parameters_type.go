package mediasoupgo

type SctpCapabilities struct {
	NumStreams NumSctpStreams `json:"numStreams"`
}

type NumSctpStreams struct {
	OS  uint16 `json:"OS"`
	MIS uint16 `json:"MIS"`
}

type SctpParameters struct {
	Port                        uint16 `json:"port"`
	MaxSendMessageSize          uint32 `json:"maxSendMessageSize"`
	MaxReceiveMessageSize       uint32 `json:"maxReceiveMessageSize"`
	SendBufferSize              uint32 `json:"sendBufferSize"`
	PerStreamSendQueueLimit     uint32 `json:"perStreamSendQueueLimit"`
	MaxReceiverWindowBufferSize uint32 `json:"maxReceiverWindowBufferSize"`
	IsDataChannel               bool   `json:"isDataChannel"`
}

type SctpNegotiatedCapabilities struct {
	NegotiatedMaxOutboundStreams uint16
	NegotiatedMaxInboundStreams  uint16
}

type SctpStreamParameters struct {
	StreamID          uint16  `json:"streamId"`
	Ordered           *bool   `json:"ordered,omitempty"`
	MaxPacketLifeTime *uint16 `json:"maxPacketLifeTime,omitempty"`
	MaxRetransmits    *uint16 `json:"maxRetransmits,omitempty"`
}
