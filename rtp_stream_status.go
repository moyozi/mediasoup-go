package mediasoupgo

type RtpStreamRecvStats struct {
	BaseRtpStreamStats
	Type           string
	PacketCount    uint64
	ByteCount      uint64
	Bitrate        uint64
	BitrateByLayer BitrateByLayer
}

type RtpStreamSendStats struct {
	BaseRtpStreamStats
	Type        string
	PacketCount uint64
	ByteCount   uint64
	Bitrate     uint64
}

type BaseRtpStreamStats struct {
	Timestamp            uint64
	Ssrc                 uint32
	RtxSsrc              *uint32
	Rid                  *string
	Kind                 string
	MimeType             string
	PacketsLost          int32
	FractionLost         byte
	Jitter               uint32
	PacketsDiscarded     uint64
	PacketsRetransmitted uint64
	PacketsRepaired      uint64
	NackCount            uint64
	NackPacketCount      uint64
	PliCount             uint64
	FirCount             uint64
	RoundTripTime        *float64
	RtxPacketsDiscarded  uint64
	Score                byte
}

type BitrateByLayer map[string]float64
