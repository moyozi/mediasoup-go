package mediasoup

// BitrateByLayer maps a layer name (for example "s0t0") to its bitrate in bits
// per second, as reported by the inbound-rtp stats of a simulcast or SVC
// stream.
type BitrateByLayer map[string]float64
