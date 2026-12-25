//go:build e2e

package mediasoup

import (
	"encoding/binary"
	"net"
	"testing"
	"time"
)

func e2eOpusProducerParams(ssrc uint32, payloadType byte) RtpParameters {
	return RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "audio/opus",
				PayloadType: payloadType,
				ClockRate:   48000,
				Channels:    new(byte(2)),
				Parameters: map[string]any{
					"minptime":     10,
					"useinbandfec": 1,
				},
			},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: &ssrc}},
	}
}

func e2eVP8ProducerParams(ssrc uint32, payloadType byte) RtpParameters {
	return RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "video/VP8",
				PayloadType: payloadType,
				ClockRate:   90000,
			},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: &ssrc}},
	}
}

// e2eRTPPacket builds a minimal RTP version 2 packet without CSRC or extension.
func e2eRTPPacket(payloadType byte, seq uint16, timestamp uint32, ssrc uint32, payload []byte, marker bool) []byte {
	packet := make([]byte, 12+len(payload))
	packet[0] = 0x80
	packet[1] = payloadType & 0x7f
	if marker {
		packet[1] |= 0x80
	}
	binary.BigEndian.PutUint16(packet[2:4], seq)
	binary.BigEndian.PutUint32(packet[4:8], timestamp)
	binary.BigEndian.PutUint32(packet[8:12], ssrc)
	copy(packet[12:], payload)
	return packet
}

func e2eSendRTPPackets(p Producer, payloadType byte, ssrc uint32, count int) {
	for i := 0; i < count; i++ {
		payload := []byte{0xf8, 0xff, 0xfe, byte(i), 0xaa, 0xbb, 0xcc, 0xdd}
		pkt := e2eRTPPacket(
			payloadType,
			uint16(i+1),
			uint32(i)*960,
			ssrc,
			payload,
			i == count-1,
		)
		p.Send(pkt)
		time.Sleep(10 * time.Millisecond)
	}
}

// e2eFirstStat returns the first stat of type T in a getStats() result.
//
// Since mediasoup 3.40 getStats() returns a list of tagged stats objects whose
// members and order depend on the worker, so callers look them up by concrete
// type instead of assuming an index.
func e2eFirstStat[T any](stats []any) (T, bool) {
	var zero T
	for _, stat := range stats {
		if typed, ok := stat.(T); ok {
			return typed, true
		}
	}
	return zero, false
}

type e2eProducerMediaStats struct {
	Inbound InboundRtpStats
	Codec   CodecStats
}

func e2eWaitProducerPackets(t *testing.T, p Producer, minPackets int, timeout time.Duration) e2eProducerMediaStats {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var last []any

	for time.Now().Before(deadline) {
		stats, err := p.GetStats()
		if err != nil {
			t.Fatalf("producer.GetStats() error = %v", err)
		}
		last = stats

		if inbound, ok := e2eFirstStat[InboundRtpStats](stats); ok &&
			int(inbound.PacketsReceived) >= minPackets {
			codec, ok := e2eFirstStat[CodecStats](stats)
			if !ok {
				t.Fatalf("producer.GetStats() = %+v, want a CodecStats", stats)
			}
			return e2eProducerMediaStats{Inbound: inbound, Codec: codec}
		}
		time.Sleep(50 * time.Millisecond)
	}

	t.Fatalf("producer stats never reached %d packets: %+v", minPackets, last)
	return e2eProducerMediaStats{}
}

func e2eFreeUDPPort(t *testing.T) uint16 {
	t.Helper()

	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP() error = %v", err)
	}
	port := uint16(conn.LocalAddr().(*net.UDPAddr).Port)
	_ = conn.Close()

	return port
}

func e2eComediaPlainTransport(t *testing.T, router Router) PlainTransport {
	t.Helper()

	var transport PlainTransport
	var err error

	runWithTimeout(t, "CreatePlainTransport(comedia)", func() {
		transport, err = router.CreatePlainTransport(&PlainTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
			Comedia:   new(true),
			EnableBwe: new(false),
		})
	})

	if err != nil {
		t.Fatalf("CreatePlainTransport(comedia) error = %v", err)
	}

	return transport
}

func e2eRouterWithCodecs(t *testing.T, w Worker, codecs ...*RtpCodecCapability) Router {
	t.Helper()

	var router Router
	var err error

	runWithTimeout(t, "CreateRouter(custom codecs)", func() {
		router, err = w.CreateRouter(&RouterOption{MediaCodecs: codecs})
	})

	if err != nil {
		t.Fatalf("CreateRouter(custom codecs) error = %v", err)
	}

	return router
}
