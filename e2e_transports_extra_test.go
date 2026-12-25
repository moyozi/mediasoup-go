//go:build e2e

package mediasoup

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// TestE2EDirectTransportProducerSend exercises Producer.Send() on a
// DirectTransport, which pushes RTP into the worker over a channel
// notification and updates the producer stats.
func TestE2EDirectTransportProducerSend(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)
	direct := e2eDirectTransport(t, router)
	ssrc := uint32(0x01020304)
	payloadType := byte(111)

	var producer Producer
	var err error

	runWithTimeout(t, "direct.Produce()", func() {
		producer, err = direct.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusProducerParams(ssrc, payloadType),
		})
	})

	if err != nil {
		t.Fatalf("direct.Produce() error = %v", err)
	}

	e2eSendRTPPackets(producer, payloadType, ssrc, 5)

	stats := e2eWaitProducerPackets(t, producer, 5, 2*time.Second)
	if stats.Inbound.BytesReceived == 0 {
		t.Error("Producer.GetStats().BytesReceived = 0, want received bytes")
	}
}

// TestE2EPlainTransportRTPRoundTrip sends RTP into a PlainTransport in comedia
// mode, consumes it on a second PlainTransport with an explicit remote tuple
// and reads the forwarded RTP packet from a real UDP socket.
func TestE2EPlainTransportRTPRoundTrip(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	source := e2eComediaPlainTransport(t, router)
	ssrc := uint32(0x55667788)
	payloadType := byte(111)

	var producer Producer
	var err error

	runWithTimeout(t, "source.Produce()", func() {
		producer, err = source.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusProducerParams(ssrc, payloadType),
		})
	})

	if err != nil {
		t.Fatalf("source.Produce() error = %v", err)
	}

	// Open a real UDP socket that will receive the forwarded RTP.
	receiver, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatalf("ListenUDP(receiver) error = %v", err)
	}
	t.Cleanup(func() { _ = receiver.Close() })
	receiverPort := receiver.LocalAddr().(*net.UDPAddr).Port

	var dest PlainTransport

	runWithTimeout(t, "dest.CreatePlainTransport()", func() {
		dest, err = router.CreatePlainTransport(&PlainTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       "127.0.0.1",
				Port:     new(uint16(0)),
			},
			EnableBwe: new(false),
		})
	})

	if err != nil {
		t.Fatalf("dest.CreatePlainTransport() error = %v", err)
	}

	runWithTimeout(t, "dest.Connect(receiver)", func() {
		err = dest.Connect(&PlainTransportConnectParams{
			IP:   new("127.0.0.1"),
			Port: new(uint16(receiverPort)),
		})
	})

	if err != nil {
		t.Fatalf("dest.Connect() error = %v", err)
	}

	var consumer Consumer

	runWithTimeout(t, "dest.Consume()", func() {
		consumer, err = dest.Consume(&ConsumerOptions{
			ProducerID:      producer.ID(),
			RTPCapabilities: RtpCapabilities{Codecs: e2eOpusCodecs()},
			EnableRtx:       new(false),
		})
	})

	if err != nil {
		t.Fatalf("dest.Consume() error = %v", err)
	}

	if consumer.Paused() {
		runWithTimeout(t, "consumer.Resume()", func() {
			if err = consumer.Resume(); err != nil {
				t.Errorf("consumer.Resume() error = %v", err)
			}
		})
	}

	// Send RTP from a real UDP socket into the comedia PlainTransport.
	sender, err := net.DialUDP("udp4", nil, &net.UDPAddr{
		IP:   net.IPv4(127, 0, 0, 1),
		Port: int(source.Tuple().LocalPort),
	})
	if err != nil {
		t.Fatalf("DialUDP(sender) error = %v", err)
	}
	t.Cleanup(func() { _ = sender.Close() })

	marker := []byte("mediasoupgo-plain-rtp")
	for i := 0; i < 10; i++ {
		packet := e2eRTPPacket(payloadType, uint16(i+1), uint32(i)*960, ssrc, marker, i == 9)
		if _, err = sender.Write(packet); err != nil {
			t.Fatalf("sender.Write() error = %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}

	stats := e2eWaitProducerPackets(t, producer, 10, 2*time.Second)
	if stats.Inbound.BytesReceived == 0 {
		t.Error("source producer BytesReceived = 0, want bytes from UDP socket")
	}

	// Comedia must have learned the remote tuple.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		tuple := source.Tuple()
		if tuple.RemotePort != nil && *tuple.RemotePort != 0 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}
	if tuple := source.Tuple(); tuple.RemotePort == nil || *tuple.RemotePort == 0 {
		t.Errorf("comedia tuple did not learn remote port: %+v", tuple)
	}

	// Read forwarded RTP from the receiver socket and verify payload bytes.
	_ = receiver.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 2048)
	var forwarded []byte
	for {
		n, _, readErr := receiver.ReadFromUDP(buf)
		if readErr != nil {
			t.Fatalf("receiver.ReadFromUDP() error = %v", readErr)
		}
		forwarded = append([]byte(nil), buf[:n]...)
		if bytes.Contains(forwarded, marker) {
			break
		}
	}
	if len(forwarded) < 12 || forwarded[0]>>6 != 2 {
		t.Errorf("forwarded packet is not valid RTP: % x", forwarded)
	}
	if !bytes.Contains(forwarded, marker) {
		t.Errorf("forwarded packet payload = % x, want marker %q", forwarded, marker)
	}
}

// TestE2EPipeTransportSRTPBetweenWorkers connects two PipeTransports with SRTP
// enabled on different workers and checks media flows through the encrypted
// pipe.
func TestE2EPipeTransportSRTPBetweenWorkers(t *testing.T) {
	workerA := e2eWorker(t)
	workerB := e2eWorker(t)
	routerA := e2eRouter(t, workerA)
	routerB := e2eRouter(t, workerB)

	direct := e2eDirectTransport(t, routerA)
	ssrc := uint32(0x99aabbcc)
	payloadType := byte(111)

	var producer Producer
	var err error

	runWithTimeout(t, "source.Produce()", func() {
		producer, err = direct.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusProducerParams(ssrc, payloadType),
		})
	})

	if err != nil {
		t.Fatalf("source.Produce() error = %v", err)
	}

	opts := &PipeTransportOptions{
		ListenInfo: &TransportListenInfo{
			Protocol: UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		EnableSrtp: new(true),
	}
	var pipeA, pipeB PipeTransport

	runWithTimeout(t, "CreatePipeTransport(SRTP)", func() {
		pipeA, err = routerA.CreatePipeTransport(opts)
		if err != nil {
			t.Errorf("routerA.CreatePipeTransport() error = %v", err)
			return
		}
		pipeB, err = routerB.CreatePipeTransport(opts)
		if err != nil {
			t.Errorf("routerB.CreatePipeTransport() error = %v", err)
		}
	})

	if err != nil {
		t.Fatalf("CreatePipeTransport(SRTP) error = %v", err)
	}

	if pipeA.SRTPParameters() == nil || pipeB.SRTPParameters() == nil {
		t.Fatal("SRTPParameters() = nil, want generated SRTP keys")
	}

	runWithTimeout(t, "connect SRTP pipe transports", func() {
		if err = pipeA.Connect(PipeTransportConnectParams{
			IP:             pipeB.Tuple().LocalAddress,
			Port:           pipeB.Tuple().LocalPort,
			SRTPParameters: pipeB.SRTPParameters(),
		}); err != nil {
			t.Errorf("pipeA.Connect() error = %v", err)
			return
		}
		if err = pipeB.Connect(PipeTransportConnectParams{
			IP:             pipeA.Tuple().LocalAddress,
			Port:           pipeA.Tuple().LocalPort,
			SRTPParameters: pipeA.SRTPParameters(),
		}); err != nil {
			t.Errorf("pipeB.Connect() error = %v", err)
		}
	})

	if err != nil {
		t.Fatalf("SRTP pipe Connect() error = %v", err)
	}

	var pipeConsumer Consumer
	var pipeProducer Producer

	runWithTimeout(t, "pipeA.Consume()", func() {
		pipeConsumer, err = pipeA.Consume(&ConsumerOptions{ProducerID: producer.ID()})
	})

	if err != nil {
		t.Fatalf("pipeA.Consume() error = %v", err)
	}

	runWithTimeout(t, "pipeB.Produce()", func() {
		pipeProducer, err = pipeB.Produce(&ProducerOptions{
			Kind:          pipeConsumer.Kind(),
			RTPParameters: pipeConsumer.RTPParameters(),
			Paused:        new(pipeConsumer.ProducerPaused()),
		})
	})

	if err != nil {
		t.Fatalf("pipeB.Produce() error = %v", err)
	}

	e2eSendRTPPackets(producer, payloadType, ssrc, 10)

	stats := e2eWaitProducerPackets(t, pipeProducer, 10, 3*time.Second)
	if stats.Inbound.BytesReceived == 0 {
		t.Error("SRTP piped producer BytesReceived = 0, want received bytes")
	}
}
