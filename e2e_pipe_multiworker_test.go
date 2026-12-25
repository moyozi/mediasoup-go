//go:build e2e

package mediasoup

import (
	"testing"
	"time"
)

// TestE2EPipeProducerDifferentWorkersSameHost pipes a live Producer from a
// Router on one worker process to a Router on a second worker process on the
// same host and verifies RTP packets reach the piped Producer.
func TestE2EPipeProducerDifferentWorkersSameHost(t *testing.T) {
	workerA := e2eWorker(t)
	workerB := e2eWorker(t)
	routerA := e2eRouter(t, workerA)
	routerB := e2eRouter(t, workerB)

	direct := e2eDirectTransport(t, routerA)
	ssrc := uint32(0x12345678)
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

	producerID := producer.ID()
	var result PipeToRouterResult

	runWithTimeout(t, "routerA.PipeToRouter(workerB)", func() {
		result, err = routerA.PipeToRouter(&PipeToRouterOptions{
			ProducerID: &producerID,
			Router:     routerB,
			// ids are scoped per worker, so keeping the id across two workers
			// must work even though same-worker piping requires KeepID=false.
			KeepID: new(true),
		})
	})

	if err != nil {
		t.Fatalf("PipeToRouter() across workers error = %v", err)
	}

	if result.PipeConsumer == nil || result.PipeProducer == nil {
		t.Fatal("PipeToRouter() returned nil PipeConsumer or PipeProducer")
	}

	if result.PipeProducer.ID() != producerID {
		t.Errorf("PipeProducer.ID() = %q, want %q", result.PipeProducer.ID(), producerID)
	}

	if result.PipeProducer.Kind() != AudioMediaKind {
		t.Errorf("PipeProducer.Kind() = %q, want %q", result.PipeProducer.Kind(), AudioMediaKind)
	}

	e2eSendRTPPackets(producer, payloadType, ssrc, 20)

	stats := e2eWaitProducerPackets(t, result.PipeProducer, 20, 3*time.Second)
	if stats.Codec.MimeType != "audio/opus" {
		t.Errorf("piped producer MimeType = %q, want audio/opus", stats.Codec.MimeType)
	}

	if stats.Inbound.BytesReceived == 0 {
		t.Error("piped producer BytesReceived = 0, want received bytes")
	}

	// The destination router must also be able to consume the piped Producer.
	transport := e2eWebRtcTransport(t, routerB)
	var consumer Consumer

	runWithTimeout(t, "routerB.Consume(piped producer)", func() {
		consumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      result.PipeProducer.ID(),
			RTPCapabilities: RtpCapabilities{Codecs: e2eOpusCodecs()},
			Paused:          new(true),
		})
	})

	if err != nil {
		t.Fatalf("Consume(piped producer) error = %v", err)
	}

	if consumer.Kind() != AudioMediaKind {
		t.Errorf("Consumer.Kind() = %q, want %q", consumer.Kind(), AudioMediaKind)
	}
}

// TestE2EPipeProducerDifferentWorkerAddresses pipes a Producer between two
// worker processes whose PipeTransports listen on different host addresses
// (127.0.0.1 and 127.0.0.2) and verifies RTP still flows across the pipe.
// The same manual PipeTransport flow applies when the second worker runs on a
// remote host reachable over UDP.
func TestE2EPipeProducerDifferentWorkerAddresses(t *testing.T) {
	workerA := e2eWorker(t)
	workerB := e2eWorker(t)
	routerA := e2eRouter(t, workerA)
	routerB := e2eRouter(t, workerB)

	direct := e2eDirectTransport(t, routerA)
	ssrc := uint32(0x11223344)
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

	var pipeA, pipeB PipeTransport

	runWithTimeout(t, "CreatePipeTransport(127.0.0.1)", func() {
		pipeA, err = routerA.CreatePipeTransport(&PipeTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol:         UDPTransportProtocol,
				IP:               "127.0.0.1",
				AnnouncedAddress: new("127.0.0.1"),
				Port:             new(uint16(0)),
			},
		})
	})

	if err != nil {
		t.Fatalf("CreatePipeTransport(127.0.0.1) error = %v", err)
	}

	runWithTimeout(t, "CreatePipeTransport(127.0.0.2)", func() {
		pipeB, err = routerB.CreatePipeTransport(&PipeTransportOptions{
			ListenInfo: &TransportListenInfo{
				Protocol:         UDPTransportProtocol,
				IP:               "127.0.0.2",
				AnnouncedAddress: new("127.0.0.2"),
				Port:             new(uint16(0)),
			},
		})
	})

	if err != nil {
		t.Skipf("cannot bind alternate loopback host address 127.0.0.2: %v", err)
	}

	if pipeA.Tuple().LocalAddress != "127.0.0.1" {
		t.Errorf("pipeA local address = %q, want 127.0.0.1", pipeA.Tuple().LocalAddress)
	}

	if pipeB.Tuple().LocalAddress != "127.0.0.2" {
		t.Errorf("pipeB local address = %q, want 127.0.0.2", pipeB.Tuple().LocalAddress)
	}

	runWithTimeout(t, "connect pipe transports across host addresses", func() {
		if err = pipeA.Connect(PipeTransportConnectParams{
			IP:   pipeB.Tuple().LocalAddress,
			Port: pipeB.Tuple().LocalPort,
		}); err != nil {
			t.Errorf("pipeA.Connect() error = %v", err)
			return
		}
		if err = pipeB.Connect(PipeTransportConnectParams{
			IP:   pipeA.Tuple().LocalAddress,
			Port: pipeA.Tuple().LocalPort,
		}); err != nil {
			t.Errorf("pipeB.Connect() error = %v", err)
		}
	})

	if err != nil {
		t.Fatalf("failed to connect cross-address pipe transports: %v", err)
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
	if stats.Codec.MimeType != "audio/opus" || stats.Inbound.BytesReceived == 0 {
		t.Errorf("cross-address piped producer stats = %+v, want received opus media", stats)
	}
}
