//go:build e2e

package mediasoupgo

import (
	"strings"
	"testing"
)

type e2eCodecCase struct {
	name     string
	kind     MediaKind
	mimeType string
	clock    uint32
	channels *byte
	params   map[string]any
}

// TestE2ECodecMatrixProduceConsume creates a router for each codec, produces a
// stream with matching RTP parameters and consumes it with a client capability
// set derived from the generated router capabilities.
func TestE2ECodecMatrixProduceConsume(t *testing.T) {
	cases := []e2eCodecCase{
		{
			name: "audio/opus", kind: AudioMediaKind, mimeType: "audio/opus",
			clock: 48000, channels: new(byte(2)),
			params: map[string]any{"minptime": 10, "useinbandfec": 1},
		},
		{
			name: "audio/PCMU", kind: AudioMediaKind, mimeType: "audio/PCMU",
			clock: 8000, channels: new(byte(1)),
		},
		{
			name: "audio/PCMA", kind: AudioMediaKind, mimeType: "audio/PCMA",
			clock: 8000, channels: new(byte(1)),
		},
		{
			name: "audio/G722", kind: AudioMediaKind, mimeType: "audio/G722",
			clock: 8000, channels: new(byte(1)),
		},
		{
			name: "audio/ISAC", kind: AudioMediaKind, mimeType: "audio/ISAC",
			clock: 32000, channels: new(byte(1)),
		},
		{
			name: "audio/iLBC", kind: AudioMediaKind, mimeType: "audio/iLBC",
			clock: 8000, channels: new(byte(1)),
		},
		{
			name: "audio/multiopus", kind: AudioMediaKind, mimeType: "audio/multiopus",
			clock: 48000, channels: new(byte(4)),
			params: map[string]any{
				"channel_mapping": "0,1,2,3",
				"num_streams":     2,
				"coupled_streams": 2,
			},
		},
		{
			name: "video/VP8", kind: VideoMediaKind, mimeType: "video/VP8",
			clock: 90000,
		},
		{
			name: "video/VP9", kind: VideoMediaKind, mimeType: "video/VP9",
			clock: 90000, params: map[string]any{"profile-id": 0},
		},
		{
			name: "video/H264", kind: VideoMediaKind, mimeType: "video/H264",
			clock: 90000,
			params: map[string]any{
				"packetization-mode":      1,
				"profile-level-id":        "42e01f",
				"level-asymmetry-allowed": 1,
			},
		},
	}

	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			w := e2eWorker(t)
			mediaCodec := &RtpCodecCapability{
				Kind:       tc.kind,
				MimeType:   tc.mimeType,
				ClockRate:  tc.clock,
				Channels:   tc.channels,
				Parameters: tc.params,
			}
			router := e2eRouterWithCodecs(t, w, mediaCodec)
			routerCaps := router.RtpCapabilities()

			var matched *RtpCodecCapability
			for _, codec := range routerCaps.Codecs {
				if strings.EqualFold(codec.MimeType, tc.mimeType) && codec.ClockRate == tc.clock {
					matched = codec
					break
				}
			}
			if matched == nil || matched.PreferredPayloadType == nil {
				t.Fatalf("router capabilities do not contain %s", tc.mimeType)
			}

			payloadType := *matched.PreferredPayloadType
			if payloadType == 0 {
				payloadType = 100
			}
			ssrc := uint32(0x1000 + len(tc.name))
			params := RtpParameters{
				MID: new("0"),
				Codecs: []*RtpCodecParameters{
					{
						MimeType:    tc.mimeType,
						PayloadType: payloadType,
						ClockRate:   tc.clock,
						Channels:    tc.channels,
						Parameters:  tc.params,
					},
				},
				Encodings: []*RtpEncodingParameters{{SSRC: &ssrc}},
			}

			transport := e2eWebRtcTransport(t, router)
			var producer Producer
			var err error

			runWithTimeout(t, "Produce("+tc.name+")", func() {
				producer, err = transport.Produce(&ProducerOptions{
					Kind:          tc.kind,
					RTPParameters: params,
				})
			})

			if err != nil {
				t.Fatalf("Produce(%s) error = %v", tc.name, err)
			}

			if !strings.EqualFold(string(producer.Kind()), string(tc.kind)) {
				t.Errorf("Producer.Kind() = %q, want %q", producer.Kind(), tc.kind)
			}

			if producer.Type() != SimpleProducerType {
				t.Errorf("Producer.Type() = %q, want %q", producer.Type(), SimpleProducerType)
			}

			var consumer Consumer

			runWithTimeout(t, "Consume("+tc.name+")", func() {
				consumer, err = transport.Consume(&ConsumerOptions{
					ProducerID:      producer.ID(),
					RTPCapabilities: *routerCaps,
					EnableRtx:       new(false),
				})
			})

			if err != nil {
				t.Fatalf("Consume(%s) error = %v", tc.name, err)
			}

			if !strings.EqualFold(string(consumer.Kind()), string(tc.kind)) {
				t.Errorf("Consumer.Kind() = %q, want %q", consumer.Kind(), tc.kind)
			}

			encoded := false
			for _, codec := range consumer.RTPParameters().Codecs {
				if strings.EqualFold(codec.MimeType, tc.mimeType) {
					encoded = true
					break
				}
			}
			if !encoded {
				t.Errorf("consumer RTP parameters do not contain %s: %+v", tc.mimeType, consumer.RTPParameters().Codecs)
			}
		})
	}
}

// TestE2ESimulcastAndSVCProducerConsumers verifies that the worker detects
// simulcast / SVC producer types from RTP parameters and builds matching
// consumers.
func TestE2ESimulcastAndSVCProducerConsumers(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouterWithCodecs(
		t,
		w,
		&RtpCodecCapability{
			Kind: AudioMediaKind, MimeType: "audio/opus",
			ClockRate: 48000, Channels: new(byte(2)),
		},
		&RtpCodecCapability{Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000},
		&RtpCodecCapability{
			Kind: VideoMediaKind, MimeType: "video/VP9",
			ClockRate: 90000, Parameters: map[string]any{"profile-id": 0},
		},
	)
	routerCaps := router.RtpCapabilities()
	transport := e2eWebRtcTransport(t, router)

	// VP8 simulcast: 3 encodings with RIDs.
	simSSRCs := []uint32{0x22000001, 0x22000002, 0x22000003}
	rids := []string{"r0", "r1", "r2"}
	encodings := make([]*RtpEncodingParameters, 0, len(simSSRCs))
	for i := range simSSRCs {
		ssrc := simSSRCs[i]
		rid := rids[i]
		encodings = append(encodings, &RtpEncodingParameters{
			SSRC:            &ssrc,
			RID:             &rid,
			ScalabilityMode: new("L1T3"),
		})
	}
	simParams := RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 96, ClockRate: 90000},
		},
		Encodings: encodings,
	}

	var simulcastProducer Producer
	var err error

	runWithTimeout(t, "Produce(simulcast)", func() {
		simulcastProducer, err = transport.Produce(&ProducerOptions{
			Kind:          VideoMediaKind,
			RTPParameters: simParams,
		})
	})

	if err != nil {
		t.Fatalf("Produce(simulcast) error = %v", err)
	}

	if simulcastProducer.Type() != SimulcastProducerType {
		t.Errorf("simulcast Producer.Type() = %q, want %q", simulcastProducer.Type(), SimulcastProducerType)
	}

	var simulcastConsumer Consumer

	runWithTimeout(t, "Consume(simulcast)", func() {
		simulcastConsumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      simulcastProducer.ID(),
			RTPCapabilities: *routerCaps,
			EnableRtx:       new(false),
		})
	})

	if err != nil {
		t.Fatalf("Consume(simulcast) error = %v", err)
	}

	if simulcastConsumer.Type() != SimulcastConsumerType {
		t.Errorf("simulcast Consumer.Type() = %q, want %q", simulcastConsumer.Type(), SimulcastConsumerType)
	}

	// VP9 SVC: one encoding with L3T3 scalabilityMode.
	svcSSRC := uint32(0x33000001)
	svcParams := RtpParameters{
		MID: new("1"),
		Codecs: []*RtpCodecParameters{
			{
				MimeType: "video/VP9", PayloadType: 98, ClockRate: 90000,
				Parameters: map[string]any{"profile-id": 0},
			},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: &svcSSRC, ScalabilityMode: new("L3T3")},
		},
	}

	var svcProducer Producer

	runWithTimeout(t, "Produce(svc)", func() {
		svcProducer, err = transport.Produce(&ProducerOptions{
			Kind:          VideoMediaKind,
			RTPParameters: svcParams,
		})
	})

	if err != nil {
		t.Fatalf("Produce(svc) error = %v", err)
	}

	if svcProducer.Type() != SvcProducerType {
		t.Errorf("SVC Producer.Type() = %q, want %q", svcProducer.Type(), SvcProducerType)
	}

	var svcConsumer Consumer

	runWithTimeout(t, "Consume(svc)", func() {
		svcConsumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      svcProducer.ID(),
			RTPCapabilities: *routerCaps,
			EnableRtx:       new(false),
		})
	})

	if err != nil {
		t.Fatalf("Consume(svc) error = %v", err)
	}

	if svcConsumer.Type() != SvcConsumerType {
		t.Errorf("SVC Consumer.Type() = %q, want %q", svcConsumer.Type(), SvcConsumerType)
	}

	runWithTimeout(t, "svcConsumer.SetPreferredLayers()", func() {
		if err := svcConsumer.SetPreferredLayers(ConsumerLayers{
			SpatialLayer:  1,
			TemporalLayer: new(byte(1)),
		}); err != nil {
			t.Errorf("SetPreferredLayers() error = %v", err)
		}
	})
}

// TestE2EVP8RTXProduceConsume verifies RTX codec negotiation end to end.
func TestE2EVP8RTXProduceConsume(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouterWithCodecs(t, w, &RtpCodecCapability{
		Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000,
	})
	transport := e2eWebRtcTransport(t, router)
	routerCaps := router.RtpCapabilities()

	ssrc := uint32(0x44000001)
	rtxSSRC := uint32(0x44000002)
	params := RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 96, ClockRate: 90000},
			{
				MimeType: "video/rtx", PayloadType: 97, ClockRate: 90000,
				Parameters: map[string]any{"apt": float64(96)},
			},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: &ssrc, RTX: &RTX{SSRC: rtxSSRC}},
		},
	}

	var producer Producer
	var err error

	runWithTimeout(t, "Produce(VP8+RTX)", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          VideoMediaKind,
			RTPParameters: params,
		})
	})

	if err != nil {
		t.Fatalf("Produce(VP8+RTX) error = %v", err)
	}

	var consumer Consumer

	runWithTimeout(t, "Consume(VP8+RTX)", func() {
		consumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      producer.ID(),
			RTPCapabilities: *routerCaps,
			EnableRtx:       new(true),
		})
	})

	if err != nil {
		t.Fatalf("Consume(VP8+RTX) error = %v", err)
	}

	rtx := false
	for _, codec := range consumer.RTPParameters().Codecs {
		if codec.MimeType == "video/rtx" {
			rtx = true
			break
		}
	}
	if !rtx {
		t.Errorf("consumer RTP parameters missing video/rtx: %+v", consumer.RTPParameters().Codecs)
	}
}
