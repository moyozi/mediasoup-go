package mediasoup

import "testing"

// Router.RtpCapabilities() must hand out a copy, as the Node.js
// `get rtpCapabilities()` does. The internals are an atomic.Pointer shared by
// every Transport of the Router, so returning the live pointer would let one
// caller change what the whole Router negotiates.
func TestRouterRtpCapabilitiesIsACopy(t *testing.T) {
	caps := RtpCapabilities{
		Codecs: []*RtpCodecCapability{{
			MimeType:             "video/VP8",
			Kind:                 VideoMediaKind,
			PreferredPayloadType: new(byte(100)),
			ClockRate:            90000,
			Parameters:           map[string]any{"profile-id": 0},
		}},
	}

	r, err := NewRouter("r1", &caps, okChannel(t), RouterAppData{})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	got := r.RtpCapabilities()
	if got == nil || len(got.Codecs) != 1 {
		t.Fatalf("RtpCapabilities() = %+v, want one codec", got)
	}

	// A caller that normalizes the capabilities in place.
	*got.Codecs[0].PreferredPayloadType = 8
	got.Codecs[0].Parameters["profile-id"] = 42

	again := r.RtpCapabilities()
	if *again.Codecs[0].PreferredPayloadType != 100 {
		t.Errorf("router capabilities preferredPayloadType = %d, want 100 "+
			"(the getter leaked the internal pointer)",
			*again.Codecs[0].PreferredPayloadType)
	}
	if again.Codecs[0].Parameters["profile-id"] != 0 {
		t.Errorf("router capabilities profile-id = %v, want 0 "+
			"(the getter leaked the internal map)",
			again.Codecs[0].Parameters["profile-id"])
	}
}

// Producer.RTPParameters() and ConsumableRTPParameters() must hand out copies
// too, so a caller cannot corrupt what the next consume() negotiates. The
// Node.js getters do the same with utils.clone().
func TestProducerRtpParametersAreCopies(t *testing.T) {
	params := RtpParameters{
		Codecs: []*RtpCodecParameters{{
			MimeType:    "audio/opus",
			PayloadType: 111,
			ClockRate:   48000,
			Parameters:  map[string]any{"minptime": 10},
		}},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
	}

	p := NewProducer(
		ProducerInternal{
			TransportInternal: TransportInternal{transportId: "t1"},
			producerId:        "p1",
		},
		&ProducerData{
			kind:                    AudioMediaKind,
			typ:                     SimpleProducerType,
			rtpParameters:           params,
			consumableRtpParameters: CloneRtpParameters(params),
		},
		lifecycleChannel(),
		ProducerAppData{},
		false,
	)

	// A caller that edits what it got back.
	got := p.RTPParameters()
	got.Codecs[0].PayloadType = 8
	got.Codecs[0].Parameters["minptime"] = 99
	got.Encodings[0] = nil

	again := p.RTPParameters()
	if again.Codecs[0].PayloadType != 111 {
		t.Errorf("producer codec payloadType = %d, want 111 "+
			"(the getter leaked the internal codec)", again.Codecs[0].PayloadType)
	}
	if again.Codecs[0].Parameters["minptime"] != 10 {
		t.Errorf("producer minptime = %v, want 10 "+
			"(the getter leaked the internal map)", again.Codecs[0].Parameters["minptime"])
	}
	if again.Encodings[0] == nil {
		t.Error("producer encoding 0 became nil " +
			"(the getter leaked the internal slice)")
	}

	consumable := p.ConsumableRTPParameters()
	consumable.Encodings[0] = nil
	consumable.Codecs[0].PayloadType = 8

	againConsumable := p.ConsumableRTPParameters()
	if againConsumable.Encodings[0] == nil {
		t.Error("consumable encoding 0 became nil " +
			"(the getter leaked the internal slice)")
	}
	if againConsumable.Codecs[0].PayloadType != 111 {
		t.Errorf("consumable codec payloadType = %d, want 111 "+
			"(the getter leaked the internal codec)",
			againConsumable.Codecs[0].PayloadType)
	}
}

// The remaining getters that expose internal slices must also return copies.
// The Node.js getters all use utils.clone() for exactly this reason.
func TestGetterSlicesAreCopies(t *testing.T) {
	t.Run("Producer.Score", func(t *testing.T) {
		p := NewProducer(
			ProducerInternal{TransportInternal: TransportInternal{transportId: "t1"}, producerId: "p1"},
			&ProducerData{kind: VideoMediaKind, typ: SimpleProducerType},
			lifecycleChannel(), ProducerAppData{}, false,
		).(*producerImpl)

		p.score = []*ProducerScore{{EncodingIdx: 0, SSRC: 1111, RID: new("r0"), Score: 10}}

		got := p.Score()
		got[0].Score = 99
		*got[0].RID = "r9"

		again := p.Score()
		if again[0].Score != 10 {
			t.Errorf("score = %d, want 10 (the getter leaked the internal element)",
				again[0].Score)
		}
		if *again[0].RID != "r0" {
			t.Errorf("rid = %q, want r0 (the getter leaked the internal pointer)",
				*again[0].RID)
		}
	})

	t.Run("WebRtcTransport.IceCandidates", func(t *testing.T) {
		dt := &webRtcTransportImpl{data: &WebRtcTransportData{}}
		dt.dataMu.Lock()
		dt.data.iceCandidates = []*IceCandidate{{IP: "1.2.3.4", Priority: 1}}
		dt.dataMu.Unlock()

		got := dt.IceCandidates()
		got[0].IP = "9.9.9.9"
		got[0].Priority = 99

		again := dt.IceCandidates()
		if again[0].IP != "1.2.3.4" {
			t.Errorf("ice candidate IP = %q, want 1.2.3.4 "+
				"(the getter leaked the internal element)", again[0].IP)
		}
		if again[0].Priority != 1 {
			t.Errorf("ice candidate priority = %d, want 1", again[0].Priority)
		}
	})

	t.Run("WebRtcTransport.DtlsParameters", func(t *testing.T) {
		dt := &webRtcTransportImpl{data: &WebRtcTransportData{}}
		dt.dataMu.Lock()
		dt.data.dtlsParameters = DtlsParameters{
			Role:         new(ClientDtlsRole),
			Fingerprints: []DtlsFingerprint{{Algorithm: SHA256FingerprintAlgorithm, Value: "aa"}},
		}
		dt.dataMu.Unlock()

		got := dt.DtlsParameters()
		got.Fingerprints[0].Value = "bb"
		*got.Role = ServerDtlsRole

		again := dt.DtlsParameters()
		if again.Fingerprints[0].Value != "aa" {
			t.Errorf("fingerprint = %q, want aa "+
				"(the getter leaked the internal slice)", again.Fingerprints[0].Value)
		}
		if *again.Role != ClientDtlsRole {
			t.Errorf("role = %q, want client (the getter leaked the internal pointer)", *again.Role)
		}
	})
}
