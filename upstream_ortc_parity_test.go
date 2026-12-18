package mediasoup

import (
	"testing"
)

// 本文件针对与 mediasoup 官方 ortc.ts 的逐个函数对比后发现的差异写测试。
// 每处测试的注释里都标明官方源码的行为，便于回溯。

// TestGetConsumableRtpParametersDropsUnnegotiatedAbsCaptureTime 验证
// GetConsumableRtpParameters 会丢掉 Producer 没协商的 abs-capture-time。
//
// 官方 ortc.ts getConsumableRtpParameters():
//
//	// 'abs-capture-time' RTP extension is just proxied from the packets of this
//	// Producer, so don't announce it to Consumers unless this Producer negotiated
//	// it. Otherwise a Producer created out of a pipe Consumer would announce it
//	// and the worker would wait forever for an extension that is never going to
//	// arrive.
//
// 漏掉这段过滤的后果：pipe 出来的 Producer 会对外声明该扩展，消费端把它
// 当作已协商，worker 便一直等一个永远不来的扩展。
func TestGetConsumableRtpParametersDropsUnnegotiatedAbsCaptureTime(t *testing.T) {
	params := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "audio/opus", PayloadType: 111, ClockRate: 48000, Channels: new(byte(2))},
		},
		// Producer 自己没协商 abs-capture-time
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: MIDRtpHeaderExtensionUri, ID: 1},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(1111))}},
		RTCP:      &RtcpParameters{},
	}
	caps := RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{
				Kind:                 AudioMediaKind,
				MimeType:             "audio/opus",
				PreferredPayloadType: new(byte(111)),
				ClockRate:            48000,
				Channels:             new(byte(2)),
			},
		},
		HeaderExtensions: []*RtpHeaderExtension{
			{
				Kind:        AudioMediaKind,
				URI:         MIDRtpHeaderExtensionUri,
				PreferredID: 1,
				Direction:   new(SendRecvRtpHeaderExtensionDirection),
			},
			{
				Kind:        AudioMediaKind,
				URI:         AbsCaptureTimeRtpHeaderExtensionUri,
				PreferredID: 5,
				Direction:   new(SendRecvRtpHeaderExtensionDirection),
			},
		},
	}

	mapping, err := GetProducerRtpParametersMapping(&params, &caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	consumable := GetConsumableRtpParameters("audio", params, caps, *mapping)

	for _, ext := range consumable.HeaderExtensions {
		if ext.URI == AbsCaptureTimeRtpHeaderExtensionUri {
			t.Fatal("consumable 声明了 Producer 未协商的 abs-capture-time —— " +
				"worker 会永远等一个不会到来的扩展")
		}
	}
}

// TestGetConsumableRtpParametersDropsUnnegotiatedDependencyDescriptor 验证
// 同一个过滤逻辑也适用于 Dependency Descriptor 扩展。
//
// 官方注释：否则 Consumer 会按 Dependency Descriptor 的 16 位 wrap frame id，
// 而它实际拿到的是 VP9 picture id（15 位）。
func TestGetConsumableRtpParametersDropsUnnegotiatedDependencyDescriptor(t *testing.T) {
	params := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "video/VP8", PayloadType: 100, ClockRate: 90000},
		},
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: MIDRtpHeaderExtensionUri, ID: 1},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(2222))}},
		RTCP:      &RtcpParameters{},
	}
	caps := RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{
				Kind:                 VideoMediaKind,
				MimeType:             "video/VP8",
				PreferredPayloadType: new(byte(100)),
				ClockRate:            90000,
			},
		},
		HeaderExtensions: []*RtpHeaderExtension{
			{
				Kind:        VideoMediaKind,
				URI:         MIDRtpHeaderExtensionUri,
				PreferredID: 1,
				Direction:   new(SendRecvRtpHeaderExtensionDirection),
			},
			{
				Kind:        VideoMediaKind,
				URI:         DependencyDescriptorRtpHeaderExtensionUri,
				PreferredID: 9,
				Direction:   new(SendRecvRtpHeaderExtensionDirection),
			},
		},
	}

	mapping, err := GetProducerRtpParametersMapping(&params, &caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	consumable := GetConsumableRtpParameters("video", params, caps, *mapping)

	for _, ext := range consumable.HeaderExtensions {
		if ext.URI == DependencyDescriptorRtpHeaderExtensionUri {
			t.Fatal("consumable 声明了 Producer 未协商的 dependency-descriptor 扩展")
		}
	}
}

// TestGetConsumableRtpParametersKeepsNegotiatedAbsCaptureTime 验证反向情况：
// Producer 自己协商了该扩展时，就应该正常下发。
// 这一条保证上面的过滤不是"无条件删除"。
func TestGetConsumableRtpParametersKeepsNegotiatedAbsCaptureTime(t *testing.T) {
	params := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "audio/opus", PayloadType: 111, ClockRate: 48000, Channels: new(byte(2))},
		},
		// Producer 协商了 abs-capture-time
		HeaderExtensions: []*RtpHeaderExtensionParameters{
			{URI: AbsCaptureTimeRtpHeaderExtensionUri, ID: 5},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(3333))}},
		RTCP:      &RtcpParameters{},
	}
	caps := RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{
				Kind:                 AudioMediaKind,
				MimeType:             "audio/opus",
				PreferredPayloadType: new(byte(111)),
				ClockRate:            48000,
				Channels:             new(byte(2)),
			},
		},
		HeaderExtensions: []*RtpHeaderExtension{
			{
				Kind:        AudioMediaKind,
				URI:         AbsCaptureTimeRtpHeaderExtensionUri,
				PreferredID: 5,
				Direction:   new(SendRecvRtpHeaderExtensionDirection),
			},
		},
	}

	mapping, err := GetProducerRtpParametersMapping(&params, &caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	consumable := GetConsumableRtpParameters("audio", params, caps, *mapping)

	found := false
	for _, ext := range consumable.HeaderExtensions {
		if ext.URI == AbsCaptureTimeRtpHeaderExtensionUri {
			found = true
		}
	}
	if !found {
		t.Error("Producer 已协商 abs-capture-time，consumable 却把它丢了")
	}
}

// TestGetConsumableRtpParametersClearsCodecPayloadTypeAndKeepsMsid 验证
// consumable encoding 会清掉 codecPayloadType，且 msid 会透传。
//
// 官方 ortc.ts 里 for 循环明确 delete 了三个字段：
//
//	delete consumableEncoding.rid;
//	delete consumableEncoding.rtx;
//	delete consumableEncoding.codecPayloadType;
//
// 并在末尾 consumableParams.msid = params.msid;
func TestGetConsumableRtpParametersClearsCodecPayloadTypeAndKeepsMsid(t *testing.T) {
	cpt := byte(111)
	params := RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "audio/opus", PayloadType: 111, ClockRate: 48000, Channels: new(byte(2))},
		},
		Encodings: []*RtpEncodingParameters{
			{SSRC: new(uint32(4444)), CodecPayloadType: &cpt, RID: new("r0")},
		},
		RTCP: &RtcpParameters{},
		MSID: "stream-audio",
	}
	caps := RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{
				Kind:                 AudioMediaKind,
				MimeType:             "audio/opus",
				PreferredPayloadType: new(byte(111)),
				ClockRate:            48000,
				Channels:             new(byte(2)),
			},
		},
	}

	mapping, err := GetProducerRtpParametersMapping(&params, &caps)
	if err != nil {
		t.Fatalf("GetProducerRtpParametersMapping() error = %v", err)
	}

	consumable := GetConsumableRtpParameters("audio", params, caps, *mapping)

	if len(consumable.Encodings) == 0 {
		t.Fatal("consumable 没有 encoding")
	}
	if consumable.Encodings[0].CodecPayloadType != nil {
		t.Error("consumable encoding 的 codecPayloadType 没被清掉")
	}
	if consumable.Encodings[0].RID != nil {
		t.Error("consumable encoding 的 rid 没被清掉")
	}
	if consumable.MSID != "stream-audio" {
		t.Errorf("consumable.MSID = %q, want stream-audio", consumable.MSID)
	}
}

// TestGetPipeConsumerRtpParametersKeepsMsid 验证 pipe consumer 的参数也带 msid。
//
// 官方 ortc.ts getPipeConsumerRtpParameters() 的结构体初始化里就有
// `msid: consumableRtpParameters.msid`。
func TestGetPipeConsumerRtpParametersKeepsMsid(t *testing.T) {
	consumable := &RtpParameters{
		Codecs: []*RtpCodecParameters{
			{MimeType: "audio/opus", PayloadType: 111, ClockRate: 48000, Channels: new(byte(2))},
		},
		Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(5555))}},
		RTCP:      &RtcpParameters{},
		MSID:      "stream-pipe",
	}

	params := GetPipeConsumerRtpParameters(consumable, false)

	if params.MSID != "stream-pipe" {
		t.Errorf("pipe consumer MSID = %q, want stream-pipe", params.MSID)
	}
}
