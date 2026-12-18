package mediasoup

import (
	"testing"
)

// TestRouterUpdateMediaCodecs 验证 Router.UpdateMediaCodecs 的行为。
//
// 官方 Router.ts:
//
//	updateMediaCodecs(mediaCodecs: RouterRtpCodecCapability[]): void {
//	    const clonedMediaCodecs = utils.clone(mediaCodecs);
//	    // This may throw.
//	    const rtpCapabilities = ortc.generateRouterRtpCapabilities(clonedMediaCodecs);
//	    this.#data.rtpCapabilities = rtpCapabilities;
//	}
//
// 注意它是**纯 SDK 侧**操作：不发任何 worker 请求。
// 旧 SDK 里这个方法整个缺失。
func TestRouterUpdateMediaCodecs(t *testing.T) {
	channel := lifecycleChannel()
	initial := &RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		},
	}
	router, err := NewRouter("router-id", initial, channel, RouterAppData{})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	// 换成 opus + VP8。
	newCodecs := []*RtpCodecCapability{
		{MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		{MimeType: "video/VP8", ClockRate: 90000},
	}
	if err := router.UpdateMediaCodecs(newCodecs); err != nil {
		t.Fatalf("UpdateMediaCodecs() error = %v", err)
	}

	caps := router.RtpCapabilities()
	if caps == nil {
		t.Fatal("RtpCapabilities() = nil after UpdateMediaCodecs()")
	}
	if len(caps.Codecs) < 2 {
		t.Fatalf("RtpCapabilities().Codecs = %d, want at least 2 (opus + VP8)", len(caps.Codecs))
	}

	hasVP8 := false
	for _, c := range caps.Codecs {
		if c.MimeType == "video/VP8" {
			hasVP8 = true
		}
	}
	if !hasVP8 {
		t.Error("更新后的 capabilities 里没有 VP8")
	}
}

// TestRouterUpdateMediaCodecsRejectsInvalid 验证非法 codec 会报错且不改状态。
//
// 官方是直接 throw（generateRouterRtpCapabilities 抛错），此时
// this.#data.rtpCapabilities 还没被赋值，所以保持原值。
func TestRouterUpdateMediaCodecsRejectsInvalid(t *testing.T) {
	channel := lifecycleChannel()
	initial := &RtpCapabilities{
		Codecs: []*RtpCodecCapability{
			{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
		},
	}
	router, err := NewRouter("router-id", initial, channel, RouterAppData{})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	before := len(router.RtpCapabilities().Codecs)

	// 根本不支持的 codec。
	err = router.UpdateMediaCodecs([]*RtpCodecCapability{
		{MimeType: "audio/nonexistent-codec", ClockRate: 12345},
	})
	if err == nil {
		t.Fatal("UpdateMediaCodecs(不支持的 codec) 应该报错")
	}

	if got := len(router.RtpCapabilities().Codecs); got != before {
		t.Errorf("失败的 UpdateMediaCodecs 改动了 capabilities: %d, want %d", got, before)
	}
}

// TestRouterUpdateMediaCodecsDoesNotMutateInput 验证 UpdateMediaCodecs
// 不会就地改写调用方传入的 codec 切片。
//
// 官方先 utils.clone(mediaCodecs) 再传给 generateRouterRtpCapabilities，
// 就是为了避免后者在校验时补默认值（Kind / Channels / Parameters）
// 污染调用方的数据。
func TestRouterUpdateMediaCodecsDoesNotMutateInput(t *testing.T) {
	channel := lifecycleChannel()
	router, err := NewRouter("router-id", &RtpCapabilities{}, channel, RouterAppData{})
	if err != nil {
		t.Fatalf("NewRouter() error = %v", err)
	}

	// Kind 故意留空：GenerateRouterRtpCapabilities 会从 mimeType 里解析出
	// Kind 并写回去。
	input := []*RtpCodecCapability{
		{MimeType: "video/VP9", ClockRate: 90000},
	}

	if err := router.UpdateMediaCodecs(input); err != nil {
		t.Fatalf("UpdateMediaCodecs() error = %v", err)
	}

	if input[0].Kind != "" {
		t.Errorf("调用方的 codec 被就地改写了: Kind = %q, want empty", input[0].Kind)
	}
}
