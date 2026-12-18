package mediasoup

import "testing"

// TestWebRtcTransportProtocolDefaults 验证协议开关的默认值。
//
// 官方 Router.createWebRtcTransport():
//
//	if (webRtcServer) { enableUdp ??= true; enableTcp ??= true; }
//	else              { enableUdp ??= true; enableTcp ??= false; }
//
// 旧实现把 enableTcp 硬编码成 true（与官方不一致），并且在
// `if options.PreferUdp != nil { preferUdp = *options.EnableUdp }` 里
// 解引用了**另一个**指针 —— 只传 PreferUdp 不传 EnableUdp 时会 nil panic。
func TestWebRtcTransportProtocolDefaults(t *testing.T) {
	t.Run("无 WebRtcServer 时 TCP 默认关闭", func(t *testing.T) {
		opts := &WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{{IP: "127.0.0.1"}},
			},
		}

		got := webRtcTransportProtocolDefaults(opts)

		if !got.enableUdp {
			t.Error("enableUdp = false, want true")
		}
		if got.enableTcp {
			t.Error("enableTcp = true, want false（官方在无 WebRtcServer 时默认只开 UDP）")
		}
	})

	t.Run("有 WebRtcServer 时 TCP 默认打开", func(t *testing.T) {
		opts := &WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				WebRtcServer: &webRtcServerStub{},
			},
		}

		got := webRtcTransportProtocolDefaults(opts)

		if !got.enableUdp || !got.enableTcp {
			t.Errorf("enableUdp=%v enableTcp=%v, want both true", got.enableUdp, got.enableTcp)
		}
	})

	t.Run("显式传值优先于默认值", func(t *testing.T) {
		opts := &WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{{IP: "127.0.0.1"}},
			},
			EnableUdp: new(false),
			EnableTcp: new(true),
			PreferUdp: new(true),
			PreferTcp: new(false),
		}

		got := webRtcTransportProtocolDefaults(opts)

		if got.enableUdp {
			t.Error("enableUdp = true, want false（显式传了）")
		}
		if !got.enableTcp {
			t.Error("enableTcp = false, want true（显式传了）")
		}
		if !got.preferUdp {
			t.Error("preferUdp = false, want true")
		}
	})

	// 这条是旧实现的崩溃路径：只给 PreferUdp，EnableUdp 为 nil。
	// 旧代码 `preferUdp = *options.EnableUdp` 会 nil panic。
	t.Run("只传 PreferUdp 不会 panic", func(t *testing.T) {
		opts := &WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{{IP: "127.0.0.1"}},
			},
			PreferUdp: new(true),
		}

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("webRtcTransportProtocolDefaults() panic: %v", r)
			}
		}()

		got := webRtcTransportProtocolDefaults(opts)

		if !got.preferUdp {
			t.Error("preferUdp = false, want true")
		}
		if !got.enableUdp {
			t.Error("enableUdp = false, want true（默认开）")
		}
	})

	t.Run("只传 PreferTcp 不会 panic", func(t *testing.T) {
		opts := &WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{{IP: "127.0.0.1"}},
			},
			PreferTcp: new(true),
		}

		defer func() {
			if r := recover(); r != nil {
				t.Fatalf("webRtcTransportProtocolDefaults() panic: %v", r)
			}
		}()

		got := webRtcTransportProtocolDefaults(opts)

		if !got.preferTcp {
			t.Error("preferTcp = false, want true")
		}
	})
}

// webRtcServerStub 只是一个占位的 WebRtcServer，让 WebRtcServer 字段非 nil。
// 这些测试只关心"给没给 WebRtcServer"，不碰它的方法。
type webRtcServerStub struct {
	WebRtcServer
}
