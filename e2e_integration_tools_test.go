//go:build e2e

package mediasoup

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

func requireE2ETool(t *testing.T, name string) string {
	t.Helper()

	path, err := exec.LookPath(name)
	if err != nil {
		t.Skipf("%s is not installed, skipping integration test", name)
	}

	return path
}

func runE2ETool(t *testing.T, timeout time.Duration, name string, args ...string) ([]byte, error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	return exec.CommandContext(ctx, name, args...).CombinedOutput()
}

// TestIntegrationFFmpegPublishesVP8VP9OpusToPlainTransport launches ffmpeg to
// send VP8, VP9 and Opus RTP streams into three comedia PlainTransports and
// checks the worker receives packets for every codec.
func TestIntegrationFFmpegPublishesVP8VP9OpusToPlainTransport(t *testing.T) {
	ffmpeg := requireE2ETool(t, "ffmpeg")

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

	type stream struct {
		name        string
		kind        MediaKind
		mimeType    string
		payloadType byte
		ssrc        uint32
		params      RtpParameters
		transport   PlainTransport
		producer    Producer
		argsFn      func(port uint16) []string
	}

	makeStream := func(
		name string,
		kind MediaKind,
		mimeType string,
		payloadType byte,
		ssrc uint32,
		params RtpParameters,
		argsFn func(port uint16) []string,
	) *stream {
		tr := e2eComediaPlainTransport(t, router)
		var p Producer
		var err error

		runWithTimeout(t, "Produce("+name+")", func() {
			p, err = tr.Produce(&ProducerOptions{Kind: kind, RTPParameters: params})
		})
		if err != nil {
			t.Fatalf("Produce(%s) error = %v", name, err)
		}

		return &stream{
			name: name, kind: kind, mimeType: mimeType,
			payloadType: payloadType, ssrc: ssrc,
			params: params, transport: tr, producer: p, argsFn: argsFn,
		}
	}

	streams := []*stream{
		makeStream(
			"VP8", VideoMediaKind, "video/VP8", 100, 0x110001,
			e2eVP8ProducerParams(0x110001, 100),
			func(port uint16) []string {
				return []string{
					"-hide_banner", "-loglevel", "error", "-re",
					"-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30",
					"-t", "1", "-an",
					"-c:v", "libvpx", "-deadline", "realtime", "-cpu-used", "8",
					"-b:v", "200k", "-g", "15",
					"-rtpflags", "skip_rtcp", "-payload_type", "100", "-ssrc", "1114113",
					"-f", "rtp", fmt.Sprintf("rtp://127.0.0.1:%d", port),
				}
			},
		),
		makeStream(
			"VP9", VideoMediaKind, "video/VP9", 101, 0x110002,
			RtpParameters{
				MID: new("0"),
				Codecs: []*RtpCodecParameters{
					{
						MimeType: "video/VP9", PayloadType: 101, ClockRate: 90000,
						Parameters: map[string]any{"profile-id": 0},
					},
				},
				Encodings: []*RtpEncodingParameters{{SSRC: new(uint32(0x110002))}},
			},
			func(port uint16) []string {
				return []string{
					"-hide_banner", "-loglevel", "error", "-re",
					"-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30",
					"-t", "1", "-an",
					"-c:v", "libvpx-vp9", "-deadline", "realtime", "-cpu-used", "8",
					"-b:v", "200k", "-g", "15", "-strict", "experimental",
					"-rtpflags", "skip_rtcp", "-payload_type", "101", "-ssrc", "1114114",
					"-f", "rtp", fmt.Sprintf("rtp://127.0.0.1:%d", port),
				}
			},
		),
		makeStream(
			"Opus", AudioMediaKind, "audio/opus", 111, 0x110003,
			e2eOpusProducerParams(0x110003, 111),
			func(port uint16) []string {
				return []string{
					"-hide_banner", "-loglevel", "error", "-re",
					"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=1",
					"-vn", "-c:a", "libopus", "-b:a", "64k",
					"-rtpflags", "skip_rtcp", "-payload_type", "111", "-ssrc", "1114115",
					"-f", "rtp", fmt.Sprintf("rtp://127.0.0.1:%d", port),
				}
			},
		),
	}

	var wg sync.WaitGroup
	errCh := make(chan error, len(streams))

	for _, s := range streams {
		s := s
		wg.Add(1)
		go func() {
			defer wg.Done()
			args := s.argsFn(s.transport.Tuple().LocalPort)
			out, err := runE2ETool(t, 8*time.Second, ffmpeg, args...)
			if err != nil {
				errCh <- fmt.Errorf("ffmpeg %s: %w: %s", s.name, err, out)
				return
			}
			errCh <- nil
		}()
	}

	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	for _, s := range streams {
		stats := e2eWaitProducerPackets(t, s.producer, 5, 3*time.Second)
		if stats.Codec.MimeType != s.mimeType {
			t.Errorf("%s producer MimeType = %q, want %q", s.name, stats.Codec.MimeType, s.mimeType)
		}
		if stats.Inbound.BytesReceived == 0 {
			t.Errorf("%s producer BytesReceived = 0, want received bytes", s.name)
		}
		if tuple := s.transport.Tuple(); tuple.RemotePort == nil || *tuple.RemotePort == 0 {
			t.Errorf("%s comedia transport did not learn remote tuple: %+v", s.name, tuple)
		}
	}
}

// TestIntegrationGStreamerPublishesVP8OpusToPlainTransport launches
// gst-launch-1.0 to publish VP8 and Opus RTP streams into comedia
// PlainTransports and verifies the received media stats.
func TestIntegrationGStreamerPublishesVP8OpusToPlainTransport(t *testing.T) {
	gst := requireE2ETool(t, "gst-launch-1.0")

	w := e2eWorker(t)
	router := e2eRouterWithCodecs(
		t,
		w,
		&RtpCodecCapability{
			Kind: AudioMediaKind, MimeType: "audio/opus",
			ClockRate: 48000, Channels: new(byte(2)),
		},
		&RtpCodecCapability{Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000},
	)

	videoTransport := e2eComediaPlainTransport(t, router)
	audioTransport := e2eComediaPlainTransport(t, router)

	var videoProducer Producer
	var audioProducer Producer
	var err error

	runWithTimeout(t, "Produce(VP8)", func() {
		videoProducer, err = videoTransport.Produce(&ProducerOptions{
			Kind:          VideoMediaKind,
			RTPParameters: e2eVP8ProducerParams(0x220001, 100),
		})
	})
	if err != nil {
		t.Fatalf("Produce(VP8) error = %v", err)
	}

	runWithTimeout(t, "Produce(Opus)", func() {
		audioProducer, err = audioTransport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusProducerParams(0x220002, 111),
		})
	})
	if err != nil {
		t.Fatalf("Produce(Opus) error = %v", err)
	}

	videoPort := videoTransport.Tuple().LocalPort
	audioPort := audioTransport.Tuple().LocalPort

	videoArgs := []string{
		"-q", "videotestsrc", "is-live=true", "num-buffers=30", "pattern=smpte", "!",
		"video/x-raw,width=320,height=240,framerate=30/1", "!",
		"vp8enc", "deadline=1", "cpu-used=8", "keyframe-max-dist=30", "!",
		"rtpvp8pay", "pt=100", "ssrc=2228225", "!",
		"udpsink", "host=127.0.0.1", fmt.Sprintf("port=%d", videoPort), "sync=false",
	}
	audioArgs := []string{
		"-q", "audiotestsrc", "is-live=true", "num-buffers=50", "wave=sine", "!",
		"audio/x-raw,rate=48000,channels=2", "!",
		"opusenc", "bitrate=64000", "!",
		"rtpopuspay", "pt=111", "ssrc=2228226", "!",
		"udpsink", "host=127.0.0.1", fmt.Sprintf("port=%d", audioPort), "sync=false",
	}

	var wg sync.WaitGroup
	errCh := make(chan error, 2)

	run := func(name string, args []string) {
		defer wg.Done()
		out, err := runE2ETool(t, 8*time.Second, gst, args...)
		if err != nil {
			errCh <- fmt.Errorf("gst-launch %s: %w: %s", name, err, out)
			return
		}
		errCh <- nil
	}

	wg.Add(2)
	go run("video", videoArgs)
	go run("audio", audioArgs)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		if err != nil {
			t.Fatal(err)
		}
	}

	videoStats := e2eWaitProducerPackets(t, videoProducer, 5, 3*time.Second)
	if videoStats.Codec.MimeType != "video/VP8" || videoStats.Inbound.BytesReceived == 0 {
		t.Errorf("video stats = %+v, want received VP8 media", videoStats)
	}
	audioStats := e2eWaitProducerPackets(t, audioProducer, 5, 3*time.Second)
	if audioStats.Codec.MimeType != "audio/opus" || audioStats.Inbound.BytesReceived == 0 {
		t.Errorf("audio stats = %+v, want received Opus media", audioStats)
	}
}

// TestIntegrationGStreamerReceivesVP8FromPlainTransport pipes VP8 from a
// PlainTransport producer through a consumer PlainTransport to a GStreamer
// pipeline that depayloads/decodes it and writes a PNG frame.
func TestIntegrationGStreamerReceivesVP8FromPlainTransport(t *testing.T) {
	gst := requireE2ETool(t, "gst-launch-1.0")

	w := e2eWorker(t)
	router := e2eRouterWithCodecs(t, w, &RtpCodecCapability{
		Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000,
	})

	source := e2eComediaPlainTransport(t, router)
	videoProducer, err := source.Produce(&ProducerOptions{
		Kind:          VideoMediaKind,
		RTPParameters: e2eVP8ProducerParams(0x330001, 100),
	})
	if err != nil {
		t.Fatalf("source.Produce() error = %v", err)
	}

	receiverPort := e2eFreeUDPPort(t)
	output, err := router.CreatePlainTransport(&PlainTransportOptions{
		ListenInfo: &TransportListenInfo{
			Protocol: UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		EnableBwe: new(false),
	})
	if err != nil {
		t.Fatalf("CreatePlainTransport(output) error = %v", err)
	}
	if err = output.Connect(&PlainTransportConnectParams{
		IP:   new("127.0.0.1"),
		Port: new(receiverPort),
	}); err != nil {
		t.Fatalf("output.Connect() error = %v", err)
	}

	consumer, err := output.Consume(&ConsumerOptions{
		ProducerID:      videoProducer.ID(),
		RTPCapabilities: *router.RtpCapabilities(),
		EnableRtx:       new(false),
	})
	if err != nil {
		t.Fatalf("output.Consume() error = %v", err)
	}
	if consumer.Paused() {
		if err = consumer.Resume(); err != nil {
			t.Fatalf("consumer.Resume() error = %v", err)
		}
	}

	consumerPT := byte(96)
	for _, codec := range consumer.RTPParameters().Codecs {
		if codec.MimeType == "video/VP8" {
			consumerPT = codec.PayloadType
			break
		}
	}

	framePath := filepath.Join(t.TempDir(), "frame.png")
	caps := fmt.Sprintf(
		"application/x-rtp,media=video,encoding-name=VP8,payload=%d,clock-rate=90000",
		consumerPT,
	)
	receiverArgs := []string{
		"-q",
		"udpsrc", fmt.Sprintf("port=%d", receiverPort), fmt.Sprintf("caps=%s", caps), "!",
		"rtpvp8depay", "!", "vp8dec", "!", "videoconvert", "!", "pngenc", "!",
		"multifilesink", fmt.Sprintf("location=%s", framePath), "max-files=1",
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	receiver := exec.CommandContext(ctx, gst, receiverArgs...)
	if err := receiver.Start(); err != nil {
		t.Fatalf("start gst receiver: %v", err)
	}
	receiverDone := make(chan error, 1)
	go func() { receiverDone <- receiver.Wait() }()

	time.Sleep(400 * time.Millisecond)

	senderArgs := []string{
		"-q", "videotestsrc", "is-live=true", "num-buffers=60", "pattern=smpte", "!",
		"video/x-raw,width=320,height=240,framerate=30/1", "!",
		"vp8enc", "deadline=1", "cpu-used=8", "keyframe-max-dist=15", "!",
		"rtpvp8pay", "pt=100", "ssrc=3342337", "!",
		"udpsink", "host=127.0.0.1", fmt.Sprintf("port=%d", source.Tuple().LocalPort), "sync=false",
	}
	if out, err := runE2ETool(t, 8*time.Second, gst, senderArgs...); err != nil {
		t.Fatalf("gst sender failed: %v: %s", err, out)
	}

	deadline := time.Now().Add(5 * time.Second)
	var frame []byte
	for time.Now().Before(deadline) {
		frame, err = os.ReadFile(framePath)
		if err == nil && len(frame) > 1024 {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	cancel()
	<-receiverDone

	if err != nil || len(frame) <= 1024 {
		t.Fatalf("GStreamer did not produce a decoded PNG frame: err=%v len=%d", err, len(frame))
	}
	if !bytes.HasPrefix(frame, []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'}) {
		t.Errorf("output frame is not a PNG: % x", frame[:8])
	}
}

// TestIntegrationFFmpegReceivesVP8FromPlainTransport forwards a VP8 stream
// through mediasoup to an ffmpeg SDP receiver and checks that ffmpeg decodes
// and writes a valid MP4 file.
func TestIntegrationFFmpegReceivesVP8FromPlainTransport(t *testing.T) {
	ffmpeg := requireE2ETool(t, "ffmpeg")

	w := e2eWorker(t)
	router := e2eRouterWithCodecs(t, w, &RtpCodecCapability{
		Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000,
	})

	source := e2eComediaPlainTransport(t, router)
	videoProducer, err := source.Produce(&ProducerOptions{
		Kind:          VideoMediaKind,
		RTPParameters: e2eVP8ProducerParams(0x440001, 100),
	})
	if err != nil {
		t.Fatalf("source.Produce() error = %v", err)
	}

	receiverPort := e2eFreeUDPPort(t)
	output, err := router.CreatePlainTransport(&PlainTransportOptions{
		ListenInfo: &TransportListenInfo{
			Protocol: UDPTransportProtocol,
			IP:       "127.0.0.1",
			Port:     new(uint16(0)),
		},
		EnableBwe: new(false),
	})
	if err != nil {
		t.Fatalf("CreatePlainTransport(output) error = %v", err)
	}
	if err = output.Connect(&PlainTransportConnectParams{
		IP:   new("127.0.0.1"),
		Port: new(receiverPort),
	}); err != nil {
		t.Fatalf("output.Connect() error = %v", err)
	}

	consumer, err := output.Consume(&ConsumerOptions{
		ProducerID:      videoProducer.ID(),
		RTPCapabilities: *router.RtpCapabilities(),
		EnableRtx:       new(false),
	})
	if err != nil {
		t.Fatalf("output.Consume() error = %v", err)
	}
	if consumer.Paused() {
		if err = consumer.Resume(); err != nil {
			t.Fatalf("consumer.Resume() error = %v", err)
		}
	}

	consumerPT := byte(96)
	for _, codec := range consumer.RTPParameters().Codecs {
		if codec.MimeType == "video/VP8" {
			consumerPT = codec.PayloadType
			break
		}
	}

	dir := t.TempDir()
	sdpPath := filepath.Join(dir, "input.sdp")
	outPath := filepath.Join(dir, "out.mp4")
	sdp := fmt.Sprintf(
		"v=0\no=- 0 0 IN IP4 127.0.0.1\ns=mediasoupgo\nc=IN IP4 127.0.0.1\nt=0 0\nm=video %d RTP/AVP %d\na=rtpmap:%d VP8/90000\n",
		receiverPort, consumerPT, consumerPT,
	)
	if err = os.WriteFile(sdpPath, []byte(sdp), 0o600); err != nil {
		t.Fatalf("write SDP: %v", err)
	}

	recvCtx, recvCancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer recvCancel()
	receiver := exec.CommandContext(
		recvCtx, ffmpeg,
		"-hide_banner", "-loglevel", "error",
		"-protocol_whitelist", "file,udp,rtp",
		"-i", sdpPath, "-frames:v", "10", "-y", outPath,
	)
	var recvOut []byte
	receiverDone := make(chan error, 1)
	go func() {
		var err error
		recvOut, err = receiver.CombinedOutput()
		receiverDone <- err
	}()

	time.Sleep(500 * time.Millisecond)

	senderArgs := []string{
		"-hide_banner", "-loglevel", "error", "-re",
		"-f", "lavfi", "-i", "testsrc2=size=320x240:rate=30",
		"-t", "1", "-an",
		"-c:v", "libvpx", "-deadline", "realtime", "-cpu-used", "8",
		"-b:v", "300k", "-g", "15",
		"-rtpflags", "skip_rtcp", "-payload_type", "100", "-ssrc", "4456449",
		"-f", "rtp", fmt.Sprintf("rtp://127.0.0.1:%d", source.Tuple().LocalPort),
	}
	if out, err := runE2ETool(t, 8*time.Second, ffmpeg, senderArgs...); err != nil {
		t.Fatalf("ffmpeg sender failed: %v: %s", err, out)
	}

	select {
	case recvErr := <-receiverDone:
		if recvErr != nil {
			t.Fatalf("ffmpeg receiver failed: %v: %s", recvErr, recvOut)
		}
	case <-time.After(8 * time.Second):
		recvCancel()
		t.Fatal("ffmpeg receiver timed out")
	}

	data, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatalf("read output file: %v", err)
	}
	if len(data) < 5000 {
		t.Fatalf("output MP4 size = %d, want decoded video frames", len(data))
	}
	if !bytes.Contains(data[:min(len(data), 64)], []byte("ftyp")) {
		t.Errorf("output file does not look like an MP4: % x", data[:min(len(data), 32)])
	}
}

// TestE2EPlainTransportPortAllocation just ensures e2eFreeUDPPort returns a
// usable port on platforms that support loopback networking (helper sanity).
func TestE2EPlainTransportPortAllocation(t *testing.T) {
	port := e2eFreeUDPPort(t)
	if port == 0 {
		t.Fatal("e2eFreeUDPPort() = 0")
	}
	conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: int(port)})
	if err != nil {
		t.Fatalf("ListenUDP(%d) error = %v", port, err)
	}
	_ = conn.Close()
}
