//go:build e2e

// Package mediasoupgo e2e tests drive the real `mediasoup-worker` binary, i.e.
// the real FlatBuffers channel (pipe based request/response, notifications and
// logs) instead of an in-memory fake.
//
// They are opt-in because they need a compiled worker:
//
//	MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker go test -tags e2e -v -timeout 120s .
//
// If MEDIASOUP_WORKER_BIN is not set the package exits 0 without running.
//
// IMPORTANT (current limitations found while writing these tests, see
// readme.md "已知限制"):
//
//   - Router.CreateWebRtcTransport() currently sends
//     MethodROUTER_CREATE_WEBRTCTRANSPORT_WITH_SERVER even when the caller
//     passed ListenInfos instead of a WebRtcServer, so the worker never
//     answers and Channel.Request() blocks forever (it has no timeout).
//   - Router.Close() sends a WORKER_CLOSE_ROUTER request that the worker
//     effectively never answers, so it also blocks forever.
//
// Both are therefore wrapped in runWithTimeout() below: the test reports a
// FAIL instead of hanging, and tells exactly which bug was hit.
package mediasoupgo

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
)

// e2eTimeout bounds every single e2e step. Channel.Request() has its own
// timeout too, but this catches a blocking call early and with a clearer
// message (it names the SDK method that hung).
const e2eTimeout = 5 * time.Second

func TestMain(m *testing.M) {
	if os.Getenv("MEDIASOUP_WORKER_BIN") == "" {
		println("mediasoupgo e2e: MEDIASOUP_WORKER_BIN is not set, skipping")
		os.Exit(0)
	}

	os.Exit(m.Run())
}

// runWithTimeout runs fn in its own goroutine and fails the test when it does
// not return within e2eTimeout. It turns a hanging channel request into a
// readable failure instead of a `test timed out` panic.
func runWithTimeout(t *testing.T, what string, fn func()) {
	t.Helper()

	done := make(chan struct{})

	go func() {
		defer close(done)

		fn()
	}()

	select {
	case <-done:
	case <-time.After(e2eTimeout):
		t.Fatalf("%s did not return within %s: the worker never answered the "+
			"request through the channel", what, e2eTimeout)
	}
}

// e2eWorker starts a real worker process. Cleanup closes it (which also closes
// every object created on it).
func e2eWorker(t *testing.T) Worker {
	t.Helper()

	w := NewWorker(&WorkerSettings{
		LogLevel: new(Error),
	})
	if w == nil {
		t.Fatal("NewWorker() = nil, want a running worker")
	}

	if w.Pid() <= 0 {
		t.Fatalf("Pid() = %d, want the worker subprocess pid", w.Pid())
	}

	t.Cleanup(func() { w.Close() })

	return w
}

// e2eRouter creates a router with a typical audio/video codec set. It is not
// closed by cleanup on purpose: Router.Close() blocks (see the package
// comment), the worker cleanup closes it through WorkerClosed() instead.
func e2eRouter(t *testing.T, w Worker) Router {
	t.Helper()

	var router Router
	var err error

	runWithTimeout(t, "CreateRouter()", func() {
		router, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{
					Kind:      AudioMediaKind,
					MimeType:  "audio/opus",
					ClockRate: 48000,
					Channels:  new(byte(2)),
				},
				{
					Kind:      VideoMediaKind,
					MimeType:  "video/VP8",
					ClockRate: 90000,
				},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter() error = %v", err)
	}

	if router.Id() == "" {
		t.Fatal("router.Id() is empty")
	}

	return router
}

// TestE2EWorkerHandshake covers the very first round trips over the channel:
// the worker announces itself (@success), then answers requests.
func TestE2EWorkerHandshake(t *testing.T) {
	w := e2eWorker(t)

	dump, err := w.Dump()
	if err != nil {
		t.Fatalf("Dump() error = %v", err)
	}

	if dump == nil {
		t.Fatal("Dump() = nil")
	}

	if dump.PID <= 0 {
		t.Errorf("Dump().PID = %d, want the worker pid", dump.PID)
	}

	usage, err := w.GetResourceUsage()
	if err != nil {
		t.Fatalf("GetResourceUsage() error = %v", err)
	}

	if usage == nil {
		t.Fatal("GetResourceUsage() = nil")
	}

	// The worker must also answer after UpdateSettings(), which mutates the
	// worker side settings.
	if err := w.UpdateSettings(&WorkerUpdateableSettings{
		LogLevel: string(Error),
		LogTags:  []string{string(Info)},
	}); err != nil {
		t.Fatalf("UpdateSettings() error = %v", err)
	}
}

// TestE2ERouterLifecycle creates a router on the real worker and checks the
// codec capabilities the worker generated for it.
func TestE2ERouterLifecycle(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	caps := router.RtpCapabilities()
	if caps == nil || len(caps.Codecs) == 0 {
		t.Fatalf("RtpCapabilities() = %+v, want the worker generated codecs", caps)
	}

	// Router.Dump() is a request/response round trip over the channel.
	var rdump *RouterDump
	var err error

	runWithTimeout(t, "router.Dump()", func() {
		rdump, err = router.Dump(context.Background())
	})

	if err != nil {
		t.Fatalf("router.Dump() error = %v", err)
	}

	if rdump.ID != router.Id() {
		t.Errorf("router.Dump().ID = %q, want %q", rdump.ID, router.Id())
	}

	// The worker must list no transport for a freshly created router.
	if len(rdump.TransportIDs) != 0 {
		t.Errorf("router.Dump().TransportIDs = %v, want empty", rdump.TransportIDs)
	}
}

// TestE2EConcurrentRequests exercises the request id bookkeeping (the sents
// map in Channel) under concurrency, which is where a real pipe based channel
// tends to break.
func TestE2EConcurrentRequests(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	const workers = 8
	const perWorker = 10

	errCh := make(chan error, workers)

	for i := 0; i < workers; i++ {
		go func() {
			var err error

			for j := 0; j < perWorker; j++ {
				if _, err = router.Dump(context.Background()); err != nil {
					break
				}
			}

			errCh <- err
		}()
	}

	for i := 0; i < workers; i++ {
		select {
		case err := <-errCh:
			if err != nil {
				t.Errorf("concurrent Dump() error = %v", err)
			}
		case <-time.After(e2eTimeout):
			t.Fatalf("concurrent Dump() did not finish within %s", e2eTimeout)
		}
	}
}

// TestE2EWorkerCloseClosesChildren verifies what Close() does to the objects
// created on the worker: it emits "workerclose" on the router and sets the
// router's closed flag.
//
// Close() (graceful) still does not set Died(), only WorkerDied() does, which
// is what the last assertion pins down.
func TestE2EWorkerCloseClosesChildren(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	workerClosed := false
	router.On("workerclose", func(RouterEvents) { workerClosed = true })

	w.Close()

	if !w.Closed() {
		t.Error("w.Closed() = false right after Close()")
	}

	if !workerClosed {
		t.Error(`router did not emit "workerclose" when the worker was closed`)
	}

	if !router.Closed() {
		t.Error("router.Closed() = false after the worker was closed")
	}

	if w.Died() {
		t.Error("w.Died() = true after a graceful Close(), want false")
	}
}

// TestE2ECreateWebRtcTransport creates a WebRTC transport with ListenInfos
// (no WebRtcServer). This used to hang forever: the SDK always sent
// ROUTER_CREATE_WEBRTCTRANSPORT_WITH_SERVER, so the worker parsed the
// ListenIndividual payload as a ListenServer and died. It now sends
// ROUTER_CREATE_WEBRTCTRANSPORT instead, like upstream Router.createWebRtcTransport().
func TestE2ECreateWebRtcTransport(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	runWithTimeout(t, "CreateWebRtcTransport()", func() {
		transport, err := router.CreateWebRtcTransport(&WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{
					{
						Protocol:         UDPTransportProtocol,
						IP:               "127.0.0.1",
						AnnouncedAddress: new("127.0.0.1"),
						Port:             new(uint16(0)),
					},
				},
			},
		})
		if err != nil {
			t.Errorf("CreateWebRtcTransport() error = %v", err)
			return
		}

		if transport.ID() == "" {
			t.Error("transport.ID() is empty")
		}

		if got := transport.Type(); got != "webrtc" {
			t.Errorf("Type() = %q, want %q", got, "webrtc")
		}

		if got := transport.IceRole(); got != "controlled" {
			t.Errorf("IceRole() = %q, want %q", got, "controlled")
		}

		if got := transport.IceParameters(); got.UsernameFragment == "" || got.Password == "" {
			t.Errorf("IceParameters() = %+v, want credentials", got)
		}

		if got := transport.IceCandidates(); len(got) == 0 {
			t.Error("IceCandidates() is empty")
		}
	})
}

// TestE2ERouterClose verifies that Router.Close() answers instead of hanging.
// It used to send WORKER_CLOSE_ROUTER with an empty handlerId, which the
// FlatBuffers packer encodes by omitting the (required) handler_id field; the
// worker then dereferenced a null handlerId and died, leaving the caller
// waiting forever. The handlerId is now the router id.
func TestE2ERouterClose(t *testing.T) {
	w := e2eWorker(t)

	// e2eRouter registers no Close() cleanup, so close it here explicitly.
	router := e2eRouterNoCleanup(t, w)

	runWithTimeout(t, "router.Close()", func() { router.Close() })

	if !router.Closed() {
		t.Error("Closed() = false right after Close()")
	}

	if w.Died() {
		t.Error("worker died when closing a router, want it to survive")
	}

	// A closed router must reject further requests with the worker provided
	// reason instead of hanging: the channel is still alive and answered.
	runWithTimeout(t, "router.Dump() after Close()", func() {
		_, err := router.Dump(context.Background())
		if err == nil {
			t.Error("router.Dump() after Close() = nil error, want a rejection")
			return
		}

		if !strings.Contains(err.Error(), "not found") {
			t.Errorf("router.Dump() after Close() error = %v, want a not found", err)
		}
	})

	// The worker itself is still healthy: a fresh router can be created on it.
	_ = e2eRouterNoCleanup(t, w)
}

// TestE2EProduceConsume drives the core media path: a Producer on one WebRTC
// transport and a Consumer of it, which is what a real SFU session does.
func TestE2EProduceConsume(t *testing.T) {
	w := e2eWorker(t)
	router := e2eRouter(t, w)

	transport := e2eWebRtcTransport(t, router)

	var producer Producer
	var err error

	runWithTimeout(t, "transport.Produce()", func() {
		producer, err = transport.Produce(&ProducerOptions{
			Kind:          AudioMediaKind,
			RTPParameters: e2eOpusRtpParameters(),
		})
	})

	if err != nil {
		t.Fatalf("Produce() error = %v", err)
	}

	if producer.ID() == "" {
		t.Fatal("producer.ID() is empty")
	}

	if producer.Kind() != AudioMediaKind {
		t.Errorf("producer.Kind() = %q, want %q", producer.Kind(), AudioMediaKind)
	}

	var consumer Consumer

	runWithTimeout(t, "transport.Consume()", func() {
		consumer, err = transport.Consume(&ConsumerOptions{
			ProducerID:      producer.ID(),
			RTPCapabilities: RtpCapabilities{Codecs: e2eOpusCodecs()},
			Paused:          new(true),
		})
	})

	if err != nil {
		t.Fatalf("Consume() error = %v", err)
	}

	if consumer.ID() == "" {
		t.Fatal("consumer.ID() is empty")
	}

	if consumer.ProducerID() != producer.ID() {
		t.Errorf("consumer.ProducerID() = %q, want %q", consumer.ProducerID(), producer.ID())
	}

	if !consumer.Paused() {
		t.Error("consumer.Paused() = false, want true")
	}

	// Resume()/Pause() are extra request/response round trips on the channel.
	if err := consumer.Resume(); err != nil {
		t.Fatalf("consumer.Resume() error = %v", err)
	}

	if consumer.Paused() {
		t.Error("consumer.Paused() = true right after Resume()")
	}

	consumer.Close()
	producer.Close()
}

// e2eRouterNoCleanup is e2eRouter without the Close() cleanup, for tests that
// call Router.Close() themselves.
func e2eRouterNoCleanup(t *testing.T, w Worker) Router {
	t.Helper()

	var router Router
	var err error

	runWithTimeout(t, "CreateRouter()", func() {
		router, err = w.CreateRouter(&RouterOption{
			MediaCodecs: []*RtpCodecCapability{
				{Kind: AudioMediaKind, MimeType: "audio/opus", ClockRate: 48000, Channels: new(byte(2))},
				{Kind: VideoMediaKind, MimeType: "video/VP8", ClockRate: 90000},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateRouter() error = %v", err)
	}

	return router
}

// e2eWebRtcTransport is e2eWebRtcTransport without registering a Close()
// cleanup, so the test decides when it is closed.
func e2eWebRtcTransport(t *testing.T, router Router) WebRtcTransport {
	t.Helper()

	var transport WebRtcTransport
	var err error

	runWithTimeout(t, "CreateWebRtcTransport()", func() {
		transport, err = router.CreateWebRtcTransport(&WebRtcTransportOptions{
			WebRtcTransportListen: &WebRtcTransportListen{
				ListenInfos: []TransportListenInfo{
					{
						Protocol:         UDPTransportProtocol,
						IP:               "127.0.0.1",
						AnnouncedAddress: new("127.0.0.1"),
						Port:             new(uint16(0)),
					},
				},
			},
		})
	})

	if err != nil {
		t.Fatalf("CreateWebRtcTransport() error = %v", err)
	}

	return transport
}

// e2eOpusRtpParameters is the minimal RTP parameters a client sends when
// producing an opus stream.
func e2eOpusRtpParameters() RtpParameters {
	return RtpParameters{
		MID: new("0"),
		Codecs: []*RtpCodecParameters{
			{
				MimeType:    "audio/opus",
				PayloadType: 111,
				ClockRate:   48000,
				Channels:    new(byte(2)),
			},
		},
		Encodings: []*RtpEncodingParameters{{}},
	}
}

// e2eOpusCodecs is the client side capability set used to consume the opus
// producer above.
func e2eOpusCodecs() []*RtpCodecCapability {
	return []*RtpCodecCapability{
		{
			Kind:      AudioMediaKind,
			MimeType:  "audio/opus",
			ClockRate: 48000,
			Channels:  new(byte(2)),
		},
	}
}
