package mediasoup

import (
	"io"
	"os"
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	"github.com/moyozi/mediasoup/internal/events"
)

// The 3.40 schema carries the request method as the ChannelRequestBody union
// tag (body_type) instead of a separate field, and the worker rejects a frame
// whose tag is 0 with "unknown method '0'".
//
// A caller that passes a nil body, or a body whose Type was left at NONE, used
// to produce exactly that frame: ChannelRequestT.Pack() writes the tag from
// Body.Type, so both went out as 0. These tests pin that the tag on the wire is
// always the method the caller asked for.

// requestFrameField reads the union tag and the handler id of the request frame
// that Request() wrote to w, by decoding the bytes it produced.
func requestFrameField(t *testing.T, raw []byte) (rtc.ChannelRequestBody, string) {
	t.Helper()

	if len(raw) < 4 {
		t.Fatalf("frame is %d bytes, want at least the 4 byte size prefix", len(raw))
	}

	msg := rtc.GetSizePrefixedRootAsChannelSocketMessage(raw, 0)

	if got := msg.DataType(); got != rtc.ChannelSocketMessageBodyChannelRequest {
		t.Fatalf("message body type = %v, want ChannelRequest", got)
	}

	decoded := msg.UnPack()

	req, ok := decoded.Data.Value.(*rtc.ChannelRequestT)
	if !ok {
		t.Fatalf("message body = %T, want *ChannelRequestT", decoded.Data.Value)
	}

	if req.Body == nil {
		t.Fatal("request body = nil, want the ChannelRequestBody union")
	}

	return req.Body.Type, req.HandlerId
}

// captureRequestFrame runs one Request() against a Channel whose socket is a
// pipe, and returns the frame that was written.
func captureRequestFrame(
	t *testing.T,
	method rtc.ChannelRequestBody,
	body *rtc.ChannelRequestBodyT,
	handleId string,
) []byte {
	t.Helper()

	reqR, reqW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe(): %v", err)
	}

	ch := &Channel{
		producerSocket: reqW,
		sents:          make(map[uint32]*sent),
		EventEmmiter:   events.New[*Notification](),
	}

	frame := make([]byte, 0)

	readDone := make(chan struct{})
	go func() {
		defer close(readDone)

		// Read the 4 byte size prefix, then the body of exactly that size.
		prefix := make([]byte, 4)
		if _, err := io.ReadFull(reqR, prefix); err != nil {
			return
		}

		size := int(prefix[0]) | int(prefix[1])<<8 | int(prefix[2])<<16 | int(prefix[3])<<24
		rest := make([]byte, size)
		if _, err := io.ReadFull(reqR, rest); err != nil {
			return
		}

		frame = append(frame, prefix...)
		frame = append(frame, rest...)
	}()

	// Auto-answer so Request() does not block on its response wait.
	go func() {
		for {
			ch.sentsMutex.Lock()
			for id, s := range ch.sents {
				if s.getResponse() == nil {
					s.setResponse(&rtc.ChannelRequestResponseT{Id: id})
				}
			}
			ch.sentsMutex.Unlock()

			if ch.closed.Load() {
				return
			}
		}
	}()

	_, _ = ch.Request(method, body, handleId)

	t.Cleanup(func() {
		ch.closed.Store(true)
		_ = reqW.Close()
	})

	<-readDone
	_ = reqR.Close()

	if len(frame) == 0 {
		t.Fatal("no request frame was written")
	}

	return frame
}

// TestRequestFrameCarriesTheMethodAsUnionTag verifies that a nil body still
// goes out with the method as the union tag.
func TestRequestFrameCarriesTheMethodAsUnionTag(t *testing.T) {
	methods := []struct {
		method rtc.ChannelRequestBody
		want   string
	}{
		{rtc.ChannelRequestBodyWorkerDump, "WorkerDump"},
		{rtc.ChannelRequestBodyWorkerGetResourceUsage, "WorkerGetResourceUsage"},
		{rtc.ChannelRequestBodyRouterDump, "RouterDump"},
		{rtc.ChannelRequestBodyTransportDump, "TransportDump"},
		{rtc.ChannelRequestBodyTransportGetStats, "TransportGetStats"},
		{rtc.ChannelRequestBodyWebRtcTransportRestartIce, "WebRtcTransportRestartIce"},
		{rtc.ChannelRequestBodyProducerPause, "ProducerPause"},
		{rtc.ChannelRequestBodyConsumerDump, "ConsumerDump"},
		{rtc.ChannelRequestBodyDataConsumerGetStats, "DataConsumerGetStats"},
		{rtc.ChannelRequestBodyRtpObserverPause, "RtpObserverPause"},
		{rtc.ChannelRequestBodyWebRtcServerDump, "WebRtcServerDump"},
	}

	for _, tc := range methods {
		t.Run(tc.want, func(t *testing.T) {
			frame := captureRequestFrame(t, tc.method, nil, "handle-id")

			tag, handleId := requestFrameField(t, frame)

			if tag != tc.method {
				t.Errorf(
					"union tag = %v (name %q), want %v (%q) — a 0 tag makes the worker answer \"unknown method '0'\"",
					tag, rtc.EnumNamesChannelRequestBody[tag], tc.method, tc.want,
				)
			}

			if handleId != "handle-id" {
				t.Errorf("handler id = %q, want handle-id", handleId)
			}
		})
	}
}

// TestRequestFrameFixesABodyLeftAtNONE verifies that a body whose Type was left
// at NONE (the shape the SDK used to pass for the payload-less requests) is
// still sent with the method as the tag.
func TestRequestFrameFixesABodyLeftAtNONE(t *testing.T) {
	frame := captureRequestFrame(
		t,
		rtc.ChannelRequestBodyWorkerDump,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyNONE},
		"",
	)

	tag, _ := requestFrameField(t, frame)

	if tag != rtc.ChannelRequestBodyWorkerDump {
		t.Errorf(
			"union tag = %v (name %q), want WorkerDump",
			tag, rtc.EnumNamesChannelRequestBody[tag],
		)
	}
}

// TestRequestFrameKeepsAnExplicitBody verifies that a body that already carries
// its payload is sent unchanged.
func TestRequestFrameKeepsAnExplicitBody(t *testing.T) {
	body := &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyConsumerSetPreferredLayers,
		Value: &rtc.ConsumerSetPreferredLayersRequestT{},
	}

	frame := captureRequestFrame(
		t, rtc.ChannelRequestBodyConsumerSetPreferredLayers, body, "consumer-id",
	)

	tag, _ := requestFrameField(t, frame)

	if tag != rtc.ChannelRequestBodyConsumerSetPreferredLayers {
		t.Errorf(
			"union tag = %v (name %q), want ConsumerSetPreferredLayers",
			tag, rtc.EnumNamesChannelRequestBody[tag],
		)
	}
}

// TestEmptyRequestBodyCoversEveryPayloadLessMethod verifies that every method
// the SDK sends with a nil body has a payload table, so requestBodyFor() never
// leaves Value nil (which would panic inside the generated Pack()).
func TestEmptyRequestBodyCoversEveryPayloadLessMethod(t *testing.T) {
	// The methods the SDK calls with a nil body: they must all resolve.
	methods := []rtc.ChannelRequestBody{
		rtc.ChannelRequestBodyWorkerDump,
		rtc.ChannelRequestBodyWorkerGetResourceUsage,
		rtc.ChannelRequestBodyRouterDump,
		rtc.ChannelRequestBodyWebRtcServerDump,
		rtc.ChannelRequestBodyTransportDump,
		rtc.ChannelRequestBodyTransportGetStats,
		rtc.ChannelRequestBodyWebRtcTransportRestartIce,
		rtc.ChannelRequestBodyRtpObserverPause,
		rtc.ChannelRequestBodyRtpObserverResume,
		rtc.ChannelRequestBodyProducerDump,
		rtc.ChannelRequestBodyProducerGetStats,
		rtc.ChannelRequestBodyProducerPause,
		rtc.ChannelRequestBodyProducerResume,
		rtc.ChannelRequestBodyConsumerDump,
		rtc.ChannelRequestBodyConsumerGetStats,
		rtc.ChannelRequestBodyConsumerPause,
		rtc.ChannelRequestBodyConsumerResume,
		rtc.ChannelRequestBodyConsumerRequestKeyFrame,
		rtc.ChannelRequestBodyDataProducerDump,
		rtc.ChannelRequestBodyDataProducerGetStats,
		rtc.ChannelRequestBodyDataProducerPause,
		rtc.ChannelRequestBodyDataProducerResume,
		rtc.ChannelRequestBodyDataConsumerDump,
		rtc.ChannelRequestBodyDataConsumerGetStats,
		rtc.ChannelRequestBodyDataConsumerPause,
		rtc.ChannelRequestBodyDataConsumerResume,
		rtc.ChannelRequestBodyDataConsumerGetBufferedAmount,
	}

	for _, method := range methods {
		body := requestBodyFor(method, nil)

		if body.Type != method {
			t.Errorf("requestBodyFor(%v).Type = %v, want the method", method, body.Type)
		}

		if body.Value == nil {
			t.Errorf(
				"requestBodyFor(%v).Value = nil, want the empty request table — the generated Pack() would panic",
				method,
			)
		}
	}
}
