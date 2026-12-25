package mediasoup

import (
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
)

// bodyAs must report a mismatched response body as an error instead of
// panicking, since the union member is chosen by the worker (a different build
// or a schema change can return another type).
func TestBodyAsRejectsWrongType(t *testing.T) {
	resp := &rtc.ChannelRequestResponseT{
		Id: 1,
		Body: &rtc.ChannelRequestResponseBodyT{
			Type:  rtc.ChannelRequestResponseBodyProducerDump,
			Value: &rtc.ProducerDumpT{Id: "p1"},
		},
	}

	if _, err := bodyAs[rtc.ConsumerDumpT](resp); err == nil {
		t.Error("bodyAs() error = nil for a mismatched body type, want an error")
	}
}

// bodyAs must succeed for the matching type.
func TestBodyAsAcceptsMatchingType(t *testing.T) {
	resp := &rtc.ChannelRequestResponseT{
		Id: 1,
		Body: &rtc.ChannelRequestResponseBodyT{
			Type:  rtc.ChannelRequestResponseBodyProducerDump,
			Value: &rtc.ProducerDumpT{Id: "p1"},
		},
	}

	body, err := bodyAs[rtc.ProducerDumpT](resp)
	if err != nil {
		t.Fatalf("bodyAs() error = %v, want nil", err)
	}
	if body.Id != "p1" {
		t.Errorf("body.Id = %q, want p1", body.Id)
	}
}

// bodyAs must not panic on a nil response or a nil body.
func TestBodyAsHandlesNil(t *testing.T) {
	if _, err := bodyAs[rtc.ProducerDumpT](nil); err == nil {
		t.Error("bodyAs(nil) error = nil, want an error")
	}

	if _, err := bodyAs[rtc.ProducerDumpT](&rtc.ChannelRequestResponseT{}); err == nil {
		t.Error("bodyAs(no body) error = nil, want an error")
	}
}

// notifyBodyAs must report a mismatch so the notification is skipped instead of
// panicking the readLoop goroutine.
func TestNotifyBodyAsRejectsWrongType(t *testing.T) {
	n := &Notification{
		Event: EventPRODUCER_SCORE,
		Value: &rtc.ProducerVideoOrientationChangeNotificationT{Camera: true},
	}

	if _, ok := notifyBodyAs[rtc.ProducerScoreNotificationT](n); ok {
		t.Error("notifyBodyAs() ok = true for a mismatched body type, want false")
	}
}

// notifyBodyAs must handle a nil notification or body without panicking.
func TestNotifyBodyAsHandlesNil(t *testing.T) {
	if _, ok := notifyBodyAs[rtc.ProducerScoreNotificationT](nil); ok {
		t.Error("notifyBodyAs(nil) ok = true, want false")
	}

	n := &Notification{Event: EventPRODUCER_SCORE}
	if _, ok := notifyBodyAs[rtc.ProducerScoreNotificationT](n); ok {
		t.Error("notifyBodyAs(no body) ok = true, want false")
	}
}

// dispatchMessage must recover from a panic raised while handling a message:
// otherwise it would unwind readLoop, whose deferred Close() tears down a live
// worker and fails every in-flight request. The Node.js Channel wraps the same
// dispatch in a try/catch.
func TestDispatchMessageRecoversFromPanic(t *testing.T) {
	ch := lifecycleChannel()

	// The metrics hook runs inside dispatchMessage, so it is the simplest way
	// to make the dispatch path blow up. It stands for every panic that can
	// happen in there: a malformed frame, a bad union member, a user callback
	// that is not called through the (panicking-safe) event emitter.
	ch.metrics.OnMessage = func(ChannelMessageMetric) {
		panic("boom inside dispatchMessage")
	}

	msg := &rtc.ChannelSocketMessageT{
		Data: &rtc.ChannelSocketMessageBodyT{
			Type:  rtc.ChannelSocketMessageBodyChannelRequestResponse,
			Value: &rtc.ChannelRequestResponseT{Id: 1},
		},
	}

	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("dispatchMessage() let a panic escape: %v", r)
		}
	}()

	ch.dispatchMessage(msg, 0)
}

// statsFromFbs must decode every StatsCollectorStatsData member and skip the
// ones it does not know, as the Node.js statsFromFbs() does (it throws there).
func TestStatsFromFbsDecodesEveryMember(t *testing.T) {
	resp := &rtc.StatsCollectorGetStatsResponseT{
		Stats: []*rtc.StatsCollectorStatsT{
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type: rtc.StatsCollectorStatsDataTransportStats,
					Value: &rtc.TransportStatsT{
						Id:             "transport-1",
						RecvBitrate:    1000,
						SendBitrate:    2000,
						RecvRtpBitrate: 3000,
						SendRtpBitrate: 4000,
					},
				},
			},
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type: rtc.StatsCollectorStatsDataDataConsumerStats,
					Value: &rtc.DataConsumerStatsT{
						Id:           "dc-1",
						Label:        "label",
						MessagesSent: 3,
					},
				},
			},
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type: rtc.StatsCollectorStatsDataCodecStats,
					Value: &rtptypes.CodecStatsT{
						Id:          "codec-1",
						PayloadType: 111,
						MimeType:    "audio/opus",
						ClockRate:   48000,
					},
				},
			},
			// An unknown member: it must be skipped, not panic.
			{
				Data: &rtc.StatsCollectorStatsDataT{
					Type: rtc.StatsCollectorStatsDataNONE,
				},
			},
		},
	}

	stats := statsFromFbs(resp)

	if len(stats) != 3 {
		t.Fatalf("statsFromFbs() = %d entries, want 3", len(stats))
	}

	transport, ok := stats[0].(TransportStats)
	if !ok {
		t.Fatalf("stats[0] = %T, want TransportStats", stats[0])
	}
	if transport.ID != "transport-1" || transport.Type != "transport" {
		t.Errorf("transport stats = %+v", transport)
	}
	if transport.RecvRtpBitrate != 3000 {
		t.Errorf("RecvRtpBitrate = %d, want 3000", transport.RecvRtpBitrate)
	}

	dataConsumer, ok := stats[1].(DataConsumerStats)
	if !ok {
		t.Fatalf("stats[1] = %T, want DataConsumerStats", stats[1])
	}
	if dataConsumer.Type != "data-consumer" {
		t.Errorf("data consumer type = %q, want data-consumer", dataConsumer.Type)
	}

	codec, ok := stats[2].(CodecStats)
	if !ok {
		t.Fatalf("stats[2] = %T, want CodecStats", stats[2])
	}
	if codec.MimeType != "audio/opus" || codec.ClockRate != 48000 {
		t.Errorf("codec stats = %+v", codec)
	}
}

// statsFromFbs must not panic on nil input.
func TestStatsFromFbsHandlesNil(t *testing.T) {
	if got := statsFromFbs(nil); got != nil {
		t.Errorf("statsFromFbs(nil) = %v, want nil", got)
	}
}
