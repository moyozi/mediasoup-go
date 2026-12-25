package mediasoup

import (
	"strconv"
	"testing"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
)

// The 3.40 FlatBuffers schema renamed every ChannelRequestBody and
// ChannelNotificationBody member from SCREAMING_SNAKE to PascalCase
// ("WORKER_DUMP" became "WorkerDump"). RPCRequestMetric.Method and
// RPCNotifyMetric.Event are exported and end up as a Prometheus label value and
// an OTel attribute, so the SDK reports the schema name as is: the metric
// vocabulary follows the schema instead of translating back.
//
// These tests pin that the reported name is exactly the schema's enum name, so
// a schema upgrade cannot change the metric names silently.

// TestRequestMethodNamesUseTheSchemaNames verifies that every request method
// reports the ChannelRequestBody enum member name.
func TestRequestMethodNamesUseTheSchemaNames(t *testing.T) {
	tests := []struct {
		method rtc.ChannelRequestBody
		want   string
	}{
		{rtc.ChannelRequestBodyWorkerDump, "WorkerDump"},
		{rtc.ChannelRequestBodyTransportProduce, "TransportProduce"},
		{rtc.ChannelRequestBodyRouterCreateWebRtcTransport, "RouterCreateWebRtcTransport"},
		{rtc.ChannelRequestBodyWebRtcTransportConnect, "WebRtcTransportConnect"},
		{rtc.ChannelRequestBodyWebRtcServerDump, "WebRtcServerDump"},
		{rtc.ChannelRequestBodyRtpObserverPause, "RtpObserverPause"},
		{rtc.ChannelRequestBodyDataConsumerSend, "DataConsumerSend"},
		{
			rtc.ChannelRequestBodyDataConsumerSetBufferedAmountLowThreshold,
			"DataConsumerSetBufferedAmountLowThreshold",
		},
		{rtc.ChannelRequestBodyConsumerRequestKeyFrame, "ConsumerRequestKeyFrame"},
	}

	for _, tc := range tests {
		if got := requestMethodName(tc.method); got != tc.want {
			t.Errorf("requestMethodName(%v) = %q, want %q", tc.method, got, tc.want)
		}
	}
}

// TestRequestMethodNamesCoverEveryMethod verifies that requestMethodName
// reports the schema's enum name for every member and never falls through to
// the "METHOD_<n>" fallback: a member added by a future schema must not start
// emitting a numeric method name.
func TestRequestMethodNamesCoverEveryMethod(t *testing.T) {
	for method, enumName := range rtc.EnumNamesChannelRequestBody {
		if enumName == "NONE" {
			continue
		}

		got := requestMethodName(method)
		if got == "" {
			t.Errorf("requestMethodName(%s) = %q, want a name", enumName, got)
		}

		if want := "METHOD_" + strconv.Itoa(int(method)); got == want {
			t.Errorf(
				"requestMethodName(%s) fell back to %q, want the schema enum name",
				enumName,
				got,
			)
		}

		if got != enumName {
			t.Errorf("requestMethodName(%s) = %q, want the schema enum name", enumName, got)
		}
	}
}

// TestNotificationEventNamesUseTheSchemaNames verifies that every notification
// reports the ChannelNotificationBody enum member name.
func TestNotificationEventNamesUseTheSchemaNames(t *testing.T) {
	tests := []struct {
		event NotificationEvent
		want  string
	}{
		{EventWORKER_CLOSE, "WorkerClose"},
		{EventWORKER_RUNNING, "WorkerRunning"},
		{EventCONSUMER_SCORE, "ConsumerScore"},
		{EventCONSUMER_LAYERS_CHANGE, "ConsumerLayersChange"},
		{EventWEBRTCTRANSPORT_ICE_STATE_CHANGE, "WebRtcTransportIceStateChange"},
		{EventPLAINTRANSPORT_RTCP_TUPLE, "PlainTransportRtcpTuple"},
		{EventDIRECTTRANSPORT_RTCP, "DirectTransportRtcp"},
		{EventAUDIOLEVELOBSERVER_VOLUMES, "AudioLevelObserverVolumes"},
		{EventACTIVESPEAKEROBSERVER_DOMINANT_SPEAKER, "ActiveSpeakerObserverDominantSpeaker"},
		{EventDATACONSUMER_BUFFERED_AMOUNT_LOW, "DataConsumerBufferedAmountLow"},
		{EventDATACONSUMER_DATAPRODUCER_CLOSE, "DataConsumerDataProducerClose"},
	}

	for _, tc := range tests {
		if got := notificationEventName(tc.event); got != tc.want {
			t.Errorf("notificationEventName(%v) = %q, want %q", tc.event, got, tc.want)
		}
	}
}

// TestNotificationEventNamesCoverEveryEvent verifies that notificationEventName
// reports the schema's enum name for every member and never falls through to
// the "EVENT_<n>" fallback.
func TestNotificationEventNamesCoverEveryEvent(t *testing.T) {
	for event, enumName := range rtc.EnumNamesChannelNotificationBody {
		if enumName == "NONE" {
			continue
		}

		got := notificationEventName(event)
		if want := "EVENT_" + strconv.Itoa(int(event)); got == want {
			t.Errorf(
				"notificationEventName(%s) fell back to %q, want the schema enum name",
				enumName,
				got,
			)
		}

		if got != enumName {
			t.Errorf("notificationEventName(%s) = %q, want the schema enum name", enumName, got)
		}
	}
}
