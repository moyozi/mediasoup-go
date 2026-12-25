package mediasoup

import (
	"fmt"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
)

// NotificationEvent identifies what a worker notification carries.
//
// The FlatBuffers schema expresses this as the ChannelNotificationBody union
// (the notification has a body_type tag instead of a separate event enum, as
// the pre-3.40 schema did). The names here keep the SDK-facing vocabulary the
// rest of the code was written against (NotificationEventProducerScore and so
// on) so a notification is still matched by one value.
type NotificationEvent = rtc.ChannelNotificationBody

// The notification bodies, one per ChannelNotificationBody union member.
const (
	EventWORKER_CLOSE                              = rtc.ChannelNotificationBodyWorkerClose
	EventWORKER_RUNNING                            = rtc.ChannelNotificationBodyWorkerRunning
	EventTRANSPORT_SEND_RTCP                       = rtc.ChannelNotificationBodyTransportSendRtcp
	EventPRODUCER_SEND                             = rtc.ChannelNotificationBodyProducerSend
	EventDATAPRODUCER_SEND                         = rtc.ChannelNotificationBodyDataProducerSend
	EventTRANSPORT_SCTP_STATE_CHANGE               = rtc.ChannelNotificationBodyTransportSctpStateChange
	EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES    = rtc.ChannelNotificationBodyTransportSctpNegotiatedCapabilities
	EventTRANSPORT_TRACE                           = rtc.ChannelNotificationBodyTransportTrace
	EventWEBRTCTRANSPORT_ICE_SELECTED_TUPLE_CHANGE = rtc.ChannelNotificationBodyWebRtcTransportIceSelectedTupleChange
	EventWEBRTCTRANSPORT_ICE_STATE_CHANGE          = rtc.ChannelNotificationBodyWebRtcTransportIceStateChange
	EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE         = rtc.ChannelNotificationBodyWebRtcTransportDtlsStateChange
	EventPLAINTRANSPORT_TUPLE                      = rtc.ChannelNotificationBodyPlainTransportTuple
	EventPLAINTRANSPORT_RTCP_TUPLE                 = rtc.ChannelNotificationBodyPlainTransportRtcpTuple
	EventDIRECTTRANSPORT_RTCP                      = rtc.ChannelNotificationBodyDirectTransportRtcp
	EventAUDIOLEVELOBSERVER_VOLUMES                = rtc.ChannelNotificationBodyAudioLevelObserverVolumes
	EventAUDIOLEVELOBSERVER_SILENCE                = rtc.ChannelNotificationBodyAudioLevelObserverSilence
	EventACTIVESPEAKEROBSERVER_DOMINANT_SPEAKER    = rtc.ChannelNotificationBodyActiveSpeakerObserverDominantSpeaker
	EventPRODUCER_SCORE                            = rtc.ChannelNotificationBodyProducerScore
	EventPRODUCER_TRACE                            = rtc.ChannelNotificationBodyProducerTrace
	EventPRODUCER_VIDEO_ORIENTATION_CHANGE         = rtc.ChannelNotificationBodyProducerVideoOrientationChange
	EventCONSUMER_PRODUCER_PAUSE                   = rtc.ChannelNotificationBodyConsumerProducerPause
	EventCONSUMER_PRODUCER_RESUME                  = rtc.ChannelNotificationBodyConsumerProducerResume
	EventCONSUMER_PRODUCER_CLOSE                   = rtc.ChannelNotificationBodyConsumerProducerClose
	EventCONSUMER_LAYERS_CHANGE                    = rtc.ChannelNotificationBodyConsumerLayersChange
	EventCONSUMER_RTP                              = rtc.ChannelNotificationBodyConsumerRtp
	EventCONSUMER_SCORE                            = rtc.ChannelNotificationBodyConsumerScore
	EventCONSUMER_TRACE                            = rtc.ChannelNotificationBodyConsumerTrace
	EventDATACONSUMER_BUFFERED_AMOUNT_LOW          = rtc.ChannelNotificationBodyDataConsumerBufferedAmountLow
	EventDATACONSUMER_SCTP_SENDBUFFER_FULL         = rtc.ChannelNotificationBodyDataConsumerSctpSendBufferFull
	EventDATACONSUMER_DATAPRODUCER_PAUSE           = rtc.ChannelNotificationBodyDataConsumerDataProducerPause
	EventDATACONSUMER_DATAPRODUCER_RESUME          = rtc.ChannelNotificationBodyDataConsumerDataProducerResume
	EventDATACONSUMER_DATAPRODUCER_CLOSE           = rtc.ChannelNotificationBodyDataConsumerDataProducerClose
	EventDATACONSUMER_MESSAGE                      = rtc.ChannelNotificationBodyDataConsumerMessage
)

// Notification is a worker notification as the SDK dispatches it.
//
// It mirrors the pre-3.40 FBS Notification table (handlerId + event + body) on
// top of the 3.40 ChannelNotification table, whose body carries the union tag
// instead of a separate event field. Keeping a single struct here means a
// listener still switches on one value (n.Event) and reads one body (n.Body),
// which is how every handleWorkerNotifications() in this package is written.
type Notification struct {
	// HandlerId is the id the worker addressed the notification to: a router,
	// transport, producer, consumer, dataProducer, dataConsumer or observer id.
	HandlerId string

	// Event is the ChannelNotificationBody union tag of Body.
	Event NotificationEvent

	// Value is the unpacked notification body. Its concrete type is decided by
	// Event: for EventPRODUCER_SCORE it is *rtc.ProducerScoreNotificationT and
	// so on. Use notifyBodyAs[T] to read it safely.
	Value any
}

// notificationFromFbs converts a decoded ChannelNotification into the
// SDK-facing Notification.
func notificationFromFbs(fbs *rtc.ChannelNotificationT) *Notification {
	if fbs == nil {
		return nil
	}

	n := &Notification{HandlerId: fbs.HandlerId}

	if fbs.Body != nil {
		n.Event = fbs.Body.Type
		n.Value = fbs.Body.Value
	}

	return n
}

// notificationEventName returns the ChannelNotificationBody enum name, for logs
// and metrics. It is the counterpart of the Node.js
// `FbsChannelNotificationBody[event]` interpolation.
//
// The 3.40 schema renamed every union member from SCREAMING_SNAKE to
// PascalCase ("WORKER_CLOSE" is now "WorkerClose"), and that PascalCase name is
// what this SDK exposes in RPCNotifyMetric.Event (a Prometheus label value and
// an OTel attribute in the examples). The schema name is used as is: no
// translation back to the pre-3.40 spelling.
func notificationEventName(event NotificationEvent) string {
	if name, ok := rtc.EnumNamesChannelNotificationBody[event]; ok {
		return name
	}

	return fmt.Sprintf("EVENT_%d", event)
}
