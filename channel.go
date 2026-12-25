package mediasoup

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	flatbuffers "github.com/google/flatbuffers/go"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	"github.com/moyozi/mediasoup/internal/events"
)

const intWidth int = int(unsafe.Sizeof(0))

var byteOrder binary.ByteOrder

func ByteOrder() binary.ByteOrder { return byteOrder }

func init() {
	i := int(0x1)
	if v := (*[intWidth]byte)(unsafe.Pointer(&i)); v[0] == 0 {
		byteOrder = binary.BigEndian
	} else {
		byteOrder = binary.LittleEndian
	}
}

const (
	MESSAGE_MAX_LEN = 4194308
	PAYLOAD_MAX_LEN = 4194304

	// defaultRequestTimeout is the initial value of RequestTimeout.
	defaultRequestTimeout = 10 * time.Second
)

// RequestTimeout bounds how long Request() waits for a response. The worker
// answers synchronously on its libuv loop, so a request that never gets a reply
// means the worker died or never handled it; without a bound the caller would
// block forever.
//
// It is a variable so an application can raise it for a worker that is busy
// enough for a Dump/GetStats round trip to exceed the default. Set it before
// issuing requests; it is read once per request.
var RequestTimeout = defaultRequestTimeout

type Channel struct {
	producerSocket *os.File
	consumerSocket *os.File
	r              *bufio.Reader
	spawnDone      chan struct{}
	closed         atomic.Bool
	nextId         atomic.Uint32
	pid            int
	writeMu        sync.Mutex
	spawnOnce      sync.Once
	sentsMutex     sync.RWMutex
	sents          map[uint32]*sent
	metrics        MetricsHooks
	events.EventEmmiter[*Notification]
}

func NewChannel(producerWriter, consumerReader *os.File, hooks ...MetricsHooks) (*Channel, chan struct{}) {
	spawnDone := make(chan struct{})
	var metrics MetricsHooks
	if len(hooks) > 0 {
		metrics = hooks[0]
	}
	c := &Channel{
		producerSocket: producerWriter,
		consumerSocket: consumerReader,
		r:              bufio.NewReader(consumerReader),
		spawnDone:      spawnDone,
		sents:          make(map[uint32]*sent),
		metrics:        metrics,
		EventEmmiter:   events.New[*Notification](),
	}
	go c.readLoop()
	return c, spawnDone
}

func (c *Channel) recordRPCRequest(metric RPCRequestMetric) {
	if fn := c.metrics.OnRPCRequest; fn != nil {
		fn(metric)
	}
}

func (c *Channel) recordNotify(metric RPCNotifyMetric) {
	if fn := c.metrics.OnNotify; fn != nil {
		fn(metric)
	}
}

func (c *Channel) recordMessage(metric ChannelMessageMetric) {
	if fn := c.metrics.OnMessage; fn != nil {
		fn(metric)
	}
}

func (c *Channel) recordWorkerEvent(metric WorkerMetricEvent) {
	if fn := c.metrics.OnWorkerEvent; fn != nil {
		fn(metric)
	}
}

func (c *Channel) SetPid(pid int) {
	c.pid = pid
}

func (c *Channel) Close() {
	if c.closed.CompareAndSwap(false, true) {
		if c.spawnDone != nil {
			c.spawnOnce.Do(func() { close(c.spawnDone) })
		}
		if c.producerSocket != nil {
			c.producerSocket.Close()
		}
		if c.consumerSocket != nil {
			c.consumerSocket.Close()
		}

		// Wake every pending request: the worker is gone, so no response will
		// ever arrive. Mirrors the Node Channel.close() which closes each sent.
		c.sentsMutex.Lock()
		for id, s := range c.sents {
			s.setResponse(&rtc.ChannelRequestResponseT{
				Id: id,
				Error: &rtc.ChannelRequestErrorT{
					Type:   rtc.ChannelRequestErrorTypeGENERIC_ERROR,
					Reason: "channel closed, response never arrived",
				},
			})
			delete(c.sents, id)
		}
		c.sentsMutex.Unlock()
	}
}

func (c *Channel) Notify(
	event NotificationEvent,
	body any,
	handleId string,
) (retErr error) {
	startedAt := time.Now()
	defer func() {
		c.recordNotify(RPCNotifyMetric{
			Event:    notificationEventName(event),
			Duration: time.Since(startedAt),
			Err:      retErr,
		})
	}()

	// Mirrors the Node.js Channel.notify(), which throws WorkerClosedError
	// instead of writing to a destroyed socket. Without this check the caller
	// only gets an opaque "use of closed file" (or, when the write silently
	// succeeds into a dead pipe, no error at all).
	if c.closed.Load() {
		return fmt.Errorf(
			"channel closed, cannot send notification [event:%s]",
			notificationEventName(event),
		)
	}

	m := &rtc.ChannelSocketMessageT{
		Data: &rtc.ChannelSocketMessageBodyT{
			Type: rtc.ChannelSocketMessageBodyChannelNotification,
			Value: &rtc.ChannelNotificationT{
				HandlerId: handleId,
				Body: &rtc.ChannelNotificationBodyT{
					Type:  event,
					Value: notificationBodyOrZero(event, body),
				},
			},
		},
	}

	return c.writeMessage(m)
}

// notificationBodyOrZero returns body, or a zero value of the body type the
// event declares when body is nil.
//
// The generated ChannelNotificationBodyT.Pack() type-asserts t.Value to the
// concrete struct of the union member, so a nil body panics while packing.
// Upstream passes a FlatBuffers offset instead (0 for "no body"), which cannot
// panic; payload-less notifications such as WORKER_CLOSE are sent that way.
// Returning the zero struct keeps the wire shape of such a notification.
func notificationBodyOrZero(event NotificationEvent, body any) any {
	if body != nil {
		return body
	}

	switch event {
	case EventWORKER_CLOSE:
		return &rtc.WorkerCloseNotificationT{}
	case EventWORKER_RUNNING:
		return &rtc.WorkerRunningNotificationT{}
	case EventAUDIOLEVELOBSERVER_SILENCE:
		return &rtc.AudioLevelObserverSilenceNotificationT{}
	case EventDATACONSUMER_SCTP_SENDBUFFER_FULL:
		return &rtc.DataConsumerSctpSendBufferFullNotificationT{}
	case EventCONSUMER_PRODUCER_PAUSE:
		return &rtc.ConsumerProducerPauseNotificationT{}
	case EventCONSUMER_PRODUCER_RESUME:
		return &rtc.ConsumerProducerResumeNotificationT{}
	case EventCONSUMER_PRODUCER_CLOSE:
		return &rtc.ConsumerProducerCloseNotificationT{}
	case EventDATACONSUMER_DATAPRODUCER_PAUSE:
		return &rtc.DataConsumerDataProducerPauseNotificationT{}
	case EventDATACONSUMER_DATAPRODUCER_RESUME:
		return &rtc.DataConsumerDataProducerResumeNotificationT{}
	case EventDATACONSUMER_DATAPRODUCER_CLOSE:
		return &rtc.DataConsumerDataProducerCloseNotificationT{}
	case EventPLAINTRANSPORT_TUPLE:
		return &rtc.PlainTransportTupleNotificationT{}
	case EventPLAINTRANSPORT_RTCP_TUPLE:
		return &rtc.PlainTransportRtcpTupleNotificationT{}
	case EventDIRECTTRANSPORT_RTCP:
		return &rtc.DirectTransportRtcpNotificationT{}
	case EventTRANSPORT_SCTP_STATE_CHANGE:
		return &rtc.TransportSctpStateChangeNotificationT{}
	case EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES:
		return &rtc.TransportSctpNegotiatedCapabilitiesNotificationT{}
	case EventTRANSPORT_TRACE:
		return &rtc.TransportTraceNotificationT{}
	case EventWEBRTCTRANSPORT_ICE_SELECTED_TUPLE_CHANGE:
		return &rtc.WebRtcTransportIceSelectedTupleChangeNotificationT{}
	case EventWEBRTCTRANSPORT_ICE_STATE_CHANGE:
		return &rtc.WebRtcTransportIceStateChangeNotificationT{}
	case EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE:
		return &rtc.WebRtcTransportDtlsStateChangeNotificationT{}
	case EventPRODUCER_SCORE:
		return &rtc.ProducerScoreNotificationT{}
	case EventPRODUCER_TRACE:
		return &rtc.ProducerTraceNotificationT{}
	case EventPRODUCER_VIDEO_ORIENTATION_CHANGE:
		return &rtc.ProducerVideoOrientationChangeNotificationT{}
	case EventCONSUMER_LAYERS_CHANGE:
		return &rtc.ConsumerLayersChangeNotificationT{}
	case EventCONSUMER_RTP:
		return &rtc.ConsumerRtpNotificationT{}
	case EventCONSUMER_SCORE:
		return &rtc.ConsumerScoreNotificationT{}
	case EventCONSUMER_TRACE:
		return &rtc.ConsumerTraceNotificationT{}
	case EventDATACONSUMER_BUFFERED_AMOUNT_LOW:
		return &rtc.DataConsumerBufferedAmountLowNotificationT{}
	case EventDATACONSUMER_MESSAGE:
		return &rtc.DataConsumerMessageNotificationT{}
	case EventAUDIOLEVELOBSERVER_VOLUMES:
		return &rtc.AudioLevelObserverVolumesNotificationT{}
	case EventACTIVESPEAKEROBSERVER_DOMINANT_SPEAKER:
		return &rtc.ActiveSpeakerObserverDominantSpeakerNotificationT{}
	case EventTRANSPORT_SEND_RTCP:
		return &rtc.TransportSendRtcpNotificationT{}
	case EventPRODUCER_SEND:
		return &rtc.ProducerSendNotificationT{}
	case EventDATAPRODUCER_SEND:
		return &rtc.DataProducerSendNotificationT{}
	}

	return body
}

// writeMessage serializes one FlatBuffers frame and writes it atomically.
// A write lock is required because a frame may exceed PIPE_BUF, in which case
// concurrent writes to the worker pipe could interleave and corrupt the stream.
func (c *Channel) writeMessage(m *rtc.ChannelSocketMessageT) error {
	b := flatbuffers.NewBuilder(0)
	b.FinishSizePrefixed(m.Pack(b))

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	_, err := c.producerSocket.Write(b.FinishedBytes())
	return err
}

func (c *Channel) Request(
	method rtc.ChannelRequestBody,
	body *rtc.ChannelRequestBodyT,
	handleId string,
) (_ *rtc.ChannelRequestResponseT, retErr error) {
	startedAt := time.Now()
	timedOut := false
	defer func() {
		c.recordRPCRequest(RPCRequestMetric{
			Method:   requestMethodName(method),
			Duration: time.Since(startedAt),
			Err:      retErr,
			TimedOut: timedOut,
		})
	}()

	// Reject before touching the socket, as the Node.js Channel.request() does.
	// Without it a request issued after Close() would write into a closed pipe
	// and report a misleading write error instead of "channel closed".
	if c.closed.Load() {
		return nil, fmt.Errorf(
			"channel closed, cannot send request [method:%s, handlerId:%s]",
			requestMethodName(method), handleId,
		)
	}

	id := c.nextId.Add(1)
	if id == 0 {
		// Skip the reserved 0 id after uint32 wraparound.
		id = c.nextId.Add(1)
	}
	// The 3.40 schema carries the method as the ChannelRequestBody union tag
	// (body_type), so the tag written on the wire must be the method. A caller
	// that passes no body, or a body whose Type was left at NONE, would
	// otherwise send tag 0 and the worker would answer "unknown method '0'".
	// Node.js passes the method straight to createChannelRequest(), which makes
	// the tag and the method the same value by construction.
	body = requestBodyFor(method, body)
	m := &rtc.ChannelSocketMessageT{
		Data: &rtc.ChannelSocketMessageBodyT{
			Type: rtc.ChannelSocketMessageBodyChannelRequest,
			Value: &rtc.ChannelRequestT{
				Id:        id,
				HandlerId: handleId,
				Body:      body,
			},
		},
	}
	// Only marshal the request for logging when debug level is enabled, since
	// this is done for every single request.
	if slog.Default().Enabled(context.Background(), slog.LevelDebug) {
		d, _ := json.Marshal(m)
		slog.Debug("request", "data", string(d))
	}

	notify := make(chan struct{})
	s := &sent{id: id, method: method, notify: notify}

	// The sent must be registered BEFORE the request is written to the socket.
	// readLoop() runs in its own goroutine, so the worker may answer before the
	// write call even returns: registering afterwards would make that response
	// find no pending sent, drop it, and leave this call blocked until it times
	// out with a bogus "request timeout". Node.js registers the sent before
	// yielding to the event loop, so it cannot lose the response either.
	c.addsent(s)
	defer c.removesent(id)

	if err := c.writeMessage(m); err != nil {
		return nil, err
	}

	timer := time.NewTimer(RequestTimeout)
	defer timer.Stop()

	select {
	case <-notify:
		resp := s.getResponse()
		if resp == nil {
			return nil, fmt.Errorf("request got no response [method:%d, handlerId:%s]", method, handleId)
		}
		// A response with no error is an accepted one (the pre-3.40 schema
		// carried an explicit accepted flag; the 3.40 one only carries the
		// error, as the Node.js processResponse() reads it).
		if resp.Error == nil {
			return resp, nil
		}

		return nil, errors.New(resp.Error.Reason)

	case <-timer.C:
		timedOut = true
		return nil, fmt.Errorf("request timeout [method:%d, handlerId:%s]", method, handleId)
	}
}

// requestBodyFor returns the ChannelRequestBody the worker must decode for
// method.
//
// The 3.40 schema expresses the method as the body union tag, and the generated
// ChannelRequestT.Pack() writes that tag from Body.Type. A nil body, or a body
// left at NONE, therefore goes out as tag 0 and the worker rejects the frame
// with "unknown method '0'". This helper fills in the tag (and, for the
// payload-less requests, the empty request table the schema still declares).
func requestBodyFor(method rtc.ChannelRequestBody, body *rtc.ChannelRequestBodyT) *rtc.ChannelRequestBodyT {
	if body != nil && body.Type == method && body.Value != nil {
		return body
	}

	if body == nil {
		body = &rtc.ChannelRequestBodyT{}
	}

	body.Type = method

	if body.Value == nil {
		body.Value = emptyRequestBody(method)
	}

	return body
}

// emptyRequestBody returns the payload table of a request that carries no
// field, or nil when the method has one (the caller is then at fault for not
// passing it).
func emptyRequestBody(method rtc.ChannelRequestBody) any {
	switch method {
	// The requests below are declared in the schema as tables with no field, so
	// the payload the wire still needs is the zero table of that type.
	case rtc.ChannelRequestBodyWorkerDump:
		return &rtc.WorkerDumpRequestT{}
	case rtc.ChannelRequestBodyWorkerGetResourceUsage:
		return &rtc.WorkerGetResourceUsageRequestT{}
	case rtc.ChannelRequestBodyRouterDump:
		return &rtc.RouterDumpRequestT{}
	case rtc.ChannelRequestBodyWebRtcServerDump:
		return &rtc.WebRtcServerDumpRequestT{}
	case rtc.ChannelRequestBodyTransportDump:
		return &rtc.TransportDumpRequestT{}
	case rtc.ChannelRequestBodyTransportGetStats:
		return &rtc.TransportGetStatsRequestT{}
	case rtc.ChannelRequestBodyWebRtcTransportRestartIce:
		return &rtc.WebRtcTransportRestartIceRequestT{}
	case rtc.ChannelRequestBodyRtpObserverPause:
		return &rtc.RtpObserverPauseRequestT{}
	case rtc.ChannelRequestBodyRtpObserverResume:
		return &rtc.RtpObserverResumeRequestT{}
	case rtc.ChannelRequestBodyProducerDump:
		return &rtc.ProducerDumpRequestT{}
	case rtc.ChannelRequestBodyProducerGetStats:
		return &rtc.ProducerGetStatsRequestT{}
	case rtc.ChannelRequestBodyProducerPause:
		return &rtc.ProducerPauseRequestT{}
	case rtc.ChannelRequestBodyProducerResume:
		return &rtc.ProducerResumeRequestT{}
	case rtc.ChannelRequestBodyConsumerDump:
		return &rtc.ConsumerDumpRequestT{}
	case rtc.ChannelRequestBodyConsumerGetStats:
		return &rtc.ConsumerGetStatsRequestT{}
	case rtc.ChannelRequestBodyConsumerPause:
		return &rtc.ConsumerPauseRequestT{}
	case rtc.ChannelRequestBodyConsumerResume:
		return &rtc.ConsumerResumeRequestT{}
	case rtc.ChannelRequestBodyConsumerRequestKeyFrame:
		return &rtc.ConsumerRequestKeyFrameRequestT{}
	case rtc.ChannelRequestBodyDataProducerDump:
		return &rtc.DataProducerDumpRequestT{}
	case rtc.ChannelRequestBodyDataProducerGetStats:
		return &rtc.DataProducerGetStatsRequestT{}
	case rtc.ChannelRequestBodyDataProducerPause:
		return &rtc.DataProducerPauseRequestT{}
	case rtc.ChannelRequestBodyDataProducerResume:
		return &rtc.DataProducerResumeRequestT{}
	case rtc.ChannelRequestBodyDataConsumerDump:
		return &rtc.DataConsumerDumpRequestT{}
	case rtc.ChannelRequestBodyDataConsumerGetStats:
		return &rtc.DataConsumerGetStatsRequestT{}
	case rtc.ChannelRequestBodyDataConsumerPause:
		return &rtc.DataConsumerPauseRequestT{}
	case rtc.ChannelRequestBodyDataConsumerResume:
		return &rtc.DataConsumerResumeRequestT{}
	case rtc.ChannelRequestBodyDataConsumerGetBufferedAmount:
		return &rtc.DataConsumerGetBufferedAmountRequestT{}
	}

	return nil
}

// requestMethodName returns the ChannelRequestBody enum name, for logs and
// metrics. It is the counterpart of the Node.js
// `FbsChannelRequestBody[method]` interpolation.
//
// The name is the FlatBuffers enum member itself (PascalCase since the 3.40
// schema, e.g. "WorkerDump"); RPCRequestMetric.Method exposes it as is.
func requestMethodName(method rtc.ChannelRequestBody) string {
	if name, ok := rtc.EnumNamesChannelRequestBody[method]; ok {
		return name
	}

	return fmt.Sprintf("METHOD_%d", method)
}

func (c *Channel) readLoop() error {
	defer func() {
		if !c.closed.Load() {
			slog.Info("readLoop end")
		}
		c.Close()
	}()
	for {
		if c.closed.Load() {
			return nil
		}
		l, err := c.r.Peek(4)
		if err != nil {
			if !c.closed.Load() {
				slog.Error("peek error", "error", err)
			}
			return err
		}
		length := byteOrder.Uint32(l)
		if length > PAYLOAD_MAX_LEN {
			return errors.New("playload is too big")
		}
		data := make([]byte, length+4)
		_, err = io.ReadFull(c.r, data)
		if err != nil {
			return err
		}
		msg := rtc.GetSizePrefixedRootAsChannelSocketMessage(data, 0)
		msgT := msg.UnPack()
		if msgT == nil || msgT.Data == nil {
			c.recordMessage(ChannelMessageMetric{Kind: "unknown", Size: len(data)})
			slog.Debug("empty message")
			continue
		}
		c.dispatchMessage(msgT, len(data))
	}
}

// dispatchMessage handles one decoded message from the worker.
//
// It recovers from any panic raised while handling it: the Node.js Channel
// wraps the same dispatch in a try/catch ("received invalid message from the
// worker process"), and without an equivalent here a malformed frame (or a
// listener callback that panics) would kill readLoop, whose deferred Close()
// then tears the whole channel down — losing every in-flight request and
// silently detaching a live worker.
func (c *Channel) dispatchMessage(msgT *rtc.ChannelSocketMessageT, frameSize int) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error(
				"received invalid message from the worker process",
				slog.Any("panic", r),
				slog.Int("size", frameSize),
			)
		}
	}()

	switch msgT.Data.Type {
	case rtc.ChannelSocketMessageBodyChannelSocketLog:
		logT, _ := msgT.Data.Value.(*rtc.ChannelSocketLogT)
		event := ""
		if logT != nil && len(logT.Data) > 0 {
			event = string(logT.Data[0])
		}
		c.recordMessage(ChannelMessageMetric{Kind: "log", Event: event, Size: frameSize})
		c.processLog(c.pid, logT)
	case rtc.ChannelSocketMessageBodyChannelNotification:
		fbsNotification, ok := msgT.Data.Value.(*rtc.ChannelNotificationT)
		if !ok || fbsNotification == nil {
			c.recordMessage(ChannelMessageMetric{Kind: "unknown", Size: frameSize})
			slog.Error("unexpected notification body")

			return
		}
		notification := notificationFromFbs(fbsNotification)
		c.recordMessage(ChannelMessageMetric{
			Kind:  "notification",
			Event: notificationEventName(notification.Event),
			Size:  frameSize,
		})
		c.processNotification(notification)
	case rtc.ChannelSocketMessageBodyChannelRequestResponse:
		c.recordMessage(ChannelMessageMetric{Kind: "response", Size: frameSize})
		response, _ := msgT.Data.Value.(*rtc.ChannelRequestResponseT)
		c.processRespone(response)
	default:
		c.recordMessage(ChannelMessageMetric{Kind: "unknown", Size: frameSize})
		slog.Debug("unknow message")
	}
}

func (c *Channel) processRespone(response *rtc.ChannelRequestResponseT) {
	if response == nil {
		return
	}

	s := c.getsent(response.Id)
	if s != nil {
		s.setResponse(response)
	}
}

func (c *Channel) processNotification(notification *Notification) {
	if notification == nil {
		return
	}

	switch notification.Event {
	case EventWORKER_RUNNING:
		c.spawnOnce.Do(func() { close(c.spawnDone) })
	default:
		c.Emit(events.EventName(notification.HandlerId), notification)
	}
}

func (c *Channel) processLog(pid int, msgT *rtc.ChannelSocketLogT) {
	// An empty log payload has no level byte. Indexing it blindly would panic
	// readLoop, and because readLoop's defer calls Close(), that single
	// malformed frame would tear the whole worker channel down.
	if msgT == nil || len(msgT.Data) == 0 {
		return
	}

	// The level byte is stripped, as the Node.js Channel does with
	// logData.slice(1): otherwise every message would be printed with its
	// level prefix still attached.
	message := msgT.Data[1:]

	switch msgT.Data[0] {
	case 'D':
		slog.Debug(message, slog.Int("pid", pid))
	case 'W':
		slog.Warn(message, slog.Int("pid", pid))
	case 'E':
		slog.Error(message, slog.Int("pid", pid))
	case 'X':
		slog.Info(message, slog.Int("pid", pid))

	}
}

// sent 表示一个已发出、等待应答的请求。
type sent struct {
	notify   chan struct{}
	id       uint32
	method   rtc.ChannelRequestBody
	once     sync.Once
	response *rtc.ChannelRequestResponseT
}

// setResponse 记录应答并唤醒等待方。第一个到达的应答生效，后续调用忽略。
// 写入 response 发生在 close(notify) 之前，因此 Request 在收到 <-notify
// 之后读取 getResponse() 是安全的（不需要额外互斥锁）。
func (s *sent) setResponse(r *rtc.ChannelRequestResponseT) {
	s.once.Do(func() {
		s.response = r
		close(s.notify)
	})
}

// getResponse 读取应答，只能在 <-notify 返回之后调用。
func (s *sent) getResponse() *rtc.ChannelRequestResponseT {
	return s.response
}

func (c *Channel) addsent(s *sent) {
	c.sentsMutex.Lock()
	c.sents[s.id] = s
	c.sentsMutex.Unlock()
}

func (c *Channel) getsent(id uint32) *sent {
	c.sentsMutex.RLock()
	x := c.sents[id]
	c.sentsMutex.RUnlock()
	return x
}

func (c *Channel) removesent(id uint32) {
	c.sentsMutex.Lock()
	delete(c.sents, id)
	c.sentsMutex.Unlock()
}
