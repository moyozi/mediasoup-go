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

	"github.com/moyozi/mediasoup/internal/FBS/Log"
	fbsMessage "github.com/moyozi/mediasoup/internal/FBS/Message"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
	"github.com/moyozi/mediasoup/internal/FBS/Response"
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

	// requestTimeout bounds how long Request() waits for a response. The
	// worker answers synchronously on its libuv loop, so a request that never
	// gets a reply means the worker died or never handled it; without this the
	// caller would block forever.
	requestTimeout = 10 * time.Second
)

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
	events.EventEmmiter[*Notification.NotificationT]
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
		EventEmmiter:   events.New[*Notification.NotificationT](),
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
			s.setResponse(&Response.ResponseT{
				Accepted: false,
				Error:    "ChannelClosedError",
				Reason:   "channel closed, response never arrived",
			})
			delete(c.sents, id)
		}
		c.sentsMutex.Unlock()
	}
}

func (c *Channel) Notify(
	event Notification.Event,
	body *Notification.BodyT,
	handleId string,
) (retErr error) {
	startedAt := time.Now()
	defer func() {
		c.recordNotify(RPCNotifyMetric{
			Event:    event.String(),
			Duration: time.Since(startedAt),
			Err:      retErr,
		})
	}()

	m := &fbsMessage.MessageT{
		Data: &fbsMessage.BodyT{
			Type: fbsMessage.BodyNotification,
			Value: &Notification.NotificationT{
				HandlerId: handleId,
				Event:     event,
				Body:      body,
			},
		},
	}

	return c.writeMessage(m)
}

// writeMessage serializes one FlatBuffers frame and writes it atomically.
// A write lock is required because a frame may exceed PIPE_BUF, in which case
// concurrent writes to the worker pipe could interleave and corrupt the stream.
func (c *Channel) writeMessage(m *fbsMessage.MessageT) error {
	b := flatbuffers.NewBuilder(0)
	b.FinishSizePrefixed(m.Pack(b))

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	_, err := c.producerSocket.Write(b.FinishedBytes())
	return err
}

func (c *Channel) Request(
	method Request.Method,
	body *Request.BodyT,
	handleId string,
) (_ *Response.ResponseT, retErr error) {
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

	id := c.nextId.Add(1)
	if id == 0 {
		// Skip the reserved 0 id after uint32 wraparound.
		id = c.nextId.Add(1)
	}
	m := &fbsMessage.MessageT{
		Data: &fbsMessage.BodyT{
			Type: fbsMessage.BodyRequest,
			Value: &Request.RequestT{
				Id:        id,
				HandlerId: handleId,
				Method:    method,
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
	c.addsent(s)
	defer c.removesent(id)

	if err := c.writeMessage(m); err != nil {
		return nil, err
	}

	timer := time.NewTimer(requestTimeout)
	defer timer.Stop()

	select {
	case <-notify:
		resp := s.getResponse()
		if resp == nil {
			return nil, fmt.Errorf("request got no response [method:%d, handlerId:%s]", method, handleId)
		}
		if resp.Accepted {
			return resp, nil
		}
		return nil, errors.New(resp.Reason)

	case <-timer.C:
		timedOut = true
		return nil, fmt.Errorf("request timeout [method:%d, handlerId:%s]", method, handleId)
	}
}

func requestMethodName(method Request.Method) string {
	if name, ok := Request.EnumNamesMethod[method]; ok {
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
		msg := fbsMessage.GetSizePrefixedRootAsMessage(data, 0)
		msgT := msg.UnPack()
		switch msgT.Data.Type {
		case fbsMessage.BodyLog:
			logT := msgT.Data.Value.(*Log.LogT)
			event := ""
			if len(logT.Data) > 0 {
				event = string(logT.Data[0])
			}
			c.recordMessage(ChannelMessageMetric{Kind: "log", Event: event, Size: len(data)})
			c.processLog(c.pid, logT)
		case fbsMessage.BodyNotification:
			notification := msgT.Data.Value.(*Notification.NotificationT)
			c.recordMessage(ChannelMessageMetric{
				Kind:  "notification",
				Event: notification.Event.String(),
				Size:  len(data),
			})
			c.processNotification(notification)
		case fbsMessage.BodyResponse:
			c.recordMessage(ChannelMessageMetric{Kind: "response", Size: len(data)})
			c.processRespone(msgT.Data.Value.(*Response.ResponseT))
		default:
			c.recordMessage(ChannelMessageMetric{Kind: "unknown", Size: len(data)})
			slog.Debug("unknow message")
		}
	}
}

func (c *Channel) processRespone(response *Response.ResponseT) {
	s := c.getsent(response.Id)
	if s != nil {
		s.setResponse(response)
	}
}

func (c *Channel) processNotification(notification *Notification.NotificationT) {
	switch notification.Event {
	case Notification.EventWORKER_RUNNING:
		c.spawnOnce.Do(func() { close(c.spawnDone) })
	default:
		c.Emit(events.EventName(notification.HandlerId), notification)

	}
}

func (c *Channel) processLog(pid int, msgT *Log.LogT) {
	switch msgT.Data[0] {
	case 'D':
		slog.Debug(msgT.Data, slog.Int("pid", pid))
	case 'W':
		slog.Warn(msgT.Data, slog.Int("pid", pid))
	case 'E':
		slog.Error(msgT.Data, slog.Int("pid", pid))
	case 'X':
		slog.Info(msgT.Data, slog.Int("pid", pid))

	}
}

// sent 表示一个已发出、等待应答的请求。
type sent struct {
	notify   chan struct{}
	id       uint32
	method   Request.Method
	once     sync.Once
	response *Response.ResponseT
}

// setResponse 记录应答并唤醒等待方。第一个到达的应答生效，后续调用忽略。
// 写入 response 发生在 close(notify) 之前，因此 Request 在收到 <-notify
// 之后读取 getResponse() 是安全的（不需要额外互斥锁）。
func (s *sent) setResponse(r *Response.ResponseT) {
	s.once.Do(func() {
		s.response = r
		close(s.notify)
	})
}

// getResponse 读取应答，只能在 <-notify 返回之后调用。
func (s *sent) getResponse() *Response.ResponseT {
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
