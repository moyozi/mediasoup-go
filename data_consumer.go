package mediasoup

import (
	"strings"
	"sync"

	dataconsumer "github.com/moyozi/mediasoup/internal/FBS/DataConsumer"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ DataConsumer = &dataConsumerImpl{}

type DataConsumerData struct {
	dataProducerId             string
	typ                        DataConsumerType
	sctpStreamParameters       *SctpStreamParameters
	lable                      string
	protocol                   string
	bufferedAmountLowThreshold uint32
}
type DataConsumerInternal struct {
	TransportInternal
	dataConsumerId string
}

type dataConsumerImpl struct {
	DataConsumerInternal
	channel *Channel
	data    *DataConsumerData

	// stateMu 保护下面的可变状态（与 Consumer/Producer 同一类问题）：
	// worker 通知线程改 paused/dataProducerPaused/closed/subchannels，
	// 任意 goroutine 通过 getter 读。官方 JS 单线程无需锁，Go 必须加。
	stateMu            sync.RWMutex
	closed             bool
	paused             bool
	dataProducerPaused bool
	subchannels        []uint16
	appData            AppData
	observer           events.EventEmmiter[DataConsumerObserverEvents]
	events.EventEmmiter[DataConsumerEvents]
}

// NewDataConsumer 创建一个 DataConsumer。
//
// 命名对齐官方 DataConsumer 类（NewConsumer / NewProducer / NewDataProducer 同理）。
func NewDataConsumer(internal DataConsumerInternal, data *DataConsumerData, c *Channel, paused bool, dataProducerPaused bool, subchannels []uint16, appData AppData) DataConsumer {
	return NewDataComsumer(internal, data, c, paused, dataProducerPaused, subchannels, appData)
}

// NewDataComsumer 是 NewDataConsumer 的历史拼写错误版本（Comsumer → Consumer）。
// 保留它只是为了不破坏已发布的调用方，新代码请用 NewDataConsumer。
//
// Deprecated: 用 NewDataConsumer。
func NewDataComsumer(internal DataConsumerInternal, data *DataConsumerData, c *Channel, paused bool, dataProducerPaused bool, subchannels []uint16, appData AppData) DataConsumer {
	d := &dataConsumerImpl{
		DataConsumerInternal: internal,
		channel:              c,
		data:                 data,
		closed:               false,
		paused:               paused,
		dataProducerPaused:   dataProducerPaused,
		subchannels:          subchannels,
		appData:              appData,
		observer:             events.New[DataConsumerObserverEvents](),
		EventEmmiter:         events.New[DataConsumerEvents](),
	}
	d.handleListenerError()
	d.handleWorkerNotifications()
	return d
}

// DataConsumer id
func (d *dataConsumerImpl) ID() (_ string) {
	return d.dataConsumerId
}

// Associated DataProducer id
func (d *dataConsumerImpl) DataProducerID() (_ string) {
	return d.data.dataProducerId
}

// Whether the DataConsumer is closed
func (d *dataConsumerImpl) Closed() (_ bool) {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()

	return d.closed
}

// DataConsumer type
func (d *dataConsumerImpl) Type() (_ DataConsumerType) {
	return d.data.typ
}

// SCTP stream parameters
func (d *dataConsumerImpl) SCTPStreamParameters() (_ *SctpStreamParameters) {
	return d.data.sctpStreamParameters
}

// DataChannel label
func (d *dataConsumerImpl) Label() (_ string) {
	return d.data.lable
}

// DataChannel protocol
func (d *dataConsumerImpl) Protocol() (_ string) {
	return d.data.protocol
}

// Whether the DataConsumer is paused
func (d *dataConsumerImpl) Paused() (_ bool) {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()

	return d.paused
}

// Whether the associate DataProducer is paused
func (d *dataConsumerImpl) DataProducerPaused() (_ bool) {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()

	return d.dataProducerPaused
}

// Get current subchannels this data consumer is subscribed to
func (d *dataConsumerImpl) Subchannels() (_ []uint16) {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()

	// 拷贝切片：AddSubchannel/RemoveSubchannel 会整体替换它。
	if d.subchannels == nil {
		return nil
	}
	out := make([]uint16, len(d.subchannels))
	copy(out, d.subchannels)

	return out
}

// App custom data
func (d *dataConsumerImpl) AppData() (_ AppData) {
	d.stateMu.RLock()
	defer d.stateMu.RUnlock()

	return d.appData
}

func (d *dataConsumerImpl) SetAppData(appData AppData) {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()

	d.appData = appData
}

// Observer
func (d *dataConsumerImpl) Observer() (_ DataConsumerObserver) {
	return d.observer
}

// Close the DataConsumer
// markClosed 以原子方式把 closed 从 false 置为 true。
func (d *dataConsumerImpl) markClosed() bool {
	d.stateMu.Lock()
	defer d.stateMu.Unlock()

	if d.closed {
		return false
	}
	d.closed = true

	return true
}

func (d *dataConsumerImpl) Close() {
	if !d.markClosed() {
		return
	}
	d.channel.RemoveAllListeners(events.EventName(d.dataConsumerId))
	d.channel.Request(Request.MethodTRANSPORT_CLOSE_DATACONSUMER,
		&Request.BodyT{
			Type:  Request.BodyTransport_CloseDataConsumerRequest,
			Value: &transport.CloseDataConsumerRequestT{DataConsumerId: d.dataConsumerId},
		}, d.transportId,
	)
	d.Emit("@close", DataConsumerEvents{AtClose: struct{}{}})
	d.observer.Emit("close", DataConsumerObserverEvents{Close: struct{}{}})
}

// Transport was closed
func (d *dataConsumerImpl) TransportClosed() {
	if !d.markClosed() {
		return
	}
	d.channel.RemoveAllListeners(events.EventName(d.dataConsumerId))
	d.Emit("transportclose", DataConsumerEvents{TransportClose: struct{}{}})
	d.observer.Emit("close", DataConsumerObserverEvents{Close: struct{}{}})
}

// Dump DataConsumer
func (d *dataConsumerImpl) Dump() (_ DataConsumerDump, _ error) {
	resp, err := d.channel.Request(Request.MethodDATACONSUMER_DUMP, nil, d.dataConsumerId)
	if err != nil {
		return DataConsumerDump{}, err
	}

	data := resp.Body.Value.(*dataconsumer.DumpResponseT)

	return parseDataConsumerDumpResponse(data), nil
}

// Get DataConsumer stats
func (d *dataConsumerImpl) GetStats() (_ []DataConsumerStat, _ error) {
	resp, err := d.channel.Request(
		Request.MethodDATACONSUMER_GET_STATS,
		nil,
		d.dataConsumerId,
	)
	if err != nil {
		return nil, err
	}

	data := resp.Body.Value.(*dataconsumer.GetStatsResponseT)

	return []DataConsumerStat{parseDataConsumerStats(data)}, nil
}

// parseDataConsumerDumpResponse mirrors parseDataConsumerDumpResponse() of the
// Node.js DataConsumer module.
func parseDataConsumerDumpResponse(data *dataconsumer.DumpResponseT) DataConsumerDump {
	dump := DataConsumerDump{
		ID:                         data.Id,
		DataProducerID:             data.DataProducerId,
		Type:                       DataConsumerType(strings.ToLower(data.Type.String())),
		Label:                      data.Label,
		Protocol:                   data.Protocol,
		BufferedAmount:             int(data.BufferedAmount),
		BufferedAmountLowThreshold: int(data.BufferedAmountLowThreshold),
		Paused:                     data.Paused,
		DataProducerPaused:         data.DataProducerPaused,
		Subchannels:                data.Subchannels,
	}

	if data.SctpStreamParameters != nil {
		dump.SCTPStreamParameters = &SctpStreamParameters{
			StreamID:          data.SctpStreamParameters.StreamId,
			Ordered:           data.SctpStreamParameters.Ordered,
			MaxPacketLifeTime: data.SctpStreamParameters.MaxPacketLifeTime,
			MaxRetransmits:    data.SctpStreamParameters.MaxRetransmits,
		}
	}

	return dump
}

// parseDataConsumerStats mirrors parseDataConsumerStats() of the Node.js
// DataConsumer module.
func parseDataConsumerStats(data *dataconsumer.GetStatsResponseT) DataConsumerStat {
	return DataConsumerStat{
		Type:           "data-consumer",
		Timestamp:      int(data.Timestamp),
		Label:          data.Label,
		Protocol:       data.Protocol,
		MessagesSent:   int(data.MessagesSent),
		BytesSent:      int(data.BytesSent),
		BufferedAmount: int(data.BufferedAmount),
	}
}

// Pause the DataConsumer
func (d *dataConsumerImpl) Pause() (_ error) {
	// 请求失败要返回错误，不能吞掉 —— 否则调用方以为已暂停，
	// worker 侧仍在发数据（官方是 await，reject 会抛出）。
	if _, err := d.channel.Request(Request.MethodDATACONSUMER_PAUSE, nil, d.dataConsumerId); err != nil {
		return err
	}
	d.stateMu.Lock()
	wasPaused := d.paused
	d.paused = true
	shouldEmit := !wasPaused && !d.dataProducerPaused
	d.stateMu.Unlock()

	if shouldEmit {
		d.observer.Emit("pause", DataConsumerObserverEvents{Pause: struct{}{}})
	}
	return nil
}

// Resume the DataConsumer
func (d *dataConsumerImpl) Resume() (_ error) {
	if _, err := d.channel.Request(Request.MethodDATACONSUMER_RESUME, nil, d.dataConsumerId); err != nil {
		return err
	}

	d.stateMu.Lock()
	wasPaused := d.paused
	d.paused = false
	shouldEmit := wasPaused && !d.dataProducerPaused
	d.stateMu.Unlock()

	if shouldEmit {
		d.observer.Emit("resume", DataConsumerObserverEvents{Resume: struct{}{}})
	}
	return nil
}

// Set buffered amount low threshold
func (d *dataConsumerImpl) SetBufferedAmountLowThreshold(threshold int) (_ error) {
	if _, err := d.channel.Request(Request.MethodDATACONSUMER_SET_BUFFERED_AMOUNT_LOW_THRESHOLD, &Request.BodyT{
		Type:  Request.BodyDataConsumer_SetBufferedAmountLowThresholdRequest,
		Value: &dataconsumer.SetBufferedAmountLowThresholdRequestT{Threshold: uint32(threshold)},
	}, d.dataConsumerId); err != nil {
		return err
	}
	return nil
}

// Get buffered amount size
func (d *dataConsumerImpl) GetBufferedAmount() (_ int, _ error) {
	resp, err := d.channel.Request(Request.MethodDATACONSUMER_GET_BUFFERED_AMOUNT, nil, d.dataConsumerId)
	if err != nil {
		return 0, err
	}
	resp2 := resp.Body.Value.(*dataconsumer.GetBufferedAmountResponseT)

	return int(resp2.BufferedAmount), nil
}

// Send a message
//
// isString tells whether the message must be sent as a WebRTC String (true) or
// as a WebRTC Binary (false), since Go has no union type for it. ppid is
// optional: when nil the proper PPID is chosen from the message kind and size.
//
// It returns the buffered amount, as the Node.js implementation does.
func (d *dataConsumerImpl) Send(
	message []byte,
	isString bool,
	ppid *uint32,
) (uint32, error) {
	/*
	 * +-------------------------------+----------+
	 * | Value                         | SCTP     |
	 * |                               | PPID     |
	 * +-------------------------------+----------+
	 * | WebRTC String                 | 51       |
	 * | WebRTC Binary Partial         | 52       |
	 * | (Deprecated)                  |          |
	 * | WebRTC Binary                 | 53       |
	 * | WebRTC String Partial         | 54       |
	 * | (Deprecated)                  |          |
	 * | WebRTC String Empty           | 56       |
	 * | WebRTC Binary Empty           | 57       |
	 * +-------------------------------+----------+
	 */

	messagePpid, message := resolveDataPpid(message, isString, ppid)

	resp, err := d.channel.Request(Request.MethodDATACONSUMER_SEND, &Request.BodyT{
		Type: Request.BodyDataConsumer_SendRequest,
		Value: &dataconsumer.SendRequestT{
			Ppid: messagePpid,
			Data: message,
		},
	}, d.dataConsumerId)
	if err != nil {
		return 0, err
	}

	resp2 := resp.Body.Value.(*dataconsumer.SendResponseT)

	return resp2.BufferedAmount, nil
}

// Set subchannels
func (d *dataConsumerImpl) SetSubchannels(subchannels []uint16) (_ error) {
	resp, err := d.channel.Request(Request.MethodDATACONSUMER_SET_SUBCHANNELS, &Request.BodyT{
		Type: Request.BodyDataConsumer_SetSubchannelsRequest,
		Value: &dataconsumer.SetSubchannelsRequestT{
			Subchannels: subchannels,
		},
	}, d.dataConsumerId)
	if err != nil {
		return err
	}
	resp2 := resp.Body.Value.(*dataconsumer.SetSubchannelsResponseT)
	d.stateMu.Lock()
	d.subchannels = resp2.Subchannels
	d.stateMu.Unlock()
	return nil
}

// Add a subchannel
func (d *dataConsumerImpl) AddSubchannel(subchannel int) (_ error) {
	resp, err := d.channel.Request(Request.MethodDATACONSUMER_ADD_SUBCHANNEL, &Request.BodyT{
		Type: Request.BodyDataConsumer_AddSubchannelRequest,
		Value: &dataconsumer.AddSubchannelRequestT{
			Subchannel: uint16(subchannel),
		},
	}, d.dataConsumerId)
	if err != nil {
		return err
	}
	resp2 := resp.Body.Value.(*dataconsumer.AddSubchannelResponseT)
	d.stateMu.Lock()
	d.subchannels = resp2.Subchannels
	d.stateMu.Unlock()
	return nil
}

// Remove a subchannel
func (d *dataConsumerImpl) RemoveSubchannel(subchannel int) (_ error) {
	resp, err := d.channel.Request(Request.MethodDATACONSUMER_REMOVE_SUBCHANNEL, &Request.BodyT{
		Type: Request.BodyDataConsumer_RemoveSubchannelRequest,
		Value: &dataconsumer.RemoveSubchannelRequestT{
			Subchannel: uint16(subchannel),
		},
	}, d.dataConsumerId)
	if err != nil {
		return err
	}
	resp2 := resp.Body.Value.(*dataconsumer.RemoveSubchannelResponseT)
	d.stateMu.Lock()
	d.subchannels = resp2.Subchannels
	d.stateMu.Unlock()
	return nil
}

func (d *dataConsumerImpl) handleWorkerNotifications() {
	d.channel.On(events.EventName(d.dataConsumerId), func(arg *Notification.NotificationT) {
		switch arg.Event {
		case Notification.EventDATACONSUMER_BUFFERED_AMOUNT_LOW:
			value := arg.Body.Value.(*dataconsumer.BufferedAmountLowNotificationT)
			d.Emit("bufferedamountlow", DataConsumerEvents{BufferedAmountLow: value.BufferedAmount})
		case Notification.EventDATACONSUMER_SCTP_SENDBUFFER_FULL:
			d.Emit("sctpsendbufferfull", DataConsumerEvents{SCTPSendBufferFull: struct{}{}})
		case Notification.EventDATACONSUMER_DATAPRODUCER_PAUSE:
			d.stateMu.Lock()
			if d.dataProducerPaused {
				d.stateMu.Unlock()
				break
			}
			d.dataProducerPaused = true
			notPaused := !d.paused
			d.stateMu.Unlock()
			d.Emit("dataproducerpause", DataConsumerEvents{DataProducerPause: struct{}{}})
			if notPaused {
				d.observer.Emit("pause", DataConsumerObserverEvents{Pause: struct{}{}})
			}
		case Notification.EventDATACONSUMER_DATAPRODUCER_RESUME:

			d.stateMu.Lock()
			if !d.dataProducerPaused {
				d.stateMu.Unlock()
				break
			}
			d.dataProducerPaused = false
			notPaused := !d.paused
			d.stateMu.Unlock()
			d.Emit("dataproducerresume", DataConsumerEvents{DataProducerResume: struct{}{}})
			if notPaused {
				d.observer.Emit("resume", DataConsumerObserverEvents{Resume: struct{}{}})
			}
		case Notification.EventDATACONSUMER_DATAPRODUCER_CLOSE:
			if !d.markClosed() {
				break
			}
			d.channel.RemoveAllListeners(events.EventName(d.dataConsumerId))
			d.Emit("@dataproducerclose", DataConsumerEvents{AtDataProducerClose: struct{}{}})
			d.Emit("dataproducerclose", DataConsumerEvents{DataProducerClose: struct{}{}})
			d.observer.Emit("close", DataConsumerObserverEvents{Close: struct{}{}})
		case Notification.EventDATACONSUMER_MESSAGE:
			if d.Closed() {
				break
			}
			value := arg.Body.Value.(*dataconsumer.MessageNotificationT)
			d.Emit("message", DataConsumerEvents{Message: events.NewEvent1(&MessageItem{Ppid: int(value.Ppid), Data: value.Data})})
		}
	})
}
func (d *dataConsumerImpl) handleListenerError() {}

// SCTP PPIDs for WebRTC data messages, as documented in the Node.js
// DataConsumer.send() and DataProducer.send() methods.
const (
	ppidWebRTCString      uint32 = 51
	ppidWebRTCBinary      uint32 = 53
	ppidWebRTCStringEmpty uint32 = 56
	ppidWebRTCBinaryEmpty uint32 = 57
)

// resolveDataPpid returns the SCTP PPID to use for the given message and the
// message that must actually be sent for it, mirroring the Node.js
// DataConsumer.send() / DataProducer.send() logic.
//
// When ppid is nil the proper PPID is chosen out of the message kind (isString)
// and size. Empty messages (PPID 56 and 57) are replaced with the 1 byte payload
// the SCTP stack requires to convey the emptiness.
func resolveDataPpid(message []byte, isString bool, ppid *uint32) (uint32, []byte) {
	var messagePpid uint32

	switch {
	case ppid != nil:
		messagePpid = *ppid
	case isString && len(message) > 0:
		messagePpid = ppidWebRTCString
	case isString:
		messagePpid = ppidWebRTCStringEmpty
	case len(message) > 0:
		messagePpid = ppidWebRTCBinary
	default:
		messagePpid = ppidWebRTCBinaryEmpty
	}

	// Ensure we honor PPIDs.
	switch messagePpid {
	case ppidWebRTCStringEmpty:
		message = []byte(" ")
	case ppidWebRTCBinaryEmpty:
		message = make([]byte, 1)
	}

	return messagePpid, message
}
