package mediasoupgo

import (
	"strings"

	dataproducer "mediasoupgo/internal/FBS/DataProducer"
	"mediasoupgo/internal/FBS/Notification"
	"mediasoupgo/internal/FBS/Request"
	transport "mediasoupgo/internal/FBS/Transport"
	"mediasoupgo/internal/events"
)

var _ DataProducer = &dataProducerImpl{}

type DataProducerInternal struct {
	TransportInternal
	dataProducerId string
}
type DataProducerData struct {
	typ                  DataProducerType
	sctpStreamParameters *SctpStreamParameters
	lable                string
	protocol             string
}
type dataProducerImpl struct {
	DataProducerInternal
	data     *DataProducerData
	channel  *Channel
	closed   bool
	paused   bool
	appData  AppData
	observer events.EventEmmiter[DataProducerObserverEvents]
	events.EventEmmiter[DataProducerEvents]
}

func NewDataProducer(internal DataProducerInternal, data *DataProducerData, c *Channel, paused bool, appData AppData) DataProducer {
	d := &dataProducerImpl{
		DataProducerInternal: internal,
		data:                 data,
		channel:              c,
		closed:               false,
		paused:               paused,
		appData:              appData,
		observer:             events.New[DataProducerObserverEvents](),
		EventEmmiter:         events.New[DataProducerEvents](),
	}
	d.handleWorkerNotifications()
	d.handleListenerError()
	return d
}

// DataProducer id
func (d *dataProducerImpl) ID() (_ string) {
	return d.dataProducerId
}

// Whether the DataProducer is closed
func (d *dataProducerImpl) Closed() (_ bool) {
	return d.closed
}

// DataProducer type
func (d *dataProducerImpl) Type() (_ DataProducerType) {
	return d.data.typ
}

// SCTP stream parameters
func (d *dataProducerImpl) SCTPStreamParameters() (_ *SctpStreamParameters) {
	return d.data.sctpStreamParameters
}

// DataChannel label
func (d *dataProducerImpl) Label() (_ string) {
	return d.data.lable
}

// DataChannel protocol
func (d *dataProducerImpl) Protocol() (_ string) {
	return d.data.protocol
}

// Whether the DataProducer is paused
func (d *dataProducerImpl) Paused() (_ bool) {
	return d.paused
}

// App custom data
func (d *dataProducerImpl) AppData() (_ AppData) {
	return d.appData
}

func (d *dataProducerImpl) SetAppData(appData AppData) {
	d.appData = appData
}

// Observer
func (d *dataProducerImpl) Observer() (_ DataProducerObserver) {
	return d.observer
}

// Close the DataProducer
func (d *dataProducerImpl) Close() {
	if d.closed {
		return
	}
	d.closed = true
	d.channel.RemoveAllListeners(events.EventName(d.dataProducerId))
	d.channel.Request(Request.MethodTRANSPORT_CLOSE_DATAPRODUCER, &Request.BodyT{
		Type:  Request.BodyTransport_CloseDataProducerRequest,
		Value: &transport.CloseDataProducerRequestT{DataProducerId: d.dataProducerId},
	}, d.transportId)

	d.Emit("@close", DataProducerEvents{AtClose: struct{}{}})
	d.observer.Emit("close", DataProducerObserverEvents{Close: struct{}{}})
}

// Transport was closed
func (d *dataProducerImpl) TransportClosed() {
	if d.closed {
		return
	}
	d.closed = true
	d.channel.RemoveAllListeners(events.EventName(d.dataProducerId))
	d.Emit("transportclose", DataProducerEvents{TransportClose: struct{}{}})
	d.observer.Emit("close", DataProducerObserverEvents{Close: struct{}{}})
}

// Dump DataProducer
func (d *dataProducerImpl) Dump() (_ DataProducerDump, _ error) {
	resp, err := d.channel.Request(Request.MethodDATAPRODUCER_DUMP, nil, d.dataProducerId)
	if err != nil {
		return DataProducerDump{}, err
	}

	data := resp.Body.Value.(*dataproducer.DumpResponseT)

	return parseDataProducerDumpResponse(data), nil
}

// Get DataProducer stats
func (d *dataProducerImpl) GetStats() (_ []DataProducerStat, _ error) {
	resp, err := d.channel.Request(Request.MethodDATAPRODUCER_GET_STATS, nil, d.dataProducerId)
	if err != nil {
		return nil, err
	}

	data := resp.Body.Value.(*dataproducer.GetStatsResponseT)

	return []DataProducerStat{parseDataProducerStats(data)}, nil
}

// parseDataProducerDumpResponse mirrors parseDataProducerDumpResponse() of the
// Node.js DataProducer module.
func parseDataProducerDumpResponse(data *dataproducer.DumpResponseT) DataProducerDump {
	dump := DataProducerDump{
		ID:       data.Id,
		Type:     DataProducerType(strings.ToLower(data.Type.String())),
		Label:    data.Label,
		Protocol: data.Protocol,
		Paused:   data.Paused,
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

// parseDataProducerStats mirrors parseDataProducerStats() of the Node.js
// DataProducer module.
func parseDataProducerStats(data *dataproducer.GetStatsResponseT) DataProducerStat {
	return DataProducerStat{
		Type:             "data-producer",
		Timestamp:        int(data.Timestamp),
		Label:            data.Label,
		Protocol:         data.Protocol,
		MessagesReceived: int(data.MessagesReceived),
		BytesReceived:    int(data.BytesReceived),
	}
}

// Pause the DataProducer
func (d *dataProducerImpl) Pause() (_ error) {

	d.channel.Request(Request.MethodDATAPRODUCER_PAUSE, nil, d.dataProducerId)
	wapPaused := d.paused
	d.paused = true
	if !wapPaused {
		d.observer.Emit("pause", DataProducerObserverEvents{Pause: struct{}{}})
	}
	return nil
}

// Resume the DataProducer
func (d *dataProducerImpl) Resume() (_ error) {
	d.channel.Request(Request.MethodDATAPRODUCER_RESUME, nil, d.dataProducerId)
	wapPaused := d.paused
	d.paused = false
	if wapPaused {
		d.observer.Emit("resume", DataProducerObserverEvents{Resume: struct{}{}})
	}
	return nil
}

// Send data (just valid for DataProducers created on a DirectTransport)
//
// isString tells whether the message must be sent as a WebRTC String (true) or
// as a WebRTC Binary (false), since Go has no union type for it. ppid is
// optional: when nil the proper PPID is chosen from the message kind and size.
func (d *dataProducerImpl) Send(
	message []byte,
	isString bool,
	ppid *uint32,
	subchannels []uint16,
	requiredSubchannel *uint16,
	ignoredSubchannel *uint16,
) {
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

	d.channel.Notify(Notification.EventDATAPRODUCER_SEND, &Notification.BodyT{
		Type: Notification.BodyDataProducer_SendNotification,
		Value: &dataproducer.SendNotificationT{
			Ppid:               messagePpid,
			Data:               message,
			Subchannels:        subchannels,
			RequiredSubchannel: requiredSubchannel,
			IgnoredSubchannel:  ignoredSubchannel,
		},
	}, d.dataProducerId)
}
func (d *dataProducerImpl) handleWorkerNotifications() {}
func (d *dataProducerImpl) handleListenerError()       {}
