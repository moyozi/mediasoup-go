package mediasoup

import (
	"os"
	"testing"

	// The package is aliased because the tests below use "consumer" as a
	// variable name.
	fbsconsumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	dataconsumer "github.com/moyozi/mediasoup/internal/FBS/DataConsumer"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbsproducer "github.com/moyozi/mediasoup/internal/FBS/Producer"
	"github.com/moyozi/mediasoup/internal/events"
)

// These tests exercise the object life cycle (Close / TransportClosed /
// RouterClosed / WorkerClosed) and the observer events without any worker: the
// objects are built directly so that the state machine and the events they emit
// can be checked in isolation.
//
// No real worker is involved. lifecycleChannel() builds a Channel whose
// producer side is a closed pipe, so that every Request() fails immediately
// with a write error instead of waiting for the 10s request timeout: the
// objects under test ignore that error, like they do when the worker died.

// lifecycleChannel builds a Channel good enough to build objects on and to
// dispatch notifications to them, but which is not connected to any worker.
func lifecycleChannel() *Channel {
	reader, writer, err := os.Pipe()
	if err != nil {
		panic("os.Pipe() failed: " + err.Error())
	}

	// Close the writer right away: a Request() then fails at once with
	// "file already closed" instead of blocking until requestTimeout.
	writer.Close()

	channel := &Channel{
		producerSocket: writer,
		consumerSocket: reader,
		sents:          make(map[uint32]*sent),
		EventEmmiter:   events.New[*Notification.NotificationT](),
	}

	return channel
}

// testProducer builds a Producer with the given transport id, so that a Close()
// on it targets a known Transport handler.
func testProducer(channel *Channel, transportId, producerId string) Producer {
	return NewProducer(
		ProducerInternal{
			TransportInternal: TransportInternal{transportId: transportId},
			producerId:        producerId,
		},
		&ProducerData{
			kind: AudioMediaKind,
			typ:  SimpleProducerType,
		},
		channel,
		ProducerAppData{},
		false,
	)
}

// testConsumer builds a Consumer with the given transport id.
func testConsumer(channel *Channel, transportId, consumerId string) Consumer {
	return NewConsumer(
		ConsumerInternal{
			TransportInternal: TransportInternal{transportId: transportId},
			consumerId:        consumerId,
		},
		&ConsumerData{producerId: "producer-id", kind: AudioMediaKind, typ: SimpleConsumerType},
		channel,
		ConsumerAppData{},
		false,
		false,
		&ConsumerScore{},
		nil,
	)
}

// TestProducerCloseIsIdempotent verifies that Close() emits "@close" once and
// marks the Producer as closed, as the Node.js implementation does.
func TestProducerCloseIsIdempotent(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	if producer.Closed() {
		t.Fatal("Closed() = true, want false before Close()")
	}

	closeEvents := 0
	observerCloseEvents := 0

	producer.On("@close", func(ProducerEvents) { closeEvents++ })
	producer.Observer().On("close", func(ProducerObserverEvents) { observerCloseEvents++ })

	producer.Close()
	producer.Close()

	if !producer.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if closeEvents != 1 {
		t.Errorf("@close emitted %d times, want 1", closeEvents)
	}

	if observerCloseEvents != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerCloseEvents)
	}
}

// TestProducerTransportClosed verifies the "transportclose" event, and that it
// does nothing on an already closed Producer.
func TestProducerTransportClosed(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	transportClose := 0
	producer.On("transportclose", func(ProducerEvents) { transportClose++ })

	producer.TransportClosed()

	if !producer.Closed() {
		t.Error("Closed() = false, want true after TransportClosed()")
	}

	producer.TransportClosed()

	if transportClose != 1 {
		t.Errorf("transportclose emitted %d times, want 1", transportClose)
	}
}

// TestProducerPauseResume verifies the pause / resume events: they are emitted
// TestProducerPauseResumeRequiresTheWorker verifies that a Pause()/Resume() whose
// request fails does not change the state nor emit any event: the SDK must not
// pretend the worker paused something it didn't. The happy path is covered by
// the e2e tests, which drive a real worker.
func TestProducerPauseResumeRequiresTheWorker(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	pauses, resumes, observerPauses, observerResumes := 0, 0, 0, 0

	producer.On("pause", func(ProducerEvents) { pauses++ })
	producer.On("resume", func(ProducerEvents) { resumes++ })
	producer.Observer().On("pause", func(ProducerObserverEvents) { observerPauses++ })
	producer.Observer().On("resume", func(ProducerObserverEvents) { observerResumes++ })

	if err := producer.Pause(); err == nil {
		t.Error("Pause() error = nil, want the channel error")
	}

	if producer.Paused() {
		t.Error("Paused() = true, want false when the request failed")
	}

	if pauses != 0 || observerPauses != 0 {
		t.Errorf("pause events emitted %d/%d times, want none", pauses, observerPauses)
	}

	if err := producer.Resume(); err == nil {
		t.Error("Resume() error = nil, want the channel error")
	}

	if resumes != 0 || observerResumes != 0 {
		t.Errorf("resume events emitted %d/%d times, want none", resumes, observerResumes)
	}
}

// TestProducerAppData verifies the appData accessors.
func TestProducerAppData(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	if got := producer.AppData(); len(got) != 0 {
		t.Errorf("AppData() = %v, want an empty map", got)
	}

	producer.SetAppData(AppData{"foo": "bar"})

	if got := producer.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}
}

// TestProducerScoreStartsEmpty verifies that a freshly built Producer has no
// score yet.
func TestProducerScoreStartsEmpty(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	scores := producer.Score()
	if len(scores) != 0 {
		t.Fatalf("Score() = %v, want an empty list before any notification", scores)
	}
}

// TestConsumerCloseIsIdempotent verifies that Close() emits "@close" once.
func TestConsumerCloseIsIdempotent(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	if consumer.Closed() {
		t.Fatal("Closed() = true, want false before Close()")
	}

	closeEvents := 0
	consumer.On("@close", func(ConsumerEvents) { closeEvents++ })

	consumer.Close()
	consumer.Close()

	if !consumer.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if closeEvents != 1 {
		t.Errorf("@close emitted %d times, want 1", closeEvents)
	}
}

// TestConsumerTransportClosed verifies the "transportclose" event.
func TestConsumerTransportClosed(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	transportClose := 0
	consumer.On("transportclose", func(ConsumerEvents) { transportClose++ })

	consumer.TransportClosed()
	consumer.TransportClosed()

	if transportClose != 1 {
		t.Errorf("transportclose emitted %d times, want 1", transportClose)
	}
}

// TestConsumerPauseResumeRequiresTheWorker verifies that a Pause()/Resume() whose
// request fails does not change the state nor emit any event. The happy path is
// covered by the e2e tests, which drive a real worker.
func TestConsumerPauseResumeRequiresTheWorker(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	observerPauses, observerResumes := 0, 0
	consumer.Observer().On("pause", func(ConsumerObserverEvents) { observerPauses++ })
	consumer.Observer().On("resume", func(ConsumerObserverEvents) { observerResumes++ })

	if err := consumer.Pause(); err == nil {
		t.Error("Pause() error = nil, want the channel error")
	}

	if consumer.Paused() {
		t.Error("Paused() = true, want false when the request failed")
	}

	if observerPauses != 0 {
		t.Errorf("observer pause emitted %d times, want none", observerPauses)
	}

	if err := consumer.Resume(); err == nil {
		t.Error("Resume() error = nil, want the channel error")
	}

	if observerResumes != 0 {
		t.Errorf("observer resume emitted %d times, want none", observerResumes)
	}
}

// TestConsumerAppData verifies the appData accessors.
func TestConsumerAppData(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	consumer.SetAppData(AppData{"foo": "bar"})

	if got := consumer.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}
}

// TestConsumerGetters verifies the read only getters of a Consumer built by
// hand: they must reflect the data the worker gave.
func TestConsumerGetters(t *testing.T) {
	channel := lifecycleChannel()
	consumer := NewConsumer(
		ConsumerInternal{TransportInternal: TransportInternal{transportId: "t"}, consumerId: "c"},
		&ConsumerData{producerId: "p", kind: VideoMediaKind, typ: SimulcastConsumerType},
		channel,
		ConsumerAppData{},
		true,
		true,
		&ConsumerScore{Score: 10, ProducerScore: 7, ProducerScores: []byte{7}},
		&ConsumerLayers{SpatialLayer: 2, TemporalLayer: new(byte(1))},
	)

	if got := consumer.ProducerID(); got != "p" {
		t.Errorf("ProducerID() = %q, want p", got)
	}

	if got := consumer.Kind(); got != VideoMediaKind {
		t.Errorf("Kind() = %q, want %q", got, VideoMediaKind)
	}

	if got := consumer.Type(); got != SimulcastConsumerType {
		t.Errorf("Type() = %q, want %q", got, SimulcastConsumerType)
	}

	if !consumer.Paused() {
		t.Error("Paused() = false, want true")
	}

	if !consumer.ProducerPaused() {
		t.Error("ProducerPaused() = false, want true")
	}

	if got := consumer.Score(); got.Score != 10 || got.ProducerScore != 7 {
		t.Errorf("Score() = %+v, want score 10 and producer score 7", got)
	}

	layers := consumer.PreferredLayers()
	if layers == nil || layers.SpatialLayer != 2 {
		t.Fatalf("PreferredLayers() = %+v, want spatial layer 2", layers)
	}

	if layers.TemporalLayer == nil || *layers.TemporalLayer != 1 {
		t.Errorf("PreferredLayers().TemporalLayer = %v, want 1", layers.TemporalLayer)
	}

	if got := consumer.Priority(); got != 1 {
		t.Errorf("Priority() = %d, want 1 (the Node.js default)", got)
	}
}

// TestConsumerCurrentLayersDefaultsToAnEmptyConsumerLayers verifies that a fresh
// Consumer starts without current layers, like the Node.js implementation which
// initializes currentLayers to an empty object.
func TestConsumerCurrentLayersDefaultsToAnEmptyConsumerLayers(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	current := consumer.CurrentLayers()
	if current == nil {
		t.Fatal("CurrentLayers() = nil, want an empty ConsumerLayers")
	}

	if current.SpatialLayer != 0 {
		t.Errorf("CurrentLayers().SpatialLayer = %d, want 0", current.SpatialLayer)
	}
}

// TestDataProducerAppData verifies the appData accessors and the getters of a
// DataProducer built by hand.
func TestDataProducerGettersAndAppData(t *testing.T) {
	channel := lifecycleChannel()
	dp := NewDataProducer(
		DataProducerInternal{
			TransportInternal: TransportInternal{transportId: "t"},
			dataProducerId:    "dp",
		},
		&DataProducerData{
			typ:                  SCTPDataProducerType,
			sctpStreamParameters: &SctpStreamParameters{StreamID: 3},
			lable:                "label",
			protocol:             "proto",
		},
		channel,
		false,
		AppData{"foo": "bar"},
	)

	if got := dp.ID(); got != "dp" {
		t.Errorf("ID() = %q, want dp", got)
	}

	if got := dp.Type(); got != SCTPDataProducerType {
		t.Errorf("Type() = %q, want %q", got, SCTPDataProducerType)
	}

	if got := dp.Label(); got != "label" {
		t.Errorf("Label() = %q, want label", got)
	}

	if got := dp.Protocol(); got != "proto" {
		t.Errorf("Protocol() = %q, want proto", got)
	}

	if params := dp.SCTPStreamParameters(); params == nil || params.StreamID != 3 {
		t.Errorf("SCTPStreamParameters() = %+v, want StreamID 3", params)
	}

	if got := dp.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	dp.SetAppData(AppData{"foo": "baz"})

	if got := dp.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}
}

// TestDataProducerCloseIsIdempotent verifies that Close() emits "@close" once.
func TestDataProducerCloseIsIdempotent(t *testing.T) {
	channel := lifecycleChannel()
	dp := NewDataProducer(
		DataProducerInternal{dataProducerId: "dp"},
		&DataProducerData{typ: SCTPDataProducerType},
		channel,
		false,
		AppData{},
	)

	closeEvents := 0
	observerCloseEvents := 0
	dp.On("@close", func(DataProducerEvents) { closeEvents++ })
	dp.Observer().On("close", func(DataProducerObserverEvents) { observerCloseEvents++ })

	dp.Close()
	dp.Close()

	if !dp.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if closeEvents != 1 {
		t.Errorf("@close emitted %d times, want 1", closeEvents)
	}

	if observerCloseEvents != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerCloseEvents)
	}
}

// TestDataProducerPauseResume verifies the observer events of the DataProducer
// pause / resume pair.
//
// 用 okChannel：Pause()/Resume() 现在会把 worker 请求的错误返回出去
// （对齐官方 await），而 lifecycleChannel() 的 writer 已关闭必然会失败。
func TestDataProducerPauseResume(t *testing.T) {
	channel := okChannel(t)
	dp := NewDataProducer(
		DataProducerInternal{dataProducerId: "dp"},
		&DataProducerData{typ: SCTPDataProducerType},
		channel,
		false,
		AppData{},
	)

	pauses, resumes := 0, 0
	dp.Observer().On("pause", func(DataProducerObserverEvents) { pauses++ })
	dp.Observer().On("resume", func(DataProducerObserverEvents) { resumes++ })

	if err := dp.Pause(); err != nil {
		t.Fatalf("Pause() error = %v", err)
	}
	if err := dp.Pause(); err != nil {
		t.Fatalf("Pause() (2nd) error = %v", err)
	}

	if !dp.Paused() {
		t.Error("Paused() = false, want true after Pause()")
	}

	if pauses != 1 {
		t.Errorf("observer pause emitted %d times, want 1", pauses)
	}

	if err := dp.Resume(); err != nil {
		t.Fatalf("Resume() error = %v", err)
	}
	if err := dp.Resume(); err != nil {
		t.Fatalf("Resume() (2nd) error = %v", err)
	}

	if dp.Paused() {
		t.Error("Paused() = true, want false after Resume()")
	}

	if resumes != 1 {
		t.Errorf("observer resume emitted %d times, want 1", resumes)
	}
}

// TestDataProducerPauseResumePropagatesWorkerError 验证 Pause()/Resume()
// 在 worker 请求失败时把错误返回给调用方。
//
// 官方 await channel.request() 会 reject；旧 Go 实现丢掉了返回值，
// 调用方以为已暂停而 worker 仍在发数据。
func TestDataProducerPauseResumePropagatesWorkerError(t *testing.T) {
	channel := lifecycleChannel() // writer closed → 请求必然失败
	dp := NewDataProducer(
		DataProducerInternal{dataProducerId: "dp"},
		&DataProducerData{typ: SCTPDataProducerType},
		channel,
		false,
		AppData{},
	)

	if err := dp.Pause(); err == nil {
		t.Error("Pause() error = nil, want the channel error")
	}
	if dp.Paused() {
		t.Error("Paused() = true，失败的 Pause() 不该改状态")
	}

	if err := dp.Resume(); err == nil {
		t.Error("Resume() error = nil, want the channel error")
	}
}

// TestDataConsumerGetters verifies the getters of a DataConsumer built by hand.
func TestDataConsumerGetters(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{
			TransportInternal: TransportInternal{transportId: "t"},
			dataConsumerId:    "dc",
		},
		&DataConsumerData{
			dataProducerId:             "dp",
			typ:                        SCTPDataConsumerType,
			sctpStreamParameters:       &SctpStreamParameters{StreamID: 4},
			lable:                      "label",
			protocol:                   "proto",
			bufferedAmountLowThreshold: 1024,
		},
		channel,
		false,
		false,
		[]uint16{1, 2},
		AppData{"foo": "bar"},
	)

	if got := dc.ID(); got != "dc" {
		t.Errorf("ID() = %q, want dc", got)
	}

	if got := dc.DataProducerID(); got != "dp" {
		t.Errorf("DataProducerID() = %q, want dp", got)
	}

	if got := dc.Type(); got != SCTPDataConsumerType {
		t.Errorf("Type() = %q, want %q", got, SCTPDataConsumerType)
	}

	if got := dc.Label(); got != "label" {
		t.Errorf("Label() = %q, want label", got)
	}

	if got := dc.Protocol(); got != "proto" {
		t.Errorf("Protocol() = %q, want proto", got)
	}

	if params := dc.SCTPStreamParameters(); params == nil || params.StreamID != 4 {
		t.Errorf("SCTPStreamParameters() = %+v, want StreamID 4", params)
	}

	subchannels := dc.Subchannels()
	if len(subchannels) != 2 || subchannels[0] != 1 || subchannels[1] != 2 {
		t.Errorf("Subchannels() = %v, want [1 2]", subchannels)
	}

	if got := dc.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	dc.SetAppData(AppData{"foo": "baz"})

	if got := dc.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}
}

// TestDataConsumerCloseIsIdempotent verifies that Close() emits "@close" once.
func TestDataConsumerCloseIsIdempotent(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	closeEvents := 0
	dc.On("@close", func(DataConsumerEvents) { closeEvents++ })

	dc.Close()
	dc.Close()

	if !dc.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if closeEvents != 1 {
		t.Errorf("@close emitted %d times, want 1", closeEvents)
	}
}

// TestDataConsumerTransportClosed verifies the "transportclose" event.
func TestDataConsumerTransportClosed(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	transportClose := 0
	dc.On("transportclose", func(DataConsumerEvents) { transportClose++ })

	dc.TransportClosed()
	dc.TransportClosed()

	if transportClose != 1 {
		t.Errorf("transportclose emitted %d times, want 1", transportClose)
	}
}

// TestDataConsumerDataProducerClosedEvent verifies that the
// DATACONSUMER_DATAPRODUCER_CLOSE notification closes the DataConsumer and emits
// the dataproducerclose events, like the Node.js implementation.
func TestDataConsumerDataProducerClosedEvent(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	dataProducerClose := 0
	observerClose := 0
	dc.On("dataproducerclose", func(DataConsumerEvents) { dataProducerClose++ })
	dc.Observer().On("close", func(DataConsumerObserverEvents) { observerClose++ })

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_DATAPRODUCER_CLOSE,
	})

	if !dc.Closed() {
		t.Error("Closed() = false, want true after DATACONSUMER_DATAPRODUCER_CLOSE")
	}

	if dataProducerClose != 1 {
		t.Errorf("dataproducerclose emitted %d times, want 1", dataProducerClose)
	}

	if observerClose != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerClose)
	}
}

// TestDataConsumerDataProducerPauseResumeNotification verifies that the
// DATACONSUMER_DATAPRODUCER_PAUSE / _RESUME notifications flip the
// dataProducerPaused flag and emit the matching events.
func TestDataConsumerDataProducerPauseResumeNotification(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	pauses, resumes := 0, 0
	dc.On("dataproducerpause", func(DataConsumerEvents) { pauses++ })
	dc.On("dataproducerresume", func(DataConsumerEvents) { resumes++ })

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_DATAPRODUCER_PAUSE,
	})

	if !dc.DataProducerPaused() {
		t.Error("DataProducerPaused() = false, want true after the pause notification")
	}

	// A duplicated notification must not emit a second event.
	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_DATAPRODUCER_PAUSE,
	})

	if pauses != 1 {
		t.Errorf("dataproducerpause emitted %d times, want 1", pauses)
	}

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_DATAPRODUCER_RESUME,
	})

	if dc.DataProducerPaused() {
		t.Error("DataProducerPaused() = true, want false after the resume notification")
	}

	if resumes != 1 {
		t.Errorf("dataproducerresume emitted %d times, want 1", resumes)
	}
}

// TestDataConsumerMessageNotification verifies that the
// DATACONSUMER_MESSAGE notification is forwarded as a "message" event, with the
// PPID and the payload the worker sent.
func TestDataConsumerMessageNotification(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	var got *MessageItem

	dc.On("message", func(arg DataConsumerEvents) {
		if arg.Message != nil {
			got = arg.Message.Arg1
		}
	})

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_MESSAGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyDataConsumer_MessageNotification,
			Value: &dataconsumer.MessageNotificationT{
				Ppid: ppidWebRTCString,
				Data: []byte("hello"),
			},
		},
	})

	if got == nil {
		t.Fatal("message event not emitted")
	}

	if got.Ppid != int(ppidWebRTCString) {
		t.Errorf("message ppid = %d, want %d", got.Ppid, ppidWebRTCString)
	}

	if string(got.Data) != "hello" {
		t.Errorf("message data = %q, want hello", got.Data)
	}
}

// TestDataConsumerBufferedAmountLowNotification verifies the
// DATACONSUMER_BUFFERED_AMOUNT_LOW notification, which carries the new amount.
func TestDataConsumerBufferedAmountLowNotification(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	var amount uint32

	dc.On("bufferedamountlow", func(arg DataConsumerEvents) {
		amount = arg.BufferedAmountLow
	})

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_BUFFERED_AMOUNT_LOW,
		Body: &Notification.BodyT{
			Type: Notification.BodyDataConsumer_BufferedAmountLowNotification,
			Value: &dataconsumer.BufferedAmountLowNotificationT{
				BufferedAmount: 4096,
			},
		},
	})

	if amount != 4096 {
		t.Errorf("bufferedamountlow = %d, want 4096", amount)
	}
}

// TestDataConsumerSctpSendBufferFullNotification verifies the
// DATACONSUMER_SCTP_SENDBUFFER_FULL notification.
func TestDataConsumerSctpSendBufferFullNotification(t *testing.T) {
	channel := lifecycleChannel()
	dc := NewDataComsumer(
		DataConsumerInternal{dataConsumerId: "dc"},
		&DataConsumerData{dataProducerId: "dp", typ: SCTPDataConsumerType},
		channel,
		false,
		false,
		nil,
		AppData{},
	)

	full := 0
	dc.On("sctpsendbufferfull", func(DataConsumerEvents) { full++ })

	channel.Emit(events.EventName("dc"), &Notification.NotificationT{
		HandlerId: "dc",
		Event:     Notification.EventDATACONSUMER_SCTP_SENDBUFFER_FULL,
	})

	if full != 1 {
		t.Errorf("sctpsendbufferfull emitted %d times, want 1", full)
	}
}

// TestConsumerProducerCloseNotification verifies that the
// CONSUMER_PRODUCER_CLOSE notification closes the Consumer and emits both the
// internal "@producerclose" event and the public "producerclose" one.
func TestConsumerProducerCloseNotification(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	atProducerClose, producerClose, observerClose := 0, 0, 0
	consumer.On("@producerclose", func(ConsumerEvents) { atProducerClose++ })
	consumer.On("producerclose", func(ConsumerEvents) { producerClose++ })
	consumer.Observer().On("close", func(ConsumerObserverEvents) { observerClose++ })

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_PRODUCER_CLOSE,
	})

	if !consumer.Closed() {
		t.Error("Closed() = false, want true after CONSUMER_PRODUCER_CLOSE")
	}

	if atProducerClose != 1 {
		t.Errorf("@producerclose emitted %d times, want 1", atProducerClose)
	}

	if producerClose != 1 {
		t.Errorf("producerclose emitted %d times, want 1", producerClose)
	}

	if observerClose != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerClose)
	}

	// A second notification on an already closed Consumer must be ignored.
	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_PRODUCER_CLOSE,
	})

	if producerClose != 1 {
		t.Errorf("producerclose emitted %d times after a duplicated notification, want 1", producerClose)
	}
}

// TestConsumerProducerPauseResumeNotification verifies the
// CONSUMER_PRODUCER_PAUSE / _RESUME notifications, which only flip the
// producerPaused flag once.
func TestConsumerProducerPauseResumeNotification(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	pauses, resumes := 0, 0
	consumer.On("producerpause", func(ConsumerEvents) { pauses++ })
	consumer.On("producerresume", func(ConsumerEvents) { resumes++ })

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_PRODUCER_PAUSE,
	})

	if !consumer.ProducerPaused() {
		t.Error("ProducerPaused() = false, want true after the pause notification")
	}

	// A duplicated notification must not emit a second event.
	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_PRODUCER_PAUSE,
	})

	if pauses != 1 {
		t.Errorf("producerpause emitted %d times, want 1", pauses)
	}

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_PRODUCER_RESUME,
	})

	if consumer.ProducerPaused() {
		t.Error("ProducerPaused() = true, want false after the resume notification")
	}

	if resumes != 1 {
		t.Errorf("producerresume emitted %d times, want 1", resumes)
	}
}

// TestConsumerScoreNotification verifies that the CONSUMER_SCORE notification
// updates the score and emits the "score" event on both the Consumer and its
// observer.
func TestConsumerScoreNotification(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	var (
		gotScore         ConsumerScore
		observerGotScore ConsumerScore
	)

	consumer.On("score", func(arg ConsumerEvents) {
		if arg.Score != nil {
			gotScore = arg.Score.Arg1
		}
	})
	consumer.Observer().On("score", func(arg ConsumerObserverEvents) {
		if arg.Score != nil {
			observerGotScore = arg.Score.Arg1
		}
	})

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_SCORE,
		Body: &Notification.BodyT{
			Type: Notification.BodyConsumer_ScoreNotification,
			Value: &fbsconsumer.ScoreNotificationT{
				Score: &fbsconsumer.ConsumerScoreT{
					Score:          9,
					ProducerScore:  8,
					ProducerScores: []byte{8},
				},
			},
		},
	})

	if gotScore.Score != 9 || gotScore.ProducerScore != 8 {
		t.Errorf("score event = %+v, want score 9 and producer score 8", gotScore)
	}

	if observerGotScore.Score != 9 {
		t.Errorf("observer score event = %+v, want score 9", observerGotScore)
	}

	if got := consumer.Score(); got.Score != 9 {
		t.Errorf("Score() = %+v, want score 9", got)
	}
}

// TestConsumerLayersChangeNotification verifies the CONSUMER_LAYERS_CHANGE
// notification: the current layers are updated and, when layers are given, the
// "layerschange" event is emitted.
func TestConsumerLayersChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	layersChange := 0
	consumer.On("layerschange", func(ConsumerEvents) { layersChange++ })

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_LAYERS_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyConsumer_LayersChangeNotification,
			Value: &fbsconsumer.LayersChangeNotificationT{
				Layers: &fbsconsumer.ConsumerLayersT{
					SpatialLayer:  2,
					TemporalLayer: new(byte(1)),
				},
			},
		},
	})

	current := consumer.CurrentLayers()
	if current == nil || current.SpatialLayer != 2 {
		t.Fatalf("CurrentLayers() = %+v, want spatial layer 2", current)
	}

	if layersChange != 1 {
		t.Errorf("layerschange emitted %d times, want 1", layersChange)
	}

	// A notification without layers clears the current layers. The event is
	// still emitted, with zeroed layers — the Node.js implementation calls
	// `this.safeEmit('layerschange', layers)` unconditionally, so consumers
	// relying on it to detect "no layers any more" would otherwise hang.
	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_LAYERS_CHANGE,
		Body: &Notification.BodyT{
			Type:  Notification.BodyConsumer_LayersChangeNotification,
			Value: &fbsconsumer.LayersChangeNotificationT{},
		},
	})

	if consumer.CurrentLayers() != nil {
		t.Errorf("CurrentLayers() = %+v, want nil when the notification has no layers",
			consumer.CurrentLayers())
	}

	if layersChange != 2 {
		t.Errorf("layerschange emitted %d times, want 2 (no layers still emits, like Node.js)",
			layersChange)
	}
}

// TestConsumerRtpNotification verifies that the CONSUMER_RTP notification is
// forwarded as an "rtp" event carrying the packet bytes.
func TestConsumerRtpNotification(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	var got []byte

	consumer.On("rtp", func(arg ConsumerEvents) {
		got = append([]byte(nil), arg.RTP.Bytes()...)
	})

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_RTP,
		Body: &Notification.BodyT{
			Type:  Notification.BodyConsumer_RtpNotification,
			Value: &fbsconsumer.RtpNotificationT{Data: []byte{0x80, 0x01, 0x02}},
		},
	})

	if len(got) != 3 || got[0] != 0x80 {
		t.Errorf("rtp event data = %v, want [128 1 2]", got)
	}
}

// TestProducerScoreNotificationEvents verifies that the PRODUCER_SCORE
// notification fills the score list and emits the "score" event. A notification
// without rid must not set an empty RID, mirroring the Node.js handling of an
// undefined rid.
func TestProducerScoreNotificationEvents(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	var got []*ProducerScore

	producer.On("score", func(arg ProducerEvents) {
		if arg.Score != nil {
			got = arg.Score.Arg1
		}
	})

	channel.Emit(events.EventName("producer-id"), &Notification.NotificationT{
		HandlerId: "producer-id",
		Event:     Notification.EventPRODUCER_SCORE,
		Body: &Notification.BodyT{
			Type: Notification.BodyProducer_ScoreNotification,
			Value: &fbsproducer.ScoreNotificationT{
				Scores: []*fbsproducer.ScoreT{
					{EncodingIdx: 0, Ssrc: 1111, Score: 10, Rid: "r0"},
					{EncodingIdx: 1, Ssrc: 2222, Score: 9},
				},
			},
		},
	})

	if len(got) != 2 {
		t.Fatalf("score event carried %d scores, want 2", len(got))
	}

	if got[0].RID == nil || *got[0].RID != "r0" {
		t.Errorf("first score RID = %v, want r0", got[0].RID)
	}

	if got[1].RID != nil {
		t.Errorf("second score RID = %v, want nil for an empty rid", *got[1].RID)
	}

	scores := producer.Score()
	if len(scores) != 2 {
		t.Fatalf("Score() = %d scores, want 2", len(scores))
	}

	if scores[0].SSRC != 1111 || scores[0].Score != 10 {
		t.Errorf("Score()[0] = %+v, want ssrc 1111 and score 10", scores[0])
	}
}

// TestProducerVideoOrientationChangeNotification verifies the
// PRODUCER_VIDEO_ORIENTATION_CHANGE notification.
func TestProducerVideoOrientationChangeNotification(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	var got ProducerVideoOrientation
	emitted := 0

	producer.On("videoorientationchange", func(arg ProducerEvents) {
		if arg.VideoOrientationChange != nil {
			got = arg.VideoOrientationChange.Arg1
			emitted++
		}
	})

	channel.Emit(events.EventName("producer-id"), &Notification.NotificationT{
		HandlerId: "producer-id",
		Event:     Notification.EventPRODUCER_VIDEO_ORIENTATION_CHANGE,
		Body: &Notification.BodyT{
			Type: Notification.BodyProducer_VideoOrientationChangeNotification,
			Value: &fbsproducer.VideoOrientationChangeNotificationT{
				Camera:   true,
				Flip:     false,
				Rotation: 90,
			},
		},
	})

	if emitted != 1 {
		t.Fatalf("videoorientationchange emitted %d times, want 1", emitted)
	}

	if !got.Camera || got.Flip || got.Rotation != 90 {
		t.Errorf("orientation = %+v, want camera true, flip false, rotation 90", got)
	}
}
