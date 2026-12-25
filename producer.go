package mediasoup

import (
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	producertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ProducerTypes"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ Producer = &producerImpl{}

type ProducerInternal struct {
	TransportInternal
	producerId string
}
type ProducerData struct {
	kind                    MediaKind
	rtpParameters           RtpParameters
	typ                     ProducerType
	consumableRtpParameters RtpParameters
}
type producerImpl struct {
	ProducerInternal
	channel *Channel

	data *ProducerData

	// closed/paused 是彼此独立的单字段状态，用原子变量即可。
	closed atomic.Bool
	paused atomic.Bool

	// stateMu 保护 score 和 appData。
	// 写：worker 通知线程（PRODUCER_SCORE 改 score）、调用方 SetAppData()；
	// 读：任意 goroutine 的 Score()/AppData()。
	// 官方 JS 单线程不需要锁，Go 必须加，否则 -race 报 DATA RACE。
	stateMu  sync.RWMutex
	appData  ProducerAppData
	score    []*ProducerScore
	observer ProducerObserver
	events.EventEmmiter[ProducerEvents]
}

func NewProducer(internal ProducerInternal, data *ProducerData, channel *Channel, appData ProducerAppData, paused bool) Producer {
	impl := &producerImpl{
		ProducerInternal: internal,
		channel:          channel,
		data:             data,
		closed:           atomic.Bool{},
		appData:          appData,
		score:            []*ProducerScore{},
		observer:         events.New[ProducerObserverEvents](),
		EventEmmiter:     events.New[ProducerEvents](),
	}
	impl.paused.Store(paused)
	impl.handleWorkerNotifications()
	impl.handleListenerError()
	return impl
}

// Producer id
func (p *producerImpl) ID() string {
	return p.producerId
}

// Whether the Producer is closed
func (p *producerImpl) Closed() bool {
	return p.closed.Load()
}

// Media kind
func (p *producerImpl) Kind() MediaKind {
	return p.data.kind
}

// RTP parameters
func (p *producerImpl) RTPParameters() RtpParameters {
	return CloneRtpParameters(p.data.rtpParameters)
}

// Producer type
func (p *producerImpl) Type() ProducerType {
	return p.data.typ
}

// Consumable RTP parameters
func (p *producerImpl) ConsumableRTPParameters() RtpParameters {
	return CloneRtpParameters(p.data.consumableRtpParameters)
}

// Whether the Producer is paused
func (p *producerImpl) Paused() bool {
	return p.paused.Load()
}

// Producer score list
func (p *producerImpl) Score() []*ProducerScore {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	// A copy, as the Node.js `get score()` does with utils.clone(): the
	// producer replaces this slice on every PRODUCER_SCORE notification, and
	// handing out the live one would let a caller read it while that happens.
	if p.score == nil {
		return nil
	}

	out := make([]*ProducerScore, len(p.score))
	for i, score := range p.score {
		if score == nil {
			continue
		}

		cloned := *score
		cloned.RID = cloneString(score.RID)
		out[i] = &cloned
	}

	return out
}

// App custom data
func (p *producerImpl) AppData() AppData {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	return AppData(p.appData)
}

func (p *producerImpl) SetAppData(appData AppData) {
	p.stateMu.Lock()
	defer p.stateMu.Unlock()

	p.appData = ProducerAppData(appData)
}

// Observer
func (p *producerImpl) Observer() ProducerObserver {
	return p.observer
}

// Close the Producer
// markClosed 以原子方式把 closed 从 false 置为 true。
// 返回 true 表示本次是"第一次"关闭，调用方应继续走关闭流程。
func (p *producerImpl) markClosed() bool {
	return p.closed.CompareAndSwap(false, true)
}

func (p *producerImpl) Close() {
	if !p.markClosed() {
		return
	}
	p.channel.RemoveAllListeners(events.EventName(p.producerId))
	// TRANSPORT_CLOSE_PRODUCER is handled by the Transport, so the request must
	// be sent to the Transport handler (as the Node.js implementation does).
	p.channel.Request(rtc.ChannelRequestBodyTransportCloseProducer,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyTransportCloseProducer,
			Value: &rtc.TransportCloseProducerRequestT{ProducerId: p.producerId},
		}, p.transportId,
	)
	p.Emit("@close", ProducerEvents{AtClose: struct{}{}})
	p.observer.Emit("close", ProducerObserverEvents{Close: struct{}{}})
}

// Transport was closed
func (p *producerImpl) TransportClosed() {

	if !p.markClosed() {
		return
	}
	p.channel.RemoveAllListeners(events.EventName(p.producerId))
	p.Emit("transportclose", ProducerEvents{TransportClose: struct{}{}})
	p.observer.Emit("close", ProducerObserverEvents{Close: struct{}{}})
}

// Dump Producer
func (p *producerImpl) Dump() (ProducerDump, error) {
	resp, err := p.channel.Request(rtc.ChannelRequestBodyProducerDump,
		nil, p.producerId,
	)
	if err != nil {
		return ProducerDump{}, err
	}

	data, err := bodyAs[rtc.ProducerDumpT](resp)
	if err != nil {
		return ProducerDump{}, err
	}

	return parseProducerDump(data), nil
}

// Get Producer stats
func (p *producerImpl) GetStats() ([]any, error) {
	resp, err := p.channel.Request(rtc.ChannelRequestBodyProducerGetStats,
		nil, p.producerId)
	if err != nil {
		return nil, err
	}

	data, err := bodyAs[rtc.StatsCollectorGetStatsResponseT](resp)
	if err != nil {
		return nil, err
	}

	return statsFromFbs(data), nil
}

// Pause the Producer
func (p *producerImpl) Pause() error {
	_, err := p.channel.Request(rtc.ChannelRequestBodyProducerPause, nil, p.producerId)
	if err != nil {
		return err
	}
	if !p.paused.Swap(true) {
		p.observer.Emit("pause", ProducerObserverEvents{Pause: struct{}{}})
	}
	return nil
}

// Resume the Producer
func (p *producerImpl) Resume() error {
	_, err := p.channel.Request(rtc.ChannelRequestBodyProducerResume, nil, p.producerId)
	if err != nil {
		return err
	}
	if p.paused.Swap(false) {
		p.observer.Emit("resume", ProducerObserverEvents{Resume: struct{}{}})
	}
	return nil
}

// Enable 'trace' event
func (p *producerImpl) EnableTraceEvent(types []ProducerTraceEventType) error {
	events := []producertypes.TraceEventType{}

	for _, v := range types {
		eventType, ok := producertypes.EnumValuesTraceEventType[strings.ToUpper(string(v))]
		if !ok {
			// Unknown event types are not fatal, as in the Node.js
			// implementation which just warns about them.
			slog.Warn("enableTraceEvent() | invalid event type", "eventType", v)

			continue
		}

		events = append(events, eventType)
	}
	if _, err := p.channel.Request(rtc.ChannelRequestBodyProducerEnableTraceEvent,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyProducerEnableTraceEvent,
			Value: &rtc.ProducerEnableTraceEventRequestT{Events: events},
		}, p.producerId,
	); err != nil {
		return err
	}
	return nil
}

// Send RTP packet (just valid for Producers created on a DirectTransport)
func (p *producerImpl) Send(rtpPacket []byte) {
	p.channel.Notify(
		EventPRODUCER_SEND,
		&rtc.ProducerSendNotificationT{Data: rtpPacket},
		p.producerId,
	)
}

func (p *producerImpl) handleWorkerNotifications() {
	p.channel.On(events.EventName(p.producerId), func(arg *Notification) {
		switch arg.Event {
		case EventPRODUCER_SCORE:
			value, ok := notifyBodyAs[rtc.ProducerScoreNotificationT](arg)
			if !ok {
				break
			}
			var scores []*ProducerScore
			for _, v := range value.Scores {
				s := &ProducerScore{
					EncodingIdx: v.EncodingIdx,
					SSRC:        v.Ssrc,
					Score:       v.Score,
				}

				// An empty rid means "undefined" in the Node.js implementation.
				if v.Rid != "" {
					rid := v.Rid
					s.RID = &rid
				}

				scores = append(scores, s)
			}
			p.stateMu.Lock()
			p.score = scores
			p.stateMu.Unlock()
			p.Emit("score", ProducerEvents{Score: events.NewEvent1(scores)})
			p.observer.Emit("score", ProducerObserverEvents{Score: events.NewEvent1(scores)})
			break
		case EventPRODUCER_VIDEO_ORIENTATION_CHANGE:
			value, ok := notifyBodyAs[rtc.ProducerVideoOrientationChangeNotificationT](arg)
			if !ok {
				break
			}
			n := ProducerVideoOrientation{
				Camera:   value.Camera,
				Flip:     value.Flip,
				Rotation: int(value.Rotation),
			}
			p.Emit("videoorientationchange", ProducerEvents{VideoOrientationChange: events.NewEvent1(n)})

			p.observer.Emit("videoorientationchange", ProducerObserverEvents{VideoOrientationChange: events.NewEvent1(n)})
		case EventPRODUCER_TRACE:
			value, ok := notifyBodyAs[rtc.ProducerTraceNotificationT](arg)
			if !ok {
				break
			}
			e := ProducerTraceEventData{
				Type: ProducerTraceEventType(
					strings.ToLower(producertypes.EnumNamesTraceEventType[value.Type]),
				),
				Timestamp: int(value.Timestamp),
				Direction: traceDirection(byte(value.Direction)),
				Info:      value.Info,
			}
			p.Emit("trace", ProducerEvents{Trace: events.NewEvent1(e)})
			p.observer.Emit("trace", ProducerObserverEvents{Trace: events.NewEvent1(e)})
		default:
			slog.Error("ignoring unknown event ", slog.Any("event", arg))
		}
	})
}
func (p *producerImpl) handleListenerError() {
	p.On("listenererror", func(arg ProducerEvents) {
		slog.Error("producer event listener threw an error")
	})
}
