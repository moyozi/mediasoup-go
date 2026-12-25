package mediasoup

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	consumertypes "github.com/moyozi/mediasoup/internal/FBS/RTC/ConsumerTypes"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ Consumer = &consumerImpl{}

type ConsumerData struct {
	producerId    string
	kind          MediaKind
	rtpParameters RtpParameters
	typ           ConsumerType
}

type ConsumerInternal struct {
	TransportInternal
	consumerId string
}

type consumerImpl struct {
	ConsumerInternal
	data    *ConsumerData
	channel *Channel

	// closed 用原子变量：关闭路径需要 CAS 保证只执行一次，
	// 且与其它状态字段彼此独立。
	closed atomic.Bool

	// stateMu 保护下面这些可变状态。
	//
	// 它们被两条路径并发访问：
	//   - 写：worker 通知线程（CONSUMER_SCORE 改 score、CONSUMER_LAYERS_CHANGE
	//     改 currentLayers、PRODUCER_PAUSE/RESUME 改 producerPaused），
	//     以及调用方的 Pause()/Resume()/SetPriority() 等；
	//   - 读：任意 goroutine 调 Score()/CurrentLayers()/Paused() 等。
	//
	// 官方 JS 是单线程所以不需要锁，Go 里必须加，否则 -race 会报 DATA RACE
	// （已用 zz 探针复现）。
	stateMu         sync.RWMutex
	paused          bool
	producerPaused  bool
	priority        byte
	score           *ConsumerScore
	preferredLayers *ConsumerLayers
	currentLayers   *ConsumerLayers
	appData         ConsumerAppData
	observer        events.EventEmmiter[ConsumerObserverEvents]
	events.EventEmmiter[ConsumerEvents]
}

func NewConsumer(internal ConsumerInternal, data *ConsumerData, channel *Channel, appData ConsumerAppData, paused, producerPaused bool, score *ConsumerScore, preferredLayers *ConsumerLayers) Consumer {
	c := &consumerImpl{
		ConsumerInternal: internal,
		data:             data,
		channel:          channel,
		closed:           atomic.Bool{},
		paused:           paused,
		producerPaused:   producerPaused,
		priority:         1,
		score:            score,
		preferredLayers:  preferredLayers,
		currentLayers:    &ConsumerLayers{},
		appData:          appData,
		observer:         events.New[ConsumerObserverEvents](),
		EventEmmiter:     events.New[ConsumerEvents](),
	}
	c.handleWorkerNotifications()
	c.handleListenerError()
	return c
}

// Consumer id
func (c *consumerImpl) ID() string {
	return c.consumerId
}

// Associated Producer id
func (c *consumerImpl) ProducerID() string {
	return c.data.producerId
}

// Whether the Consumer is closed
func (c *consumerImpl) Closed() bool {
	return c.closed.Load()
}

// Media kind
func (c *consumerImpl) Kind() MediaKind {
	return c.data.kind
}

// RTP parameters
func (c *consumerImpl) RTPParameters() RtpParameters {
	return CloneRtpParameters(c.data.rtpParameters)
}

// Consumer type
func (c *consumerImpl) Type() ConsumerType {
	return c.data.typ
}

// Whether the Consumer is paused
func (c *consumerImpl) Paused() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	return c.paused
}

// Whether the associate Producer is paused
func (c *consumerImpl) ProducerPaused() bool {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	return c.producerPaused
}

// Current priority
func (c *consumerImpl) Priority() byte {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	return c.priority
}

// Consumer score
func (c *consumerImpl) Score() ConsumerScore {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	if c.score == nil {
		return ConsumerScore{}
	}

	return *c.score
}

// Preferred video layers
func (c *consumerImpl) PreferredLayers() *ConsumerLayers {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	if c.preferredLayers == nil {
		return nil
	}
	// 返回副本：内部指针会被 SetPreferredLayers() 替换，交出去等于
	// 让调用方在锁外读被保护的字段。
	cloned := *c.preferredLayers

	return &cloned
}

// Current video layers
func (c *consumerImpl) CurrentLayers() *ConsumerLayers {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	if c.currentLayers == nil {
		return nil
	}
	// 返回副本：通知线程（CONSUMER_LAYERS_CHANGE）会整体替换这个指针。
	cloned := *c.currentLayers

	return &cloned
}

// App custom data
func (c *consumerImpl) AppData() AppData {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	return AppData(c.appData)
}

func (c *consumerImpl) SetAppData(appData AppData) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	c.appData = ConsumerAppData(appData)
}

// Observer
func (c *consumerImpl) Observer() ConsumerObserver {
	return c.observer
}

// Close the Consumer

// markClosed 以原子方式把 closed 从 false 置为 true。
// 返回 true 表示本次调用是"第一次"关闭，调用方应当继续走关闭流程。
func (c *consumerImpl) markClosed() bool {
	return c.closed.CompareAndSwap(false, true)
}

func (c *consumerImpl) Close() {
	// 用 atomic 的"检查并设置"：通知线程（PRODUCER_CLOSE）可能同时在关它，
	// 分开的 if + 赋值会让两个 goroutine 都进入后半段，导致 @close 双发。
	if !c.markClosed() {
		return
	}
	c.channel.RemoveAllListeners(events.EventName(c.consumerId))

	// TRANSPORT_CLOSE_CONSUMER is handled by the Transport, so the request must
	// be sent to the Transport handler (as the Node.js implementation does).
	c.channel.Request(rtc.ChannelRequestBodyTransportCloseConsumer,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyTransportCloseConsumer,
			Value: &rtc.TransportCloseConsumerRequestT{ConsumerId: c.consumerId},
		}, c.transportId)
	c.Emit("@close", ConsumerEvents{AtClose: struct{}{}})
	c.observer.Emit("close", ConsumerObserverEvents{Close: struct{}{}})
}

// Transport was closed
func (c *consumerImpl) TransportClosed() {
	if !c.markClosed() {
		return
	}
	c.channel.RemoveAllListeners(events.EventName(c.consumerId))

	c.Emit("transportclose", ConsumerEvents{TransportClose: struct{}{}})
	c.observer.Emit("close", ConsumerObserverEvents{Close: struct{}{}})
}

// Dump Consumer
func (c *consumerImpl) Dump() (ConsumerDump, error) {
	resp, err := c.channel.Request(rtc.ChannelRequestBodyConsumerDump, nil, c.consumerId)
	if err != nil {
		return ConsumerDump{}, err
	}

	data, err := bodyAs[rtc.ConsumerDumpT](resp)
	if err != nil {
		return ConsumerDump{}, err
	}

	return parseConsumerDumpResponse(data), nil
}

// Get Consumer stats
func (c *consumerImpl) GetStats() ([]any, error) {
	resp, err := c.channel.Request(rtc.ChannelRequestBodyConsumerGetStats, nil, c.consumerId)
	if err != nil {
		return nil, err
	}

	data, err := bodyAs[rtc.StatsCollectorGetStatsResponseT](resp)
	if err != nil {
		return nil, err
	}

	return statsFromFbs(data), nil
}

// Pause the Consumer
func (c *consumerImpl) Pause() error {
	_, err := c.channel.Request(rtc.ChannelRequestBodyConsumerPause, nil, c.consumerId)
	if err != nil {
		return err
	}
	// 读改写要在一把锁里完成，否则与通知线程（PRODUCER_PAUSE）交错
	// 会读到中间态，observer 事件也可能重复发。
	c.stateMu.Lock()
	wasPaused := c.paused
	c.paused = true
	shouldEmit := !wasPaused && !c.producerPaused
	c.stateMu.Unlock()

	if shouldEmit {
		c.observer.Emit("pause", ConsumerObserverEvents{Pause: struct{}{}})
	}
	return nil
}

// Resume the Consumer
func (c *consumerImpl) Resume() error {
	_, err := c.channel.Request(rtc.ChannelRequestBodyConsumerResume, nil, c.consumerId)
	if err != nil {
		return err
	}
	c.stateMu.Lock()
	wasPaused := c.paused
	c.paused = false
	shouldEmit := wasPaused && !c.producerPaused
	c.stateMu.Unlock()

	if shouldEmit {
		c.observer.Emit("resume", ConsumerObserverEvents{Resume: struct{}{}})
	}
	return nil
}

// Set preferred video layers
func (c *consumerImpl) SetPreferredLayers(layers ConsumerLayers) error {
	var temporallayer *byte
	if layers.TemporalLayer != nil {
		temporallayer = layers.TemporalLayer
	}
	resp, err := c.channel.Request(rtc.ChannelRequestBodyConsumerSetPreferredLayers, &rtc.ChannelRequestBodyT{
		Type: rtc.ChannelRequestBodyConsumerSetPreferredLayers,

		// The request body is a SetPreferredLayersRequest wrapping
		// ConsumerLayers, like upstream consumer.setPreferredLayers() which
		// packs FbsConsumer.SetPreferredLayersRequest.
		Value: &rtc.ConsumerSetPreferredLayersRequestT{
			PreferredLayers: &rtc.ConsumerLayersT{
				SpatialLayer:  byte(layers.SpatialLayer),
				TemporalLayer: temporallayer,
			},
		},
	}, c.consumerId)
	if err != nil {
		return err
	}
	// Response is empty for non Simulcast Consumers.
	resp2, err := bodyAs[rtc.ConsumerSetPreferredLayersResponseT](resp)
	if err != nil {
		return err
	}

	var preferredLayers *ConsumerLayers

	if resp2 != nil && resp2.PreferredLayers != nil {
		preferredLayers = &ConsumerLayers{
			SpatialLayer:  resp2.PreferredLayers.SpatialLayer,
			TemporalLayer: resp2.PreferredLayers.TemporalLayer,
		}
	}

	c.stateMu.Lock()
	c.preferredLayers = preferredLayers
	c.stateMu.Unlock()
	return nil
}

// Set priority
func (c *consumerImpl) SetPriority(priority byte) error {
	resp, err := c.channel.Request(rtc.ChannelRequestBodyConsumerSetPriority, &rtc.ChannelRequestBodyT{
		Type: rtc.ChannelRequestBodyConsumerSetPriority,
		Value: &rtc.ConsumerSetPriorityRequestT{
			Priority: byte(priority),
		},
	}, c.consumerId)
	if err != nil {
		return err
	}
	resp2, err := bodyAs[rtc.ConsumerSetPriorityResponseT](resp)
	if err != nil {
		return err
	}
	c.stateMu.Lock()
	c.priority = resp2.Priority
	c.stateMu.Unlock()
	return nil
}

// Unset priority
func (c *consumerImpl) UnsetPriority() error {
	return c.SetPriority(1)
}

// Request a key frame to the Producer
func (c *consumerImpl) RequestKeyFrame() error {
	_, err := c.channel.Request(rtc.ChannelRequestBodyConsumerRequestKeyFrame, nil, c.consumerId)
	return err
}

// Enable 'trace' event
func (c *consumerImpl) EnableTraceEvent(types []ConsumerTraceEventType) error {
	evts := []consumertypes.TraceEventType{}

	for _, v := range types {
		eventType, ok := consumertypes.EnumValuesTraceEventType[strings.ToUpper(string(v))]
		if !ok {
			// Unknown event types are not fatal, as in the Node.js
			// implementation which just warns about them.
			slog.Warn("enableTraceEvent() | invalid event type", "eventType", v)

			continue
		}

		evts = append(evts, eventType)
	}
	_, err := c.channel.Request(rtc.ChannelRequestBodyConsumerEnableTraceEvent,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyConsumerEnableTraceEvent,
			Value: &rtc.ConsumerEnableTraceEventRequestT{Events: evts},
		}, c.consumerId,
	)
	return err
}

func (p *consumerImpl) handleWorkerNotifications() {
	p.channel.On(events.EventName(p.consumerId), func(arg *Notification) {
		switch arg.Event {
		case EventCONSUMER_PRODUCER_CLOSE:
			if !p.markClosed() {
				break
			}
			p.channel.RemoveAllListeners(events.EventName(p.consumerId))
			p.Emit("@producerclose", ConsumerEvents{AtProducerClose: struct{}{}})
			p.Emit("producerclose", ConsumerEvents{ProducerClose: struct{}{}})
			p.observer.Emit("close", ConsumerObserverEvents{Close: struct{}{}})
		case EventCONSUMER_PRODUCER_PAUSE:
			p.stateMu.Lock()
			if p.producerPaused {
				p.stateMu.Unlock()
				break
			}
			p.producerPaused = true
			notPaused := !p.paused
			p.stateMu.Unlock()
			p.Emit("producerpause", ConsumerEvents{ProducerPause: struct{}{}})
			// Emit observer event.
			if notPaused {
				p.observer.Emit("pause", ConsumerObserverEvents{Pause: struct{}{}})
			}
		case EventCONSUMER_PRODUCER_RESUME:

			p.stateMu.Lock()
			if !p.producerPaused {
				p.stateMu.Unlock()
				break
			}
			p.producerPaused = false
			notPaused := !p.paused
			p.stateMu.Unlock()
			p.Emit("producerresume", ConsumerEvents{ProducerResume: struct{}{}})
			if notPaused {
				p.observer.Emit("resume", ConsumerObserverEvents{Resume: struct{}{}})
			}
		case EventCONSUMER_SCORE:
			value, ok := notifyBodyAs[rtc.ConsumerScoreNotificationT](arg)
			if !ok {
				break
			}
			s := &ConsumerScore{
				Score:          value.Score.Score,
				ProducerScore:  value.Score.ProducerScore,
				ProducerScores: value.Score.ProducerScores,
			}
			p.stateMu.Lock()
			p.score = s
			p.stateMu.Unlock()
			p.Emit("score", ConsumerEvents{Score: events.NewEvent1(*s)})
			p.observer.Emit("score", ConsumerObserverEvents{Score: events.NewEvent1(*s)})
		case EventCONSUMER_LAYERS_CHANGE:
			value, ok := notifyBodyAs[rtc.ConsumerLayersChangeNotificationT](arg)
			if !ok {
				break
			}

			// layers 是 optional（nil 表示"当前没有层"）。
			var layer *ConsumerLayers
			if value.Layers != nil {
				layer = &ConsumerLayers{
					SpatialLayer:  value.Layers.SpatialLayer,
					TemporalLayer: value.Layers.TemporalLayer,
				}
			}

			p.stateMu.Lock()
			p.currentLayers = layer
			p.stateMu.Unlock()

			// 与官方一致：即使 layers 为 nil 也要 emit —— 下游靠这个事件
			// 判断"层数变成 0 / 没有可用的层"，漏发会让调用方状态卡住。
			var ev ConsumerLayers
			if layer != nil {
				ev = *layer
			}
			p.Emit("layerschange", ConsumerEvents{LayersChange: events.NewEvent1(ev)})
			p.observer.Emit(
				"layerschange",
				ConsumerObserverEvents{LayersChange: events.NewEvent1(ev)},
			)

		case EventCONSUMER_TRACE:
			value, ok := notifyBodyAs[rtc.ConsumerTraceNotificationT](arg)
			if !ok {
				break
			}
			trace := &ConsumerTraceEventData{
				Type:      ConsumerTraceEventType(strings.ToLower(value.Type.String())),
				Timestamp: int(value.Timestamp),
				Direction: traceDirection(byte(value.Direction)),
				Info:      value.Info,
			}
			p.Emit("trace", ConsumerEvents{Trace: events.NewEvent1(*trace)})
			p.observer.Emit("trace", ConsumerObserverEvents{Trace: events.NewEvent1(*trace)})

		case EventCONSUMER_RTP:
			if p.Closed() {
				break
			}
			value, ok := notifyBodyAs[rtc.ConsumerRtpNotificationT](arg)
			if !ok {
				break
			}

			p.Emit("rtp", ConsumerEvents{RTP: *bytes.NewBuffer(value.Data)})

		default:
			slog.Error("ignoring unknown event ", slog.Any("event", arg))
		}
	})
}

func (p *consumerImpl) handleListenerError() {
	p.On("listenererror", func(arg ConsumerEvents) {
		slog.Error("error")
	})
}
