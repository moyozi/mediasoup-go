package mediasoup

import (
	"bytes"
	"log/slog"
	"strings"
	"sync"

	consumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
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

	// stateMu 保护下面这些可变状态。
	//
	// 它们被两条路径并发访问：
	//   - 写：worker 通知线程（CONSUMER_SCORE 改 score、CONSUMER_LAYERS_CHANGE
	//     改 currentLayers、PRODUCER_PAUSE/RESUME 改 producerPaused、
	//     PRODUCER_CLOSE 改 closed），以及调用方的 Pause()/Resume()/
	//     SetPriority() 等；
	//   - 读：任意 goroutine 调 Score()/CurrentLayers()/Paused()/Closed() 等。
	//
	// 官方 JS 是单线程所以不需要锁，Go 里必须加，否则 -race 会报 DATA RACE
	// （已用 zz 探针复现）。
	stateMu         sync.RWMutex
	closed          bool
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
		closed:           false,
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
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()

	return c.closed
}

// Media kind
func (c *consumerImpl) Kind() MediaKind {
	return c.data.kind
}

// RTP parameters
func (c *consumerImpl) RTPParameters() RtpParameters {
	return c.data.rtpParameters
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
	c.stateMu.Lock()
	defer c.stateMu.Unlock()

	if c.closed {
		return false
	}
	c.closed = true

	return true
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
	c.channel.Request(Request.MethodTRANSPORT_CLOSE_CONSUMER,
		&Request.BodyT{
			Type:  Request.BodyTransport_CloseConsumerRequest,
			Value: &transport.CloseConsumerRequestT{ConsumerId: c.consumerId},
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
	resp, err := c.channel.Request(Request.MethodCONSUMER_DUMP, nil, c.consumerId)
	if err != nil {
		return nil, err
	}

	data := resp.Body.Value.(*consumer.DumpResponseT)

	return parseConsumerDumpResponse(data), nil
}

// Get Consumer stats
func (c *consumerImpl) GetStats() ([]interface{}, error) {
	resp, err := c.channel.Request(Request.MethodCONSUMER_GET_STATS, nil, c.consumerId)
	if err != nil {
		return nil, err
	}

	stats := resp.Body.Value.(*consumer.GetStatsResponseT)

	ret := make([]interface{}, 0, len(stats.Stats))
	for _, stat := range stats.Stats {
		ret = append(ret, parseRtpStreamStats(stat))
	}

	return ret, nil
}

// Pause the Consumer
func (c *consumerImpl) Pause() error {
	_, err := c.channel.Request(Request.MethodCONSUMER_PAUSE, nil, c.consumerId)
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
	_, err := c.channel.Request(Request.MethodCONSUMER_RESUME, nil, c.consumerId)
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
	resp, err := c.channel.Request(Request.MethodCONSUMER_SET_PREFERRED_LAYERS, &Request.BodyT{
		Type: Request.BodyConsumer_SetPreferredLayersRequest,

		// The request body is a SetPreferredLayersRequest wrapping
		// ConsumerLayers, like upstream consumer.setPreferredLayers() which
		// packs FbsConsumer.SetPreferredLayersRequest.
		Value: &consumer.SetPreferredLayersRequestT{
			PreferredLayers: &consumer.ConsumerLayersT{
				SpatialLayer:  byte(layers.SpatialLayer),
				TemporalLayer: temporallayer,
			},
		},
	}, c.consumerId)
	if err != nil {
		return err
	}
	// Response is empty for non Simulcast Consumers.
	resp2 := resp.Body.Value.(*consumer.SetPreferredLayersResponseT)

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
	resp, err := c.channel.Request(Request.MethodCONSUMER_SET_PRIORITY, &Request.BodyT{
		Type: Request.BodyConsumer_SetPriorityRequest,
		Value: &consumer.SetPriorityRequestT{
			Priority: byte(priority),
		},
	}, c.consumerId)
	if err != nil {
		return err
	}
	resp2 := resp.Body.Value.(*consumer.SetPriorityResponseT)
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
	_, err := c.channel.Request(Request.MethodCONSUMER_REQUEST_KEY_FRAME, nil, c.consumerId)
	return err
}

// Enable 'trace' event
func (c *consumerImpl) EnableTraceEvent(types []ConsumerTraceEventType) error {
	events := []consumer.TraceEventType{}

	for _, v := range types {
		eventType, ok := consumer.EnumValuesTraceEventType[strings.ToUpper(string(v))]
		if !ok {
			// Unknown event types are not fatal, as in the Node.js
			// implementation which just warns about them.
			slog.Warn("enableTraceEvent() | invalid event type", "eventType", v)

			continue
		}

		events = append(events, eventType)
	}
	_, err := c.channel.Request(Request.MethodCONSUMER_ENABLE_TRACE_EVENT,
		&Request.BodyT{
			Type:  Request.BodyConsumer_EnableTraceEventRequest,
			Value: &consumer.EnableTraceEventRequestT{Events: events},
		}, c.consumerId,
	)
	return err
}

func (p *consumerImpl) handleWorkerNotifications() {
	p.channel.On(events.EventName(p.consumerId), func(arg *Notification.NotificationT) {
		switch arg.Event {
		case Notification.EventCONSUMER_PRODUCER_CLOSE:
			if !p.markClosed() {
				break
			}
			p.channel.RemoveAllListeners(events.EventName(p.consumerId))
			p.Emit("@producerclose", ConsumerEvents{AtProducerClose: struct{}{}})
			p.Emit("producerclose", ConsumerEvents{ProducerClose: struct{}{}})
			p.observer.Emit("close", ConsumerObserverEvents{Close: struct{}{}})
		case Notification.EventCONSUMER_PRODUCER_PAUSE:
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
		case Notification.EventCONSUMER_PRODUCER_RESUME:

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
		case Notification.EventCONSUMER_SCORE:
			value := arg.Body.Value.(*consumer.ScoreNotificationT)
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
		case Notification.EventCONSUMER_LAYERS_CHANGE:
			value := arg.Body.Value.(*consumer.LayersChangeNotificationT)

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

		case Notification.EventCONSUMER_TRACE:
			value := arg.Body.Value.(*consumer.TraceNotificationT)
			trace := &ConsumerTraceEventData{
				Type:      ConsumerTraceEventType(strings.ToLower(value.Type.String())),
				Timestamp: int(value.Timestamp),
				Direction: traceDirection(value.Direction),
				Info:      value.Info,
			}
			p.Emit("trace", ConsumerEvents{Trace: events.NewEvent1(*trace)})
			p.observer.Emit("trace", ConsumerObserverEvents{Trace: events.NewEvent1(*trace)})

		case Notification.EventCONSUMER_RTP:
			if p.Closed() {
				break
			}
			value := arg.Body.Value.(*consumer.RtpNotificationT)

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
