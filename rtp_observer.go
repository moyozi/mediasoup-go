package mediasoup

import (
	"errors"
	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	"github.com/moyozi/mediasoup/internal/events"
	"sync"
	"sync/atomic"
)

var _ RtpObserver = &rtpObserverImpl{}

type RtpObserverInternal struct {
	RouterInternal
	rtpObserverId string
}

type rtpObserverImpl struct {
	RtpObserverInternal
	channel *Channel
	closed  atomic.Bool
	paused  atomic.Bool

	// appDataMu protects appData, which SetAppData() writes from any goroutine
	// while AppData() reads it.
	appDataMu       sync.RWMutex
	appData         RtpObserverAppData
	getProducerById func(produceId string) Producer

	emitEvent         func(events.EventName, RtpObserverEvents)
	emitObserverEvent func(events.EventName, RtpObserverObserverEvents)
}

func NewRtpObserver(internal RtpObserverInternal, c *Channel, appData RtpObserverAppData, getProducerById func(producerId string) Producer, emitEvent func(events.EventName, RtpObserverEvents), emitObserverEvent func(events.EventName, RtpObserverObserverEvents)) *rtpObserverImpl {
	r := &rtpObserverImpl{
		RtpObserverInternal: internal,
		channel:             c,
		closed:              atomic.Bool{},
		paused:              atomic.Bool{},
		appData:             appData,
		getProducerById:     getProducerById,
		emitEvent:           emitEvent,
		emitObserverEvent:   emitObserverEvent,
	}
	return r
}
func (r *rtpObserverImpl) ID() (_ string) {
	return r.rtpObserverId
}

func (r *rtpObserverImpl) Closed() (_ bool) {
	return r.closed.Load()
}

func (r *rtpObserverImpl) Paused() (_ bool) {
	return r.paused.Load()
}

func (r *rtpObserverImpl) AppData() (_ AppData) {
	r.appDataMu.RLock()
	defer r.appDataMu.RUnlock()

	return AppData(r.appData)
}

func (r *rtpObserverImpl) SetAppData(appData AppData) {
	r.appDataMu.Lock()
	defer r.appDataMu.Unlock()

	r.appData = RtpObserverAppData(appData)
}

func (r *rtpObserverImpl) Close() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}
	r.channel.RemoveAllListeners(events.EventName(r.rtpObserverId))
	r.channel.Request(rtc.ChannelRequestBodyRouterCloseRtpObserver, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyRouterCloseRtpObserver,
		Value: &rtc.RouterCloseRtpObserverRequestT{RtpObserverId: r.rtpObserverId},
	}, r.routerId)
	r.emitEvent("@close", RtpObserverEvents{AtClose: struct{}{}})
	r.emitObserverEvent("close", RtpObserverObserverEvents{Close: struct{}{}})
}

func (r *rtpObserverImpl) RouterClosed() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}
	r.channel.RemoveAllListeners(events.EventName(r.rtpObserverId))
	r.emitEvent("routerclose", RtpObserverEvents{Routerclose: struct{}{}})
	r.emitObserverEvent("routerclose", RtpObserverObserverEvents{Close: struct{}{}})
}

func (r *rtpObserverImpl) Pause() (_ error) {
	// 请求失败必须返回错误，不能吞掉 —— 否则调用方以为已经暂停，
	// worker 侧其实还在跑（官方是 await，reject 会抛出来）。
	if _, err := r.channel.Request(rtc.ChannelRequestBodyRtpObserverPause, nil, r.rtpObserverId); err != nil {
		return err
	}

	if !r.paused.Swap(true) {
		r.emitObserverEvent("pause", RtpObserverObserverEvents{Pause: struct{}{}})
	}
	return nil
}

func (r *rtpObserverImpl) Resume() (_ error) {
	if _, err := r.channel.Request(rtc.ChannelRequestBodyRtpObserverResume, nil, r.rtpObserverId); err != nil {
		return err
	}

	if r.paused.Swap(false) {
		r.emitObserverEvent("resume", RtpObserverObserverEvents{Resume: struct{}{}})
	}
	return nil
}

func (r *rtpObserverImpl) AddProducer(params struct{ ProducerID string }) (_ error) {
	producer := r.getProducerById(params.ProducerID)
	if producer == nil {
		return errors.New(" producer not found")
	}
	if _, err := r.channel.Request(rtc.ChannelRequestBodyRtpObserverAddProducer, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyRtpObserverAddProducer,
		Value: &rtc.RtpObserverAddProducerRequestT{ProducerId: params.ProducerID},
	}, r.rtpObserverId); err != nil {
		return err
	}
	r.emitObserverEvent("addproducer", RtpObserverObserverEvents{Addproducer: events.NewEvent1(producer)})
	return nil
}

func (r *rtpObserverImpl) RemoveProducer(params struct{ ProducerID string }) (_ error) {
	producer := r.getProducerById(params.ProducerID)
	if producer == nil {
		return errors.New("producer not found")
	}
	if _, err := r.channel.Request(rtc.ChannelRequestBodyRtpObserverRemoveProducer, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyRtpObserverRemoveProducer,
		Value: &rtc.RtpObserverRemoveProducerRequestT{ProducerId: params.ProducerID},
	}, r.rtpObserverId); err != nil {
		return err
	}
	r.emitObserverEvent("removeproducer", RtpObserverObserverEvents{Removeproducer: events.NewEvent1(producer)})
	return nil
}
