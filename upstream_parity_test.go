package mediasoup

import (
	"sync"
	"testing"

	fbsconsumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Response"
	"github.com/moyozi/mediasoup/internal/events"
)

// 本文件针对与 mediasoup 官方实现对比后发现的问题写回归测试。
// 每个测试对应一个已修复的行为差异，注释里写明官方源码的依据。

// TestChannelSentSetResponseIsIdempotent 验证 sent.setResponse() 可以被重复调用。
//
// 背景（channel.go）：收到 worker 应答（processRespone）和 Channel.Close
// 都会唤醒等待中的 Request()。两者可能并发命中同一条 sent，若直接
// close(s.notify) 会 panic "close of closed channel"。
// 官方 Channel 用 `if (!this.#sents.delete(id)) return;` 做去重，
// Go 用 sync.Once 达到同样的效果。
func TestChannelSentSetResponseIsIdempotent(t *testing.T) {
	s := &sent{notify: make(chan struct{}), id: 1}

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.setResponse(&Response.ResponseT{Id: 1, Accepted: true})
		}()
	}
	wg.Wait() // 不 panic 即通过

	if s.getResponse() == nil {
		t.Fatal("getResponse() = nil, want the first response")
	}
}

// TestChannelCloseRacesWithResponse 验证 Channel.Close 与 worker 应答并发时
// 不会 panic，且等待方总能被唤醒。
func TestChannelCloseRacesWithResponse(t *testing.T) {
	channel := lifecycleChannel()

	// 手工塞一条挂起的 sent，模拟"请求已发出、应答还没来"。
	s := &sent{notify: make(chan struct{}), id: 42, method: 1}
	channel.addsent(s)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// 应答先到
		channel.processRespone(&Response.ResponseT{Id: 42, Accepted: true})
	}()
	go func() {
		defer wg.Done()
		// 连接同时断开
		channel.Close()
	}()
	wg.Wait()

	select {
	case <-s.notify:
		// 被唤醒了，正确
	default:
		t.Fatal("sent.notify 没有被唤醒 —— Request() 会一直卡到超时")
	}
}

// TestChannelsSentResponseReadableAfterFinish 验证 setResponse 之后
// getResponse 能读到值（写入方与读取方通过 sent.mu 同步）。
func TestChannelsSentResponseReadableAfterFinish(t *testing.T) {
	s := &sent{notify: make(chan struct{}), id: 7}

	done := make(chan struct{})
	go func() {
		s.setResponse(&Response.ResponseT{Id: 7, Accepted: true})
		close(done)
	}()

	<-s.notify
	<-done

	if s.getResponse() == nil {
		t.Fatal("getResponse() = nil，写入的应答没被读到")
	}
}

// TestConsumerLayersChangeNilLayersStillEmits 验证 CONSUMER_LAYERS_CHANGE
// 在 layers 为空时仍然发事件。
//
// 官方 Consumer.ts 的 CONSUMER_LAYERS_CHANGE 分支是无条件地
// `this.safeEmit('layerschange', layers)`（layers 可能为 undefined）。
// 旧实现只在 layers != nil 时才 emit，会让依赖该事件判断
// "层数归零" 的调用方永远等不到通知。
func TestConsumerLayersChangeNilLayersStillEmits(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	emitted := 0
	var lastLayers ConsumerLayers
	consumer.On("layerschange", func(arg ConsumerEvents) {
		emitted++
		lastLayers = arg.LayersChange.Arg1
	})

	channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
		HandlerId: "consumer-id",
		Event:     Notification.EventCONSUMER_LAYERS_CHANGE,
		Body: &Notification.BodyT{
			Type:  Notification.BodyConsumer_LayersChangeNotification,
			Value: &fbsconsumer.LayersChangeNotificationT{},
		},
	})

	if emitted != 1 {
		t.Fatalf("layerschange emitted %d times, want 1 (nil layers still emits)", emitted)
	}
	if lastLayers.SpatialLayer != 0 || lastLayers.TemporalLayer != nil {
		t.Errorf("layers = %+v, want zero-value ConsumerLayers", lastLayers)
	}
	if consumer.CurrentLayers() != nil {
		t.Errorf("CurrentLayers() = %+v, want nil", consumer.CurrentLayers())
	}
}

// TestProducerListenerErrorEventName 验证 Producer 注册的是正确的
// "listenererror" 事件名。
//
// 旧代码写成了 "listrenererror"（拼写错误），这个监听器永远不会被触发。
// 官方 Producer.ts: this.on('listenererror', ...)。
func TestProducerListenerErrorEventName(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	if producer.(*producerImpl).EventNames() == nil {
		t.Fatal("producer 没有任何事件监听（handleWorkerNotifications 没跑？）")
	}

	found := false
	for _, name := range producer.(*producerImpl).EventNames() {
		if name == "listenererror" {
			found = true
			break
		}
	}
	if !found {
		t.Errorf("producer 没注册 listenererror 监听（旧代码拼成了 listrenererror）")
	}
}

// TestWorkerSubprocessClosedAfterClose 验证 Worker.Close() 之后
// SubprocessClosed() 为 true。
//
// 官方 Worker 在 child 的 'close' 事件里置 subprocessClosed 并 emit
// 'subprocessclose'。旧实现既没置位也没发事件，外部无法判断子进程状态。
func TestWorkerSubprocessClosedAfterClose(t *testing.T) {
	w := &workerImpl{EventEmmiter: events.New[WorkerEvents]()}
	if w.SubprocessClosed() {
		t.Fatal("刚创建时 SubprocessClosed() 应该为 false")
	}

	w.markSubprocessClosed()

	if !w.SubprocessClosed() {
		t.Error("markSubprocessClosed() 之后 SubprocessClosed() 仍为 false")
	}
}
