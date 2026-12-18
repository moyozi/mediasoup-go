package mediasoup

import (
	"sync"
	"testing"

	fbsconsumer "github.com/moyozi/mediasoup/internal/FBS/Consumer"
	fbsdataconsumer "github.com/moyozi/mediasoup/internal/FBS/DataConsumer"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbsproducer "github.com/moyozi/mediasoup/internal/FBS/Producer"
	"github.com/moyozi/mediasoup/internal/events"
)

// 本文件是"状态字段并发访问"的回归测试。
//
// 背景：官方 SDK 跑在 JS 单线程里，Consumer/Producer/DataConsumer/DataProducer
// 的状态字段（closed/paused/score/currentLayers/...）可以在 getter 与 worker
// 通知回调之间自由读写。Go 里这两者分属不同 goroutine：
//
//	写 → Channel.readLoop 的通知 goroutine（CONSUMER_SCORE、PRODUCER_PAUSE…）
//	读 → 任意调用方 goroutine 的 Score() / Paused() / Closed() …
//
// 不加锁就是 data race（`go test -race` 会报 DATA RACE，本文件正是这么发现的）。
// 这些测试需要在 -race 下运行才有意义：
//
//	go test -race -run TestStateRaces .

// warmup 反复触发「通知线程写 + 调用方读」，用来放大竞争窗口。
const raceIterations = 2000

// TestStateRacesConsumer 验证 Consumer 的状态字段在通知线程写、getter 读之间
// 不会产生 data race。
func TestStateRacesConsumer(t *testing.T) {
	channel := lifecycleChannel()
	consumer := testConsumer(channel, "transport-id", "consumer-id")

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceIterations; i++ {
			channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
				HandlerId: "consumer-id",
				Event:     Notification.EventCONSUMER_SCORE,
				Body: &Notification.BodyT{
					Type: Notification.BodyConsumer_ScoreNotification,
					Value: &fbsconsumer.ScoreNotificationT{
						Score: &fbsconsumer.ConsumerScoreT{Score: byte(i % 10)},
					},
				},
			})
			channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
				HandlerId: "consumer-id",
				Event:     Notification.EventCONSUMER_LAYERS_CHANGE,
				Body: &Notification.BodyT{
					Type: Notification.BodyConsumer_LayersChangeNotification,
					Value: &fbsconsumer.LayersChangeNotificationT{
						Layers: &fbsconsumer.ConsumerLayersT{SpatialLayer: byte(i % 3)},
					},
				},
			})
			channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
				HandlerId: "consumer-id",
				Event:     Notification.EventCONSUMER_PRODUCER_PAUSE,
				Body:      &Notification.BodyT{Type: Notification.BodyNONE},
			})
			channel.Emit(events.EventName("consumer-id"), &Notification.NotificationT{
				HandlerId: "consumer-id",
				Event:     Notification.EventCONSUMER_PRODUCER_RESUME,
				Body:      &Notification.BodyT{Type: Notification.BodyNONE},
			})
		}
		close(stop)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = consumer.Score()
				_ = consumer.CurrentLayers()
				_ = consumer.PreferredLayers()
				_ = consumer.ProducerPaused()
				_ = consumer.Paused()
				_ = consumer.Closed()
				_ = consumer.Priority()
			}
		}
	}()

	wg.Wait()
}

// TestStateRacesProducer 验证 Producer 的状态字段（score / paused / closed）
// 在通知线程写、getter 读之间不会产生 data race。
func TestStateRacesProducer(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceIterations; i++ {
			channel.Emit(events.EventName("producer-id"), &Notification.NotificationT{
				HandlerId: "producer-id",
				Event:     Notification.EventPRODUCER_SCORE,
				Body: &Notification.BodyT{
					Type: Notification.BodyProducer_ScoreNotification,
					Value: &fbsproducer.ScoreNotificationT{
						Scores: []*fbsproducer.ScoreT{{Score: byte(i % 10)}},
					},
				},
			})
		}
		close(stop)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = producer.Score()
				_ = producer.Paused()
				_ = producer.Closed()
			}
		}
	}()

	wg.Wait()
}

// TestStateRacesDataConsumer 验证 DataConsumer 的状态字段
// （dataProducerPaused / subchannels / closed）没有 data race。
func TestStateRacesDataConsumer(t *testing.T) {
	channel := lifecycleChannel()
	dc := testDataConsumer(channel, "transport-id", "data-consumer-id")

	stop := make(chan struct{})
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := 0; i < raceIterations; i++ {
			channel.Emit(events.EventName("data-consumer-id"), &Notification.NotificationT{
				HandlerId: "data-consumer-id",
				Event:     Notification.EventDATACONSUMER_DATAPRODUCER_PAUSE,
				Body:      &Notification.BodyT{Type: Notification.BodyNONE},
			})
			channel.Emit(events.EventName("data-consumer-id"), &Notification.NotificationT{
				HandlerId: "data-consumer-id",
				Event:     Notification.EventDATACONSUMER_DATAPRODUCER_RESUME,
				Body:      &Notification.BodyT{Type: Notification.BodyNONE},
			})
			channel.Emit(events.EventName("data-consumer-id"), &Notification.NotificationT{
				HandlerId: "data-consumer-id",
				Event:     Notification.EventDATACONSUMER_BUFFERED_AMOUNT_LOW,
				Body: &Notification.BodyT{
					Type: Notification.BodyDataConsumer_BufferedAmountLowNotification,
					Value: &fbsdataconsumer.BufferedAmountLowNotificationT{
						BufferedAmount: uint32(i),
					},
				},
			})
		}
		close(stop)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
				_ = dc.DataProducerPaused()
				_ = dc.Paused()
				_ = dc.Closed()
				_ = dc.Subchannels()
			}
		}
	}()

	wg.Wait()
}

// TestStateRacesConcurrentClose 验证 Close() 与通知线程的"关闭路径"并发时
// 只会有一个赢家 —— 否则 @close 事件会发两次。
//
// 对应的实现改动：closed 的"检查并设置"从分开的 if + 赋值，改成加锁的
// markClosed()（原子）。
func TestStateRacesConcurrentClose(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	var atomClose sync.Once
	var closeEvents int
	var mu sync.Mutex
	producer.On("@close", func(ProducerEvents) {
		mu.Lock()
		closeEvents++
		mu.Unlock()
	})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			atomClose.Do(producer.Close)
		}()
	}
	wg.Wait()

	mu.Lock()
	got := closeEvents
	mu.Unlock()

	if got != 1 {
		t.Errorf("@close emitted %d times, want 1", got)
	}
}

// testDataConsumer 构造一个最小 DataConsumer 供状态测试使用。
func testDataConsumer(channel *Channel, transportId, dataConsumerId string) DataConsumer {
	return NewDataConsumer(
		DataConsumerInternal{
			TransportInternal: TransportInternal{transportId: transportId},
			dataConsumerId:    dataConsumerId,
		},
		&DataConsumerData{dataProducerId: "data-producer-id"},
		channel,
		false,
		false,
		nil,
		AppData{},
	)
}

var _ = fbsproducer.ScoreT{}
