package mediasoup

import (
	"io"
	"os"
	"testing"

	fbsNotification "github.com/moyozi/mediasoup/internal/FBS/Notification"
	fbsResponse "github.com/moyozi/mediasoup/internal/FBS/Response"
	"github.com/moyozi/mediasoup/internal/events"
)

// okChannel 返回一个"所有请求都成功"的假 Channel。
//
// lifecycleChannel() 的 writer 已关闭，请求必然失败，只能测错误路径；
// 而 Pause()/Resume()/AddProducer() 这类"请求成功才继续"的方法还需要
// 覆盖成功路径，所以用这个 helper。
//
// 实现：
//   - 用一个 os.Pipe 作为 producerSocket 的写端，写端永远成功；
//   - 另一头由 goroutine 读走（内容丢弃），避免 pipe 写满阻塞；
//   - 同时一个"应答机"不断把 sents 里的挂起请求标记为 Accepted 并唤醒。
//
// 这样 Channel.Request 的完整流程（序列化 → 写 → 等 notify → 取 response）
// 都被真实走过，只是 worker 侧换成了自动应答。
func okChannel(t *testing.T) *Channel {
	t.Helper()

	// 请求写到这里，被 drain 丢弃。
	reqR, reqW, err := os.Pipe()
	if err != nil {
		t.Fatalf("os.Pipe(): %v", err)
	}

	ch := &Channel{
		producerSocket: reqW,
		sents:          make(map[uint32]*sent),
		EventEmmiter:   events.New[*fbsNotification.NotificationT](),
	}

	go func() { _, _ = io.Copy(io.Discard, reqR) }()

	// 应答机：把挂起的 sent 立刻唤醒为「成功」。
	go func() {
		for {
			ch.sentsMutex.Lock()
			for id, s := range ch.sents {
				if s.getResponse() == nil {
					s.setResponse(&fbsResponse.ResponseT{Id: id, Accepted: true})
				}
			}
			ch.sentsMutex.Unlock()
			if ch.closed.Load() {
				return
			}
		}
	}()

	t.Cleanup(func() {
		_ = reqW.Close()
		_ = reqR.Close()
	})

	return ch
}
