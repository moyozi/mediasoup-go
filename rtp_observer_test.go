package mediasoup

import (
	"testing"

	fbsactivespeakerobserver "github.com/moyozi/mediasoup/internal/FBS/ActiveSpeakerObserver"
	fbsaudiolevelobserver "github.com/moyozi/mediasoup/internal/FBS/AudioLevelObserver"
	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/events"
)

// These tests cover the RtpObserver family (AudioLevelObserver and
// ActiveSpeakerObserver) without a worker: the notifications the worker sends
// are dispatched by hand so that the events they must produce can be checked.

// testRtpObserverInternal builds the internal of a RtpObserver on the given
// channel, so that Close() / Pause() target a known Router handler.
func testRtpObserverInternal(rtpObserverId string) RtpObserverInternal {
	return RtpObserverInternal{
		RouterInternal: RouterInternal{routerId: "router-id"},
		rtpObserverId:  rtpObserverId,
	}
}

// TestAudioLevelObserverType verifies the RtpObserver type, which the Node.js
// implementation exposes as "audiolevel".
func TestAudioLevelObserverType(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	if got := observer.Type(); got != "audiolevel" {
		t.Errorf("Type() = %q, want audiolevel", got)
	}

	if got := observer.ID(); got != "alo" {
		t.Errorf("ID() = %q, want alo", got)
	}

	if observer.Closed() {
		t.Error("Closed() = true, want false on a fresh observer")
	}

	if observer.Paused() {
		t.Error("Paused() = true, want false on a fresh observer")
	}
}

// TestAudioLevelObserverPausedState verifies the paused state transitions of an
// RtpObserver.
//
// 官方 RtpObserver 里 `#paused = false`（构造函数即未暂停），Pause()/Resume()
// 只改这个本地状态并发 observer 事件。
func TestAudioLevelObserverPausedState(t *testing.T) {
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		okChannel(t), // 请求会成功：Pause/Resume 现在把 worker 错误返回出去
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	if observer.Paused() {
		t.Error("Paused() = true, want false right after creation (#paused = false upstream)")
	}

	if err := observer.Pause(); err != nil {
		t.Fatalf("Pause() error = %v", err)
	}

	if !observer.Paused() {
		t.Error("Paused() = false, want true after Pause()")
	}

	if err := observer.Resume(); err != nil {
		t.Fatalf("Resume() error = %v", err)
	}

	if observer.Paused() {
		t.Error("Paused() = true, want false after Resume()")
	}
}

// TestRtpObserverPauseResumePropagatesWorkerError 验证 RtpObserver 的
// Pause()/Resume() 在 worker 请求失败时把错误返回给调用方。
//
// 官方 await channel.request() 会 reject；旧 Go 实现忽略了返回值，
// 调用方以为已暂停而 worker 侧 observer 仍在跑。
func TestRtpObserverPauseResumePropagatesWorkerError(t *testing.T) {
	channel := lifecycleChannel() // writer closed → 请求必然失败
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	wasPaused := observer.Paused()

	if err := observer.Pause(); err == nil {
		t.Error("Pause() error = nil, want the channel error")
	}
	if observer.Paused() != wasPaused {
		t.Error("失败的 Pause() 不该改变 Paused() 状态")
	}

	if err := observer.Resume(); err == nil {
		t.Error("Resume() error = nil, want the channel error")
	}
}

// TestAudioLevelObserverVolumesNotification verifies that the VOLUMES
// notification is forwarded with the Producer instances resolved from the ids,
// and that entries whose Producer is gone are dropped, like the Node.js
// implementation.
func TestAudioLevelObserverVolumesNotification(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(producerId string) Producer {
			if producerId == "producer-id" {
				return producer
			}

			return nil
		},
	)

	var volumes []*AudioLevelObserverVolume

	observer.On("volumes", func(arg AudioLevelObserverEvents) {
		if arg.Volumes != nil {
			volumes = arg.Volumes.Arg1
		}
	})

	channel.Emit(events.EventName("alo"), &Notification.NotificationT{
		HandlerId: "alo",
		Event:     Notification.EventAUDIOLEVELOBSERVER_VOLUMES,
		Body: &Notification.BodyT{
			Type: Notification.BodyAudioLevelObserver_VolumesNotification,
			Value: &fbsaudiolevelobserver.VolumesNotificationT{
				Volumes: []*fbsaudiolevelobserver.VolumeT{
					{ProducerId: "producer-id", Volume: -30},
					// This one refers to a Producer that does not exist: it must
					// be dropped.
					{ProducerId: "gone-producer", Volume: -50},
				},
			},
		},
	})

	if len(volumes) != 1 {
		t.Fatalf("volumes event carried %d entries, want 1", len(volumes))
	}

	if volumes[0].Producer != producer {
		t.Errorf("volumes[0].Producer = %v, want the matching Producer", volumes[0].Producer)
	}

	if volumes[0].Volume != -30 {
		t.Errorf("volumes[0].Volume = %d, want -30", volumes[0].Volume)
	}
}

// TestAudioLevelObserverVolumesNotificationWithoutProducer verifies that a
// VOLUMES notification whose Producers are all gone emits no event at all, like
// the Node.js implementation which only emits when the list is not empty.
func TestAudioLevelObserverVolumesNotificationWithoutProducer(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	emitted := 0
	observer.On("volumes", func(AudioLevelObserverEvents) { emitted++ })

	channel.Emit(events.EventName("alo"), &Notification.NotificationT{
		HandlerId: "alo",
		Event:     Notification.EventAUDIOLEVELOBSERVER_VOLUMES,
		Body: &Notification.BodyT{
			Type: Notification.BodyAudioLevelObserver_VolumesNotification,
			Value: &fbsaudiolevelobserver.VolumesNotificationT{
				Volumes: []*fbsaudiolevelobserver.VolumeT{
					{ProducerId: "gone-producer", Volume: -50},
				},
			},
		},
	})

	if emitted != 0 {
		t.Errorf("volumes emitted %d times, want 0 when no Producer resolves", emitted)
	}
}

// TestAudioLevelObserverSilenceNotification verifies the SILENCE notification on
// both the observer and its own observer.
func TestAudioLevelObserverSilenceNotification(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	silence, observerSilence := 0, 0
	observer.On("silence", func(AudioLevelObserverEvents) { silence++ })
	observer.Observer().On("silence", func(AudioLevelObserverObserverEvents) { observerSilence++ })

	channel.Emit(events.EventName("alo"), &Notification.NotificationT{
		HandlerId: "alo",
		Event:     Notification.EventAUDIOLEVELOBSERVER_SILENCE,
	})

	if silence != 1 {
		t.Errorf("silence emitted %d times, want 1", silence)
	}

	if observerSilence != 1 {
		t.Errorf("observer silence emitted %d times, want 1", observerSilence)
	}
}

// TestAudioLevelObserverAddRemoveProducer verifies that a Producer that cannot
// be resolved is reported, mirroring the Node.js TypeError.
func TestAudioLevelObserverAddRemoveProducer(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	if err := observer.AddProducer(struct{ ProducerID string }{ProducerID: "nope"}); err == nil {
		t.Error("AddProducer(unknown) = nil, want an error")
	}

	if err := observer.RemoveProducer(struct{ ProducerID string }{ProducerID: "nope"}); err == nil {
		t.Error("RemoveProducer(unknown) = nil, want an error")
	}
}

// TestAudioLevelObserverAddRemoveProducerEvents verifies that adding / removing
// an existing Producer emits the matching RtpObserver observer events.
func TestAudioLevelObserverAddRemoveProducerEvents(t *testing.T) {
	// 用 okChannel：AddProducer/RemoveProducer 现在把 worker 请求的错误
	// 返回出去（对齐官方 await），lifecycleChannel() 会失败。
	channel := okChannel(t)
	producer := testProducer(channel, "transport-id", "producer-id")

	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return producer },
	)

	added, removed := 0, 0
	observer.Observer().On("addproducer", func(AudioLevelObserverObserverEvents) { added++ })
	observer.Observer().On("removeproducer", func(AudioLevelObserverObserverEvents) { removed++ })

	if err := observer.AddProducer(struct{ ProducerID string }{ProducerID: "producer-id"}); err != nil {
		t.Fatalf("AddProducer() error = %v", err)
	}
	if err := observer.RemoveProducer(struct{ ProducerID string }{ProducerID: "producer-id"}); err != nil {
		t.Fatalf("RemoveProducer() error = %v", err)
	}

	if added != 1 {
		t.Errorf("addproducer emitted %d times, want 1", added)
	}

	if removed != 1 {
		t.Errorf("removeproducer emitted %d times, want 1", removed)
	}
}

// TestRtpObserverAddRemoveProducerPropagatesWorkerError 验证
// AddProducer/RemoveProducer 在 worker 请求失败时把错误返回给调用方。
func TestRtpObserverAddRemoveProducerPropagatesWorkerError(t *testing.T) {
	channel := lifecycleChannel() // writer closed → 请求必然失败
	producer := testProducer(channel, "transport-id", "producer-id")

	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return producer },
	)

	added := 0
	observer.Observer().On("addproducer", func(AudioLevelObserverObserverEvents) { added++ })

	if err := observer.AddProducer(struct{ ProducerID string }{ProducerID: "producer-id"}); err == nil {
		t.Error("AddProducer() error = nil, want the channel error")
	}
	if added != 0 {
		t.Errorf("addproducer emitted %d times, want 0（请求失败不该发事件）", added)
	}

	if err := observer.RemoveProducer(struct{ ProducerID string }{ProducerID: "producer-id"}); err == nil {
		t.Error("RemoveProducer() error = nil, want the channel error")
	}
}

// TestAudioLevelObserverCloseIsIdempotent verifies that Close() emits "@close"
// once on the observer and on its own observer.
func TestAudioLevelObserverCloseIsIdempotent(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	atClose, observerClose := 0, 0
	observer.On("@close", func(AudioLevelObserverEvents) { atClose++ })
	observer.Observer().On("close", func(AudioLevelObserverObserverEvents) { observerClose++ })

	observer.Close()
	observer.Close()

	if !observer.Closed() {
		t.Error("Closed() = false, want true after Close()")
	}

	if atClose != 1 {
		t.Errorf("@close emitted %d times, want 1", atClose)
	}

	if observerClose != 1 {
		t.Errorf("observer close emitted %d times, want 1", observerClose)
	}
}

// TestAudioLevelObserverAppData verifies the appData accessors of a RtpObserver.
func TestAudioLevelObserverAppData(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{"foo": "bar"},
		func(string) Producer { return nil },
	)

	if got := observer.AppData()["foo"]; got != "bar" {
		t.Errorf("AppData()[foo] = %v, want bar", got)
	}

	observer.SetAppData(AppData{"foo": "baz"})

	if got := observer.AppData()["foo"]; got != "baz" {
		t.Errorf("AppData()[foo] = %v, want baz after SetAppData()", got)
	}
}

// TestActiveSpeakerObserverType verifies the RtpObserver type, which the Node.js
// implementation exposes as "activespeaker".
func TestActiveSpeakerObserverType(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewActiveSpeakerObserver(
		testRtpObserverInternal("aso"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	if got := observer.Type(); got != "activespeaker" {
		t.Errorf("Type() = %q, want activespeaker", got)
	}

	if got := observer.ID(); got != "aso" {
		t.Errorf("ID() = %q, want aso", got)
	}
}

// TestActiveSpeakerObserverDominantSpeakerNotification verifies that the
// DOMINANT_SPEAKER notification is resolved to the Producer instance and
// forwarded on both the observer and its own observer.
func TestActiveSpeakerObserverDominantSpeakerNotification(t *testing.T) {
	channel := lifecycleChannel()
	producer := testProducer(channel, "transport-id", "producer-id")

	observer := NewActiveSpeakerObserver(
		testRtpObserverInternal("aso"),
		channel,
		RtpObserverAppData{},
		func(producerId string) Producer {
			if producerId == "producer-id" {
				return producer
			}

			return nil
		},
	)

	var dominant Producer
	observerDominant := 0

	observer.On("dominantspeaker", func(arg ActiveSpeakerObserverEvents) {
		if arg.Dominantspeaker != nil {
			dominant = arg.Dominantspeaker.Arg1.Producer
		}
	})
	observer.Observer().On("dominantspeaker", func(ActiveSpeakerObserverObserverEvents) {
		observerDominant++
	})

	channel.Emit(events.EventName("aso"), &Notification.NotificationT{
		HandlerId: "aso",
		Event:     Notification.EventACTIVESPEAKEROBSERVER_DOMINANT_SPEAKER,
		Body: &Notification.BodyT{
			Type: Notification.BodyActiveSpeakerObserver_DominantSpeakerNotification,
			Value: &fbsactivespeakerobserver.DominantSpeakerNotificationT{
				ProducerId: "producer-id",
			},
		},
	})

	if dominant != producer {
		t.Errorf("dominantspeaker Producer = %v, want the matching Producer", dominant)
	}

	if observerDominant != 1 {
		t.Errorf("observer dominantspeaker emitted %d times, want 1", observerDominant)
	}
}

// TestActiveSpeakerObserverDominantSpeakerUnknownProducer verifies that a
// DOMINANT_SPEAKER notification for a Producer that is gone emits nothing, like
// the Node.js implementation which breaks out of the switch.
func TestActiveSpeakerObserverDominantSpeakerUnknownProducer(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewActiveSpeakerObserver(
		testRtpObserverInternal("aso"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	emitted := 0
	observer.On("dominantspeaker", func(ActiveSpeakerObserverEvents) { emitted++ })

	channel.Emit(events.EventName("aso"), &Notification.NotificationT{
		HandlerId: "aso",
		Event:     Notification.EventACTIVESPEAKEROBSERVER_DOMINANT_SPEAKER,
		Body: &Notification.BodyT{
			Type: Notification.BodyActiveSpeakerObserver_DominantSpeakerNotification,
			Value: &fbsactivespeakerobserver.DominantSpeakerNotificationT{
				ProducerId: "gone-producer",
			},
		},
	})

	if emitted != 0 {
		t.Errorf("dominantspeaker emitted %d times, want 0 for an unknown Producer", emitted)
	}
}

// TestRtpObserverRouterClosed verifies that a Router close closes the observer
// and emits the routerclose events, without sending any request.
func TestRtpObserverRouterClosed(t *testing.T) {
	channel := lifecycleChannel()
	observer := NewAudioLevelObserver(
		testRtpObserverInternal("alo"),
		channel,
		RtpObserverAppData{},
		func(string) Producer { return nil },
	)

	routerClose, observerClose := 0, 0
	observer.On("routerclose", func(AudioLevelObserverEvents) { routerClose++ })
	observer.Observer().On("routerclose", func(AudioLevelObserverObserverEvents) { observerClose++ })

	observer.RouterClosed()
	observer.RouterClosed()

	if !observer.Closed() {
		t.Error("Closed() = false, want true after RouterClosed()")
	}

	if routerClose != 1 {
		t.Errorf("routerclose emitted %d times, want 1", routerClose)
	}

	if observerClose != 1 {
		t.Errorf("observer routerclose emitted %d times, want 1", observerClose)
	}
}
