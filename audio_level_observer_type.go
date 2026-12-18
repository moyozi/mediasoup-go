package mediasoup

import "github.com/moyozi/mediasoup/internal/events"

// AudioLevelObserver interface definition
type AudioLevelObserver interface {
	events.EventEmmiter[AudioLevelObserverEvents]
	RtpObserver
	Type() string

	Observer() AudioLevelObserverObserver
}

// AudioLevelObserverOptions mirrors mediasoup's AudioLevelObserverOptions.
//
// Zero values are replaced by the same defaults the Node API uses, see
// CreateAudioLevelObserver:
//
//	MaxEntries 0  -> 1
//	Threshold  0  -> -80 (dBov, valid range -127..0)
//	Interval   0  -> 1000 ms
//
// Threshold is signed on purpose: it is a dBov value in the range -127..0 and
// the worker stores it as int8, rejecting anything above 0 with
// "invalid threshold value". The Node API types it as a plain `number`
// defaulting to -80, so int8 is the closest match that can express every
// valid value.
type AudioLevelObserverOptions struct {
	MaxEntries uint16
	Threshold  int8
	Interval   uint16
	AppData    AudioLevelObserverAppData
}

type (
	AudioLevelObserverAppData = AppData
	AudioLevelObserverVolume  struct {
		Producer Producer
		Volume   int
	}
)

type AudioLevelObserverEvents struct {
	RtpObserverEvents
	Volumes *events.Event1[[]*AudioLevelObserverVolume]
	Silence struct{}
}

type AudioLevelObserverObserver events.EventEmmiter[AudioLevelObserverObserverEvents]

type AudioLevelObserverObserverEvents struct {
	RtpObserverObserverEvents
	Volumes *events.Event1[[]*AudioLevelObserverVolume]
	Silence struct{}
}
