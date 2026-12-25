package mediasoup

import (
	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ AudioLevelObserver = &audioLevelObserverImpl{}

type audioLevelObserverImpl struct {
	*rtpObserverImpl
	observer events.EventEmmiter[AudioLevelObserverObserverEvents]
	events.EventEmmiter[AudioLevelObserverEvents]
}

func NewAudioLevelObserver(internal RtpObserverInternal, c *Channel, appData RtpObserverAppData, getProducerById func(producerId string) Producer) AudioLevelObserver {
	a := &audioLevelObserverImpl{
		observer:     events.New[AudioLevelObserverObserverEvents](),
		EventEmmiter: events.New[AudioLevelObserverEvents](),
	}
	aa := NewRtpObserver(internal, c, appData, getProducerById,
		func(en events.EventName, roe RtpObserverEvents) {
			a.Emit(en, AudioLevelObserverEvents{RtpObserverEvents: roe})
		},
		func(en events.EventName, rooe RtpObserverObserverEvents) {
			a.observer.Emit(en, AudioLevelObserverObserverEvents{RtpObserverObserverEvents: rooe})
		})
	a.rtpObserverImpl = aa
	a.handleWorkerNotifications()
	a.handleListenerError()
	return a
}

// RtpObserver type
// Override: always returns "audiolevel"
func (a *audioLevelObserverImpl) Type() string {
	return "audiolevel"
}

// Observer
// Override: returns AudioLevelObserverObserver
func (a *audioLevelObserverImpl) Observer() AudioLevelObserverObserver {
	return a.observer
}

func (a *audioLevelObserverImpl) handleWorkerNotifications() {
	a.channel.On(events.EventName(a.rtpObserverId), func(arg *Notification) {
		switch arg.Event {
		case EventAUDIOLEVELOBSERVER_VOLUMES:
			value, ok := notifyBodyAs[rtc.AudioLevelObserverVolumesNotificationT](arg)
			if !ok {
				break
			}

			// Get the corresponding Producer instance and remove entries with
			// no Producer (it may have been closed in the meanwhile).
			var volumes []*AudioLevelObserverVolume

			for _, v := range value.Volumes {
				producer := a.getProducerById(v.ProducerId)
				if producer == nil {
					continue
				}

				volumes = append(volumes, &AudioLevelObserverVolume{
					Producer: producer,
					Volume:   int(v.Volume),
				})
			}
			if len(volumes) > 0 {
				a.Emit("volumes", AudioLevelObserverEvents{Volumes: events.NewEvent1(volumes)})
				a.observer.Emit("volumes", AudioLevelObserverObserverEvents{Volumes: events.NewEvent1(volumes)})
			}
		case EventAUDIOLEVELOBSERVER_SILENCE:
			a.Emit("silence", AudioLevelObserverEvents{Silence: struct{}{}})
			a.observer.Emit("silence", AudioLevelObserverObserverEvents{Silence: struct{}{}})
		}
	})
}
func (a *audioLevelObserverImpl) handleListenerError() {}
