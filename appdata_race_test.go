// AppData setters and getters are reachable from any goroutine (a signalling
// goroutine calling SetAppData while the application reads AppData). Before the
// fix Router/Transport/Worker/WebRtcServer/RtpObserver had no lock around
// appData and -race flagged the pair.
package mediasoup

import (
	"sync"
	"testing"

	events "github.com/moyozi/mediasoup/internal/events"
)

func TestAppDataRaceProbe(t *testing.T) {
	ch := okChannel(t)

	r, _ := NewRouter("r1", &RtpCapabilities{}, ch, RouterAppData{})
	tr := NewTransport(
		TransportInternal{RouterInternal: RouterInternal{routerId: "r1"}, transportId: "t1"},
		ch, TransportAppData{}, func() RtpCapabilities { return RtpCapabilities{} },
		func(string) Producer { return nil }, func(string) DataProducer { return nil },
		func(events.EventName, TransportEvents) {},
		func(events.EventName, TransportObserverEvents) {}, "webrtc", true)

	var wg sync.WaitGroup
	probe := func(set func(), get func()) {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				set()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				get()
			}
		}()
	}

	probe(
		func() { r.SetAppData(RouterAppData{"k": 1}) },
		func() { _ = r.AppData() },
	)
	probe(
		func() { tr.SetAppData(TransportAppData{"k": 1}) },
		func() { _ = tr.AppData() },
	)
	wg.Wait()
}
