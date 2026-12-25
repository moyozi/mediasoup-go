package mediasoup

import (
	"sync"
	"sync/atomic"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ WebRtcServer = &webRtcServerImpl{}

type webRtcServerImpl struct {
	webRtcServerId   string
	channel          *Channel
	closed           atomic.Bool
	appData          WebRtcServerAppData
	mu               sync.RWMutex
	webRtcTransports map[string]WebRtcTransport
	observer         WebRtcServerObserver
	events.EventEmmiter[WebRtcServerEvents]
}

func NewWebRtcServer(id string, chnnel *Channel, appData WebRtcServerAppData) WebRtcServer {
	s := &webRtcServerImpl{
		webRtcServerId:   id,
		channel:          chnnel,
		appData:          appData,
		webRtcTransports: make(map[string]WebRtcTransport),
		observer:         events.New[WebRtcServerObserverEvents](),
		EventEmmiter:     events.New[WebRtcServerEvents](),
	}
	s.handleListernerError()
	return s
}

func (w *webRtcServerImpl) Id() string {
	return w.webRtcServerId
}

func (w *webRtcServerImpl) Closed() bool {
	return w.closed.Load()
}

func (w *webRtcServerImpl) AppData() WebRtcServerAppData {
	w.mu.RLock()
	defer w.mu.RUnlock()

	return w.appData
}

func (w *webRtcServerImpl) SetAppData(appData WebRtcServerAppData) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.appData = appData
}

func (w *webRtcServerImpl) Observer() WebRtcServerObserver {
	return w.observer
}

func (w *webRtcServerImpl) Close() {
	if !w.closed.CompareAndSwap(false, true) {
		return
	}

	w.channel.Request(
		rtc.ChannelRequestBodyWorkerCloseWebRtcServer,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyWorkerCloseWebRtcServer,
			Value: &rtc.WorkerCloseWebRtcServerRequestT{WebRtcServerId: w.Id()},
		},
		w.Id(),
	)
	w.mu.Lock()
	transports := make([]WebRtcTransport, 0, len(w.webRtcTransports))
	for _, transport := range w.webRtcTransports {
		transports = append(transports, transport)
	}
	w.webRtcTransports = make(map[string]WebRtcTransport)
	w.mu.Unlock()

	for _, transport := range transports {
		transport.ListenServerClosed()
		w.observer.Emit(
			"webrtctransportunhandled",
			WebRtcServerObserverEvents{Webrtctransportunhandled: events.NewEvent1(transport)},
		)
	}
	w.Emit("@close", WebRtcServerEvents{AtClose: struct{}{}})
	w.observer.Emit("close", WebRtcServerObserverEvents{Close: struct{}{}})
}

func (w *webRtcServerImpl) WorkerClosed() {
	if !w.closed.CompareAndSwap(false, true) {
		return
	}
	w.mu.Lock()
	w.webRtcTransports = make(map[string]WebRtcTransport)
	w.mu.Unlock()
	w.Emit("workerclose", WebRtcServerEvents{WorkerClose: struct{}{}})
	w.observer.Emit("close", WebRtcServerObserverEvents{
		Close: struct{}{},
	})
}

func (w *webRtcServerImpl) HandleWebRtcTransport(webRtcTransport WebRtcTransport) {
	w.mu.Lock()
	w.webRtcTransports[webRtcTransport.ID()] = webRtcTransport
	w.mu.Unlock()
	w.observer.Emit("webrtctransporthandled", WebRtcServerObserverEvents{
		Webrtctransporthandled: events.NewEvent1(webRtcTransport),
	})
	webRtcTransport.On("@close", func(arg WebRtcTransportEvents) {
		w.mu.Lock()
		delete(w.webRtcTransports, webRtcTransport.ID())
		w.mu.Unlock()
		w.observer.Emit(
			"webrtctransportunhandled",
			WebRtcServerObserverEvents{Webrtctransportunhandled: events.NewEvent1(webRtcTransport)},
		)
	})
}

func (w *webRtcServerImpl) Dump() (WebRtcServerDump, error) {
	resp, err := w.channel.Request(rtc.ChannelRequestBodyWebRtcServerDump, nil, w.webRtcServerId)
	if err != nil {
		return WebRtcServerDump{}, err
	}

	data, err := bodyAs[rtc.WebRtcServerDumpT](resp)
	if err != nil {
		return WebRtcServerDump{}, err
	}

	return parseWebRtcServerDump(data), nil
}

// parseWebRtcServerDump mirrors parseWebRtcServerDump() of the Node.js
// WebRtcServer module.
func parseWebRtcServerDump(data *rtc.WebRtcServerDumpT) WebRtcServerDump {
	dump := WebRtcServerDump{
		ID:                 data.Id,
		WebRtcTransportIDs: data.WebRtcTransportIds,
	}

	for _, socket := range data.UdpSockets {
		if socket == nil {
			continue
		}

		dump.UDPSockets = append(dump.UDPSockets, IpPort{
			IP:   socket.Ip,
			Port: int(socket.Port),
		})
	}

	for _, server := range data.TcpServers {
		if server == nil {
			continue
		}

		dump.TCPServers = append(dump.TCPServers, IpPort{
			IP:   server.Ip,
			Port: int(server.Port),
		})
	}

	for _, fragment := range data.LocalIceUsernameFragments {
		if fragment == nil {
			continue
		}

		dump.LocalIceUsernameFragments = append(
			dump.LocalIceUsernameFragments,
			IceUserNameFragment{
				LocalIceUsernameFragment: fragment.LocalIceUsernameFragment,
				WebRtcTransportID:        fragment.WebRtcTransportId,
			},
		)
	}

	return dump
}

func (w *webRtcServerImpl) handleListernerError() {
	w.On("listenererror", func(arg WebRtcServerEvents) {
		// TODO
	})
}
