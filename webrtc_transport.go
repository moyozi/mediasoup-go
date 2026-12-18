package mediasoup

import (
	"log/slog"
	"strings"
	"sync"

	"github.com/moyozi/mediasoup/internal/FBS/Notification"
	"github.com/moyozi/mediasoup/internal/FBS/Request"
	transport "github.com/moyozi/mediasoup/internal/FBS/Transport"
	webrtctransport "github.com/moyozi/mediasoup/internal/FBS/WebRtcTransport"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ WebRtcTransport = &webRtcTransportImpl{}

type WebRtcTransportData struct {
	iceRole                    IceRole
	iceParameters              IceParameters
	iceCandidates              []*IceCandidate
	iceState                   IceState
	iceSelectedTuple           *TransportTuple
	dtlsParameters             DtlsParameters
	dtlsState                  DtlsState
	dtlsRemoteCert             *string
	sctpParameters             *SctpParameters
	sctpState                  SctpState
	sctpNegotiatedCapabilities *SctpNegotiatedCapabilities
}

type webRtcTransportImpl struct {
	*transportImpl
	data *WebRtcTransportData
	events.EventEmmiter[WebRtcTransportEvents]
	observer events.EventEmmiter[WebRtcTransportObserverEvents]

	// dataMu 保护 WebRtcTransportData 的每个字段。
	//
	// 这些字段会被 worker 通知线程写（ICE/DTLS/SCTP 状态变化、selected
	// tuple、远端证书），同时任意 goroutine 都可能通过 IceState()、
	// DtlsParameters() 等 getter 读；RestartIce()/Connect() 还会在调用方
	// goroutine 写 iceParameters/dtlsParameters。无锁访问会被 -race 抓到。
	dataMu sync.RWMutex
}

func NewWebRtcTransport(
	options *WebRtcTransportData,
	id TransportInternal,
	channel *Channel,
	appData TransportAppData,
	getRouterRtpCapabilities func() RtpCapabilities,
	getProducerById func(string) Producer,
	getDataProducerById func(string) DataProducer,
	enableBwe bool,
) WebRtcTransport {
	observer := events.New[WebRtcTransportObserverEvents]()
	eventEmmiter := events.New[WebRtcTransportEvents]()

	fn1 := func(en events.EventName, te TransportEvents) {
		eventEmmiter.Emit(en, WebRtcTransportEvents{TransportEvents: te})
	}
	fn2 := func(en events.EventName, toe TransportObserverEvents) {
		observer.Emit(en, WebRtcTransportObserverEvents{TransportObserverEvents: toe})
	}
	wi := &webRtcTransportImpl{
		data:         options,
		observer:     observer,
		EventEmmiter: eventEmmiter,
	}
	ti := NewTransport(
		id,
		channel,
		appData,
		getRouterRtpCapabilities,
		getProducerById,
		getDataProducerById,
		fn1,
		fn2,
		"webrtc",
		enableBwe)
	wi.transportImpl = ti
	wi.handleWorkerNotifications()
	wi.handleListenerError()
	return wi
}

// Transport type
// Override: always returns "webrtc"
func (w *webRtcTransportImpl) Type() string {
	return "webrtc"
}

// Observer
// Override: returns WebRtcTransportObserver
func (w *webRtcTransportImpl) Observer() WebRtcTransportObserver {
	return w.observer
}

// ICE role
// Always returns "controlled"
func (w *webRtcTransportImpl) IceRole() string {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return string(w.data.iceRole)
}

// ICE parameters
func (w *webRtcTransportImpl) IceParameters() IceParameters {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.iceParameters
}

// ICE candidates
func (w *webRtcTransportImpl) IceCandidates() []*IceCandidate {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.iceCandidates
}

// ICE state
func (w *webRtcTransportImpl) IceState() IceState {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.iceState
}

// ICE selected tuple
func (w *webRtcTransportImpl) IceSelectedTuple() *TransportTuple {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.iceSelectedTuple
}

// DTLS parameters
func (w *webRtcTransportImpl) DtlsParameters() DtlsParameters {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	// 深拷贝 Role 指针：Connect() 会整体替换该指针（写入新分配的值），
	// 直接把指针交出去等于让调用方在锁外读它。
	out := w.data.dtlsParameters
	if out.Role != nil {
		role := *out.Role
		out.Role = &role
	}

	return out
}

// DTLS state
func (w *webRtcTransportImpl) DtlsState() DtlsState {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.dtlsState
}

// Remote certificate in PEM format
func (w *webRtcTransportImpl) DtlsRemoteCert() *string {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	return w.data.dtlsRemoteCert
}

// SCTP parameters
func (w *webRtcTransportImpl) SctpParameters() *SctpParameters {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	if w.data.sctpParameters == nil {
		return nil
	}
	// 拷贝一份：返回内部指针会让调用方在锁外读被保护的字段。
	cloned := *w.data.sctpParameters

	return &cloned
}

// SCTP state
func (w *webRtcTransportImpl) SctpState() *SctpState {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	// 返回副本：直接返回 &w.data.sctpState 会让调用方在锁外读该字段，
	// 与通知线程的写入竞争（-race 会抓到）。
	state := w.data.sctpState

	return &state
}

// SCTP negotiated capabilities
func (w *webRtcTransportImpl) SctpNegotiatedCapabilities() *SctpNegotiatedCapabilities {
	w.dataMu.RLock()
	defer w.dataMu.RUnlock()

	if w.data.sctpNegotiatedCapabilities == nil {
		return nil
	}

	cloned := *w.data.sctpNegotiatedCapabilities

	return &cloned
}

// markStatesClosed 把 ICE/DTLS/SCTP 状态置为 closed 并清掉 selected tuple。
// 官方在 close()/routerClosed()/listenServerClosed() 里都做同样的事。
func (w *webRtcTransportImpl) markStatesClosed() {
	w.dataMu.Lock()
	defer w.dataMu.Unlock()

	w.data.iceState = "closed"
	w.data.iceSelectedTuple = nil
	w.data.dtlsState = "closed"
	w.data.sctpState = "closed"
}

func (w *webRtcTransportImpl) Close() {
	if w.closed.Load() {
		return
	}
	w.markStatesClosed()
	w.transportImpl.Close()
}

func (w *webRtcTransportImpl) RouterClosed() {
	if w.closed.Load() {
		return
	}
	w.markStatesClosed()
	w.transportImpl.RouterClosed()
}

func (w *webRtcTransportImpl) ListenServerClosed() {
	if w.closed.Load() {
		return
	}
	w.markStatesClosed()
	w.transportImpl.ListenServerClosed()
}

// Dump WebRtcTransport
// Override
func (w *webRtcTransportImpl) Dump() (WebRtcTransportDump, error) {
	resp, err := w.channel.Request(
		Request.MethodTRANSPORT_DUMP,
		&Request.BodyT{Type: Request.BodyNONE},
		w.transportId,
	)
	if err != nil {
		return WebRtcTransportDump{}, err
	}

	data := resp.Body.Value.(*webrtctransport.DumpResponseT)

	return parseWebRtcTransportDump(data), nil
}

// Get WebRtcTransport stats
// Override
func (w *webRtcTransportImpl) GetStats() (_ []WebRtcTransportStat, _ error) {
	resp, err := w.channel.Request(Request.MethodTRANSPORT_GET_STATS, nil, w.transportId)
	if err != nil {
		return nil, err
	}

	stats := resp.Body.Value.(*webrtctransport.GetStatsResponseT)

	return []WebRtcTransportStat{parseWebRtcTransportGetStatsResponse(stats)}, nil
}

// Provide the WebRtcTransport remote parameters
// Override
func (w *webRtcTransportImpl) Connect(dtlsParameters DtlsParameters) (_ error) {
	var fgp []*webrtctransport.FingerprintT
	for _, v := range dtlsParameters.Fingerprints {
		fgp = append(fgp, ToFbsDtlsFingerprint(v))
	}
	var role webrtctransport.DtlsRole
	if dtlsParameters.Role != nil {
		role = webrtctransport.EnumValuesDtlsRole[strings.ToUpper(string(*dtlsParameters.Role))]
	}
	req := &webrtctransport.ConnectRequestT{
		DtlsParameters: &webrtctransport.DtlsParametersT{
			Fingerprints: fgp,
			Role:         role,
		},
	}
	response, err := w.channel.Request(
		Request.MethodWEBRTCTRANSPORT_CONNECT,
		&Request.BodyT{Type: Request.BodyWebRtcTransport_ConnectRequest, Value: req},
		w.transportId,
	)
	if err != nil {
		return err
	}
	resp2 := response.Body.Value.(*webrtctransport.ConnectResponseT)
	w.dataMu.Lock()
	w.data.dtlsParameters.Role = new(
		DtlsRole(strings.ToLower(resp2.DtlsLocalRole.String())),
	)
	w.dataMu.Unlock()
	return nil
}

// Restart ICE
func (w *webRtcTransportImpl) RestartIce() (_ IceParameters, _ error) {
	resp, err := w.channel.Request(
		Request.MethodTRANSPORT_RESTART_ICE,
		&Request.BodyT{Type: Request.BodyNONE, Value: nil},
		w.transportId,
	)
	if err != nil {
		return IceParameters{}, err
	}
	resp2 := resp.Body.Value.(*transport.RestartIceResponseT)
	iceParameters := IceParameters{
		UsernameFragment: resp2.UsernameFragment,
		Password:         resp2.Password,
		IceLite:          &resp2.IceLite,
	}

	// 官方 restartIce() 里有 this.#data.iceParameters = iceParameters。
	// 不更新的话 IceParameters() 返回的还是重启前的旧地址：客户端拿旧
	// usernameFragment/password 重连会被 ICE 直接拒绝，且是静默失败。
	w.dataMu.Lock()
	w.data.iceParameters = iceParameters
	w.dataMu.Unlock()

	return iceParameters, nil
}

func (w *webRtcTransportImpl) handleWorkerNotifications() {
	w.channel.On(events.EventName(w.transportId), func(arg *Notification.NotificationT) {
		switch arg.Event {
		case Notification.EventWEBRTCTRANSPORT_ICE_STATE_CHANGE:
			value := arg.Body.Value.(*webrtctransport.IceStateChangeNotificationT)
			iceState := IceState(strings.ToLower(value.IceState.String()))

			w.dataMu.Lock()
			w.data.iceState = IceState(iceState)
			w.dataMu.Unlock()
			w.Emit(
				"icestatechange",
				WebRtcTransportEvents{IceStateChange: events.NewEvent1(iceState)},
			)
			w.observer.Emit(
				"icestatechange",
				WebRtcTransportObserverEvents{IceStateChange: events.NewEvent1(iceState)},
			)
		case Notification.EventWEBRTCTRANSPORT_ICE_SELECTED_TUPLE_CHANGE:
			value := arg.Body.Value.(*webrtctransport.IceSelectedTupleChangeNotificationT)

			iceSelectedTuple := &TransportTuple{
				LocalIP:      value.Tuple.LocalAddress,
				LocalAddress: value.Tuple.LocalAddress,
				LocalPort:    value.Tuple.LocalPort,
				RemoteIP:     &value.Tuple.RemoteIp,
				RemotePort:   &value.Tuple.RemotePort,
				Protocol:     TransportProtocol(strings.ToLower(value.Tuple.Protocol.String())),
			}
			w.dataMu.Lock()
			w.data.iceSelectedTuple = iceSelectedTuple
			w.dataMu.Unlock()
			w.Emit(
				"iceselectedtuplechange",
				WebRtcTransportEvents{IceSelectedTupleChange: events.NewEvent1(*iceSelectedTuple)},
			)
			w.observer.Emit(
				"iceselectedtuplechange",
				WebRtcTransportObserverEvents{
					IceSelectedTupleChange: events.NewEvent1(*iceSelectedTuple),
				},
			)

		case Notification.EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE:
			value := arg.Body.Value.(*webrtctransport.DtlsStateChangeNotificationT)
			// The FlatBuffers enum name is upper case (CONNECTED), while the
			// DtlsState values are lower case, so that the comparison below can
			// match ConnectedDtlsState.
			dtlsState := DtlsState(strings.ToLower(value.DtlsState.String()))
			w.dataMu.Lock()
			w.data.dtlsState = dtlsState
			if dtlsState == ConnectedDtlsState {
				remoteCert := value.RemoteCert
				w.data.dtlsRemoteCert = &remoteCert
			}
			w.dataMu.Unlock()
			w.Emit(
				"dtlsstatechange",
				WebRtcTransportEvents{DtlsStateChange: events.NewEvent1(dtlsState)},
			)
			w.observer.Emit(
				"dtlsstatechange",
				WebRtcTransportObserverEvents{DtlsStateChange: events.NewEvent1(dtlsState)},
			)
		case Notification.EventTRANSPORT_SCTP_STATE_CHANGE:
			value := arg.Body.Value.(*transport.SctpStateChangeNotificationT)
			sctpState := SctpState(strings.ToLower(value.SctpState.String()))
			w.dataMu.Lock()
			w.data.sctpState = sctpState
			w.dataMu.Unlock()
			w.Emit(
				"sctpstatechange",
				WebRtcTransportEvents{SctpStateChange: events.NewEvent1(sctpState)},
			)
			w.observer.Emit(
				"sctpstatechange",
				WebRtcTransportObserverEvents{SctpStateChange: events.NewEvent1(sctpState)},
			)
		case Notification.EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES:
			value := arg.Body.Value.(*transport.SctpNegotiatedCapabilitiesNotificationT)

			var sctpNegotiatedCapabilities SctpNegotiatedCapabilities
			if value.NegotiatedCapabilities != nil {
				sctpNegotiatedCapabilities = SctpNegotiatedCapabilities{
					NegotiatedMaxOutboundStreams: value.NegotiatedCapabilities.NegotiatedMaxOutboundStreams,
					NegotiatedMaxInboundStreams:  value.NegotiatedCapabilities.NegotiatedMaxInboundStreams,
				}
			}

			w.dataMu.Lock()
			w.data.sctpNegotiatedCapabilities = &sctpNegotiatedCapabilities
			w.dataMu.Unlock()

			w.HandleSctpNegotiatedCapabilities(sctpNegotiatedCapabilities)
		case Notification.EventTRANSPORT_TRACE:

			value := arg.Body.Value.(*transport.TraceNotificationT)
			trace := &TransportTraceEventData{
				Type:      TransportTraceEventType(strings.ToLower(value.Type.String())),
				Timestamp: value.Timestamp,
				Direction: traceDirection(value.Direction),
				Info:      value.Info,
			}

			w.Emit(
				"trace",
				WebRtcTransportEvents{
					TransportEvents: TransportEvents{Trace: events.NewEvent1(*trace)},
				},
			)
			w.observer.Emit(
				"trace",
				WebRtcTransportObserverEvents{
					TransportObserverEvents: TransportObserverEvents{
						Trace: events.NewEvent1(*trace),
					},
				},
			)
		default:
			slog.Error("ignoring unknown event ", slog.Any("event", arg))
		}
	})
}

func (w *webRtcTransportImpl) handleListenerError() {
	w.On("listenererror", func(arg WebRtcTransportEvents) {
		// TODO
	})
}
