package mediasoup

import (
	"log/slog"
	"strings"
	"sync"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	dtlstypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DTLS/Types"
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

	// A copy, as the Node.js `get iceCandidates()` does with utils.clone(): the
	// slice is part of the transport data a caller must not be able to alter.
	if w.data.iceCandidates == nil {
		return nil
	}

	out := make([]*IceCandidate, len(w.data.iceCandidates))
	for i, candidate := range w.data.iceCandidates {
		if candidate == nil {
			continue
		}

		cloned := *candidate
		cloned.TCPType = cloneIceCandidateTcpType(candidate.TCPType)
		out[i] = &cloned
	}

	return out
}

// cloneIceCandidateTcpType copies the optional TCP type, keeping nil as nil.
func cloneIceCandidateTcpType(v *IceCandidateTcpType) *IceCandidateTcpType {
	if v == nil {
		return nil
	}

	out := *v

	return &out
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

	// Fingerprints 也要拷：切片共享底层数组，调用方改一个元素就会改到
	// 内部状态（Node.js 的 `get dtlsParameters()` 同样是 utils.clone()）。
	if out.Fingerprints != nil {
		out.Fingerprints = make([]DtlsFingerprint, len(w.data.dtlsParameters.Fingerprints))
		copy(out.Fingerprints, w.data.dtlsParameters.Fingerprints)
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
		rtc.ChannelRequestBodyTransportDump,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyTransportDump,
			Value: &rtc.TransportDumpRequestT{},
		},
		w.transportId,
	)
	if err != nil {
		return WebRtcTransportDump{}, err
	}

	data, err := bodyAs[rtc.WebRtcTransportDumpT](resp)
	if err != nil {
		return WebRtcTransportDump{}, err
	}

	return parseWebRtcTransportDump(data), nil
}

// Get WebRtcTransport stats
// Override
func (w *webRtcTransportImpl) GetStats() (_ []any, _ error) {
	resp, err := w.channel.Request(rtc.ChannelRequestBodyTransportGetStats, nil, w.transportId)
	if err != nil {
		return nil, err
	}

	stats, err := bodyAs[rtc.StatsCollectorGetStatsResponseT](resp)
	if err != nil {
		return nil, err
	}

	return statsFromFbs(stats), nil
}

// Provide the WebRtcTransport remote parameters
// Override
func (w *webRtcTransportImpl) Connect(dtlsParameters DtlsParameters) (_ error) {
	var fgp []*dtlstypes.DtlsFingerprintT
	for _, v := range dtlsParameters.Fingerprints {
		fgp = append(fgp, ToFbsDtlsFingerprint(v))
	}
	var role dtlstypes.DtlsRole
	if dtlsParameters.Role != nil {
		role = dtlstypes.EnumValuesDtlsRole[strings.ToUpper(string(*dtlsParameters.Role))]
	}
	req := &rtc.WebRtcTransportConnectRequestT{
		DtlsParameters: &dtlstypes.DtlsParametersT{
			Fingerprints: fgp,
			Role:         role,
		},
	}
	response, err := w.channel.Request(
		rtc.ChannelRequestBodyWebRtcTransportConnect,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyWebRtcTransportConnect, Value: req},
		w.transportId,
	)
	if err != nil {
		return err
	}
	resp2, err := bodyAs[rtc.WebRtcTransportConnectResponseT](response)
	if err != nil {
		return err
	}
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
		rtc.ChannelRequestBodyWebRtcTransportRestartIce,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyWebRtcTransportRestartIce,
			Value: &rtc.WebRtcTransportRestartIceRequestT{},
		},
		w.transportId,
	)
	if err != nil {
		return IceParameters{}, err
	}
	resp2, err := bodyAs[rtc.WebRtcTransportRestartIceResponseT](resp)
	if err != nil {
		return IceParameters{}, err
	}
	iceParameters := IceParameters{}
	if resp2.IceParameters != nil {
		iceParameters = IceParameters{
			UsernameFragment: resp2.IceParameters.UsernameFragment,
			Password:         resp2.IceParameters.Password,
			IceLite:          &resp2.IceParameters.IceLite,
		}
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
	w.channel.On(events.EventName(w.transportId), func(arg *Notification) {
		switch arg.Event {
		case EventWEBRTCTRANSPORT_ICE_STATE_CHANGE:
			value, ok := notifyBodyAs[rtc.WebRtcTransportIceStateChangeNotificationT](arg)
			if !ok {
				break
			}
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
		case EventWEBRTCTRANSPORT_ICE_SELECTED_TUPLE_CHANGE:
			value, ok := notifyBodyAs[rtc.WebRtcTransportIceSelectedTupleChangeNotificationT](arg)
			if !ok {
				break
			}

			iceSelectedTuple := &TransportTuple{
				LocalIP:      value.Tuple.LocalAddress,
				LocalAddress: value.Tuple.LocalAddress,
				LocalPort:    value.Tuple.LocalPort,
				RemoteIP:     &value.Tuple.RemoteIp,
				RemotePort:   value.Tuple.RemotePort,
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

		case EventWEBRTCTRANSPORT_DTLS_STATE_CHANGE:
			value, ok := notifyBodyAs[rtc.WebRtcTransportDtlsStateChangeNotificationT](arg)
			if !ok {
				break
			}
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
		case EventTRANSPORT_SCTP_STATE_CHANGE:
			value, ok := notifyBodyAs[rtc.TransportSctpStateChangeNotificationT](arg)
			if !ok {
				break
			}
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
		case EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES:
			value, ok := notifyBodyAs[rtc.TransportSctpNegotiatedCapabilitiesNotificationT](arg)
			if !ok {
				break
			}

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
		case EventTRANSPORT_TRACE:

			value, ok := notifyBodyAs[rtc.TransportTraceNotificationT](arg)
			if !ok {
				break
			}
			trace := &TransportTraceEventData{
				Type:      TransportTraceEventType(strings.ToLower(value.Type.String())),
				Timestamp: value.Timestamp,
				Direction: traceDirection(byte(value.Direction)),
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
