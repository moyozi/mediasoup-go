package mediasoup

import (
	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"

	srtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SRTP/Types"
	"github.com/moyozi/mediasoup/internal/events"
	"strings"
	"sync"
)

var _ PlainTransport = &plainTransportImpl{}

type PlainTransportData struct {
	rtcpMux                    bool
	comedia                    bool
	tuple                      TransportTuple
	rtcpTuple                  *TransportTuple
	sctpParameters             *SctpParameters
	sctpState                  SctpState
	sctpNegotiatedCapabilities *SctpNegotiatedCapabilities
	srtpParameters             *SrtpParameters
}
type plainTransportImpl struct {
	*transportImpl
	data     *PlainTransportData
	observer events.EventEmmiter[PlainTransportObserverEvents]
	events.EventEmmiter[PlainTransportEvents]

	// tupleMu 保护 data.tuple / data.rtcpTuple。
	//
	// 这两个字段会被 worker 通知线程写（PLAINTRANSPORT_TUPLE：Comedia 模式
	// 下首次收到包时 worker 会回报学习到的对端地址），同时任意 goroutine
	// 都可能通过 Tuple()/RTCPTuple() 读 —— 无锁访问会被 -race 抓到。
	tupleMu sync.RWMutex
	// stateMu 保护 SCTP 状态/协商能力以及 SRTP 参数；这些字段会被通知
	// 线程或 Connect() 写，同时被 getter 读。
	stateMu sync.RWMutex
}

func NewPlainTransport(
	options *PlainTransportData,
	id TransportInternal,
	channel *Channel,
	appData TransportAppData,
	getRouterRtpCapabilities func() RtpCapabilities,
	getProducerById func(string) Producer,
	getDataProducerById func(string) DataProducer,
	enableBwe bool,
) PlainTransport {

	observer := events.New[PlainTransportObserverEvents]()
	eventEmmiter := events.New[PlainTransportEvents]()

	fn1 := func(en events.EventName, te TransportEvents) {
		eventEmmiter.Emit(en, PlainTransportEvents{TransportEvents: te})
	}
	fn2 := func(en events.EventName, toe TransportObserverEvents) {
		observer.Emit(en, PlainTransportObserverEvents{TransportObserverEvents: toe})
	}
	p := &plainTransportImpl{
		data:         options,
		observer:     observer,
		EventEmmiter: eventEmmiter,
	}

	ti := NewTransport(id, channel, appData,
		getRouterRtpCapabilities, getProducerById, getDataProducerById,
		fn1, fn2, "plain", enableBwe)
	p.transportImpl = ti
	p.handleWorkerNotifications()
	p.handleListenerError()
	return p
}

// Transport type
// Override: always returns "plain"
func (p *plainTransportImpl) Type() (_ string) {
	return "plain"
}

// Observer
// Override: returns PlainTransportObserver
func (p *plainTransportImpl) Observer() (_ PlainTransportObserver) {
	return p.observer
}

// PlainTransport tuple
func (p *plainTransportImpl) Tuple() (_ TransportTuple) {
	p.tupleMu.RLock()
	defer p.tupleMu.RUnlock()

	return p.data.tuple
}

// PlainTransport RTCP tuple
func (p *plainTransportImpl) RTCPTuple() (_ *TransportTuple) {
	p.tupleMu.RLock()
	defer p.tupleMu.RUnlock()

	return p.data.rtcpTuple
}

// SCTP parameters
func (p *plainTransportImpl) SCTPParameters() (_ *SctpParameters) {
	return p.data.sctpParameters
}

// SCTP state
func (p *plainTransportImpl) SCTPState() (_ SctpState) {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	return p.data.sctpState
}

// SCTP negotiated capabilities
func (p *plainTransportImpl) SCTPNegotiatedCapabilities() *SctpNegotiatedCapabilities {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	if p.data.sctpNegotiatedCapabilities == nil {
		return nil
	}

	cloned := *p.data.sctpNegotiatedCapabilities

	return &cloned
}

// SRTP parameters
func (p *plainTransportImpl) SRTPParameters() (_ *SrtpParameters) {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	if p.data.srtpParameters == nil {
		return nil
	}

	cloned := *p.data.srtpParameters

	return &cloned
}

func (p *plainTransportImpl) Close() {
	p.stateMu.Lock()
	p.data.sctpState = ClosedSctpState
	p.stateMu.Unlock()
	p.transportImpl.Close()
}

func (p *plainTransportImpl) RouterClosed() {
	p.stateMu.Lock()
	p.data.sctpState = ClosedSctpState
	p.stateMu.Unlock()
	p.transportImpl.RouterClosed()
}

// Dump PlainTransport
// Override
func (w *plainTransportImpl) Dump() (_ PlainTransportDump, _ error) {
	resp, err := w.channel.Request(rtc.ChannelRequestBodyTransportDump, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyTransportDump,
		Value: &rtc.TransportDumpRequestT{},
	}, w.transportId)
	if err != nil {
		return PlainTransportDump{}, err
	}

	data, err := bodyAs[rtc.PlainTransportDumpT](resp)
	if err != nil {
		return PlainTransportDump{}, err
	}

	return parsePlainTransportDump(data), nil
}

// Get PlainTransport stats
// Override
func (w *plainTransportImpl) GetStats() (_ []any, _ error) {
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

// Provide the PlainTransport remote parameters
// Override
func (w *plainTransportImpl) Connect(params *PlainTransportConnectParams) (_ error) {
	req := &rtc.PlainTransportConnectRequestT{}
	if params.IP != nil {
		req.Ip = *params.IP
	}

	req.Port = params.Port
	req.RtcpPort = params.RTCPPort
	if params.SRTPParameters != nil {
		req.SrtpParameters = &srtptypes.SrtpParametersT{
			CryptoSuite: srtptypes.EnumValuesSrtpCryptoSuite[string(params.SRTPParameters.CryptoSuite)],
			KeyBase64:   params.SRTPParameters.KeyBase64,
		}
	}
	resp, err := w.channel.Request(rtc.ChannelRequestBodyPlainTransportConnect, &rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyPlainTransportConnect, Value: req}, w.transportId)
	if err != nil {
		return err
	}
	resp2, err := bodyAs[rtc.PlainTransportConnectResponseT](resp)
	if err != nil {
		return err
	}
	if resp2.Tuple != nil || resp2.RtcpTuple != nil {
		w.tupleMu.Lock()
		if resp2.Tuple != nil {
			w.data.tuple = *toTransportTuple(resp2.Tuple)
		}
		if resp2.RtcpTuple != nil {
			w.data.rtcpTuple = toTransportTuple(resp2.RtcpTuple)
		}
		w.tupleMu.Unlock()
	}
	if resp2.SrtpParameters != nil {
		w.stateMu.Lock()
		w.data.srtpParameters = &SrtpParameters{
			CryptoSuite: SrtpCryptoSuite(resp2.SrtpParameters.CryptoSuite.String()),
			KeyBase64:   resp2.SrtpParameters.KeyBase64,
		}
		w.stateMu.Unlock()
	}
	return err

}

func (w *plainTransportImpl) handleWorkerNotifications() {
	w.channel.On(events.EventName(w.transportId), func(arg *Notification) {
		switch arg.Event {
		case EventPLAINTRANSPORT_TUPLE:
			value, ok := notifyBodyAs[rtc.PlainTransportTupleNotificationT](arg)
			if !ok {
				break
			}

			tuple := toTransportTuple(value.Tuple)
			w.tupleMu.Lock()
			w.data.tuple = *tuple
			w.tupleMu.Unlock()
			w.Emit("tuple", PlainTransportEvents{Tuple: events.NewEvent1(*tuple)})
			w.observer.Emit("tuple", PlainTransportObserverEvents{Tuple: events.NewEvent1(*tuple)})

		case EventPLAINTRANSPORT_RTCP_TUPLE:
			value, ok := notifyBodyAs[rtc.PlainTransportRtcpTupleNotificationT](arg)
			if !ok {
				break
			}

			tuple := toTransportTuple(value.Tuple)
			w.tupleMu.Lock()
			w.data.rtcpTuple = tuple
			w.tupleMu.Unlock()
			w.Emit("rtcptuple", PlainTransportEvents{RTCPTuple: events.NewEvent1(*tuple)})
			w.observer.Emit("rtcptuple", PlainTransportObserverEvents{RTCPTuple: events.NewEvent1(*tuple)})
		case EventTRANSPORT_SCTP_STATE_CHANGE:
			value, ok := notifyBodyAs[rtc.TransportSctpStateChangeNotificationT](arg)
			if !ok {
				break
			}
			s := SctpState(strings.ToLower(value.SctpState.String()))
			w.stateMu.Lock()
			w.data.sctpState = s
			w.stateMu.Unlock()
			w.Emit("sctpstatechange", PlainTransportEvents{SctpStateChange: events.NewEvent1(s)})
			w.observer.Emit("sctpstatechange", PlainTransportObserverEvents{SctpStateChange: events.NewEvent1(s)})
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

			w.stateMu.Lock()
			w.data.sctpNegotiatedCapabilities = &sctpNegotiatedCapabilities
			w.stateMu.Unlock()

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

			w.Emit("trace", PlainTransportEvents{TransportEvents: TransportEvents{Trace: events.NewEvent1(*trace)}})
			w.observer.Emit("trace", PlainTransportObserverEvents{TransportObserverEvents: TransportObserverEvents{Trace: events.NewEvent1(*trace)}})
		}
	})

}
func (w *plainTransportImpl) handleListenerError() {}
