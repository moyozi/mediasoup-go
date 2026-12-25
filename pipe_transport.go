package mediasoup

import (
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/google/uuid"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
	srtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SRTP/Types"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ PipeTransport = &pipeTransportImpl{}

type PipeTransportData struct {
	tuple                      TransportTuple
	sctpParameters             *SctpParameters
	sctpState                  SctpState
	sctpNegotiatedCapabilities *SctpNegotiatedCapabilities
	rtx                        bool
	srtpParameters             *SrtpParameters
}

type pipeTransportImpl struct {
	*transportImpl
	data     *PipeTransportData
	observer events.EventEmmiter[PipeTransportObserverEvents]
	events.EventEmmiter[PipeTransportEvents]

	// tupleMu 保护 data.tuple。
	//
	// Connect() 会在调用方 goroutine 里写它（PIPETRANSPORT_CONNECT 的应答
	// 带回 tuple），同时其它 goroutine 通过 Tuple() 读 —— 无锁访问会被
	// -race 抓到（与 PlainTransport 的 tuple 同一类问题）。
	tupleMu sync.RWMutex
	// stateMu 保护 SCTP 状态/协商能力以及 SRTP 参数。
	stateMu sync.RWMutex
}

func NewPipeTransport(
	options *PipeTransportData,
	id TransportInternal,
	channel *Channel,
	appData TransportAppData,
	getRouterRtpCapabilities func() RtpCapabilities,
	getProducerById func(string) Producer,
	getDataProducerById func(string) DataProducer,
) PipeTransport {

	observer := events.New[PipeTransportObserverEvents]()
	eventEmmiter := events.New[PipeTransportEvents]()

	fn1 := func(en events.EventName, te TransportEvents) {
		eventEmmiter.Emit(en, PipeTransportEvents{TransportEvents: te})
	}
	fn2 := func(en events.EventName, toe TransportObserverEvents) {
		observer.Emit(en, PipeTransportObserverEvents{TransportObserverEvents: toe})
	}
	p := &pipeTransportImpl{
		data:         options,
		observer:     observer,
		EventEmmiter: eventEmmiter,
	}

	ti := NewTransport(id, channel, appData,
		getRouterRtpCapabilities, getProducerById, getDataProducerById,
		fn1,
		fn2,
		"pipe",
		false /* enableBwe */)
	p.transportImpl = ti
	p.handleWorkerNotifications()
	p.handleListenerError()
	return p
}

// PipeTransport tuple
func (p *pipeTransportImpl) Tuple() (_ TransportTuple) {
	p.tupleMu.RLock()
	defer p.tupleMu.RUnlock()

	return p.data.tuple
}

// SCTP parameters
func (p *pipeTransportImpl) SCTPParameters() (_ *SctpParameters) {
	return p.data.sctpParameters
}

// SCTP state
func (p *pipeTransportImpl) SCTPState() (_ *SctpState) {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	state := p.data.sctpState

	return &state
}

// SCTP negotiated capabilities
func (p *pipeTransportImpl) SCTPNegotiatedCapabilities() *SctpNegotiatedCapabilities {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	if p.data.sctpNegotiatedCapabilities == nil {
		return nil
	}

	cloned := *p.data.sctpNegotiatedCapabilities

	return &cloned
}

// SRTP parameters
func (p *pipeTransportImpl) SRTPParameters() (_ *SrtpParameters) {
	p.stateMu.RLock()
	defer p.stateMu.RUnlock()

	if p.data.srtpParameters == nil {
		return nil
	}

	cloned := *p.data.srtpParameters

	return &cloned
}

func (p *pipeTransportImpl) Type() (_ string) {
	return "pipe"
}

// Observer
// Override: returns PipeTransportObserver
func (p *pipeTransportImpl) Observer() (_ PipeTransportObserver) {
	return p.observer
}
func (p *pipeTransportImpl) Close() {
	p.stateMu.Lock()
	p.data.sctpState = ClosedSctpState
	p.stateMu.Unlock()
	p.transportImpl.Close()
}

func (p *pipeTransportImpl) RouterClosed() {
	p.stateMu.Lock()
	p.data.sctpState = ClosedSctpState
	p.stateMu.Unlock()
	p.transportImpl.RouterClosed()
}

// Dump PipeTransport
// Override
func (w *pipeTransportImpl) Dump() (_ PipeTransportDump, _ error) {
	resp, err := w.channel.Request(rtc.ChannelRequestBodyTransportDump, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyTransportDump,
		Value: &rtc.TransportDumpRequestT{},
	}, w.transportId)
	if err != nil {
		return PipeTransportDump{}, err
	}

	data, err := bodyAs[rtc.PipeTransportDumpT](resp)
	if err != nil {
		return PipeTransportDump{}, err
	}

	return parsePipeTransportDump(data), nil
}

// Get PipeTransport stats
// Override
func (w *pipeTransportImpl) GetStats() (_ []any, _ error) {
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

// Provide the PipeTransport remote parameters
// Override
func (w *pipeTransportImpl) Connect(params PipeTransportConnectParams) (_ error) {
	req := &rtc.PipeTransportConnectRequestT{
		Ip:   params.IP,
		Port: &params.Port,
	}
	if params.SRTPParameters != nil {
		req.SrtpParameters = &srtptypes.SrtpParametersT{
			CryptoSuite: srtptypes.EnumValuesSrtpCryptoSuite[string(params.SRTPParameters.CryptoSuite)],
			KeyBase64:   params.SRTPParameters.KeyBase64,
		}
	}
	resp, err := w.channel.Request(rtc.ChannelRequestBodyPipeTransportConnect, &rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyPipeTransportConnect, Value: req}, w.transportId)
	if err != nil {
		return err
	}
	resp2, err := bodyAs[rtc.PipeTransportConnectResponseT](resp)
	if err != nil {
		return err
	}
	if resp2.Tuple != nil {
		w.tupleMu.Lock()
		w.data.tuple = *toTransportTuple(resp2.Tuple)
		w.tupleMu.Unlock()
	}
	return nil
}

// Create a pipe Consumer
// Override
func (p *pipeTransportImpl) Consume(options *ConsumerOptions) (Consumer, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

	if options.ProducerID == "" {
		return nil, errors.New("missing producerId")
	}

	producer := p.getProducerById(options.ProducerID)
	if producer == nil {
		return nil, fmt.Errorf(
			"Producer with id \"%s\" not found",
			options.ProducerID,
		)
	}

	// This may throw.
	consumableRtpParameters := producer.ConsumableRTPParameters()
	rtpParameters := GetPipeConsumerRtpParameters(
		&consumableRtpParameters,
		p.data.rtx,
	)

	consumerId := uuid.NewString()

	req := &rtc.TransportConsumeRequestT{
		ConsumerId:    consumerId,
		ProducerId:    options.ProducerID,
		Kind:          rtptypes.EnumValuesMediaKind[strings.ToUpper(string(producer.Kind()))],
		RtpParameters: ToFbsRtpParameters(rtpParameters),
		Type:          rtptypes.RtpParametersTypePIPE,
		// consumable_rtp_encodings is required in the fbs schema, and the
		// worker fills the pipe Consumer parameters out of it.
		ConsumableRtpEncodings: ToFBSRtpEncodingParameters(
			producer.ConsumableRTPParameters().Encodings,
		),
	}

	resp, err := p.channel.Request(
		rtc.ChannelRequestBodyTransportConsume,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportConsume, Value: req},
		p.transportId,
	)
	if err != nil {
		return nil, err
	}

	resp2, err := bodyAs[rtc.TransportConsumeResponseT](resp)
	if err != nil {
		return nil, err
	}

	c := NewConsumer(
		ConsumerInternal{TransportInternal: p.TransportInternal, consumerId: consumerId},
		&ConsumerData{
			producerId:    options.ProducerID,
			kind:          producer.Kind(),
			rtpParameters: *rtpParameters,
			typ:           PipeConsumerType,
		},
		p.channel,
		ConsumerAppData(options.AppData),
		resp2.Paused,
		resp2.ProducerPaused,
		nil,
		nil,
	)
	p.addConsumer(c)
	c.On("@close", func(arg ConsumerEvents) { p.removeConsumer(consumerId) })
	c.On("@producerclose", func(arg ConsumerEvents) { p.removeConsumer(consumerId) })

	// Emit observer event.
	p.EmitObserverEvent("newconsumer", TransportObserverEvents{Newconsumer: events.NewEvent1(c)})

	return c, nil
}

func (p *pipeTransportImpl) handleListenerError() {}

func (p *pipeTransportImpl) handleWorkerNotifications() {
	p.channel.On(events.EventName(p.transportId), func(arg *Notification) {
		switch arg.Event {
		case EventTRANSPORT_SCTP_STATE_CHANGE:

			value, ok := notifyBodyAs[rtc.TransportSctpStateChangeNotificationT](arg)
			if !ok {
				break
			}
			s := SctpState(strings.ToLower(value.SctpState.String()))
			p.stateMu.Lock()
			p.data.sctpState = s
			p.stateMu.Unlock()
			p.Emit("sctpstatechange", PipeTransportEvents{SctpStateChange: events.NewEvent1(s)})
			p.observer.Emit("sctpstatechange", PipeTransportObserverEvents{SctpStateChange: events.NewEvent1(s)})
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

			p.stateMu.Lock()
			p.data.sctpNegotiatedCapabilities = &sctpNegotiatedCapabilities
			p.stateMu.Unlock()

			p.HandleSctpNegotiatedCapabilities(sctpNegotiatedCapabilities)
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

			p.Emit("trace", PipeTransportEvents{TransportEvents: TransportEvents{Trace: events.NewEvent1(*trace)}})
			p.observer.Emit("trace", PipeTransportObserverEvents{TransportObserverEvents: TransportObserverEvents{Trace: events.NewEvent1(*trace)}})
		}

	})
}
