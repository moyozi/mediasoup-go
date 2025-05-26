package mediasoupgo

import (
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"

	"mediasoupgo/internal/FBS/Notification"
	pipetransport "mediasoupgo/internal/FBS/PipeTransport"
	"mediasoupgo/internal/FBS/Request"
	rtpparameters "mediasoupgo/internal/FBS/RtpParameters"
	srtpparameters "mediasoupgo/internal/FBS/SrtpParameters"
	transport "mediasoupgo/internal/FBS/Transport"
	"mediasoupgo/internal/events"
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
	return p.data.tuple
}

// SCTP parameters
func (p *pipeTransportImpl) SCTPParameters() (_ *SctpParameters) {
	return p.data.sctpParameters
}

// SCTP state
func (p *pipeTransportImpl) SCTPState() (_ *SctpState) {
	return &p.data.sctpState
}

// SCTP negotiated capabilities
func (p *pipeTransportImpl) SCTPNegotiatedCapabilities() *SctpNegotiatedCapabilities {
	if p.data.sctpNegotiatedCapabilities == nil {
		return nil
	}

	cloned := *p.data.sctpNegotiatedCapabilities

	return &cloned
}

// SRTP parameters
func (p *pipeTransportImpl) SRTPParameters() (_ *SrtpParameters) {
	return p.data.srtpParameters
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
	if p.closed.Load() {
		return
	}
	p.data.sctpState = ClosedSctpState
	p.transportImpl.Close()
}

func (p *pipeTransportImpl) RouterClosed() {
	if p.closed.Load() {
		return
	}
	p.data.sctpState = ClosedSctpState
	p.transportImpl.RouterClosed()
}

// Dump PipeTransport
// Override
func (w *pipeTransportImpl) Dump() (_ PipeTransportDump, _ error) {
	resp, err := w.channel.Request(Request.MethodTRANSPORT_DUMP, &Request.BodyT{Type: Request.BodyNONE}, w.transportId)
	if err != nil {
		return PipeTransportDump{}, err
	}

	data := resp.Body.Value.(*pipetransport.DumpResponseT)

	return parsePipeTransportDump(data), nil
}

// Get PipeTransport stats
// Override
func (w *pipeTransportImpl) GetStats() (_ []PipeTransportStat, _ error) {
	resp, err := w.channel.Request(Request.MethodTRANSPORT_GET_STATS, nil, w.transportId)
	if err != nil {
		return nil, err
	}

	stats := resp.Body.Value.(*pipetransport.GetStatsResponseT)

	return []PipeTransportStat{parsePipeTransportGetStatsResponse(stats)}, nil
}

// Provide the PipeTransport remote parameters
// Override
func (w *pipeTransportImpl) Connect(params PipeTransportConnectParams) (_ error) {
	req := &pipetransport.ConnectRequestT{
		Ip:   params.IP,
		Port: &params.Port,
	}
	if params.SRTPParameters != nil {
		req.SrtpParameters = &srtpparameters.SrtpParametersT{
			CryptoSuite: srtpparameters.EnumValuesSrtpCryptoSuite[string(params.SRTPParameters.CryptoSuite)],
			KeyBase64:   params.SRTPParameters.KeyBase64,
		}
	}
	resp, err := w.channel.Request(Request.MethodPIPETRANSPORT_CONNECT, &Request.BodyT{Type: Request.BodyPipeTransport_ConnectRequest, Value: req}, w.transportId)
	if err != nil {
		return err
	}
	resp2 := resp.Body.Value.(*pipetransport.ConnectResponseT)
	if resp2.Tuple != nil {
		w.data.tuple = TransportTuple{
			LocalIP:      resp2.Tuple.LocalAddress,
			LocalAddress: resp2.Tuple.LocalAddress,
			LocalPort:    resp2.Tuple.LocalPort,
			RemoteIP:     &resp2.Tuple.RemoteIp,
			RemotePort:   &resp2.Tuple.RemotePort,
			Protocol:     TransportProtocol(strings.ToLower(resp2.Tuple.Protocol.String())),
		}
	}
	return nil
}

// Create a pipe Consumer
// Override
func (p *pipeTransportImpl) Consume(options *ConsumerOptions) (Consumer, error) {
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

	req := &transport.ConsumeRequestT{
		ConsumerId:    consumerId,
		ProducerId:    options.ProducerID,
		Kind:          rtpparameters.EnumValuesMediaKind[strings.ToUpper(string(producer.Kind()))],
		RtpParameters: ToFbsRtpParameters(rtpParameters),
		Type:          rtpparameters.TypePIPE,
		// consumable_rtp_encodings is required in the fbs schema, and the
		// worker fills the pipe Consumer parameters out of it.
		ConsumableRtpEncodings: ToFBSRtpEncodingParameters(
			producer.ConsumableRTPParameters().Encodings,
		),
	}

	resp, err := p.channel.Request(
		Request.MethodTRANSPORT_CONSUME,
		&Request.BodyT{Type: Request.BodyTransport_ConsumeRequest, Value: req},
		p.transportId,
	)
	if err != nil {
		return nil, err
	}

	resp2 := resp.Body.Value.(*transport.ConsumeResponseT)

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
	p.consumers.Set(consumerId, c)
	c.On("@close", func(arg ConsumerEvents) { p.consumers.Delete(consumerId) })
	c.On("@producerclose", func(arg ConsumerEvents) { p.consumers.Delete(consumerId) })

	// Emit observer event.
	p.EmitObserverEvent("newconsumer", TransportObserverEvents{Newconsumer: events.NewEvent1(c)})

	return c, nil
}

func (p *pipeTransportImpl) handleListenerError() {}

func (p *pipeTransportImpl) handleWorkerNotifications() {
	p.channel.On(events.EventName(p.transportId), func(arg *Notification.NotificationT) {
		switch arg.Event {
		case Notification.EventTRANSPORT_SCTP_STATE_CHANGE:

			value := arg.Body.Value.(*transport.SctpStateChangeNotificationT)
			s := SctpState(strings.ToLower(value.SctpState.String()))
			p.data.sctpState = s
			p.Emit("sctpstatechange", PipeTransportEvents{SctpStateChange: events.NewEvent1(s)})
			p.observer.Emit("sctpstatechange", PipeTransportObserverEvents{SctpStateChange: events.NewEvent1(s)})
		case Notification.EventTRANSPORT_SCTP_NEGOTIATED_CAPABILITIES:

			value := arg.Body.Value.(*transport.SctpNegotiatedCapabilitiesNotificationT)

			var sctpNegotiatedCapabilities SctpNegotiatedCapabilities
			if value.NegotiatedCapabilities != nil {
				sctpNegotiatedCapabilities = SctpNegotiatedCapabilities{
					NegotiatedMaxOutboundStreams: value.NegotiatedCapabilities.NegotiatedMaxOutboundStreams,
					NegotiatedMaxInboundStreams:  value.NegotiatedCapabilities.NegotiatedMaxInboundStreams,
				}
			}

			p.data.sctpNegotiatedCapabilities = &sctpNegotiatedCapabilities

			p.HandleSctpNegotiatedCapabilities(sctpNegotiatedCapabilities)
		case Notification.EventTRANSPORT_TRACE:

			value := arg.Body.Value.(*transport.TraceNotificationT)

			trace := &TransportTraceEventData{
				Type:      TransportTraceEventType(strings.ToLower(value.Type.String())),
				Timestamp: value.Timestamp,
				Direction: traceDirection(value.Direction),
				Info:      value.Info,
			}

			p.Emit("trace", PipeTransportEvents{TransportEvents: TransportEvents{Trace: events.NewEvent1(*trace)}})
			p.observer.Emit("trace", PipeTransportObserverEvents{TransportObserverEvents: TransportObserverEvents{Trace: events.NewEvent1(*trace)}})
		}

	})
}
