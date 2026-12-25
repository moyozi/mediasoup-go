package mediasoup

import (
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/google/uuid"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"
	dctypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DataConsumerTypes"
	dptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/DataProducerTypes"
	rtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/RTP/Types"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
	"github.com/moyozi/mediasoup/internal/events"
)

var _ Transport = &transportImpl{}

type TransportInternal struct {
	RouterInternal
	transportId string
}

type (
	transportImpl struct {
		TransportInternal
		channel                  *Channel
		closed                   atomic.Bool
		appData                  TransportAppData
		getRouterRtpCapabilities func() RtpCapabilities
		getProducerById          func(producerId string) Producer
		getDataProducerById      func(dataProducerId string) DataProducer
		EmitEvent                func(events.EventName, TransportEvents)
		EmitObserverEvent        func(events.EventName, TransportObserverEvents)
		mu                       sync.RWMutex
		producers                map[string]Producer
		consumers                map[string]Consumer
		dataProducers            map[string]DataProducer
		dataConsumers            map[string]DataConsumer
		cnameForProducers        string
		nextMidForConsumers      atomic.Uint32
		sctpStreamIds            *sctpStreamIdAllocator
		typ                      string
		enableBwe                bool
	}
)

func NewTransport(
	id TransportInternal,
	channel *Channel,
	appData TransportAppData,
	getRouterRtpCapabilities func() RtpCapabilities,
	getProducerById func(string) Producer,
	getDataProducerById func(string) DataProducer,
	emitEvent func(events.EventName, TransportEvents),
	emitObserverEvent func(events.EventName, TransportObserverEvents),
	typ string,
	enableBwe bool,
) *transportImpl {
	t := &transportImpl{
		TransportInternal:        id,
		channel:                  channel,
		closed:                   atomic.Bool{},
		appData:                  appData,
		getRouterRtpCapabilities: getRouterRtpCapabilities,
		getProducerById:          getProducerById,
		getDataProducerById:      getDataProducerById,
		EmitEvent:                emitEvent,
		EmitObserverEvent:        emitObserverEvent,
		sctpStreamIds:            &sctpStreamIdAllocator{},
		producers:                make(map[string]Producer),
		consumers:                make(map[string]Consumer),
		dataProducers:            make(map[string]DataProducer),
		dataConsumers:            make(map[string]DataConsumer),
		typ:                      typ,
		enableBwe:                enableBwe,
	}
	return t
}

// Transport id
func (t *transportImpl) ID() string {
	return t.transportId
}

// Whether the Transport is closed
func (t *transportImpl) Closed() bool {
	return t.closed.Load()
}

// App custom data
func (t *transportImpl) AppData() TransportAppData {
	t.mu.RLock()
	defer t.mu.RUnlock()

	return t.appData
}

func (t *transportImpl) SetAppData(appData TransportAppData) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.appData = appData
}

// Close the Transport
func (t *transportImpl) Close() {
	if !t.closed.CompareAndSwap(false, true) {
		return
	}

	_, err := t.channel.Request(
		rtc.ChannelRequestBodyRouterCloseTransport,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyRouterCloseTransport,
			Value: &rtc.RouterCloseTransportRequestT{TransportId: t.transportId},
		}, t.routerId)
	if err != nil {
		slog.Warn(
			"close transport request failed",
			"transportId", t.transportId,
			"error", err,
		)
	}

	t.closeChildren(true)
	t.EmitEvent("@close", TransportEvents{Close: struct{}{}})
	t.EmitObserverEvent("close", TransportObserverEvents{Close: struct{}{}})
}

// Router was closed
func (t *transportImpl) RouterClosed() {
	if !t.closed.CompareAndSwap(false, true) {
		return
	}

	t.closeChildren(false)
	t.EmitEvent("routerclose", TransportEvents{Close: struct{}{}})
	t.EmitObserverEvent("close", TransportObserverEvents{Close: struct{}{}})
}

// Listen server was closed
func (t *transportImpl) ListenServerClosed() {
	if !t.closed.CompareAndSwap(false, true) {
		return
	}

	t.closeChildren(false)
	t.EmitEvent("@listenserverclose", TransportEvents{Close: struct{}{}})
	t.EmitEvent("listenserverclose", TransportEvents{Close: struct{}{}})
	t.EmitObserverEvent("close", TransportObserverEvents{Close: struct{}{}})
}

// closeChildren marks every child closed, optionally notifies the listeners
// that used to be attached before clearing the child maps.
func (t *transportImpl) closeChildren(emitCloseEvents bool) {
	t.channel.RemoveAllListeners(events.EventName(t.transportId))

	t.mu.Lock()
	producers := make([]Producer, 0, len(t.producers))
	for _, producer := range t.producers {
		producers = append(producers, producer)
	}
	consumers := make([]Consumer, 0, len(t.consumers))
	for _, consumer := range t.consumers {
		consumers = append(consumers, consumer)
	}
	dataProducers := make([]DataProducer, 0, len(t.dataProducers))
	for _, producer := range t.dataProducers {
		dataProducers = append(dataProducers, producer)
	}
	dataConsumers := make([]DataConsumer, 0, len(t.dataConsumers))
	for _, consumer := range t.dataConsumers {
		dataConsumers = append(dataConsumers, consumer)
	}
	t.producers = make(map[string]Producer)
	t.consumers = make(map[string]Consumer)
	t.dataProducers = make(map[string]DataProducer)
	t.dataConsumers = make(map[string]DataConsumer)
	t.mu.Unlock()

	for _, value := range producers {
		value.TransportClosed()
		if emitCloseEvents {
			t.EmitEvent("@producerclose", TransportEvents{
				Producerclose: events.NewEvent1(value),
			})
		}
	}
	for _, value := range consumers {
		value.TransportClosed()
	}
	for _, value := range dataProducers {
		value.TransportClosed()
		if emitCloseEvents {
			t.EmitEvent("@dataproducerclose", TransportEvents{
				Dataproducerclose: events.NewEvent1(value),
			})
		}
	}
	for _, value := range dataConsumers {
		value.TransportClosed()
	}
}

func (t *transportImpl) hasProducer(id string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, ok := t.producers[id]
	return ok
}

func (t *transportImpl) addProducer(producer Producer) {
	t.mu.Lock()
	t.producers[producer.ID()] = producer
	t.mu.Unlock()
}

func (t *transportImpl) removeProducer(id string) {
	t.mu.Lock()
	delete(t.producers, id)
	t.mu.Unlock()
}

func (t *transportImpl) addConsumer(consumer Consumer) {
	t.mu.Lock()
	t.consumers[consumer.ID()] = consumer
	t.mu.Unlock()
}

func (t *transportImpl) removeConsumer(id string) {
	t.mu.Lock()
	delete(t.consumers, id)
	t.mu.Unlock()
}

func (t *transportImpl) hasDataProducer(id string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	_, ok := t.dataProducers[id]
	return ok
}

func (t *transportImpl) addDataProducer(producer DataProducer) {
	t.mu.Lock()
	t.dataProducers[producer.ID()] = producer
	t.mu.Unlock()
}

func (t *transportImpl) removeDataProducer(id string) {
	t.mu.Lock()
	delete(t.dataProducers, id)
	t.mu.Unlock()
}

func (t *transportImpl) addDataConsumer(consumer DataConsumer) {
	t.mu.Lock()
	t.dataConsumers[consumer.ID()] = consumer
	t.mu.Unlock()
}

func (t *transportImpl) removeDataConsumer(id string) {
	t.mu.Lock()
	delete(t.dataConsumers, id)
	t.mu.Unlock()
}

// Set maximum incoming bitrate for receiving media
func (t *transportImpl) SetMaxIncomingBitrate(bitrate int) error {
	req := &rtc.TransportSetMaxIncomingBitrateRequestT{MaxIncomingBitrate: uint64(bitrate)}
	_, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportSetMaxIncomingBitrate,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportSetMaxIncomingBitrate, Value: req},
		t.transportId,
	)
	return err
}

// Set maximum outgoing bitrate for sending media
func (t *transportImpl) SetMaxOutgoingBitrate(bitrate int) error {
	req := &rtc.TransportSetMaxOutgoingBitrateRequestT{MaxOutgoingBitrate: uint64(bitrate)}
	_, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportSetMaxOutgoingBitrate,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportSetMaxOutgoingBitrate, Value: req},
		t.transportId,
	)
	return err
}

// Set minimum outgoing bitrate for sending media
func (t *transportImpl) SetMinOutgoingBitrate(bitrate int) error {
	req := &rtc.TransportSetMinOutgoingBitrateRequestT{MinOutgoingBitrate: uint64(bitrate)}
	_, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportSetMinOutgoingBitrate,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportSetMinOutgoingBitrate, Value: req},
		t.transportId,
	)
	return err
}

// Create a Producer
func (t *transportImpl) Produce(options *ProducerOptions) (_ Producer, _ error) {
	// Every option is read below, so a nil here would panic instead of
	// returning the error the signature promises.
	if options == nil {
		return nil, errors.New("nil options")
	}

	var id string
	if options.ID != nil {
		id = *options.ID
	}
	if id != "" {
		if t.hasProducer(id) {
			return nil, fmt.Errorf("a Producer with same id \"%s\" already exists", id)
		}
	}

	if options.Kind != AudioMediaKind && options.Kind != VideoMediaKind {
		return nil, fmt.Errorf("invalid kind \"%s\"", options.Kind)
	}
	var paused bool
	if options.Paused != nil {
		paused = *options.Paused
	}
	var keyFrameRequestDelay uint32
	if options.KeyFrameRequestDelay != nil {
		keyFrameRequestDelay = *options.KeyFrameRequestDelay
	}
	rtpParameters := options.RTPParameters

	if err := ValidateRtpParameters(&rtpParameters); err != nil {
		return nil, err
	}

	// A transport that doesn't run bandwidth estimation must not negotiate it,
	// so whatever was given for it is dropped rather than honoured.
	if !t.enableBwe {
		disableBweInRtpParameters(&rtpParameters)
	}

	// If missing or empty encodings, add one.
	if len(rtpParameters.Encodings) == 0 {
		rtpParameters.Encodings = []*RtpEncodingParameters{{}}
	}

	// Don't do this in PipeTransports since there we must keep CNAME value in
	// each Producer.
	if t.typ != "pipe" {
		// If CNAME is given and we don't have yet a CNAME for Producers in this
		// Transport, take it.
		if t.cnameForProducers == "" && rtpParameters.RTCP != nil &&
			rtpParameters.RTCP.CNAME != nil {
			t.cnameForProducers = *rtpParameters.RTCP.CNAME
		}
		// Otherwise if we don't have yet a CNAME for Producers and the RTP
		// parameters do not include CNAME, create a random one.
		if t.cnameForProducers == "" {
			t.cnameForProducers = uuid.NewString()[0:8]
		}

		// Override Producer's CNAME.
		if rtpParameters.RTCP == nil {
			rtpParameters.RTCP = &RtcpParameters{}
		}

		rtpParameters.RTCP.CNAME = &t.cnameForProducers
	} else if rtpParameters.RTCP == nil || rtpParameters.RTCP.CNAME == nil ||
		*rtpParameters.RTCP.CNAME == "" {
		// In a PipeTransport, give a random CNAME to a Producer that comes
		// without one. Its own one, since a CNAME shared with the other
		// Producers without CNAME would tell the worker that they all come from
		// a same sender and share its clock.
		if rtpParameters.RTCP == nil {
			rtpParameters.RTCP = &RtcpParameters{}
		}

		cname := uuid.NewString()[0:8]
		rtpParameters.RTCP.CNAME = &cname
	}

	routerRtpCapabilities := t.getRouterRtpCapabilities()
	rtpMapping, err := GetProducerRtpParametersMapping(&rtpParameters, &routerRtpCapabilities)
	if err != nil {
		return nil, err
	}
	consumableRtpParameters := GetConsumableRtpParameters(
		string(options.Kind),
		rtpParameters, routerRtpCapabilities,
		*rtpMapping,
	)
	if id == "" {
		id = uuid.NewString()
	}
	var enableMediasoupPacketIdHeaderExtension bool
	if options.EnableMediasoupPacketIdHeaderExtension != nil {
		enableMediasoupPacketIdHeaderExtension = *options.EnableMediasoupPacketIdHeaderExtension
	}

	req := &rtc.TransportProduceRequestT{
		ProducerId:                             id,
		Kind:                                   rtptypes.EnumValuesMediaKind[strings.ToUpper(string(options.Kind))],
		RtpParameters:                          ToFbsRtpParameters(&rtpParameters),
		RtpMapping:                             SerializeRtpMapping(rtpMapping),
		KeyFrameRequestDelay:                   keyFrameRequestDelay,
		Paused:                                 paused,
		EnableMediasoupPacketIdHeaderExtension: enableMediasoupPacketIdHeaderExtension,
	}
	resp, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportProduce,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyTransportProduce,
			Value: req,
		},
		t.transportId)
	if err != nil {
		return nil, err
	}
	resp2, err := bodyAs[rtc.TransportProduceResponseT](resp)
	if err != nil {
		return nil, err
	}
	p := NewProducer(
		ProducerInternal{
			TransportInternal: t.TransportInternal,
			producerId:        id,
		},
		&ProducerData{
			kind:                    options.Kind,
			typ:                     ProducerType(strings.ToLower(resp2.Type.String())),
			rtpParameters:           rtpParameters,
			consumableRtpParameters: *consumableRtpParameters,
		},
		t.channel,
		ProducerAppData(options.AppData),
		paused)
	t.addProducer(p)
	p.On("@close", func(arg ProducerEvents) {
		t.removeProducer(p.ID())
		t.EmitEvent("@producerclose", TransportEvents{Producerclose: events.NewEvent1(p)})
	})
	t.EmitEvent("@newproducer", TransportEvents{Newproducer: events.NewEvent1(p)})
	t.EmitObserverEvent("newproducer", TransportObserverEvents{Newproducer: events.NewEvent1(p)})
	return p, nil
}

// Create a Consumer
func (t *transportImpl) Consume(options *ConsumerOptions) (Consumer, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}
	if options.ProducerID == "" {
		return nil, errors.New("empty produceId")
	}
	// if options.MID == nil || *options.MID == "" {
	// 	return nil, errors.New("empty mid")
	// }
	clonedRtpCapabilities := options.RTPCapabilities
	err := ValidateRtpCapabilities(&clonedRtpCapabilities)
	if err != nil {
		return nil, err
	}

	producer := t.getProducerById(options.ProducerID)
	if producer == nil {
		return nil, fmt.Errorf("no producer with id:%s ", options.ProducerID)
	}
	var enableRtx, ignoreDtx bool
	if options.EnableRtx != nil {
		enableRtx = *options.EnableRtx
	} else {
		enableRtx = producer.Kind() == "video"
	}
	if options.IgnoreDtx != nil {
		ignoreDtx = *options.IgnoreDtx
	}

	var paused, pipe bool
	if options.Paused != nil {
		paused = *options.Paused
	}
	if options.Pipe != nil {
		pipe = *options.Pipe
	}
	// A pipe Consumer only gets a MID if given.
	enableMid := !pipe || (options.MID != nil && *options.MID != "")

	rtpParameters, err := GetConsumerRtpParameters(
		producer.ConsumableRTPParameters(),
		options.RTPCapabilities,
		pipe,
		enableMid,
		enableRtx,
		t.enableBwe,
	)
	if err != nil {
		return nil, err
	}

	if options.MID != nil && *options.MID != "" {
		rtpParameters.MID = options.MID
	} else if enableMid {
		nextMid := t.nextMidForConsumers.Add(1)
		rtpParameters.MID = new(strconv.FormatUint(uint64(nextMid-1), 10))

		// We use up to 8 bytes for MID (string).
		if nextMid == 100000000 {
			slog.Error(
				"consume() | reaching max MID value",
				"nextMidForConsumers", nextMid,
			)

			t.nextMidForConsumers.Store(0)
		}
	}
	var layer *rtc.ConsumerLayersT
	if options.PreferredLayers != nil {
		layer = &rtc.ConsumerLayersT{
			SpatialLayer:  options.PreferredLayers.SpatialLayer,
			TemporalLayer: options.PreferredLayers.TemporalLayer,
		}
	}
	var typ rtptypes.RtpParametersType
	var ctyp ConsumerType
	if t.typ == "pipe" {
		typ = rtptypes.RtpParametersTypePIPE
		ctyp = PipeConsumerType
	} else {
		switch producer.Type() {
		case SimpleProducerType:
			typ = rtptypes.RtpParametersTypeSIMPLE
			ctyp = SimpleConsumerType
		case SvcProducerType:
			typ = rtptypes.RtpParametersTypeSVC
			ctyp = SvcConsumerType
		case SimulcastProducerType:
			typ = rtptypes.RtpParametersTypeSIMULCAST
			ctyp = SimulcastConsumerType
		}
	}
	consumerId := uuid.NewString()
	req := &rtc.TransportConsumeRequestT{
		ConsumerId:             consumerId,
		ProducerId:             options.ProducerID,
		Kind:                   rtptypes.EnumValuesMediaKind[strings.ToUpper(string(producer.Kind()))],
		RtpParameters:          ToFbsRtpParameters(rtpParameters),
		Type:                   typ,
		ConsumableRtpEncodings: ToFBSRtpEncodingParameters(producer.ConsumableRTPParameters().Encodings),
		Paused:                 paused,
		PreferredLayers:        layer,
		IgnoreDtx:              ignoreDtx,
	}
	resp, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportConsume,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportConsume, Value: req},
		t.transportId,
	)
	if err != nil {
		return nil, err
	}

	resp2, err := bodyAs[rtc.TransportConsumeResponseT](resp)
	if err != nil {
		return nil, err
	}
	var cscore *ConsumerScore
	var clayers *ConsumerLayers
	if resp2.Score != nil {
		cscore = &ConsumerScore{
			Score:          resp2.Score.Score,
			ProducerScore:  resp2.Score.ProducerScore,
			ProducerScores: resp2.Score.ProducerScores,
		}
	}
	if resp2.PreferredLayers != nil {
		clayers = &ConsumerLayers{
			SpatialLayer:  resp2.PreferredLayers.SpatialLayer,
			TemporalLayer: resp2.PreferredLayers.TemporalLayer,
		}
	}
	c := NewConsumer(
		ConsumerInternal{TransportInternal: t.TransportInternal, consumerId: consumerId},
		&ConsumerData{
			producerId:    options.ProducerID,
			kind:          producer.Kind(),
			rtpParameters: *rtpParameters,
			typ:           ctyp,
		},
		t.channel,
		ConsumerAppData(options.AppData),
		resp2.Paused,
		resp2.ProducerPaused,
		cscore,
		clayers,
	)
	t.addConsumer(c)
	c.On("@close", func(arg ConsumerEvents) { t.removeConsumer(consumerId) })
	c.On("@producerclose", func(arg ConsumerEvents) { t.removeConsumer(consumerId) })
	t.EmitObserverEvent("newconsumer", TransportObserverEvents{Newconsumer: events.NewEvent1(c)})
	return c, nil
}

// Create a DataProducer
func (t *transportImpl) ProduceData(options *DataProducerOptions) (DataProducer, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

	var id string
	if options.ID != nil {
		id = *options.ID
	}

	// If an id is given, it must not collide with an existing DataProducer.
	if id != "" && t.hasDataProducer(id) {
		return nil, fmt.Errorf("a DataProducer with same id \"%s\" already exists", id)
	}

	if id == "" {
		id = uuid.NewString()
	}

	var tye dptypes.Type

	// Clone given SCTP stream parameters to not modify input data.
	var clonedSctpStreamParameters *SctpStreamParameters
	if options.SCTPStreamParameters != nil {
		cloned := *options.SCTPStreamParameters
		clonedSctpStreamParameters = &cloned
	}

	req := &rtc.TransportProduceDataRequestT{
		DataProducerId: id,
	}

	// If this is not a DirectTransport, sctpStreamParameters are required.
	if t.typ != "direct" {
		tye = dptypes.TypeSCTP

		if clonedSctpStreamParameters == nil {
			return nil, errors.New("missing sctpStreamParameters")
		}

		// This may throw.
		if err := ValidateSctpStreamParameters(clonedSctpStreamParameters); err != nil {
			return nil, err
		}

		req.Type = tye
		req.SctpStreamParameters = &sctptypes.SctpStreamParametersT{
			StreamId:          clonedSctpStreamParameters.StreamID,
			Ordered:           clonedSctpStreamParameters.Ordered,
			MaxPacketLifeTime: clonedSctpStreamParameters.MaxPacketLifeTime,
			MaxRetransmits:    clonedSctpStreamParameters.MaxRetransmits,
		}
	} else {
		// If this is a DirectTransport, sctpStreamParameters must not be given.
		tye = dptypes.TypeDIRECT

		if options.SCTPStreamParameters != nil {
			slog.Warn(
				"produceData() | sctpStreamParameters are ignored when producing data on a DirectTransport",
			)

			clonedSctpStreamParameters = nil
		}

		req.Type = tye
	}

	if options.Label != nil {
		req.Label = *options.Label
	}
	if options.Protocol != nil {
		req.Protocol = *options.Protocol
	}
	if options.Paused != nil {
		req.Paused = *options.Paused
	}
	resp, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportProduceData,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportProduceData, Value: req},
		t.transportId,
	)
	if err != nil {
		return nil, err
	}

	resp2, err := bodyAs[rtc.DataProducerDumpT](resp)
	if err != nil {
		return nil, err
	}

	// Use the values returned by the worker, as the Node.js implementation does
	// with parseDataProducerDumpResponse().
	var dumpSctpStreamParameters *SctpStreamParameters
	if resp2.SctpStreamParameters != nil {
		dumpSctpStreamParameters = &SctpStreamParameters{
			StreamID:          resp2.SctpStreamParameters.StreamId,
			Ordered:           resp2.SctpStreamParameters.Ordered,
			MaxPacketLifeTime: resp2.SctpStreamParameters.MaxPacketLifeTime,
			MaxRetransmits:    resp2.SctpStreamParameters.MaxRetransmits,
		}
	}

	p := NewDataProducer(
		DataProducerInternal{TransportInternal: t.TransportInternal, dataProducerId: id},
		&DataProducerData{
			typ:                  DataProducerType(strings.ToLower(resp2.Type.String())),
			sctpStreamParameters: dumpSctpStreamParameters,
			lable:                resp2.Label,
			protocol:             resp2.Protocol,
		},
		t.channel,
		resp2.Paused,
		AppData(options.AppData),
	)
	t.addDataProducer(p)
	p.On("@close", func(arg DataProducerEvents) {
		t.removeDataProducer(id)
		t.EmitEvent("@dataproducerclose", TransportEvents{Dataproducerclose: events.NewEvent1(p)})
	})
	t.EmitEvent("@newdataproducer", TransportEvents{Newdataproducer: events.NewEvent1(p)})
	t.EmitObserverEvent(
		"newdataproducer",
		TransportObserverEvents{Newdataproducer: events.NewEvent1(p)},
	)
	return p, err
}

// Create a DataConsumer
func (t *transportImpl) ConsumeData(options *DataConsumerOptions) (DataConsumer, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

	if options.DataProducerID == "" {
		return nil, errors.New("empty dataProducerId")
	}
	dataProducer := t.getDataProducerById(options.DataProducerID)
	if dataProducer == nil {
		return nil, fmt.Errorf("can not find dataProducer id:%s", options.DataProducerID)
	}
	var tye dctypes.Type
	var sctpStreamParameters *SctpStreamParameters
	var sctpStreamId uint16
	var sctpStreamIdAllocated bool

	// If this is a DirectTransport, sctpStreamParameters must not be used.
	if t.typ == "direct" {
		tye = dctypes.TypeDIRECT
	} else {
		// If this is not a DirectTransport, use sctpStreamParameters from the
		// DataProducer (if type 'sctp') unless they are given in method
		// parameters. If the DataProducer is type 'sctp' and no
		// sctpStreamParameters are given, generate proper ones.
		tye = dctypes.TypeSCTP

		// This may fail.
		var err error
		sctpStreamId, err = t.sctpStreamIds.allocate()
		if err != nil {
			return nil, err
		}
		sctpStreamIdAllocated = true

		if sctpStreamParams := dataProducer.SCTPStreamParameters(); sctpStreamParams != nil {
			// Clone them, as Node.js does with utils.clone(), so the
			// DataProducer own parameters are not modified.
			cloned := *sctpStreamParams
			sctpStreamParameters = &cloned
		} else {
			sctpStreamParameters = &SctpStreamParameters{Ordered: new(true)}
		}

		sctpStreamParameters.StreamID = sctpStreamId

		if options.Ordered != nil {
			sctpStreamParameters.Ordered = options.Ordered

			if *options.Ordered {
				sctpStreamParameters.MaxPacketLifeTime = nil
				sctpStreamParameters.MaxRetransmits = nil
			}
		}

		ordered := sctpStreamParameters.Ordered != nil && *sctpStreamParameters.Ordered
		if !ordered &&
			(options.MaxPacketLifeTime != nil || options.MaxRetransmits != nil) {
			sctpStreamParameters.Ordered = new(false)
			sctpStreamParameters.MaxPacketLifeTime = options.MaxPacketLifeTime
			sctpStreamParameters.MaxRetransmits = options.MaxRetransmits
		}
	}

	var fbsSctpStreamParameters *sctptypes.SctpStreamParametersT
	if sctpStreamParameters != nil {
		fbsSctpStreamParameters = &sctptypes.SctpStreamParametersT{
			StreamId:          sctpStreamParameters.StreamID,
			Ordered:           sctpStreamParameters.Ordered,
			MaxPacketLifeTime: sctpStreamParameters.MaxPacketLifeTime,
			MaxRetransmits:    sctpStreamParameters.MaxRetransmits,
		}
	}

	cid := uuid.NewString()
	lable := dataProducer.Label()
	protocol := dataProducer.Protocol()
	var paused bool
	if options.Paused != nil {
		paused = *options.Paused
	}
	req := &rtc.TransportConsumeDataRequestT{
		DataConsumerId:       cid,
		DataProducerId:       options.DataProducerID,
		Type:                 tye,
		SctpStreamParameters: fbsSctpStreamParameters,
		Label:                lable,
		Protocol:             protocol,
		Paused:               paused,
		Subchannels:          options.Subchannels,
	}
	resp, err := t.channel.Request(
		rtc.ChannelRequestBodyTransportConsumeData,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyTransportConsumeData, Value: req},
		t.transportId,
	)
	if err != nil {
		// No DataConsumer will use the allocated SCTP stream id, so release it.
		if sctpStreamIdAllocated {
			t.sctpStreamIds.release(sctpStreamId)
		}

		return nil, err
	}

	resp2, err := bodyAs[rtc.DataConsumerDumpT](resp)
	if err != nil {
		return nil, err
	}
	var resp2SctpStreamParameters *SctpStreamParameters
	if resp2.SctpStreamParameters != nil {
		resp2SctpStreamParameters = &SctpStreamParameters{
			StreamID:          resp2.SctpStreamParameters.StreamId,
			Ordered:           resp2.SctpStreamParameters.Ordered,
			MaxPacketLifeTime: resp2.SctpStreamParameters.MaxPacketLifeTime,
			MaxRetransmits:    resp2.SctpStreamParameters.MaxRetransmits,
		}
	}
	c := NewDataComsumer(
		DataConsumerInternal{TransportInternal: t.TransportInternal, dataConsumerId: cid},
		&DataConsumerData{
			dataProducerId:             resp2.DataProducerId,
			typ:                        DataConsumerType(strings.ToLower(resp2.Type.String())),
			sctpStreamParameters:       resp2SctpStreamParameters,
			lable:                      resp2.Label,
			protocol:                   resp2.Protocol,
			bufferedAmountLowThreshold: resp2.BufferedAmountLowThreshold,
		},
		t.channel,
		resp2.Paused,
		resp2.DataProducerPaused,
		resp2.Subchannels,
		options.AppData,
	)
	t.addDataConsumer(c)
	c.On("@close", func(arg DataConsumerEvents) {
		t.removeDataConsumer(cid)

		if sctpStreamIdAllocated {
			t.sctpStreamIds.release(sctpStreamId)
		}
	})
	c.On("@dataproducerclose", func(arg DataConsumerEvents) {
		t.removeDataConsumer(cid)

		if sctpStreamIdAllocated {
			t.sctpStreamIds.release(sctpStreamId)
		}
	})
	t.EmitObserverEvent(
		"newdataconsumer",
		TransportObserverEvents{Newdataconsumer: events.NewEvent1(c)},
	)
	return c, err
}

// HandleSctpNegotiatedCapabilities stores the SCTP negotiated capabilities
// notified by the worker, so the max number of outbound SCTP streams is known
// when allocating stream ids. It mirrors the Node.js
// handleSctpNegotiatedCapabilities() method of the Transport class.
func (t *transportImpl) HandleSctpNegotiatedCapabilities(
	sctpNegotiatedCapabilities SctpNegotiatedCapabilities,
) {
	t.sctpStreamIds.setNegotiatedMaxOutboundStreams(
		sctpNegotiatedCapabilities.NegotiatedMaxOutboundStreams,
	)
}

// Enable 'trace' event
func (t *transportImpl) EnableTraceEvent(types []TransportTraceEventType) (_ error) {
	var traces []transporttypes.TraceEventType
	for _, v := range types {
		traces = append(traces, transporttypes.EnumValuesTraceEventType[strings.ToUpper(string(v))])
	}
	_, err := t.channel.Request(rtc.ChannelRequestBodyTransportEnableTraceEvent, &rtc.ChannelRequestBodyT{
		Type: rtc.ChannelRequestBodyTransportEnableTraceEvent,
		Value: &rtc.TransportEnableTraceEventRequestT{
			Events: traces,
		},
	}, t.transportId)
	return err
}
