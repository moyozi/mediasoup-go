package mediasoupgo

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"

	fbsactivespeakerobserver "mediasoupgo/internal/FBS/ActiveSpeakerObserver"
	fbsaudiolevelobserver "mediasoupgo/internal/FBS/AudioLevelObserver"
	fbsdirecttransport "mediasoupgo/internal/FBS/DirectTransport"
	fbspipetransport "mediasoupgo/internal/FBS/PipeTransport"
	fbsplaintransport "mediasoupgo/internal/FBS/PlainTransport"
	"mediasoupgo/internal/FBS/Request"
	sctpassociation "mediasoupgo/internal/FBS/SctpAssociation"

	router "mediasoupgo/internal/FBS/Router"
	fbssrtpparameters "mediasoupgo/internal/FBS/SrtpParameters"
	transport "mediasoupgo/internal/FBS/Transport"
	webrtctransport "mediasoupgo/internal/FBS/WebRtcTransport"
	worker "mediasoupgo/internal/FBS/Worker"
	"mediasoupgo/internal/events"
	"mediasoupgo/internal/smap"

	"github.com/google/uuid"
)

var _ Router = &routerImpl{}

type RouterInternal struct {
	routerId string
}

func (r RouterInternal) RouterId() string {
	return r.routerId
}

type routerImpl struct {
	RouterInternal
	rtpCapabilities *RtpCapabilities
	channel         *Channel
	closed          atomic.Bool
	appData         RouterAppData
	transports      *smap.Map[string, Transport]
	producers       *smap.Map[string, Producer]
	rtpObservers    *smap.Map[string, RtpObserver]
	dataProudcers   *smap.Map[string, DataProducer]
	// TODO
	mapRouterPairPipeTransportPairPromise *smap.Map[string, PipeTransportPair]
	observer                              RouterObserver
	events.EventEmmiter[RouterEvents]
}

func NewRouter(
	id string,
	rtpCaps *RtpCapabilities,
	channel *Channel,
	appData RouterAppData,
) (Router, error) {
	r := &routerImpl{
		RouterInternal:                        RouterInternal{routerId: id},
		rtpCapabilities:                       rtpCaps,
		channel:                               channel,
		closed:                                atomic.Bool{},
		appData:                               appData,
		transports:                            smap.New[string, Transport](),
		producers:                             smap.New[string, Producer](),
		rtpObservers:                          smap.New[string, RtpObserver](),
		dataProudcers:                         smap.New[string, DataProducer](),
		mapRouterPairPipeTransportPairPromise: smap.New[string, PipeTransportPair](),
		observer:                              events.New[RouterObserverEvents](),
		EventEmmiter:                          events.New[RouterEvents](),
	}
	r.handListenError()
	return r, nil
}

func (r *routerImpl) Id() string {
	return r.routerId
}

func (r *routerImpl) Closed() bool {
	return r.closed.Load()
}

func (r *routerImpl) RtpCapabilities() *RtpCapabilities {
	return r.rtpCapabilities
}

func (r *routerImpl) AppData() RouterAppData {
	return r.appData
}

func (r *routerImpl) SetAppData(appData RouterAppData) {
	r.appData = appData
}

func (r *routerImpl) Observer() RouterObserver {
	return r.observer
}

func (r *routerImpl) Close() {
	if r.closed.Load() {
		return
	}
	r.closed.Store(true)

	r.channel.Request(Request.MethodWORKER_CLOSE_ROUTER, &Request.BodyT{
		Type:  Request.BodyWorker_CloseRouterRequest,
		Value: &worker.CloseRouterRequestT{RouterId: r.routerId},
	}, r.routerId)

	r.transports.Range(func(key string, value Transport) bool {
		value.RouterClosed()
		return true
	})
	r.transports = smap.New[string, Transport]()
	r.producers = smap.New[string, Producer]()
	r.dataProudcers = smap.New[string, DataProducer]()
	r.rtpObservers.Range(func(key string, value RtpObserver) bool {
		value.RouterClosed()
		return true
	})
	r.rtpObservers = smap.New[string, RtpObserver]()
	r.Emit("@close", RouterEvents{AtClose: struct{}{}})
	r.observer.Emit("close", RouterObserverEvents{Close: struct{}{}})
}

func (r *routerImpl) WorkerClosed() {
	if r.closed.Load() {
		return
	}
	r.closed.Store(true)

	r.transports.Range(func(key string, value Transport) bool {
		value.RouterClosed()
		return true
	})
	r.transports = smap.New[string, Transport]()
	r.producers = smap.New[string, Producer]()
	r.dataProudcers = smap.New[string, DataProducer]()
	r.rtpObservers.Range(func(key string, value RtpObserver) bool {
		value.RouterClosed()
		return true
	})
	r.rtpObservers = smap.New[string, RtpObserver]()
	r.Emit("workerclose", RouterEvents{WorkerClose: struct{}{}})
	r.observer.Emit("close", RouterObserverEvents{Close: struct{}{}})
}

func (r *routerImpl) Dump(ctx context.Context) (*RouterDump, error) {
	resp, err := r.channel.Request(Request.MethodROUTER_DUMP, nil, r.Id())
	if err != nil {
		return nil, err
	}

	data := resp.Body.Value.(*router.DumpResponseT)

	return parseRouterDumpResponse(data), nil
}

// parseRouterDumpResponse mirrors parseRouterDumpResponse() of the Node.js
// Router module.
func parseRouterDumpResponse(data *router.DumpResponseT) *RouterDump {
	dump := &RouterDump{
		ID:             data.Id,
		TransportIDs:   data.TransportIds,
		RTPObserverIDs: data.RtpObserverIds,
	}

	for _, kv := range data.MapProducerIdConsumerIds {
		if kv == nil {
			continue
		}

		dump.MapProducerIDConsumerIDs = append(
			dump.MapProducerIDConsumerIDs,
			struct {
				Key    string
				Values []string
			}{Key: kv.Key, Values: kv.Values},
		)
	}

	for _, kv := range data.MapConsumerIdProducerId {
		if kv == nil {
			continue
		}

		dump.MapConsumerIDProducerID = append(
			dump.MapConsumerIDProducerID,
			struct {
				Key   string
				Value string
			}{Key: kv.Key, Value: kv.Value},
		)
	}

	for _, kv := range data.MapProducerIdObserverIds {
		if kv == nil {
			continue
		}

		dump.MapProducerIDObserverIDs = append(
			dump.MapProducerIDObserverIDs,
			struct {
				Key    string
				Values []string
			}{Key: kv.Key, Values: kv.Values},
		)
	}

	for _, kv := range data.MapDataProducerIdDataConsumerIds {
		if kv == nil {
			continue
		}

		dump.MapDataProducerIDDataConsumerIDs = append(
			dump.MapDataProducerIDDataConsumerIDs,
			struct {
				Key    string
				Values []string
			}{Key: kv.Key, Values: kv.Values},
		)
	}

	for _, kv := range data.MapDataConsumerIdDataProducerId {
		if kv == nil {
			continue
		}

		dump.MapDataConsumerIDDataProducerID = append(
			dump.MapDataConsumerIDDataProducerID,
			struct {
				Key   string
				Value string
			}{Key: kv.Key, Value: kv.Value},
		)
	}

	return dump
}

func (r *routerImpl) CreateWebRtcTransport(
	options *WebRtcTransportOptions,
) (WebRtcTransport, error) {
	if options.WebRtcTransportListen == nil {
		return nil, errors.New("miss listren")
	}
	if options.WebRtcTransportListen.WebRtcServer == nil &&
		len(options.WebRtcTransportListen.ListenInfos) == 0 {
		return nil, errors.New("empty WebRtcTransportListen")
	}
	if options.WebRtcTransportListen.WebRtcServer != nil &&
		len(options.WebRtcTransportListen.ListenInfos) > 0 {
		return nil, errors.New("just choose one type ")
	}
	preferUdp := false
	if options.PreferUdp != nil {
		preferUdp = *options.EnableUdp
	}
	preferTcp := false
	if options.PreferTcp != nil {
		preferTcp = *options.PreferTcp
	}
	initialavailableoutgoingbitrate := uint64(600000)
	if options.InitialAvailableOutgoingBitrate != nil {
		initialavailableoutgoingbitrate = *options.InitialAvailableOutgoingBitrate
	}
	enableBwe := true
	if options.EnableBwe != nil {
		enableBwe = *options.EnableBwe
	}
	enableSctp := false
	if options.EnableSctp != nil {
		enableSctp = *options.EnableSctp
	}
	iceConsentTimeout := 30
	if options.IceConsentTimeout != nil {
		iceConsentTimeout = *options.IceConsentTimeout
	}
	enableUdp := true
	enableTcp := true
	if options.EnableUdp != nil {
		enableUdp = *options.EnableUdp
	}
	if options.EnableTcp != nil {
		enableTcp = *options.EnableTcp
	}
	transportId := uuid.NewString()
	req := &router.CreateWebRtcTransportRequestT{
		TransportId: transportId,
	}

	baseOptions := buildFbsTransportOptions(false, &transport.OptionsT{
		EnableBwe:                       enableBwe,
		InitialAvailableOutgoingBitrate: &initialavailableoutgoingbitrate,
		MaxIncomingBitrate:              options.MaxIncomingBitrate,
		MaxOutgoingBitrate:              options.MaxOutgoingBitrate,
		MinOutgoingBitrate:              options.MinOutgoingBitrate,
	}, &baseSctpOptions{
		enableSctp:                                  &enableSctp,
		maxSendMessageSize:                          options.MaxSendMessageSize,
		maxReceiveMessageSize:                       options.MaxReceiveMessageSize,
		sctpSendBufferSize:                          options.SctpSendBufferSize,
		sctpPerStreamSendQueueLimit:                 options.SctpPerStreamSendQueueLimit,
		sctpMaxReceiverWindowBufferSize:             options.SctpMaxReceiverWindowBufferSize,
		sctpDefaultStreamBufferedAmountLowThreshold: options.SctpDefaultStreamBufferedAmountLowThreshold,
		sctpZeroChecksum:                            options.SctpZeroChecksum,
		defaultSctpZeroChecksum:                     SctpOverDtlsZeroChecksum,
		isDataChannel:                               true,
	})

	req.Options = &webrtctransport.WebRtcTransportOptionsT{
		Base:              baseOptions,
		EnableUdp:         enableUdp,
		EnableTcp:         enableTcp,
		PreferUdp:         preferUdp,
		PreferTcp:         preferTcp,
		IceConsentTimeout: byte(iceConsentTimeout),
	}
	if options.WebRtcTransportListen.WebRtcServer != nil {
		req.Options.Listen = &webrtctransport.ListenT{
			Type: webrtctransport.ListenListenServer,
			Value: &webrtctransport.ListenServerT{
				WebRtcServerId: options.WebRtcTransportListen.WebRtcServer.Id(),
			},
		}
	}
	if len(options.WebRtcTransportListen.ListenInfos) > 0 {
		list := options.WebRtcTransportListen
		linstens := &webrtctransport.ListenIndividualT{}
		for _, v := range list.ListenInfos {
			info := ToFbsListenInfo(&v)
			linstens.ListenInfos = append(linstens.ListenInfos, info)
		}
		req.Options.Listen = &webrtctransport.ListenT{
			Type:  webrtctransport.ListenListenIndividual,
			Value: linstens,
		}
	}

	// Mirror mediasoup's Router.createWebRtcTransport(): the WITH_SERVER
	// method must only be used when a WebRtcServer was given. Sending it with
	// a ListenIndividual payload makes the worker read the listen union as a
	// ListenServer and crash on the missing webRtcServerId.
	method := Request.MethodROUTER_CREATE_WEBRTCTRANSPORT
	if options.WebRtcTransportListen.WebRtcServer != nil {
		method = Request.MethodROUTER_CREATE_WEBRTCTRANSPORT_WITH_SERVER
	}

	resp, err := r.channel.Request(
		method,
		&Request.BodyT{
			Type:  Request.BodyRouter_CreateWebRtcTransportRequest,
			Value: req,
		},
		r.routerId)
	if err != nil {
		return nil, err
	}
	resp2 := resp.Body.Value.(*webrtctransport.DumpResponseT)
	data := ToWebRtcTransportData(resp2)

	p := NewWebRtcTransport(
		data,
		TransportInternal{
			RouterInternal: RouterInternal{routerId: r.routerId},
			transportId:    transportId,
		},
		r.channel,
		TransportAppData(r.appData),
		func() RtpCapabilities {
			return *r.rtpCapabilities
		}, func(s string) Producer {
			p, _ := r.producers.Get(s)
			return p
		}, func(s string) DataProducer {
			dp, _ := r.dataProudcers.Get(s)
			return dp
		},
		enableBwe,
	)
	id := transportId
	r.transports.Set(id, p)
	p.On("@close", func(arg WebRtcTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@listenserverclose", func(arg WebRtcTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@newproducer", func(arg WebRtcTransportEvents) {
		r.producers.Set(arg.Newproducer.Arg1.ID(), arg.Newproducer.Arg1)
	})
	p.On("@producerclose", func(arg WebRtcTransportEvents) {
		r.producers.Delete(arg.Producerclose.Arg1.ID())
	})
	p.On("@newdataproducer", func(arg WebRtcTransportEvents) {
		r.dataProudcers.Set(arg.Newdataproducer.Arg1.ID(), arg.Newdataproducer.Arg1)
	})
	p.On("@dataproducerclose", func(arg WebRtcTransportEvents) {
		r.dataProudcers.Delete(arg.Dataproducerclose.Arg1.ID())
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	if options.WebRtcTransportListen != nil && options.WebRtcTransportListen.WebRtcServer != nil {
		options.WebRtcTransportListen.WebRtcServer.HandleWebRtcTransport(p)
	}
	return p, nil
}

func ToWebRtcTransportData(resp2 *webrtctransport.DumpResponseT) *WebRtcTransportData {
	data := &WebRtcTransportData{
		// A WebRtcTransport is always the controlled side, like upstream
		// parseWebRtcTransportDumpResponse() which hardcodes 'controlled'.
		iceRole:        ControlledIceRole,
		iceState:       IceState(strings.ToLower(resp2.IceState.String())),
		dtlsState:      DtlsState(strings.ToLower(resp2.DtlsState.String())),
		dtlsRemoteCert: nil,
	}

	if resp2.Base != nil && resp2.Base.SctpState != nil {
		data.sctpState = SctpState(
			strings.ToLower(sctpassociation.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	if resp2.Base != nil && resp2.Base.SctpParameters != nil {
		data.sctpParameters = &SctpParameters{
			Port:                        resp2.Base.SctpParameters.Port,
			MaxSendMessageSize:          resp2.Base.SctpParameters.MaxSendMessageSize,
			MaxReceiveMessageSize:       resp2.Base.SctpParameters.MaxReceiveMessageSize,
			SendBufferSize:              resp2.Base.SctpParameters.SendBufferSize,
			PerStreamSendQueueLimit:     resp2.Base.SctpParameters.PerStreamSendQueueLimit,
			MaxReceiverWindowBufferSize: resp2.Base.SctpParameters.MaxReceiverWindowBufferSize,
			IsDataChannel:               resp2.Base.SctpParameters.IsDataChannel,
		}
	}
	if resp2.IceParameters != nil {
		data.iceParameters = IceParameters{
			UsernameFragment: resp2.IceParameters.UsernameFragment,
			Password:         resp2.IceParameters.Password,
			IceLite:          &resp2.IceParameters.IceLite,
		}
	}
	if resp2.IceSelectedTuple != nil {
		data.iceSelectedTuple = &TransportTuple{
			LocalIP:      resp2.IceSelectedTuple.LocalAddress,
			LocalAddress: resp2.IceSelectedTuple.LocalAddress,
			LocalPort:    resp2.IceSelectedTuple.LocalPort,
			RemoteIP:     &resp2.IceSelectedTuple.RemoteIp,
			RemotePort:   &resp2.IceSelectedTuple.RemotePort,
			Protocol: TransportProtocol(
				strings.ToLower(resp2.IceSelectedTuple.Protocol.String()),
			),
		}
	}
	if len(resp2.IceCandidates) > 0 {
		var iceCandidates []*IceCandidate
		for _, v := range resp2.IceCandidates {
			item := &IceCandidate{
				Foundation: v.Foundation,
				Priority:   v.Priority,
				IP:         v.Address,
				Address:    v.Address,
				Protocol:   TransportProtocol(strings.ToLower(v.Protocol.String())),
				Port:       v.Port,
				Type:       IceCandidateType(strings.ToLower(v.Type.String())),
			}
			if v.TcpType != nil {
				item.TCPType = new(IceCandidateTcpType(strings.ToLower(v.TcpType.String())))
			}
			iceCandidates = append(iceCandidates, item)
		}
		data.iceCandidates = iceCandidates
	}
	if resp2.DtlsParameters != nil {
		data.dtlsParameters.Role = new(
			DtlsRole(strings.ToLower(resp2.DtlsParameters.Role.String())),
		)
		var figers []DtlsFingerprint
		for _, v := range resp2.DtlsParameters.Fingerprints {
			figers = append(figers, ToDtlsFingerprint(v))
		}
		data.dtlsParameters.Fingerprints = figers
	}
	return data
}

func ToFbsListenInfo(listenInfo *TransportListenInfo) *transport.ListenInfoT {

	listeninfoT := &transport.ListenInfoT{
		Protocol:  transport.EnumValuesProtocol[strings.ToUpper(string(listenInfo.Protocol))],
		Ip:        listenInfo.IP,
		PortRange: &transport.PortRangeT{},
		Flags:     &transport.SocketFlagsT{},
	}

	// announcedAddress takes precedence over the deprecated announcedIp.
	if listenInfo.AnnouncedAddress != nil {
		listeninfoT.AnnouncedAddress = *listenInfo.AnnouncedAddress
	} else if listenInfo.AnnouncedIP != nil {
		listeninfoT.AnnouncedAddress = *listenInfo.AnnouncedIP
	}

	if listenInfo.ExposeInternalIP != nil {
		listeninfoT.ExposeInternalIp = *listenInfo.ExposeInternalIP
	}
	if listenInfo.Port != nil {
		listeninfoT.Port = *listenInfo.Port
	}
	if listenInfo.PortRange != nil {
		listeninfoT.PortRange = &transport.PortRangeT{
			Min: listenInfo.PortRange.Min,
			Max: listenInfo.PortRange.Max,
		}
	}
	if listenInfo.Flags != nil {
		listeninfoT.Flags = &transport.SocketFlagsT{
			Ipv6Only:     listenInfo.Flags.IPV6Only,
			UdpReusePort: listenInfo.Flags.UDPReusePort,
		}
	}
	if listenInfo.SendBufferSize != nil {
		listeninfoT.SendBufferSize = *listenInfo.SendBufferSize
	}
	if listenInfo.RecvBufferSize != nil {
		listeninfoT.RecvBufferSize = *listenInfo.RecvBufferSize
	}
	if listenInfo.TCPValidationTimeoutMs != nil {
		listeninfoT.TcpValidationTimeoutMs = *listenInfo.TCPValidationTimeoutMs
	}
	return listeninfoT
}
func (r *routerImpl) CreatePlainTransport(options *PlainTransportOptions) (PlainTransport, error) {
	listenInfo := options.ListenInfo
	listenIp := options.ListenIp

	port := options.Port
	if listenInfo == nil && listenIp == nil {
		return nil, errors.New(
			"missing listenInfo and listenIp (one of them is mandatory)",
		)
	}
	if listenInfo != nil && listenIp != nil {
		return nil, errors.New("only one of listenInfo and listenIp must be given")
	}
	if listenIp != nil {
		listenInfo = &TransportListenInfo{
			Protocol: "udp",
			IP:       *listenIp,
			Port:     port,
		}
	}
	listeninfoT := ToFbsListenInfo(listenInfo)
	var rtcpListenInfoT *transport.ListenInfoT
	if options.RTCPListenInfo != nil {
		rtcpListenInfoT = ToFbsListenInfo(options.RTCPListenInfo)
	}
	rtcpMux := true
	if options.RTCPMux != nil {
		rtcpMux = *options.RTCPMux
	}
	if rtcpMux == true {
		rtcpListenInfoT = nil
	}
	comedia := false
	if options.Comedia != nil {
		comedia = *options.Comedia
	}
	srtpcryptosuite := AESCM128HMACSHA180SrtpCryptoSuite
	if options.SRTPCryptoSuite != nil {
		srtpcryptosuite = *options.SRTPCryptoSuite
	}
	enableSctp := false
	if options.EnableSctp != nil {
		enableSctp = *options.EnableSctp
	}
	enableSrtp := false
	if options.EnableSrtp != nil {
		enableSrtp = *options.EnableSrtp
	}
	enableBwe := true
	if options.EnableBwe != nil {
		enableBwe = *options.EnableBwe
	}
	id := uuid.NewString()
	req := &router.CreatePlainTransportRequestT{
		TransportId: id,
		Options: &fbsplaintransport.PlainTransportOptionsT{
			Base: buildFbsTransportOptions(false, &transport.OptionsT{
				EnableBwe:          enableBwe,
				MaxIncomingBitrate: options.MaxIncomingBitrate,
				MaxOutgoingBitrate: options.MaxOutgoingBitrate,
				MinOutgoingBitrate: options.MinOutgoingBitrate,
			}, &baseSctpOptions{
				enableSctp:                                  &enableSctp,
				maxSendMessageSize:                          options.MaxSendMessageSize,
				maxReceiveMessageSize:                       options.MaxReceiveMessageSize,
				sctpSendBufferSize:                          options.SctpSendBufferSize,
				sctpPerStreamSendQueueLimit:                 options.SctpPerStreamSendQueueLimit,
				sctpMaxReceiverWindowBufferSize:             options.SctpMaxReceiverWindowBufferSize,
				sctpDefaultStreamBufferedAmountLowThreshold: options.SctpDefaultStreamBufferedAmountLowThreshold,
				sctpZeroChecksum:                            options.SctpZeroChecksum,
				defaultSctpZeroChecksum:                     NoneZeroChecksum,
				isDataChannel:                               false,
			}),
			ListenInfo:      listeninfoT,
			RtcpListenInfo:  rtcpListenInfoT,
			RtcpMux:         rtcpMux,
			Comedia:         comedia,
			EnableSrtp:      enableSrtp,
			SrtpCryptoSuite: new(fbssrtpparameters.EnumValuesSrtpCryptoSuite[string(srtpcryptosuite)]),
		},
	}
	resp, err := r.channel.Request(
		Request.MethodROUTER_CREATE_PLAINTRANSPORT,
		&Request.BodyT{Type: Request.BodyRouter_CreatePlainTransportRequest, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2 := resp.Body.Value.(*fbsplaintransport.DumpResponseT)
	var tuple *TransportTuple
	if resp2.Tuple != nil {
		tuple = &TransportTuple{
			LocalIP:      resp2.Tuple.LocalAddress,
			LocalAddress: resp2.Tuple.LocalAddress,
			LocalPort:    resp2.Tuple.LocalPort,
			RemoteIP:     &resp2.Tuple.RemoteIp,
			RemotePort:   &resp2.Tuple.RemotePort,
			Protocol: TransportProtocol(
				strings.ToLower(resp2.Tuple.Protocol.String()),
			),
		}
	}
	var rtcpTuple *TransportTuple

	if resp2.RtcpTuple != nil {
		rtcpTuple = &TransportTuple{
			LocalIP:      resp2.Tuple.LocalAddress,
			LocalAddress: resp2.Tuple.LocalAddress,
			LocalPort:    resp2.Tuple.LocalPort,
			RemoteIP:     &resp2.Tuple.RemoteIp,
			RemotePort:   &resp2.Tuple.RemotePort,
			Protocol: TransportProtocol(
				strings.ToLower(resp2.Tuple.Protocol.String()),
			),
		}
	}
	var sctpParameters *SctpParameters
	if resp2.Base != nil && resp2.Base.SctpParameters != nil {
		sctpParameters = &SctpParameters{
			Port:                        resp2.Base.SctpParameters.Port,
			MaxSendMessageSize:          resp2.Base.SctpParameters.MaxSendMessageSize,
			MaxReceiveMessageSize:       resp2.Base.SctpParameters.MaxReceiveMessageSize,
			SendBufferSize:              resp2.Base.SctpParameters.SendBufferSize,
			PerStreamSendQueueLimit:     resp2.Base.SctpParameters.PerStreamSendQueueLimit,
			MaxReceiverWindowBufferSize: resp2.Base.SctpParameters.MaxReceiverWindowBufferSize,
			IsDataChannel:               resp2.Base.SctpParameters.IsDataChannel,
		}
	}
	plainTransportData := &PlainTransportData{
		rtcpMux:        resp2.RtcpMux,
		comedia:        resp2.Comedia,
		rtcpTuple:      rtcpTuple,
		sctpParameters: sctpParameters,
		srtpParameters: toSrtpParameters(resp2.SrtpParameters),
	}

	if tuple != nil {
		plainTransportData.tuple = *tuple
	}

	if resp2.Base != nil && resp2.Base.SctpState != nil {
		plainTransportData.sctpState = SctpState(
			strings.ToLower(sctpassociation.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	p := NewPlainTransport(plainTransportData, TransportInternal{RouterInternal: r.RouterInternal, transportId: id}, r.channel, TransportAppData(r.appData),
		func() RtpCapabilities {
			return *r.rtpCapabilities
		}, func(s string) Producer {
			x, _ := r.producers.Get(s)
			return x
		}, func(s string) DataProducer {
			x, _ := r.dataProudcers.Get(s)
			return x
		},
		enableBwe,
	)
	r.transports.Set(id, p)
	p.On("@close", func(arg PlainTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@listenserverclose", func(arg PlainTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@newproducer", func(arg PlainTransportEvents) {
		r.producers.Set(arg.Newproducer.Arg1.ID(), arg.Newproducer.Arg1)
	})
	p.On("@producerclose", func(arg PlainTransportEvents) {
		r.producers.Delete(arg.Producerclose.Arg1.ID())
	})
	p.On("@newdataproducer", func(arg PlainTransportEvents) {
		r.dataProudcers.Set(arg.Newdataproducer.Arg1.ID(), arg.Newdataproducer.Arg1)
	})
	p.On("@dataproducerclose", func(arg PlainTransportEvents) {
		r.dataProudcers.Delete(arg.Dataproducerclose.Arg1.ID())
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	return p, nil
}

func (r *routerImpl) CreatePipeTransport(options *PipeTransportOptions) (PipeTransport, error) {
	listenInfo := options.ListenInfo
	listenIp := options.ListenIp

	port := options.Port
	if listenInfo == nil && listenIp == nil {
		return nil, errors.New(
			"missing listenInfo and listenIp (one of them is mandatory)",
		)
	}
	if listenInfo != nil && listenIp != nil {
		return nil, errors.New("only one of listenInfo and listenIp must be given")
	}
	if listenIp != nil {
		listenInfo = &TransportListenInfo{
			Protocol: "udp",
			IP:       *listenIp,
			Port:     port,
		}
	}

	listeninfoT := ToFbsListenInfo(listenInfo)
	enableSctp := false
	if options.EnableSctp != nil {
		enableSctp = *options.EnableSctp
	}
	enableRtx := false
	if options.EnableRtx != nil {
		enableRtx = *options.EnableRtx
	}
	enableSrtp := false
	if options.EnableSrtp != nil {
		enableSrtp = *options.EnableSrtp
	}
	transportId := uuid.NewString()
	req := &router.CreatePipeTransportRequestT{
		TransportId: transportId,
		Options: &fbspipetransport.PipeTransportOptionsT{
			Base: buildFbsTransportOptions(false, &transport.OptionsT{}, &baseSctpOptions{
				enableSctp:                                  &enableSctp,
				maxSendMessageSize:                          options.MaxSendMessageSize,
				maxReceiveMessageSize:                       options.MaxReceiveMessageSize,
				sctpSendBufferSize:                          options.SctpSendBufferSize,
				sctpPerStreamSendQueueLimit:                 options.SctpPerStreamSendQueueLimit,
				sctpMaxReceiverWindowBufferSize:             options.SctpMaxReceiverWindowBufferSize,
				sctpDefaultStreamBufferedAmountLowThreshold: options.SctpDefaultStreamBufferedAmountLowThreshold,
				sctpZeroChecksum:                            options.SctpZeroChecksum,
				defaultSctpZeroChecksum:                     NoneZeroChecksum,
				isDataChannel:                               false,
			}),
			ListenInfo: listeninfoT,
			EnableRtx:  enableRtx,
			EnableSrtp: enableSrtp,
		},
	}
	resp, err := r.channel.Request(
		Request.MethodROUTER_CREATE_PIPETRANSPORT,
		&Request.BodyT{Type: Request.BodyRouter_CreatePipeTransportRequest, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2 := resp.Body.Value.(*fbspipetransport.DumpResponseT)
	p := NewPipeTransport(
		ToPipeTransportData(resp2),
		TransportInternal{RouterInternal: r.RouterInternal, transportId: transportId}, r.channel, TransportAppData(r.appData),
		func() RtpCapabilities {
			return *r.rtpCapabilities
		}, func(s string) Producer {
			x, _ := r.producers.Get(s)
			return x
		}, func(s string) DataProducer {
			x, _ := r.dataProudcers.Get(s)
			return x
		},
	)

	r.transports.Set(transportId, p)
	p.On("@close", func(arg PipeTransportEvents) {
		r.transports.Delete(transportId)
	})
	p.On("@listenserverclose", func(arg PipeTransportEvents) {
		r.transports.Delete(transportId)
	})
	p.On("@newproducer", func(arg PipeTransportEvents) {
		r.producers.Set(arg.Newproducer.Arg1.ID(), arg.Newproducer.Arg1)
	})
	p.On("@producerclose", func(arg PipeTransportEvents) {
		r.producers.Delete(arg.Producerclose.Arg1.ID())
	})
	p.On("@newdataproducer", func(arg PipeTransportEvents) {
		r.dataProudcers.Set(arg.Newdataproducer.Arg1.ID(), arg.Newdataproducer.Arg1)
	})
	p.On("@dataproducerclose", func(arg PipeTransportEvents) {
		r.dataProudcers.Delete(arg.Dataproducerclose.Arg1.ID())
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	return p, nil
}
func ToPipeTransportData(resp2 *fbspipetransport.DumpResponseT) *PipeTransportData {
	data := &PipeTransportData{
		rtx:            resp2.Rtx,
		srtpParameters: toSrtpParameters(resp2.SrtpParameters),
	}

	if resp2.Base != nil && resp2.Base.SctpState != nil {
		data.sctpState = SctpState(
			strings.ToLower(sctpassociation.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	if resp2.Tuple != nil {
		data.tuple = TransportTuple{
			LocalIP:      resp2.Tuple.LocalAddress,
			LocalAddress: resp2.Tuple.LocalAddress,
			LocalPort:    resp2.Tuple.LocalPort,
			RemoteIP:     &resp2.Tuple.RemoteIp,
			RemotePort:   &resp2.Tuple.RemotePort,
			Protocol: TransportProtocol(
				strings.ToLower(resp2.Tuple.Protocol.String()),
			),
		}
	}
	if resp2.Base != nil && resp2.Base.SctpParameters != nil {
		data.sctpParameters = &SctpParameters{
			Port:                        resp2.Base.SctpParameters.Port,
			MaxSendMessageSize:          resp2.Base.SctpParameters.MaxSendMessageSize,
			MaxReceiveMessageSize:       resp2.Base.SctpParameters.MaxReceiveMessageSize,
			SendBufferSize:              resp2.Base.SctpParameters.SendBufferSize,
			PerStreamSendQueueLimit:     resp2.Base.SctpParameters.PerStreamSendQueueLimit,
			MaxReceiverWindowBufferSize: resp2.Base.SctpParameters.MaxReceiverWindowBufferSize,
			IsDataChannel:               resp2.Base.SctpParameters.IsDataChannel,
		}
	}
	return data
}
func (r *routerImpl) CreateDirectTransport(
	options *DirectTransportOptions,
) (DirectTransport, error) {
	id := uuid.NewString()

	maxSendMessageSize := uint32(defaultMaxSendMessageSize)
	if options.MaxSendMessageSize != nil {
		maxSendMessageSize = *options.MaxSendMessageSize
	}

	maxReceiveMessageSize := uint32(defaultMaxReceiveMessageSize)
	if options.MaxReceiveMessageSize != nil {
		maxReceiveMessageSize = *options.MaxReceiveMessageSize
	}

	req := &router.CreateDirectTransportRequestT{
		TransportId: id,
		Options: &fbsdirecttransport.DirectTransportOptionsT{
			Base: &transport.OptionsT{
				Direct:                true,
				MaxSendMessageSize:    maxSendMessageSize,
				MaxReceiveMessageSize: maxReceiveMessageSize,
			},
		},
	}
	resp, err := r.channel.Request(
		Request.MethodROUTER_CREATE_DIRECTTRANSPORT,
		&Request.BodyT{Type: Request.BodyRouter_CreateDirectTransportRequest, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2 := resp.Body.Value.(*fbsdirecttransport.DumpResponseT)
	var sctpParameters *SctpParameters
	if resp2.Base != nil && resp2.Base.SctpParameters != nil {
		sctpParameters = &SctpParameters{
			Port:                        resp2.Base.SctpParameters.Port,
			MaxSendMessageSize:          resp2.Base.SctpParameters.MaxSendMessageSize,
			MaxReceiveMessageSize:       resp2.Base.SctpParameters.MaxReceiveMessageSize,
			SendBufferSize:              resp2.Base.SctpParameters.SendBufferSize,
			PerStreamSendQueueLimit:     resp2.Base.SctpParameters.PerStreamSendQueueLimit,
			MaxReceiverWindowBufferSize: resp2.Base.SctpParameters.MaxReceiverWindowBufferSize,
			IsDataChannel:               resp2.Base.SctpParameters.IsDataChannel,
		}
	}
	p := NewDirectTransport(&DirectTransportData{
		sctpParameters: sctpParameters,
	}, TransportInternal{RouterInternal: r.RouterInternal, transportId: id}, r.channel, TransportAppData(r.appData),
		func() RtpCapabilities {
			return *r.rtpCapabilities
		}, func(s string) Producer {
			x, _ := r.producers.Get(s)
			return x
		}, func(s string) DataProducer {
			x, _ := r.dataProudcers.Get(s)
			return x
		},
	)

	r.transports.Set(id, p)
	p.On("@close", func(arg DirectTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@listenserverclose", func(arg DirectTransportEvents) {
		r.transports.Delete(id)
	})
	p.On("@newproducer", func(arg DirectTransportEvents) {
		r.producers.Set(arg.Newproducer.Arg1.ID(), arg.Newproducer.Arg1)
	})
	p.On("@producerclose", func(arg DirectTransportEvents) {
		r.producers.Delete(arg.Producerclose.Arg1.ID())
	})
	p.On("@newdataproducer", func(arg DirectTransportEvents) {
		r.dataProudcers.Set(arg.Newdataproducer.Arg1.ID(), arg.Newdataproducer.Arg1)
	})
	p.On("@dataproducerclose", func(arg DirectTransportEvents) {
		r.dataProudcers.Delete(arg.Dataproducerclose.Arg1.ID())
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	return p, nil
}

// PipeToRouter pipes the given Producer or DataProducer to another Router.
//
// It mirrors pipeToRouter() of the Node.js Router module. Since Go has no
// promises, the created PipeTransport pair is returned and cached
// synchronously instead of being awaited.
func (r *routerImpl) PipeToRouter(options *PipeToRouterOptions) (PipeToRouterResult, error) {
	if options == nil {
		return PipeToRouterResult{}, errors.New("missing options")
	}

	if options.ListenInfo != nil && options.ListenIp != nil {
		return PipeToRouterResult{},
			errors.New("only one of listenInfo and listenIp must be given")
	}

	hasProducerID := options.ProducerID != nil && *options.ProducerID != ""
	hasDataProducerID := options.DataProducerID != nil && *options.DataProducerID != ""

	if !hasProducerID && !hasDataProducerID {
		return PipeToRouterResult{}, errors.New("missing producerId or dataProducerId")
	}

	if hasProducerID && hasDataProducerID {
		return PipeToRouterResult{},
			errors.New("just producerId or dataProducerId can be given")
	}

	if options.Router == nil {
		return PipeToRouterResult{}, errors.New("missing router")
	}

	if options.Router.Id() == r.routerId {
		return PipeToRouterResult{}, errors.New("cannot use this Router as destination")
	}

	// Default listen info.
	listenInfo := options.ListenInfo
	if listenInfo == nil && options.ListenIp == nil {
		listenInfo = &TransportListenInfo{
			Protocol: UDPTransportProtocol,
			IP:       "127.0.0.1",
		}
	}

	// Convert deprecated TransportListenIps to TransportListenInfos.
	if listenInfo == nil && options.ListenIp != nil {
		switch listenIp := (*options.ListenIp).(type) {
		case string:
			listenInfo = &TransportListenInfo{
				Protocol: UDPTransportProtocol,
				IP:       listenIp,
			}
		case TransportListenIp:
			listenInfo = &TransportListenInfo{
				Protocol:         UDPTransportProtocol,
				IP:               listenIp.IP,
				AnnouncedAddress: listenIp.AnnouncedIP,
			}
		case *TransportListenIp:
			listenInfo = &TransportListenInfo{
				Protocol:         UDPTransportProtocol,
				IP:               listenIp.IP,
				AnnouncedAddress: listenIp.AnnouncedIP,
			}
		default:
			return PipeToRouterResult{},
				errors.New("invalid listenIp")
		}
	}

	var producer Producer
	var dataProducer DataProducer

	if hasProducerID {
		producer, _ = r.producers.Get(*options.ProducerID)
		if producer == nil {
			return PipeToRouterResult{}, errors.New("Producer not found")
		}
	} else {
		dataProducer, _ = r.dataProudcers.Get(*options.DataProducerID)
		if dataProducer == nil {
			return PipeToRouterResult{}, errors.New("DataProducer not found")
		}
	}

	pipeTransportPairKey := options.Router.Id()

	pipeTransportPair, ok := r.mapRouterPairPipeTransportPairPromise.Get(pipeTransportPairKey)

	var localPipeTransport PipeTransport
	var remotePipeTransport PipeTransport

	if ok {
		localPipeTransport = pipeTransportPair[r.routerId]
		remotePipeTransport = pipeTransportPair[options.Router.Id()]
	} else {
		var err error

		localPipeTransport, err = r.createAndConnectPipeTransport(
			options,
			listenInfo,
			options.Router,
		)
		if err != nil {
			return PipeToRouterResult{}, err
		}

		// The pair has just been stored by createAndConnectPipeTransport(), so
		// read it back to get the remote PipeTransport.
		pipeTransportPair, _ = r.mapRouterPairPipeTransportPairPromise.Get(
			pipeTransportPairKey,
		)
		remotePipeTransport = pipeTransportPair[options.Router.Id()]
	}

	if producer != nil {
		pipeConsumer, pipeProducer, err := r.pipeProducerTo(
			options,
			producer,
			localPipeTransport,
			remotePipeTransport,
		)
		if err != nil {
			return PipeToRouterResult{}, err
		}

		return PipeToRouterResult{
			PipeConsumer: pipeConsumer,
			PipeProducer: pipeProducer,
		}, nil
	}

	pipeDataConsumer, pipeDataProducer, err := r.pipeDataProducerTo(
		options,
		dataProducer,
		localPipeTransport,
		remotePipeTransport,
	)
	if err != nil {
		return PipeToRouterResult{}, err
	}

	return PipeToRouterResult{
		PipeDataConsumer: pipeDataConsumer,
		PipeDataProducer: pipeDataProducer,
	}, nil
}

// createAndConnectPipeTransport creates the PipeTransport pair between this
// Router and the given one, connects them to each other and stores the pair in
// the caches of both Routers.
func (r *routerImpl) createAndConnectPipeTransport(
	options *PipeToRouterOptions,
	listenInfo *TransportListenInfo,
	remoteRouter Router,
) (PipeTransport, error) {
	pipeTransportOptions := &PipeTransportOptions{
		ListenInfo:                                  listenInfo,
		EnableSctp:                                  options.EnableSctp,
		MaxSendMessageSize:                          options.MaxSendMessageSize,
		MaxReceiveMessageSize:                       options.MaxReceiveMessageSize,
		SctpSendBufferSize:                          options.SctpSendBufferSize,
		SctpPerStreamSendQueueLimit:                 options.SctpPerStreamSendQueueLimit,
		SctpMaxReceiverWindowBufferSize:             options.SctpMaxReceiverWindowBufferSize,
		SctpDefaultStreamBufferedAmountLowThreshold: options.SctpDefaultStreamBufferedAmountLowThreshold,
		SctpZeroChecksum:                            options.SctpZeroChecksum,
		EnableRtx:                                   options.EnableRtx,
		EnableSrtp:                                  options.EnableSrtp,
	}

	localPipeTransport, err := r.CreatePipeTransport(pipeTransportOptions)
	if err != nil {
		return nil, err
	}

	remotePipeTransport, err := remoteRouter.CreatePipeTransport(pipeTransportOptions)
	if err != nil {
		localPipeTransport.Close()

		return nil, err
	}

	if err := localPipeTransport.Connect(PipeTransportConnectParams{
		IP:             remotePipeTransport.Tuple().LocalAddress,
		Port:           remotePipeTransport.Tuple().LocalPort,
		SRTPParameters: remotePipeTransport.SRTPParameters(),
	}); err != nil {
		localPipeTransport.Close()
		remotePipeTransport.Close()

		return nil, err
	}

	if err := remotePipeTransport.Connect(PipeTransportConnectParams{
		IP:             localPipeTransport.Tuple().LocalAddress,
		Port:           localPipeTransport.Tuple().LocalPort,
		SRTPParameters: localPipeTransport.SRTPParameters(),
	}); err != nil {
		localPipeTransport.Close()
		remotePipeTransport.Close()

		return nil, err
	}

	pipeTransportPairKey := remoteRouter.Id()

	pipeTransportPair := PipeTransportPair{
		r.routerId:        localPipeTransport,
		remoteRouter.Id(): remotePipeTransport,
	}

	r.mapRouterPairPipeTransportPairPromise.Set(pipeTransportPairKey, pipeTransportPair)

	if pairer, ok := remoteRouter.(interface {
		AddPipeTransportPair(string, PipeTransportPair)
	}); ok {
		pairer.AddPipeTransportPair(r.routerId, pipeTransportPair)
	}

	closeLocal := func() {
		remotePipeTransport.Close()
		r.mapRouterPairPipeTransportPairPromise.Delete(pipeTransportPairKey)
	}
	closeRemote := func() {
		localPipeTransport.Close()
		r.mapRouterPairPipeTransportPairPromise.Delete(pipeTransportPairKey)
	}

	if observer, ok := localPipeTransport.Observer().(interface {
		On(events.EventName, ...events.Listener[PipeTransportObserverEvents])
	}); ok {
		observer.On("close", func(PipeTransportObserverEvents) { closeLocal() })
	}

	if observer, ok := remotePipeTransport.Observer().(interface {
		On(events.EventName, ...events.Listener[PipeTransportObserverEvents])
	}); ok {
		observer.On("close", func(PipeTransportObserverEvents) { closeRemote() })
	}

	return localPipeTransport, nil
}

// pipeProducerTo consumes the given Producer in the local PipeTransport and
// produces it in the remote one.
func (r *routerImpl) pipeProducerTo(
	options *PipeToRouterOptions,
	producer Producer,
	localPipeTransport PipeTransport,
	remotePipeTransport PipeTransport,
) (Consumer, Producer, error) {
	pipeConsumer, err := localPipeTransport.Consume(&ConsumerOptions{
		ProducerID: producer.ID(),
	})
	if err != nil {
		return nil, nil, err
	}

	keepID := true
	if options.KeepID != nil {
		keepID = *options.KeepID
	}

	pipeProducerID := uuid.NewString()
	if keepID {
		pipeProducerID = producer.ID()
	}

	pipeProducer, err := remotePipeTransport.Produce(&ProducerOptions{
		ID:            &pipeProducerID,
		Kind:          pipeConsumer.Kind(),
		RTPParameters: pipeConsumer.RTPParameters(),
		Paused:        new(pipeConsumer.ProducerPaused()),
		AppData:       ProducerAppData(producer.AppData()),
	})
	if err != nil {
		pipeConsumer.Close()

		return nil, nil, err
	}

	// Ensure that the producer has not been closed in the meanwhile.
	if producer.Closed() {
		pipeConsumer.Close()
		pipeProducer.Close()

		return nil, nil, errors.New("original Producer closed")
	}

	// Ensure that producer.paused has not changed in the meanwhile and, if so,
	// sync the pipeProducer.
	if pipeProducer.Paused() != producer.Paused() {
		if producer.Paused() {
			if err := pipeProducer.Pause(); err != nil {
				pipeConsumer.Close()
				pipeProducer.Close()

				return nil, nil, err
			}
		} else {
			if err := pipeProducer.Resume(); err != nil {
				pipeConsumer.Close()
				pipeProducer.Close()

				return nil, nil, err
			}
		}
	}

	// Pipe events from the pipe Consumer to the pipe Producer.
	pipeConsumer.Observer().On(
		"close",
		func(ConsumerObserverEvents) { pipeProducer.Close() },
	)
	pipeConsumer.Observer().On(
		"pause",
		func(ConsumerObserverEvents) { _ = pipeProducer.Pause() },
	)
	pipeConsumer.Observer().On(
		"resume",
		func(ConsumerObserverEvents) { _ = pipeProducer.Resume() },
	)

	// Pipe events from the pipe Producer to the pipe Consumer.
	pipeProducer.Observer().On(
		"close",
		func(ProducerObserverEvents) { pipeConsumer.Close() },
	)

	return pipeConsumer, pipeProducer, nil
}

// pipeDataProducerTo consumes the given DataProducer in the local PipeTransport
// and produces it in the remote one.
func (r *routerImpl) pipeDataProducerTo(
	options *PipeToRouterOptions,
	dataProducer DataProducer,
	localPipeTransport PipeTransport,
	remotePipeTransport PipeTransport,
) (DataConsumer, DataProducer, error) {
	pipeDataConsumer, err := localPipeTransport.ConsumeData(&DataConsumerOptions{
		DataProducerID: dataProducer.ID(),
	})
	if err != nil {
		return nil, nil, err
	}

	keepID := true
	if options.KeepID != nil {
		keepID = *options.KeepID
	}

	pipeDataProducerID := uuid.NewString()
	if keepID {
		pipeDataProducerID = dataProducer.ID()
	}

	label := pipeDataConsumer.Label()
	protocol := pipeDataConsumer.Protocol()

	pipeDataProducer, err := remotePipeTransport.ProduceData(&DataProducerOptions{
		ID:                   &pipeDataProducerID,
		SCTPStreamParameters: pipeDataConsumer.SCTPStreamParameters(),
		Label:                &label,
		Protocol:             &protocol,
		AppData:              AppData(dataProducer.AppData()),
	})
	if err != nil {
		pipeDataConsumer.Close()

		return nil, nil, err
	}

	// Ensure that the dataProducer has not been closed in the meanwhile.
	if dataProducer.Closed() {
		pipeDataConsumer.Close()
		pipeDataProducer.Close()

		return nil, nil, errors.New("original DataProducer closed")
	}

	// Pipe events from the pipe DataConsumer to the pipe DataProducer.
	pipeDataConsumer.Observer().On(
		"close",
		func(DataConsumerObserverEvents) { pipeDataProducer.Close() },
	)

	// Pipe events from the pipe DataProducer to the pipe DataConsumer.
	pipeDataProducer.Observer().On(
		"close",
		func(DataProducerObserverEvents) { pipeDataConsumer.Close() },
	)

	return pipeDataConsumer, pipeDataProducer, nil
}

func (r *routerImpl) AddPipeTransportPair(
	pipeTransportPairKey string,
	pipeTransportPairPromise PipeTransportPair,
) {
	r.mapRouterPairPipeTransportPairPromise.Set(
		pipeTransportPairKey,
		pipeTransportPairPromise,
	)
}

// CreateActiveSpeakerObserver creates an ActiveSpeakerObserver.
//
// `interval` defaults to 300 ms, the same default the Node API uses, and
// `options` may be nil.
func (r *routerImpl) CreateActiveSpeakerObserver(
	options *ActiveSpeakerObserverOptions,
) (ActiveSpeakerObserver, error) {
	if options == nil {
		options = &ActiveSpeakerObserverOptions{}
	}

	interval := options.Interval
	if interval == 0 {
		interval = 300
	}

	id := uuid.NewString()
	req := &router.CreateActiveSpeakerObserverRequestT{
		RtpObserverId: id,
		Options: &fbsactivespeakerobserver.ActiveSpeakerObserverOptionsT{
			Interval: uint16(interval),
		},
	}
	if _, err := r.channel.Request(
		Request.MethodROUTER_CREATE_ACTIVESPEAKEROBSERVER,
		&Request.BodyT{Type: Request.BodyRouter_CreateActiveSpeakerObserverRequest, Value: req},
		r.routerId,
	); err != nil {
		return nil, err
	}
	aso := NewActiveSpeakerObserver(
		RtpObserverInternal{RouterInternal: r.RouterInternal, rtpObserverId: id},
		r.channel,
		RtpObserverAppData(r.appData),
		func(producerId string) Producer {
			x, _ := r.producers.Get(producerId)
			return x
		},
	)
	aso.On("@close", func(arg ActiveSpeakerObserverEvents) {
		r.rtpObservers.Delete(aso.ID())
	})
	r.observer.Emit(
		"newrtpobserver",
		RouterObserverEvents{Newrtpobserver: events.NewEvent1(RtpObserver(aso))},
	)
	return aso, nil
}

// CreateAudioLevelObserver creates an AudioLevelObserver.
//
// The option defaults and the validation mirror mediasoup's Node API
// (Router.createAudioLevelObserver), so the same values behave the same way
// here as they do in Node. `options` may be nil.
func (r *routerImpl) CreateAudioLevelObserver(
	options *AudioLevelObserverOptions,
) (AudioLevelObserver, error) {
	if options == nil {
		options = &AudioLevelObserverOptions{}
	}

	// Node defaults: maxEntries = 1, threshold = -80, interval = 1000.
	maxEntries := options.MaxEntries
	if maxEntries == 0 {
		maxEntries = 1
	}
	threshold := options.Threshold
	if threshold == 0 {
		threshold = -80
	}
	interval := options.Interval
	if interval == 0 {
		interval = 1000
	}

	// The worker stores the threshold as int8 and throws
	// "invalid threshold value" when it is above 0, the Node API rejects
	// anything outside -127..0 up front. Checked here so the caller gets a
	// usable error instead of a silently ignored worker failure.
	if threshold > 0 {
		return nil, fmt.Errorf(
			"invalid threshold %d: must be a number between -127 and 0", threshold,
		)
	}

	id := uuid.NewString()
	req := &router.CreateAudioLevelObserverRequestT{
		RtpObserverId: id,
		Options: &fbsaudiolevelobserver.AudioLevelObserverOptionsT{
			MaxEntries: maxEntries,
			Threshold:  threshold,
			Interval:   interval,
		},
	}
	if _, err := r.channel.Request(
		Request.MethodROUTER_CREATE_AUDIOLEVELOBSERVER,
		&Request.BodyT{Type: Request.BodyRouter_CreateAudioLevelObserverRequest, Value: req},
		r.routerId,
	); err != nil {
		return nil, err
	}
	alo := NewAudioLevelObserver(
		RtpObserverInternal{RouterInternal: r.RouterInternal, rtpObserverId: id},
		r.channel,
		RtpObserverAppData(r.appData),
		func(producerId string) Producer {
			x, _ := r.producers.Get(producerId)
			return x
		},
	)
	alo.On("@close", func(arg AudioLevelObserverEvents) {
		r.rtpObservers.Delete(alo.ID())
	})

	r.rtpObservers.Set(id, alo)
	r.observer.Emit(
		"newrtpobserver",
		RouterObserverEvents{Newrtpobserver: events.NewEvent1(RtpObserver(alo))},
	)
	return alo, nil
}

func (r *routerImpl) CanConsume(producerId string, rtpCapabilities *RtpCapabilities) bool {
	producer, ok := r.producers.Get(producerId)
	if !ok {
		return false
	}
	can, err := CanConsume(new(producer.ConsumableRTPParameters()), rtpCapabilities)
	if err != nil {
		return false
	}
	return can
}

func (r *routerImpl) handListenError() {
	r.On("listenererror", func(arg RouterEvents) {
		// TODO
	})

}
