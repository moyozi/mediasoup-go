package mediasoup

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	rtc "github.com/moyozi/mediasoup/internal/FBS/RTC"

	"github.com/moyozi/mediasoup/internal/events"

	"github.com/google/uuid"
	sctptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SCTP/Types"
	srtptypes "github.com/moyozi/mediasoup/internal/FBS/RTC/SRTP/Types"
	transporttypes "github.com/moyozi/mediasoup/internal/FBS/RTC/TransportTypes"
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
	// rtpCapabilities 用原子指针存：Router.UpdateMediaCodecs 会原地改写它，
	// 而各 Transport 的 getRouterRtpCapabilities 回调会在任意 goroutine 读它。
	// 用普通指针 + 赋值会产生数据竞争（-race 下必报）。
	rtpCapabilities atomic.Pointer[RtpCapabilities]
	channel         *Channel
	closed          atomic.Bool
	appData         RouterAppData
	mu              sync.RWMutex
	transports      map[string]Transport
	producers       map[string]Producer
	rtpObservers    map[string]RtpObserver
	dataProducers   map[string]DataProducer
	// pipeTransportPairs caches PipeTransport pairs keyed by the other Router id.
	pipeTransportPairs map[string]PipeTransportPair
	observer           RouterObserver
	events.EventEmmiter[RouterEvents]
}

func NewRouter(
	id string,
	rtpCaps *RtpCapabilities,
	channel *Channel,
	appData RouterAppData,
) (Router, error) {
	r := &routerImpl{
		RouterInternal:     RouterInternal{routerId: id},
		channel:            channel,
		closed:             atomic.Bool{},
		appData:            appData,
		transports:         make(map[string]Transport),
		producers:          make(map[string]Producer),
		rtpObservers:       make(map[string]RtpObserver),
		dataProducers:      make(map[string]DataProducer),
		pipeTransportPairs: make(map[string]PipeTransportPair),
		observer:           events.New[RouterObserverEvents](),
		EventEmmiter:       events.New[RouterEvents](),
	}
	r.rtpCapabilities.Store(rtpCaps)
	r.handListenError()
	return r, nil
}

func (r *routerImpl) Id() string {
	return r.routerId
}

func (r *routerImpl) Closed() bool {
	return r.closed.Load()
}

// RtpCapabilities returns the Router RTP capabilities.
//
// It returns a copy, as the Node.js `get rtpCapabilities()` does with
// utils.clone(): the internals are an atomic.Pointer shared by every Transport
// of this Router, so handing the live pointer out would let a caller (for
// example one that normalizes the codecs in place) change what all the
// Transports negotiate.
func (r *routerImpl) RtpCapabilities() *RtpCapabilities {
	caps := r.rtpCapabilities.Load()
	if caps == nil {
		return nil
	}

	cloned := CloneRtpCapabilities(*caps)

	return &cloned
}

// UpdateMediaCodecs 用新的 codec 集合替换本 Router 的 RTP 能力。
//
// 对齐官方 Router.updateMediaCodecs()：它只在 SDK 侧重算
// routerRtpCapabilities，**不发任何 worker 请求** —— worker 的 codec
// 协商是逐条 Transport 做的，随后新建的 Producer/Consumer 会用新的
// capabilities 走 ortc 计算。已经在跑的 producer/consumer 不受影响。
//
// 与官方一致，这里传入的 codecs 会被重新校验；校验不通过时保持原值不变
// （官方是直接 throw，Go 用 error 返回，语义等价）。
func (r *routerImpl) UpdateMediaCodecs(mediaCodecs []*RtpCodecCapability) error {
	// 克隆一份，避免 GenerateRouterRtpCapabilities 就地改写调用方的数据
	// （它会给 codec 补 Kind / Channels / Parameters 默认值）。
	cloned := make([]*RtpCodecCapability, 0, len(mediaCodecs))
	for _, c := range mediaCodecs {
		if c == nil {
			return errors.New("media codecs must not contain nil")
		}
		cc := *c
		cloned = append(cloned, &cc)
	}

	caps, err := GenerateRouterRtpCapabilities(cloned)
	if err != nil {
		return err
	}

	r.rtpCapabilities.Store(caps)

	return nil
}

func (r *routerImpl) AppData() RouterAppData {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return r.appData
}

func (r *routerImpl) SetAppData(appData RouterAppData) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.appData = appData
}

func (r *routerImpl) Observer() RouterObserver {
	return r.observer
}

func (r *routerImpl) Close() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}

	r.channel.Request(rtc.ChannelRequestBodyWorkerCloseRouter, &rtc.ChannelRequestBodyT{
		Type:  rtc.ChannelRequestBodyWorkerCloseRouter,
		Value: &rtc.WorkerCloseRouterRequestT{RouterId: r.routerId},
	}, r.routerId)

	r.closeChildren()
	r.Emit("@close", RouterEvents{AtClose: struct{}{}})
	r.observer.Emit("close", RouterObserverEvents{Close: struct{}{}})
}

func (r *routerImpl) WorkerClosed() {
	if !r.closed.CompareAndSwap(false, true) {
		return
	}

	r.closeChildren()
	r.Emit("workerclose", RouterEvents{WorkerClose: struct{}{}})
	r.observer.Emit("close", RouterObserverEvents{Close: struct{}{}})
}

func (r *routerImpl) closeChildren() {
	r.mu.Lock()
	transports := make([]Transport, 0, len(r.transports))
	for _, transport := range r.transports {
		transports = append(transports, transport)
	}
	observers := make([]RtpObserver, 0, len(r.rtpObservers))
	for _, observer := range r.rtpObservers {
		observers = append(observers, observer)
	}
	r.transports = make(map[string]Transport)
	r.producers = make(map[string]Producer)
	r.dataProducers = make(map[string]DataProducer)
	r.rtpObservers = make(map[string]RtpObserver)
	r.mu.Unlock()

	for _, transport := range transports {
		transport.RouterClosed()
	}
	for _, observer := range observers {
		observer.RouterClosed()
	}
}

// currentRtpCapabilities returns the capabilities the Transports of this Router
// negotiate against.
//
// It returns a deep copy: GetProducerRtpParametersMapping() calls MatchCodecs
// with modify=true, which writes 'profile-level-id' into the matched codec's
// parameters map. Handing out the shared capabilities would let one Produce
// call mutate what every other Transport of this Router negotiates, and race
// with any concurrent Produce.
func (r *routerImpl) currentRtpCapabilities() RtpCapabilities {
	caps := r.rtpCapabilities.Load()
	if caps == nil {
		return RtpCapabilities{}
	}

	return CloneRtpCapabilities(*caps)
}

func (r *routerImpl) getProducerById(id string) Producer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.producers[id]
}

func (r *routerImpl) getDataProducerById(id string) DataProducer {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.dataProducers[id]
}

func (r *routerImpl) setTransport(id string, transport Transport) {
	r.mu.Lock()
	r.transports[id] = transport
	r.mu.Unlock()
}

func (r *routerImpl) deleteTransport(id string) {
	r.mu.Lock()
	delete(r.transports, id)
	r.mu.Unlock()
}

func (r *routerImpl) setProducer(producer Producer) {
	r.mu.Lock()
	r.producers[producer.ID()] = producer
	r.mu.Unlock()
}

func (r *routerImpl) deleteProducer(id string) {
	r.mu.Lock()
	delete(r.producers, id)
	r.mu.Unlock()
}

func (r *routerImpl) setDataProducer(producer DataProducer) {
	r.mu.Lock()
	r.dataProducers[producer.ID()] = producer
	r.mu.Unlock()
}

func (r *routerImpl) deleteDataProducer(id string) {
	r.mu.Lock()
	delete(r.dataProducers, id)
	r.mu.Unlock()
}

func (r *routerImpl) setRtpObserver(id string, observer RtpObserver) {
	r.mu.Lock()
	r.rtpObservers[id] = observer
	r.mu.Unlock()
}

func (r *routerImpl) deleteRtpObserver(id string) {
	r.mu.Lock()
	delete(r.rtpObservers, id)
	r.mu.Unlock()
}

func (r *routerImpl) getPipeTransportPair(key string) (PipeTransportPair, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	pair, ok := r.pipeTransportPairs[key]
	return pair, ok
}

func (r *routerImpl) setPipeTransportPair(key string, pair PipeTransportPair) {
	r.mu.Lock()
	r.pipeTransportPairs[key] = pair
	r.mu.Unlock()
}

// bindTransportEvents wires a Transport's public events into the Router maps.
// The adapter converts the transport-specific event struct into its embedded
// TransportEvents before calling the shared handler.
func (r *routerImpl) bindTransportEvents(
	transportID string,
	on func(events.EventName, func(TransportEvents)),
) {
	on("@close", func(TransportEvents) {
		r.deleteTransport(transportID)
	})
	on("@listenserverclose", func(TransportEvents) {
		r.deleteTransport(transportID)
	})
	on("@newproducer", func(arg TransportEvents) {
		r.setProducer(arg.Newproducer.Arg1)
	})
	on("@producerclose", func(arg TransportEvents) {
		r.deleteProducer(arg.Producerclose.Arg1.ID())
	})
	on("@newdataproducer", func(arg TransportEvents) {
		r.setDataProducer(arg.Newdataproducer.Arg1)
	})
	on("@dataproducerclose", func(arg TransportEvents) {
		r.deleteDataProducer(arg.Dataproducerclose.Arg1.ID())
	})
}

func (r *routerImpl) removePipeTransportPair(key string) {
	r.mu.Lock()
	delete(r.pipeTransportPairs, key)
	r.mu.Unlock()
}

func (r *routerImpl) Dump(ctx context.Context) (*RouterDump, error) {
	resp, err := r.channel.Request(rtc.ChannelRequestBodyRouterDump, nil, r.Id())
	if err != nil {
		return nil, err
	}

	data, err := bodyAs[rtc.RouterDumpT](resp)
	if err != nil {
		return nil, err
	}

	return parseRouterDumpResponse(data), nil
}

// parseRouterDumpResponse mirrors parseRouterDumpResponse() of the Node.js
// Router module.
func parseRouterDumpResponse(data *rtc.RouterDumpT) *RouterDump {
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
			}{Key: kv.ProducerId, Values: kv.ConsumerIds},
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
			}{Key: kv.ConsumerId, Value: kv.ProducerId},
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
			}{Key: kv.ProducerId, Values: kv.ObserverIds},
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
			}{Key: kv.DataProducerId, Values: kv.DataConsumerIds},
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
			}{Key: kv.DataConsumerId, Value: kv.DataProducerId},
		)
	}

	return dump
}

// webRtcTransportProtocolResult 是 CreateWebRtcTransport 协议开关的最终值。
type webRtcTransportProtocolResult struct {
	enableUdp bool
	enableTcp bool
	preferUdp bool
	preferTcp bool
}

// webRtcTransportProtocolDefaults 计算协议开关的默认值，对齐官方
// Router.createWebRtcTransport()：
//
//	if (webRtcServer) { enableUdp ??= true; enableTcp ??= true; }
//	else              { enableUdp ??= true; enableTcp ??= false; }
//
// 即给了 WebRtcServer 时 TCP 默认也开（一个端口两种协议复用），
// 没给时默认只开 UDP —— 裸创建 WebRtcTransport 要自己监听端口，
// 默认多开一个 TCP 端口既不是官方行为也是多余开销。
//
// preferUdp/preferTcp 只看自己的指针，不能拿 EnableUdp 的指针去解引用
// （历史上这里写成 *options.EnableUdp，只给 PreferUdp 时会 nil panic）。
func webRtcTransportProtocolDefaults(options *WebRtcTransportOptions) webRtcTransportProtocolResult {
	useServer := options.WebRtcTransportListen != nil &&
		options.WebRtcTransportListen.WebRtcServer != nil

	out := webRtcTransportProtocolResult{
		enableUdp: true,
		enableTcp: useServer,
	}
	if options.EnableUdp != nil {
		out.enableUdp = *options.EnableUdp
	}
	if options.EnableTcp != nil {
		out.enableTcp = *options.EnableTcp
	}
	if options.PreferUdp != nil {
		out.preferUdp = *options.PreferUdp
	}
	if options.PreferTcp != nil {
		out.preferTcp = *options.PreferTcp
	}

	return out
}

func (r *routerImpl) CreateWebRtcTransport(
	options *WebRtcTransportOptions,
) (WebRtcTransport, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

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

	rtpDefaults := webRtcTransportProtocolDefaults(options)
	preferUdp := rtpDefaults.preferUdp
	preferTcp := rtpDefaults.preferTcp
	enableUdp := rtpDefaults.enableUdp
	enableTcp := rtpDefaults.enableTcp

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
	transportId := uuid.NewString()
	req := &rtc.RouterCreateWebRtcTransportRequestT{
		TransportId: transportId,
	}

	baseOptions := buildFbsTransportOptions(false, &rtc.TransportOptionsT{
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

	req.Options = &rtc.WebRtcTransportOptionsT{
		Base:              baseOptions,
		EnableUdp:         enableUdp,
		EnableTcp:         enableTcp,
		PreferUdp:         preferUdp,
		PreferTcp:         preferTcp,
		IceConsentTimeout: byte(iceConsentTimeout),
	}
	if options.WebRtcTransportListen.WebRtcServer != nil {
		req.Options.Listen = &rtc.WebRtcTransportListenT{
			Type: rtc.WebRtcTransportListenWebRtcTransportListenServer,
			Value: &rtc.WebRtcTransportListenServerT{
				WebRtcServerId: options.WebRtcTransportListen.WebRtcServer.Id(),
			},
		}
	}
	if len(options.WebRtcTransportListen.ListenInfos) > 0 {
		list := options.WebRtcTransportListen
		linstens := &rtc.WebRtcTransportListenIndividualT{}
		for _, v := range list.ListenInfos {
			info := ToFbsListenInfo(&v)
			linstens.ListenInfos = append(linstens.ListenInfos, info)
		}
		req.Options.Listen = &rtc.WebRtcTransportListenT{
			Type:  rtc.WebRtcTransportListenWebRtcTransportListenIndividual,
			Value: linstens,
		}
	}

	// Mirror mediasoup's Router.createWebRtcTransport(): the WITH_SERVER
	// method must only be used when a WebRtcServer was given. Sending it with
	// a ListenIndividual payload makes the worker read the listen union as a
	// ListenServer and crash on the missing webRtcServerId.
	method := rtc.ChannelRequestBodyRouterCreateWebRtcTransport
	if options.WebRtcTransportListen.WebRtcServer != nil {
		method = rtc.ChannelRequestBodyRouterCreateWebRtcTransport
	}

	resp, err := r.channel.Request(
		method,
		&rtc.ChannelRequestBodyT{
			Type:  rtc.ChannelRequestBodyRouterCreateWebRtcTransport,
			Value: req,
		},
		r.routerId)
	if err != nil {
		return nil, err
	}
	resp2, err := bodyAs[rtc.WebRtcTransportDumpT](resp)
	if err != nil {
		return nil, err
	}
	data := ToWebRtcTransportData(resp2)

	p := NewWebRtcTransport(
		data,
		TransportInternal{
			RouterInternal: RouterInternal{routerId: r.routerId},
			transportId:    transportId,
		},
		r.channel,
		TransportAppData(options.AppData),
		r.currentRtpCapabilities,
		r.getProducerById,
		r.getDataProducerById,
		enableBwe,
	)
	id := transportId
	r.setTransport(id, p)
	r.bindTransportEvents(id, func(name events.EventName, cb func(TransportEvents)) {
		p.On(name, func(arg WebRtcTransportEvents) { cb(arg.TransportEvents) })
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

func ToWebRtcTransportData(resp2 *rtc.WebRtcTransportDumpT) *WebRtcTransportData {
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
			strings.ToLower(sctptypes.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	if resp2.Base != nil {
		data.sctpParameters = toSctpParameters(resp2.Base.SctpParameters)
	}
	if resp2.IceParameters != nil {
		data.iceParameters = IceParameters{
			UsernameFragment: resp2.IceParameters.UsernameFragment,
			Password:         resp2.IceParameters.Password,
			IceLite:          &resp2.IceParameters.IceLite,
		}
	}
	data.iceSelectedTuple = toTransportTuple(resp2.IceSelectedTuple)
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

func ToFbsListenInfo(listenInfo *TransportListenInfo) *transporttypes.ListenInfoT {

	listeninfoT := &transporttypes.ListenInfoT{
		Protocol:  transporttypes.EnumValuesProtocol[strings.ToUpper(string(listenInfo.Protocol))],
		Ip:        listenInfo.IP,
		PortRange: &transporttypes.PortRangeT{},
		Flags:     &transporttypes.SocketFlagsT{},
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
		listeninfoT.PortRange = &transporttypes.PortRangeT{
			Min: listenInfo.PortRange.Min,
			Max: listenInfo.PortRange.Max,
		}
	}
	if listenInfo.Flags != nil {
		listeninfoT.Flags = &transporttypes.SocketFlagsT{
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
	if options == nil {
		return nil, errors.New("nil options")
	}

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
	var rtcpListenInfoT *transporttypes.ListenInfoT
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
	req := &rtc.RouterCreatePlainTransportRequestT{
		TransportId: id,
		Options: &rtc.PlainTransportOptionsT{
			Base: buildFbsTransportOptions(false, &rtc.TransportOptionsT{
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
			Comedia:         comedia,
			EnableSrtp:      enableSrtp,
			SrtpCryptoSuite: new(srtptypes.EnumValuesSrtpCryptoSuite[string(srtpcryptosuite)]),
		},
	}
	resp, err := r.channel.Request(
		rtc.ChannelRequestBodyRouterCreatePlainTransport,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyRouterCreatePlainTransport, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2, err := bodyAs[rtc.PlainTransportDumpT](resp)
	if err != nil {
		return nil, err
	}
	tuple := toTransportTuple(resp2.Tuple)
	rtcpTuple := toTransportTuple(resp2.RtcpTuple)
	var sctpParameters *SctpParameters
	if resp2.Base != nil {
		sctpParameters = toSctpParameters(resp2.Base.SctpParameters)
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
			strings.ToLower(sctptypes.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	p := NewPlainTransport(plainTransportData, TransportInternal{RouterInternal: r.RouterInternal, transportId: id}, r.channel, TransportAppData(options.AppData),
		r.currentRtpCapabilities,
		r.getProducerById,
		r.getDataProducerById,
		enableBwe,
	)
	r.setTransport(id, p)
	r.bindTransportEvents(id, func(name events.EventName, cb func(TransportEvents)) {
		p.On(name, func(arg PlainTransportEvents) { cb(arg.TransportEvents) })
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	return p, nil
}

func (r *routerImpl) CreatePipeTransport(options *PipeTransportOptions) (PipeTransport, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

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
	req := &rtc.RouterCreatePipeTransportRequestT{
		TransportId: transportId,
		Options: &rtc.PipeTransportOptionsT{
			Base: buildFbsTransportOptions(false, &rtc.TransportOptionsT{}, &baseSctpOptions{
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
		rtc.ChannelRequestBodyRouterCreatePipeTransport,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyRouterCreatePipeTransport, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2, err := bodyAs[rtc.PipeTransportDumpT](resp)
	if err != nil {
		return nil, err
	}
	p := NewPipeTransport(
		ToPipeTransportData(resp2),
		TransportInternal{RouterInternal: r.RouterInternal, transportId: transportId}, r.channel, TransportAppData(options.AppData),
		r.currentRtpCapabilities,
		r.getProducerById,
		r.getDataProducerById,
	)

	r.setTransport(transportId, p)
	r.bindTransportEvents(transportId, func(name events.EventName, cb func(TransportEvents)) {
		p.On(name, func(arg PipeTransportEvents) { cb(arg.TransportEvents) })
	})
	r.observer.Emit(
		"newtransport",
		RouterObserverEvents{Newtransport: events.NewEvent1(Transport(p))},
	)
	return p, nil
}
func ToPipeTransportData(resp2 *rtc.PipeTransportDumpT) *PipeTransportData {
	data := &PipeTransportData{
		rtx:            resp2.Rtx,
		srtpParameters: toSrtpParameters(resp2.SrtpParameters),
	}

	if resp2.Base != nil && resp2.Base.SctpState != nil {
		data.sctpState = SctpState(
			strings.ToLower(sctptypes.EnumNamesSctpState[*resp2.Base.SctpState]),
		)
	}

	if tuple := toTransportTuple(resp2.Tuple); tuple != nil {
		data.tuple = *tuple
	}
	if resp2.Base != nil {
		data.sctpParameters = toSctpParameters(resp2.Base.SctpParameters)
	}
	return data
}
func (r *routerImpl) CreateDirectTransport(
	options *DirectTransportOptions,
) (DirectTransport, error) {
	if options == nil {
		return nil, errors.New("nil options")
	}

	id := uuid.NewString()

	maxSendMessageSize := uint32(defaultMaxSendMessageSize)
	if options.MaxSendMessageSize != nil {
		maxSendMessageSize = *options.MaxSendMessageSize
	}

	maxReceiveMessageSize := uint32(defaultMaxReceiveMessageSize)
	if options.MaxReceiveMessageSize != nil {
		maxReceiveMessageSize = *options.MaxReceiveMessageSize
	}

	req := &rtc.RouterCreateDirectTransportRequestT{
		TransportId: id,
		Options: &rtc.DirectTransportOptionsT{
			Base: &rtc.TransportOptionsT{
				Direct:                true,
				MaxSendMessageSize:    maxSendMessageSize,
				MaxReceiveMessageSize: maxReceiveMessageSize,
			},
		},
	}
	resp, err := r.channel.Request(
		rtc.ChannelRequestBodyRouterCreateDirectTransport,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyRouterCreateDirectTransport, Value: req},
		r.routerId,
	)
	if err != nil {
		return nil, err
	}
	resp2, err := bodyAs[rtc.DirectTransportDumpT](resp)
	if err != nil {
		return nil, err
	}
	var sctpParameters *SctpParameters
	if resp2.Base != nil {
		sctpParameters = toSctpParameters(resp2.Base.SctpParameters)
	}
	p := NewDirectTransport(&DirectTransportData{
		sctpParameters: sctpParameters,
	}, TransportInternal{RouterInternal: r.RouterInternal, transportId: id}, r.channel, TransportAppData(options.AppData),
		r.currentRtpCapabilities,
		r.getProducerById,
		r.getDataProducerById,
	)

	r.setTransport(id, p)
	r.bindTransportEvents(id, func(name events.EventName, cb func(TransportEvents)) {
		p.On(name, func(arg DirectTransportEvents) { cb(arg.TransportEvents) })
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
		producer = r.getProducerById(*options.ProducerID)
		if producer == nil {
			return PipeToRouterResult{}, errors.New("Producer not found")
		}
	} else {
		dataProducer = r.getDataProducerById(*options.DataProducerID)
		if dataProducer == nil {
			return PipeToRouterResult{}, errors.New("DataProducer not found")
		}
	}

	pipeTransportPairKey := options.Router.Id()

	pipeTransportPair, ok := r.getPipeTransportPair(pipeTransportPairKey)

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
		pipeTransportPair, _ = r.getPipeTransportPair(pipeTransportPairKey)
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

	r.setPipeTransportPair(pipeTransportPairKey, pipeTransportPair)

	remoteRouter.AddPipeTransportPair(r.routerId, pipeTransportPair)

	var cleaned atomic.Bool
	cleanup := func(closed PipeTransport) {
		if !cleaned.CompareAndSwap(false, true) {
			return
		}

		r.removePipeTransportPair(pipeTransportPairKey)
		if remote, ok := remoteRouter.(interface{ removePipeTransportPair(string) }); ok {
			remote.removePipeTransportPair(r.routerId)
		}
		if localPipeTransport != closed {
			localPipeTransport.Close()
		}
		if remotePipeTransport != closed {
			remotePipeTransport.Close()
		}
	}

	localPipeTransport.Observer().On("close", func(PipeTransportObserverEvents) {
		cleanup(localPipeTransport)
	})
	remotePipeTransport.Observer().On("close", func(PipeTransportObserverEvents) {
		cleanup(remotePipeTransport)
	})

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
	pipeTransportPair PipeTransportPair,
) {
	r.setPipeTransportPair(pipeTransportPairKey, pipeTransportPair)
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
	req := &rtc.RouterCreateActiveSpeakerObserverRequestT{
		RtpObserverId: id,
		Options: &rtc.ActiveSpeakerObserverOptionsT{
			Interval: uint16(interval),
		},
	}
	if _, err := r.channel.Request(
		rtc.ChannelRequestBodyRouterCreateActiveSpeakerObserver,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyRouterCreateActiveSpeakerObserver, Value: req},
		r.routerId,
	); err != nil {
		return nil, err
	}
	aso := NewActiveSpeakerObserver(
		RtpObserverInternal{RouterInternal: r.RouterInternal, rtpObserverId: id},
		r.channel,
		RtpObserverAppData(options.AppData),
		r.getProducerById,
	)
	r.setRtpObserver(id, aso)
	aso.On("@close", func(arg ActiveSpeakerObserverEvents) {
		r.deleteRtpObserver(aso.ID())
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
	req := &rtc.RouterCreateAudioLevelObserverRequestT{
		RtpObserverId: id,
		Options: &rtc.AudioLevelObserverOptionsT{
			MaxEntries: maxEntries,
			Threshold:  threshold,
			Interval:   interval,
		},
	}
	if _, err := r.channel.Request(
		rtc.ChannelRequestBodyRouterCreateAudioLevelObserver,
		&rtc.ChannelRequestBodyT{Type: rtc.ChannelRequestBodyRouterCreateAudioLevelObserver, Value: req},
		r.routerId,
	); err != nil {
		return nil, err
	}
	alo := NewAudioLevelObserver(
		RtpObserverInternal{RouterInternal: r.RouterInternal, rtpObserverId: id},
		r.channel,
		RtpObserverAppData(options.AppData),
		r.getProducerById,
	)
	r.setRtpObserver(id, alo)
	alo.On("@close", func(arg AudioLevelObserverEvents) {
		r.deleteRtpObserver(alo.ID())
	})
	r.observer.Emit(
		"newrtpobserver",
		RouterObserverEvents{Newrtpobserver: events.NewEvent1(RtpObserver(alo))},
	)
	return alo, nil
}

func (r *routerImpl) CanConsume(producerId string, rtpCapabilities *RtpCapabilities) bool {
	producer := r.getProducerById(producerId)
	if producer == nil {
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
