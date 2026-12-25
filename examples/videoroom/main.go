package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/google/uuid"

	"github.com/moyozi/mediasoup"
	monitor "github.com/moyozi/mediasoup/examples/internal/monitor"
)

var (
	hubMu   sync.RWMutex
	roomHub = map[string]*Room{}
	connHub = map[string]*ParticipantConnection{}

	// workerMetrics collects SDK instrumentation for /metrics.
	workerMetrics = monitor.New()
)

func getRoom(id string) (*Room, bool) {
	hubMu.RLock()
	defer hubMu.RUnlock()
	room, ok := roomHub[id]
	return room, ok
}

func setRoom(id string, room *Room) {
	hubMu.Lock()
	roomHub[id] = room
	hubMu.Unlock()
}

func deleteRoom(id string) {
	hubMu.Lock()
	delete(roomHub, id)
	hubMu.Unlock()
}

func roomHubCount() int {
	hubMu.RLock()
	defer hubMu.RUnlock()
	return len(roomHub)
}

func setConn(id string, conn *ParticipantConnection) {
	hubMu.Lock()
	connHub[id] = conn
	hubMu.Unlock()
}

func deleteConn(id string) {
	hubMu.Lock()
	delete(connHub, id)
	hubMu.Unlock()
}

func connHubCount() int {
	hubMu.RLock()
	defer hubMu.RUnlock()
	return len(connHub)
}

// Room keeps the producers of its participants so that new participants can
// consume the tracks of everybody that is already in the room.
type Room struct {
	RoomId        string
	Router        mediasoup.Router
	webrtcserver  mediasoup.WebRtcServer
	audioLevel    mediasoup.AudioLevelObserver
	activeSpeaker mediasoup.ActiveSpeakerObserver

	mu              sync.RWMutex
	clients         map[string][]mediasoup.Producer
	dataProducers   map[string][]mediasoup.DataProducer
	participants    map[string]*ParticipantConnection
	producerAdded   []func(p string, pp mediasoup.Producer)
	producerRemoved []func(p string, pp mediasoup.Producer)
	dataAdded       []func(p string, dp mediasoup.DataProducer)
	dataRemoved     []func(p string, dp mediasoup.DataProducer)
	closed          bool
}

// AddProducer stores the producer and notifies every other participant.
func (r *Room) AddProducer(pid string, p mediasoup.Producer) {
	r.mu.Lock()
	r.clients[pid] = append(r.clients[pid], p)
	r.mu.Unlock()

	// The observers only make sense for audio producers. Without adding the
	// producer to them the worker never emits volumes / dominantspeaker.
	if p.Kind() == mediasoup.AudioMediaKind {
		ref := struct{ ProducerID string }{ProducerID: p.ID()}
		if r.audioLevel != nil {
			if err := r.audioLevel.AddProducer(ref); err != nil {
				slog.Warn("add producer to audio level observer", "producerId", p.ID(), "error", err)
			}
		}
		if r.activeSpeaker != nil {
			if err := r.activeSpeaker.AddProducer(ref); err != nil {
				slog.Warn("add producer to active speaker observer", "producerId", p.ID(), "error", err)
			}
		}
	}

	r.mu.RLock()
	fns := r.producerAdded
	r.mu.RUnlock()
	for _, f := range fns {
		f(pid, p)
	}
}

// RemoveProducer drops a producer from the room bookkeeping and notifies the
// other participants so that they stop rendering the track. The producer itself
// is closed by the caller.
func (r *Room) RemoveProducer(pid, producerId string) {
	r.mu.Lock()
	pp, ok := r.clients[pid]
	if !ok {
		r.mu.Unlock()
		return
	}
	rest := make([]mediasoup.Producer, 0, len(pp))
	var removed mediasoup.Producer
	for _, p := range pp {
		if p.ID() == producerId {
			removed = p
			continue
		}
		rest = append(rest, p)
	}
	if removed == nil {
		r.mu.Unlock()
		return
	}
	if len(rest) == 0 {
		delete(r.clients, pid)
	} else {
		r.clients[pid] = rest
	}
	r.mu.Unlock()

	r.notifyProducerRemoved(pid, removed)
}

func (r *Room) notifyProducerRemoved(pid string, p mediasoup.Producer) {
	r.mu.RLock()
	fns := r.producerRemoved
	r.mu.RUnlock()
	for _, f := range fns {
		f(pid, p)
	}
}

// RemovePaticipant removes the participant and closes all of its producers,
// which in turn triggers the removal notification for the other participants.
func (r *Room) RemovePaticipant(pid string) {
	r.mu.Lock()
	producers := append([]mediasoup.Producer(nil), r.clients[pid]...)
	dataProducers := append([]mediasoup.DataProducer(nil), r.dataProducers[pid]...)
	delete(r.clients, pid)
	delete(r.dataProducers, pid)
	delete(r.participants, pid)
	r.mu.Unlock()

	for _, p := range producers {
		if p.Closed() {
			continue
		}
		r.notifyProducerRemoved(pid, p)
		p.Close()
	}
	for _, dp := range dataProducers {
		if dp.Closed() {
			continue
		}
		r.notifyDataProducerRemoved(pid, dp)
		dp.Close()
	}
}

// AddDataProducer stores a data producer and notifies the room.
func (r *Room) AddDataProducer(pid string, dp mediasoup.DataProducer) {
	r.mu.Lock()
	r.dataProducers[pid] = append(r.dataProducers[pid], dp)
	r.mu.Unlock()

	r.mu.RLock()
	fns := r.dataAdded
	r.mu.RUnlock()
	for _, f := range fns {
		f(pid, dp)
	}
}

func (r *Room) notifyDataProducerRemoved(pid string, dp mediasoup.DataProducer) {
	r.mu.RLock()
	fns := r.dataRemoved
	r.mu.RUnlock()
	for _, f := range fns {
		f(pid, dp)
	}
}

// Producer looks up a producer by id across all participants.
func (r *Room) Producer(producerId string) (mediasoup.Producer, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, value := range r.clients {
		for _, v := range value {
			if v.ID() == producerId {
				return v, true
			}
		}
	}

	return nil, false
}

// DataProducer looks up a data producer by id across all participants.
func (r *Room) DataProducer(dataProducerId string) (mediasoup.DataProducer, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, value := range r.dataProducers {
		for _, v := range value {
			if v.ID() == dataProducerId {
				return v, true
			}
		}
	}

	return nil, false
}

// ParticipantOfProducer returns the participant that owns a given producer.
func (r *Room) ParticipantOfProducer(producerId string) (string, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for pid, value := range r.clients {
		for _, v := range value {
			if v.ID() == producerId {
				return pid, true
			}
		}
	}

	return "", false
}

// Participants returns a snapshot of the participants currently in the room.
func (r *Room) Participants() []*ParticipantConnection {
	r.mu.RLock()
	defer r.mu.RUnlock()
	list := make([]*ParticipantConnection, 0, len(r.participants))
	for _, p := range r.participants {
		list = append(list, p)
	}

	return list
}

type PidProducerId struct {
	pid        string
	producerId string
	kind       mediasoup.MediaKind
	typ        mediasoup.ProducerType
}

// GetAllProducer returns every producer of every participant, used when a new
// participant connects and needs to consume the existing tracks.
func (r *Room) GetAllProducer() []*PidProducerId {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var list []*PidProducerId
	for key, value := range r.clients {
		for _, v := range value {
			list = append(list, &PidProducerId{
				pid: key, producerId: v.ID(), kind: v.Kind(), typ: v.Type(),
			})
		}
	}

	return list
}

type PidDataProducerId struct {
	pid            string
	dataProducerId string
}

func (r *Room) GetAllDataProducer() []*PidDataProducerId {
	r.mu.RLock()
	defer r.mu.RUnlock()
	var list []*PidDataProducerId
	for key, value := range r.dataProducers {
		for _, v := range value {
			list = append(list, &PidDataProducerId{pid: key, dataProducerId: v.ID()})
		}
	}

	return list
}

// Close tears the room down: every participant is disconnected and the router
// is closed so that the worker does not leak resources.
func (r *Room) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()

		return
	}
	r.closed = true
	participants := make([]*ParticipantConnection, 0, len(r.participants))
	for _, p := range r.participants {
		participants = append(participants, p)
	}
	r.mu.Unlock()

	deleteRoom(r.RoomId)

	for _, p := range participants {
		p.write(&ServerMessageRoomClosed{Action: "RoomClosed", RoomID: RoomId(r.RoomId)})
		p.closeConn()
	}

	// Close the observer before the router: closing the router already closes
	// the observer, and a second close sends a router.closeRtpObserver request
	// the worker answers with a MediaSoupNotFoundError.
	if r.audioLevel != nil {
		r.audioLevel.Close()
	}
	if r.activeSpeaker != nil {
		r.activeSpeaker.Close()
	}
	r.Router.Close()
	slog.Info("room closed", "roomId", r.RoomId)
}

// IsEmpty reports whether the room has no participant left.
func (r *Room) IsEmpty() bool {
	r.mu.RLock()
	defer r.mu.RUnlock()

	return len(r.participants) == 0
}

type ParticipantConnection struct {
	ParticipantId      string
	conn               *websocket.Conn
	room               *Room
	produceTransport   mediasoup.WebRtcTransport
	consumeTransport   mediasoup.WebRtcTransport
	clientCapabilities *mediasoup.RtpCapabilities

	mu            sync.RWMutex
	producers     map[string]mediasoup.Producer
	consumers     map[string]mediasoup.Consumer
	dataProducers map[string]mediasoup.DataProducer
	dataConsumers map[string]mediasoup.DataConsumer

	// consumersByProducer maps a producer id to the consumers created for it so
	// that the notification of a removed producer closes the matching consumers.
	consumersByProducer map[string][]mediasoup.Consumer

	maxIncomingBitrate *uint64
	maxOutgoingBitrate *uint64

	writeMu   sync.Mutex
	closeOnce sync.Once
}

func (p *ParticipantConnection) write(d any) error {
	dd, err := json.Marshal(d)
	if err != nil {
		return err
	}
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	return p.conn.Write(ctx, websocket.MessageText, dd)
}

// sendError reports a failed request back to the client, every request that can
// fail must answer something otherwise the client waits forever.
func (p *ParticipantConnection) sendError(request, reason string) {
	slog.Error("request failed", "participantId", p.ParticipantId, "request", request, "reason", reason)
	_ = p.write(&ServerMessageError{Action: "Error", Request: request, Reason: reason})
}

func (p *ParticipantConnection) closeConn() {
	p.closeOnce.Do(func() {
		_ = p.conn.Close(websocket.StatusNormalClosure, "bye")
	})
}

func (p *ParticipantConnection) Close() {
	p.room.RemovePaticipant(p.ParticipantId)
	deleteConn(p.ParticipantId)
	p.closeConsumers()
	p.closeTransports()

	// Reclaim the room once the last participant is gone, otherwise every room
	// ever created would keep a router and a worker binding alive forever.
	if p.room.IsEmpty() {
		p.room.Close()
	}
}

// closeConsumers closes every consumer created by this participant.
func (p *ParticipantConnection) closeConsumers() {
	p.mu.Lock()
	consumers := make([]mediasoup.Consumer, 0, len(p.consumers))
	for _, c := range p.consumers {
		consumers = append(consumers, c)
	}
	p.consumers = make(map[string]mediasoup.Consumer)
	p.consumersByProducer = make(map[string][]mediasoup.Consumer)
	p.mu.Unlock()

	for _, c := range consumers {
		if !c.Closed() {
			c.Close()
		}
	}
}

func (p *ParticipantConnection) closeTransports() {
	if p.produceTransport != nil && !p.produceTransport.Closed() {
		p.produceTransport.Close()
	}
	if p.consumeTransport != nil && !p.consumeTransport.Closed() {
		p.consumeTransport.Close()
	}
}

// closeConsumersOfProducer closes the consumers this participant created for a
// producer that no longer exists and tells the client about it.
func (p *ParticipantConnection) closeConsumersOfProducer(producerId string) {
	p.mu.Lock()
	list, ok := p.consumersByProducer[producerId]
	if ok {
		for _, c := range list {
			delete(p.consumers, c.ID())
		}
		delete(p.consumersByProducer, producerId)
	}
	p.mu.Unlock()

	if !ok {
		return
	}
	for _, c := range list {
		if !c.Closed() {
			c.Close()
		}
		p.write(&ServerMessageConsumerClosed{
			Action:     "ConsumerClosed",
			ID:         ConsumerId(c.ID()),
			ProducerID: ProducerId(producerId),
		})
	}
}

func (p *ParticipantConnection) read() error {
	var err error
	defer func() {
		p.Close()
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Error("end websocket read", "participantId", p.ParticipantId, "error", err)
		}
	}()
	for {
		var t websocket.MessageType
		var d []byte

		t, d, err = p.conn.Read(context.TODO())
		if err != nil {
			return err
		}
		if t != websocket.MessageText {
			slog.Warn("unexpected binary message", "participantId", p.ParticipantId)
			continue
		}

		action, perr := ParseClientMessage(d)
		if perr != nil {
			p.sendError("unknown", perr.Error())
			continue
		}
		env, perr := decodeClientMessage(d)
		if perr != nil {
			p.sendError(action, perr.Error())
			continue
		}
		if err = p.dispatch(action, env); err != nil {
			p.sendError(action, err.Error())
		}
	}
}

// dispatch handles a single client message. A non nil error is reported to the
// client and never breaks the connection, this matches the Rust example which
// keeps the websocket open unless the transport itself is broken.
func (p *ParticipantConnection) dispatch(action string, env *clientEnvelope) error {
	switch action {
	case "Init":
		caps := env.RtpCapabilities
		p.clientCapabilities = &caps

		return nil
	case "ConnectProducerTransport":
		if p.produceTransport == nil {
			return errors.New("no producer transport")
		}
		if err := p.produceTransport.Connect(env.DtlsParameters); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ConnectedProducerTransport"})
	case "Produce":
		if p.produceTransport == nil {
			return errors.New("no producer transport")
		}
		producer, err := p.produceTransport.Produce(&mediasoup.ProducerOptions{
			Kind:          env.Kind,
			RTPParameters: env.RtpParameters,
		})
		if err != nil {
			return err
		}
		p.mu.Lock()
		p.producers[producer.ID()] = producer
		p.mu.Unlock()
		p.room.AddProducer(p.ParticipantId, producer)
		slog.Info("producer created", "participantId", p.ParticipantId, "kind", env.Kind, "producerId", producer.ID())

		return p.write(&ServerMessageProduced{
			Action: "Produced",
			ID:     ProducerId(producer.ID()),
			Type:   string(producer.Type()),
		})
	case "ProducerPause":
		p.mu.RLock()
		producer, ok := p.producers[string(env.ID)]
		p.mu.RUnlock()
		if !ok {
			return errors.New("producer not found")
		}
		if err := producer.Pause(); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ProducerPaused"})
	case "ProducerResume":
		p.mu.RLock()
		producer, ok := p.producers[string(env.ID)]
		p.mu.RUnlock()
		if !ok {
			return errors.New("producer not found")
		}
		if err := producer.Resume(); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ProducerResumed"})
	case "ProducerClose":
		p.mu.Lock()
		producer, ok := p.producers[string(env.ID)]
		if ok {
			delete(p.producers, producer.ID())
		}
		p.mu.Unlock()
		if !ok {
			return errors.New("producer not found")
		}
		p.room.RemoveProducer(p.ParticipantId, producer.ID())
		producer.Close()
		slog.Info("producer closed", "participantId", p.ParticipantId, "producerId", producer.ID())

		return p.write(&ServerMessage{Action: "ProducerClosed"})
	case "ConnectConsumerTransport":
		if p.consumeTransport == nil {
			return errors.New("no consumer transport")
		}
		if err := p.consumeTransport.Connect(env.DtlsParameters); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ConnectedConsumerTransport"})
	case "Consume":
		if p.consumeTransport == nil {
			return errors.New("no consumer transport")
		}
		if p.clientCapabilities == nil {
			return errors.New("client rtp capabilities not received yet")
		}
		producer, ok := p.room.Producer(string(env.ProducerID))
		if !ok {
			return errors.New("producer not found")
		}
		consumer, err := p.consumeTransport.Consume(&mediasoup.ConsumerOptions{
			ProducerID:      producer.ID(),
			RTPCapabilities: *p.clientCapabilities,
			Paused:          new(true),
		})
		if err != nil {
			return err
		}
		p.mu.Lock()
		p.consumers[consumer.ID()] = consumer
		p.consumersByProducer[producer.ID()] = append(p.consumersByProducer[producer.ID()], consumer)
		p.mu.Unlock()
		slog.Info("consumer created", "participantId", p.ParticipantId, "consumerId", consumer.ID(), "producerId", producer.ID())

		return p.write(&ServerMessageConsumed{
			Action:         "Consumed",
			ID:             ConsumerId(consumer.ID()),
			ProducerID:     ProducerId(producer.ID()),
			Kind:           consumer.Kind(),
			Type:           string(consumer.Type()),
			RtpParameters:  consumer.RTPParameters(),
			ProducerPaused: consumer.ProducerPaused(),
		})
	case "ConsumerResume":
		p.mu.RLock()
		consumer, ok := p.consumers[string(env.ID)]
		p.mu.RUnlock()
		if !ok {
			return errors.New("consumer not found")
		}
		if err := consumer.Resume(); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ConsumerResumed"})
	case "ConsumerPause":
		p.mu.RLock()
		consumer, ok := p.consumers[string(env.ID)]
		p.mu.RUnlock()
		if !ok {
			return errors.New("consumer not found")
		}
		if err := consumer.Pause(); err != nil {
			return err
		}

		return p.write(&ServerMessage{Action: "ConsumerPaused"})
	case "DataProduce":
		if p.produceTransport == nil {
			return errors.New("no producer transport")
		}
		label, protocol := env.Label, env.Protocol
		if label == "" {
			label = "mediasoup-datachannel"
		}
		// On a WebRTC transport the SCTP stream parameters are negotiated by the
		// client (mediasoup-client generates them in its `producedata` event) and
		// must be echoed back here, the worker rejects the request otherwise.
		if env.SctpStreamParameters == nil {
			return errors.New("missing sctpStreamParameters")
		}
		dp, err := p.produceTransport.ProduceData(&mediasoup.DataProducerOptions{
			Label:                &label,
			Protocol:             &protocol,
			Paused:               env.Paused,
			SCTPStreamParameters: env.SctpStreamParameters,
		})
		if err != nil {
			return err
		}
		p.mu.Lock()
		p.dataProducers[dp.ID()] = dp
		p.mu.Unlock()
		p.room.AddDataProducer(p.ParticipantId, dp)
		slog.Info("data producer created", "participantId", p.ParticipantId, "dataProducerId", dp.ID())

		return p.write(&ServerMessageDataProduced{Action: "DataProduced", ID: DataProducerId(dp.ID())})
	case "DataConsume":
		if p.consumeTransport == nil {
			return errors.New("no consumer transport")
		}
		dp, ok := p.room.DataProducer(string(env.DataProducerID))
		if !ok {
			return errors.New("data producer not found")
		}
		dc, err := p.consumeTransport.ConsumeData(&mediasoup.DataConsumerOptions{
			DataProducerID: dp.ID(),
			Paused:         new(false),
		})
		if err != nil {
			return err
		}
		p.mu.Lock()
		p.dataConsumers[dc.ID()] = dc
		p.mu.Unlock()

		return p.write(&ServerMessageDataConsumed{
			Action:               "DataConsumed",
			ID:                   DataConsumerId(dc.ID()),
			DataProducerID:       DataProducerId(dp.ID()),
			SctpStreamParameters: dc.SCTPStreamParameters(),
			Label:                dc.Label(),
			Protocol:             dc.Protocol(),
			Paused:               dc.Paused(),
		})
	case "DataSend":
		p.mu.RLock()
		dp, ok := p.dataProducers[string(env.DataProducerID)]
		p.mu.RUnlock()
		if !ok {
			return errors.New("data producer not found")
		}
		dp.Send([]byte(env.Payload), true, nil, nil, nil, nil)

		return p.write(&ServerMessage{Action: "DataSent"})
	case "RestartIce":
		if p.produceTransport != nil {
			if _, err := p.produceTransport.RestartIce(); err != nil {
				return err
			}
			_ = p.write(&ServerMessage{Action: "ProducerIceRestarted"})
		}
		if p.consumeTransport != nil {
			if _, err := p.consumeTransport.RestartIce(); err != nil {
				return err
			}
			_ = p.write(&ServerMessage{Action: "ConsumerIceRestarted"})
		}

		return nil
	case "SetMaxIncomingBitrate":
		if p.produceTransport == nil {
			return errors.New("no producer transport")
		}
		if env.Bitrate <= 0 {
			return fmt.Errorf("invalid bitrate %d", env.Bitrate)
		}
		if err := p.produceTransport.SetMaxIncomingBitrate(env.Bitrate); err != nil {
			return err
		}
		bitrate := uint64(env.Bitrate)
		p.maxIncomingBitrate = &bitrate

		return p.write(&ServerMessageMaxIncomingBitrateSet{
			Action:  "MaxIncomingBitrateSet",
			Bitrate: env.Bitrate,
		})
	case "SetMaxOutgoingBitrate":
		if p.consumeTransport == nil {
			return errors.New("no consumer transport")
		}
		if env.Bitrate <= 0 {
			return fmt.Errorf("invalid bitrate %d", env.Bitrate)
		}
		if err := p.consumeTransport.SetMaxOutgoingBitrate(env.Bitrate); err != nil {
			return err
		}
		bitrate := uint64(env.Bitrate)
		p.maxOutgoingBitrate = &bitrate

		return p.write(&ServerMessageMaxOutgoingBitrateSet{
			Action:  "MaxOutgoingBitrateSet",
			Bitrate: env.Bitrate,
		})
	case "GetTransportStats":
		stats := &ServerMessageTransportStats{Action: "TransportStats"}
		if p.produceTransport != nil {
			stats.Producer = transportStatsPayload(p.produceTransport)
		}
		if p.consumeTransport != nil {
			stats.Consumer = transportStatsPayload(p.consumeTransport)
		}
		// The worker only reports these once a Producer/Consumer is flowing;
		// keep the configured values visible in the example UI as a fallback.
		if stats.Producer != nil && stats.Producer.MaxIncomingBitrate == nil &&
			p.maxIncomingBitrate != nil {
			v := *p.maxIncomingBitrate
			stats.Producer.MaxIncomingBitrate = &v
		}
		if stats.Consumer != nil && stats.Consumer.MaxOutgoingBitrate == nil &&
			p.maxOutgoingBitrate != nil {
			v := *p.maxOutgoingBitrate
			stats.Consumer.MaxOutgoingBitrate = &v
		}

		return p.write(stats)
	}

	return errors.New("unhandled action " + action)
}

func newRoom(worker mediasoup.Worker, server mediasoup.WebRtcServer, roomId string) (*Room, error) {
	router, err := worker.CreateRouter(&mediasoup.RouterOption{
		MediaCodecs: mediaCodecs(),
		AppData:     mediasoup.RouterAppData{},
	})
	if err != nil {
		return nil, err
	}
	room := &Room{
		RoomId:        roomId,
		Router:        router,
		webrtcserver:  server,
		clients:       map[string][]mediasoup.Producer{},
		dataProducers: map[string][]mediasoup.DataProducer{},
		participants:  map[string]*ParticipantConnection{},
	}

	// The audio level observer lets the server detect who is talking without
	// polling producer stats, its notifications are forwarded to the room.
	// Threshold is a dBov value, -50 means "anything louder than -50 dB counts
	// as speech".
	if observer, err := router.CreateAudioLevelObserver(&mediasoup.AudioLevelObserverOptions{
		MaxEntries: 1,
		Threshold:  -50,
		Interval:   500,
		AppData:    mediasoup.AudioLevelObserverAppData{},
	}); err != nil {
		slog.Warn("createAudioLevelObserver", "error", err)
	} else {
		room.audioLevel = observer
		observer.On("volumes", func(arg mediasoup.AudioLevelObserverEvents) {
			if arg.Volumes == nil {
				return
			}
			for _, v := range arg.Volumes.Arg1 {
				pid, ok := room.ParticipantOfProducer(v.Producer.ID())
				if !ok {
					continue
				}
				for _, p := range room.Participants() {
					_ = p.write(&ServerMessageAudioLevel{
						Action:     "AudioLevel",
						ProducerID: ProducerId(v.Producer.ID()),
						Particiant: ParticipantId(pid),
						Volume:     int8(v.Volume),
						Db:         float32(v.Volume),
					})
				}
			}
		})
	}

	// The active speaker observer reports the dominant speaker of the room, it
	// is forwarded as a notification so clients can highlight who is talking.
	if observer, err := router.CreateActiveSpeakerObserver(&mediasoup.ActiveSpeakerObserverOptions{
		Interval: 300,
		AppData:  mediasoup.ActiveSpeakerObserverAppData{},
	}); err != nil {
		slog.Warn("createActiveSpeakerObserver", "error", err)
	} else {
		room.activeSpeaker = observer
		observer.On("dominantspeaker", func(arg mediasoup.ActiveSpeakerObserverEvents) {
			if arg.Dominantspeaker == nil {
				return
			}
			pid, ok := room.ParticipantOfProducer(arg.Dominantspeaker.Arg1.Producer.ID())
			if !ok {
				return
			}
			for _, p := range room.Participants() {
				_ = p.write(&ServerMessageActiveSpeaker{
					Action:      "ActiveSpeaker",
					Participant: ParticipantId(pid),
				})
			}
		})
	}

	setRoom(roomId, room)
	slog.Info("room created", "roomId", roomId)

	return room, nil
}

func mediaCodecs() []*mediasoup.RtpCodecCapability {
	return []*mediasoup.RtpCodecCapability{
		{
			PreferredPayloadType: new(byte(111)),
			Kind:                 mediasoup.AudioMediaKind,
			MimeType:             "audio/opus",
			ClockRate:            48000,
			Channels:             new(byte(2)),
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "transport-cc"},
			},
		},
		{
			MimeType:  "video/VP8",
			ClockRate: 90000,
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "nack", Parameter: new("pli")},
				{Type: "ccm", Parameter: new("fir")},
				{Type: "goog-remb"},
				{Type: "transport-cc"},
			},
		},
		{
			MimeType:  "video/VP9",
			ClockRate: 90000,
			Parameters: map[string]any{
				"profile-id": 0,
			},
			RTCPFeedback: []*mediasoup.RtcpFeedback{
				{Type: "nack"},
				{Type: "nack", Parameter: new("pli")},
				{Type: "ccm", Parameter: new("fir")},
				{Type: "goog-remb"},
				{Type: "transport-cc"},
			},
		},
	}
}

// createTransport builds one WebRTC transport bound to the shared WebRTC server.
func transportStatsPayload(t mediasoup.WebRtcTransport) *ServerMessageTransportStatsPayload {
	stats, err := t.GetStats()
	if err != nil || len(stats) == 0 {
		return nil
	}
	// Since 3.40 the stats are a list of tagged stats objects: the transport one
	// is a TransportStats. The configured bitrate caps are no longer part of the
	// stats (they only live in the transport options), so the caller keeps
	// showing them from its own state.
	//
	// Which members the list holds and in which order is decided by the worker,
	// so the transport one is looked up by type rather than taken from index 0.
	var s mediasoup.TransportStats
	var found bool
	for _, stat := range stats {
		if typed, ok := stat.(mediasoup.TransportStats); ok {
			s, found = typed, true
			break
		}
	}
	if !found {
		return nil
	}

	return &ServerMessageTransportStatsPayload{
		RecvBitrate:    s.RecvBitrate,
		SendBitrate:    s.SendBitrate,
		RTPRecvBitrate: s.RecvRtpBitrate,
		RTPSendBitrate: s.SendRtpBitrate,
	}
}

func createTransport(room *Room, server mediasoup.WebRtcServer) (mediasoup.WebRtcTransport, error) {
	return room.Router.CreateWebRtcTransport(&mediasoup.WebRtcTransportOptions{
		EnableUdp: new(true),
		EnableTcp: new(true),
		// Data channels are negotiated over SCTP.
		EnableSctp: new(true),
		AppData:    map[string]any{},
		WebRtcTransportListen: &mediasoup.WebRtcTransportListen{
			WebRtcServer: server,
		},
	})
}

func transportOptions(t mediasoup.WebRtcTransport) TransportOptions {
	return TransportOptions{
		ID:             TransportId(t.ID()),
		DtlsParameters: t.DtlsParameters(),
		IceCandidates:  t.IceCandidates(),
		IceParameters:  t.IceParameters(),
		SctpParameters: t.SctpParameters(),
	}
}

func wsHandler(worker mediasoup.Worker, server mediasoup.WebRtcServer) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		roomId := r.URL.Query().Get("roomId")
		if roomId == "" {
			roomId = uuid.NewString()
		}

		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			OriginPatterns: []string{"*"},
		})
		if err != nil {
			slog.Error("websocket accept", "error", err)

			return
		}

		room, ok := getRoom(roomId)
		if !ok {
			room, err = newRoom(worker, server, roomId)
			if err != nil {
				slog.Error("create room", "roomId", roomId, "error", err)
				_ = c.Close(websocket.StatusInternalError, "failed to create room")

				return
			}
		}

		p := &ParticipantConnection{
			ParticipantId:       uuid.NewString(),
			conn:                c,
			room:                room,
			producers:           map[string]mediasoup.Producer{},
			consumers:           map[string]mediasoup.Consumer{},
			dataProducers:       map[string]mediasoup.DataProducer{},
			dataConsumers:       map[string]mediasoup.DataConsumer{},
			consumersByProducer: map[string][]mediasoup.Consumer{},
		}

		p.produceTransport, err = createTransport(room, server)
		if err != nil {
			slog.Error("create producer transport", "error", err)
			_ = c.Close(websocket.StatusInternalError, "no producer transport")

			return
		}
		p.consumeTransport, err = createTransport(room, server)
		if err != nil {
			slog.Error("create consumer transport", "error", err)
			p.produceTransport.Close()
			_ = c.Close(websocket.StatusInternalError, "no consumer transport")

			return
		}

		room.mu.Lock()
		room.participants[p.ParticipantId] = p
		room.mu.Unlock()
		setConn(p.ParticipantId, p)

		// The Init message carries everything the client needs to build its
		// device and both transports in one round trip.
		init := &ServerMessageInit{
			Action:                   "Init",
			RoomID:                   RoomId(room.RoomId),
			ParticipantID:            ParticipantId(p.ParticipantId),
			ConsumerTransportOptions: transportOptions(p.consumeTransport),
			ProducerTransportOptions: transportOptions(p.produceTransport),
			RouterRtpCapabilities:    *room.Router.RtpCapabilities(),
		}

		room.mu.Lock()
		room.producerAdded = append(room.producerAdded, func(pr string, pp mediasoup.Producer) {
			if pr == p.ParticipantId {
				return
			}
			_ = p.write(&ServerMessageProducerAdded{
				Action:        "ProducerAdded",
				ParticipantID: ParticipantId(pr),
				ProducerID:    ProducerId(pp.ID()),
				Kind:          string(pp.Kind()),
				Type:          string(pp.Type()),
			})
		})

		room.producerRemoved = append(room.producerRemoved, func(pr string, pp mediasoup.Producer) {
			if pr == p.ParticipantId {
				return
			}
			p.closeConsumersOfProducer(pp.ID())
			_ = p.write(&ServerMessageProducerRemoved{
				Action:        "ProducerRemoved",
				ParticipantID: ParticipantId(pr),
				ProducerID:    ProducerId(pp.ID()),
			})
		})

		room.dataAdded = append(room.dataAdded, func(pr string, dp mediasoup.DataProducer) {
			if pr == p.ParticipantId {
				return
			}
			_ = p.write(&ServerMessageDataProducerAdded{
				Action:               "DataProducerAdded",
				ParticipantID:        ParticipantId(pr),
				DataProducerID:       DataProducerId(dp.ID()),
				SctpStreamParameters: dp.SCTPStreamParameters(),
				Label:                dp.Label(),
				Protocol:             dp.Protocol(),
				Paused:               dp.Paused(),
			})
		})

		room.dataRemoved = append(room.dataRemoved, func(pr string, dp mediasoup.DataProducer) {
			if pr == p.ParticipantId {
				return
			}
			_ = p.write(&ServerMessageDataProducerRemoved{
				Action:         "DataProducerRemoved",
				ParticipantID:  ParticipantId(pr),
				DataProducerID: DataProducerId(dp.ID()),
			})
		})
		room.mu.Unlock()

		// Tell the new participant about the producers that already exist so it
		// can consume them.
		for _, v := range room.GetAllProducer() {
			init.ExistingProducers = append(init.ExistingProducers, ServerMessageProducerAdded{
				Action:        "ProducerAdded",
				ParticipantID: ParticipantId(v.pid),
				ProducerID:    ProducerId(v.producerId),
				Kind:          string(v.kind),
				Type:          string(v.typ),
			})
		}
		_ = p.write(init)
		for _, v := range room.GetAllDataProducer() {
			if dp, ok := room.DataProducer(v.dataProducerId); ok {
				_ = p.write(&ServerMessageDataProducerAdded{
					Action:               "DataProducerAdded",
					ParticipantID:        ParticipantId(v.pid),
					DataProducerID:       DataProducerId(dp.ID()),
					SctpStreamParameters: dp.SCTPStreamParameters(),
					Label:                dp.Label(),
					Protocol:             dp.Protocol(),
					Paused:               dp.Paused(),
				})
			}
		}

		slog.Info("participant joined", "roomId", room.RoomId, "participantId", p.ParticipantId)
		_ = p.read()
	}
}

func newWorker() mediasoup.Worker {
	return mediasoup.NewWorker(&mediasoup.WorkerSettings{
		LogLevel: new(mediasoup.Debug),
		LogTags:  mediasoup.DefaultLogTags(),
		Metrics:  workerMetrics.Hooks(),
	})
}

func newWebRtcServer(worker mediasoup.Worker) (mediasoup.WebRtcServer, error) {
	port := uint16(2233)
	if v := os.Getenv("MEDIASOUP_PORT"); v != "" {
		var p uint16
		if _, err := fmt.Sscanf(v, "%d", &p); err == nil && p > 0 {
			port = p
		}
	}

	return worker.CreateWebRtcServer(&mediasoup.WebRtcServerOption{
		ListenInfos: []*mediasoup.TransportListenInfo{
			{
				Protocol:         mediasoup.UDPTransportProtocol,
				IP:               "127.0.0.1",
				AnnouncedAddress: new("127.0.0.1"),
				Port:             &port,
				SendBufferSize:   new(uint32(1024 * 100)),
				RecvBufferSize:   new(uint32(1024 * 100)),
			},
		},
	})
}

func main() {
	worker := newWorker()
	defer worker.Close()

	server, err := newWebRtcServer(worker)
	if err != nil {
		slog.Error("createWebRtcServer", "error", err)

		return
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", wsHandler(worker, server))
	// Health endpoint, handy for the tests and for a reverse proxy.
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"status": "ok",
			"rooms":  roomHubCount(),
			"conns":  connHubCount(),
		})
	})
	// Prometheus-compatible monitoring endpoint.
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		if err := workerMetrics.WritePrometheus(w); err != nil {
			slog.Error("write metrics", "error", err)
			return
		}
		_, _ = fmt.Fprintf(w,
			"# HELP mediasoup_videoroom_rooms Current number of rooms.\n"+
				"# TYPE mediasoup_videoroom_rooms gauge\n"+
				"mediasoup_videoroom_rooms %d\n"+
				"# HELP mediasoup_videoroom_connections Current number of websocket connections.\n"+
				"# TYPE mediasoup_videoroom_connections gauge\n"+
				"mediasoup_videoroom_connections %d\n",
			roomHubCount(), connHubCount())
	})

	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":3000"
	}
	slog.Info("listening", "addr", addr)
	if err := http.ListenAndServe(addr, mux); err != nil {
		slog.Error("listen", "error", err)
	}
}
