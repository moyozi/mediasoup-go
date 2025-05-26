package main

import (
	"encoding/json"
	"errors"
	"fmt"

	"mediasoupgo"
)

type (
	TransportId    string
	RoomId         string
	ProducerId     string
	ConsumerId     string
	ParticipantId  string
	DataProducerId string
	DataConsumerId string
)

// ServerMessage represents messages sent from server to client.
type ServerMessage struct {
	Action string `json:"action"`
}

type TransportOptions struct {
	ID             TransportId                 `json:"id"`
	DtlsParameters mediasoupgo.DtlsParameters  `json:"dtlsParameters"`
	IceCandidates  []*mediasoupgo.IceCandidate `json:"iceCandidates"`
	IceParameters  mediasoupgo.IceParameters   `json:"iceParameters"`
	SctpParameters *mediasoupgo.SctpParameters `json:"sctpParameters,omitempty"`
}

type (
	// Specific server message types
	ServerMessageInit struct {
		Action                   string                       `json:"action"`
		RoomID                   RoomId                       `json:"roomId"`
		ParticipantID            ParticipantId                `json:"participantId"`
		ConsumerTransportOptions TransportOptions             `json:"consumerTransportOptions"`
		ProducerTransportOptions TransportOptions             `json:"producerTransportOptions"`
		RouterRtpCapabilities    mediasoupgo.RtpCapabilities  `json:"routerRtpCapabilities"`
		ExistingProducers        []ServerMessageProducerAdded `json:"existingProducers"`
	}
)

type ServerMessageProducerAdded struct {
	Action        string        `json:"action"`
	ParticipantID ParticipantId `json:"participantId"`
	ProducerID    ProducerId    `json:"producerId"`
	Kind          string        `json:"kind"`
	Type          string        `json:"type,omitempty"`
}

type ServerMessageProducerRemoved struct {
	Action        string        `json:"action"`
	ParticipantID ParticipantId `json:"participantId"`
	ProducerID    ProducerId    `json:"producerId"`
}

type ServerMessageProduced struct {
	Action string     `json:"action"`
	ID     ProducerId `json:"id"`
	Type   string     `json:"type,omitempty"`
}

type ServerMessageMaxIncomingBitrateSet struct {
	Action  string `json:"action"`
	Bitrate int    `json:"bitrate"`
}

type ServerMessageMaxOutgoingBitrateSet struct {
	Action  string `json:"action"`
	Bitrate int    `json:"bitrate"`
}

type ServerMessageTransportStats struct {
	Action   string                              `json:"action"`
	Producer *ServerMessageTransportStatsPayload `json:"producer,omitempty"`
	Consumer *ServerMessageTransportStatsPayload `json:"consumer,omitempty"`
}

type ServerMessageTransportStatsPayload struct {
	RecvBitrate        uint64  `json:"recvBitrate"`
	SendBitrate        uint64  `json:"sendBitrate"`
	RTPRecvBitrate     uint64  `json:"rtpRecvBitrate"`
	RTPSendBitrate     uint64  `json:"rtpSendBitrate"`
	MaxIncomingBitrate *uint64 `json:"maxIncomingBitrate,omitempty"`
	MaxOutgoingBitrate *uint64 `json:"maxOutgoingBitrate,omitempty"`
	MinOutgoingBitrate *uint64 `json:"minOutgoingBitrate,omitempty"`
}

type ServerMessageConsumed struct {
	Action         string                    `json:"action"`
	ID             ConsumerId                `json:"id"`
	ProducerID     ProducerId                `json:"producerId"`
	Kind           mediasoupgo.MediaKind     `json:"kind"`
	Type           string                    `json:"type,omitempty"`
	RtpParameters  mediasoupgo.RtpParameters `json:"rtpParameters"`
	ProducerPaused bool                      `json:"producerPaused"`
}

// ServerMessageConsumersAdded is sent after Consume data: when a single producer
// results in several consumers (e.g. several data consumers) the server reports
// the whole list at once so the client does not have to guess.
type ServerMessageDataProducerAdded struct {
	Action               string                            `json:"action"`
	ParticipantID        ParticipantId                     `json:"participantId"`
	DataProducerID       DataProducerId                    `json:"dataProducerId"`
	SctpStreamParameters *mediasoupgo.SctpStreamParameters `json:"sctpStreamParameters"`
	Label                string                            `json:"label"`
	Protocol             string                            `json:"protocol"`
	Paused               bool                              `json:"paused"`
}

type ServerMessageDataProducerRemoved struct {
	Action         string         `json:"action"`
	ParticipantID  ParticipantId  `json:"participantId"`
	DataProducerID DataProducerId `json:"dataProducerId"`
}

type ServerMessageDataProduced struct {
	Action string         `json:"action"`
	ID     DataProducerId `json:"id"`
}

type ServerMessageDataConsumed struct {
	Action               string                            `json:"action"`
	ID                   DataConsumerId                    `json:"id"`
	DataProducerID       DataProducerId                    `json:"dataProducerId"`
	SctpStreamParameters *mediasoupgo.SctpStreamParameters `json:"sctpStreamParameters"`
	Label                string                            `json:"label"`
	Protocol             string                            `json:"protocol"`
	Paused               bool                              `json:"paused"`
}

// ServerMessageConsumersClosed is sent when a consumer was closed server side
// (for example because its producer was closed or the participant left).
type ServerMessageConsumerClosed struct {
	Action     string     `json:"action"`
	ID         ConsumerId `json:"id"`
	ProducerID ProducerId `json:"producerId"`
}

// ServerMessageAudioLevel is emitted by the AudioLevelObserver and forwarded to
// every participant of the room, it replaces the need to poll producer stats.
type ServerMessageAudioLevel struct {
	Action     string        `json:"action"`
	ProducerID ProducerId    `json:"producerId"`
	Particiant ParticipantId `json:"participantId"`
	Volume     int8          `json:"volume"`
	Db         float32       `json:"db"`
}

// ServerMessageActiveSpeaker is emitted by the ActiveSpeakerObserver.
type ServerMessageActiveSpeaker struct {
	Action      string        `json:"action"`
	Participant ParticipantId `json:"participantId"`
}

// ServerMessageError reports a failed request, every client message that can
// fail is answered with either its success message or one of these. Without it
// the client would wait for a response forever.
type ServerMessageError struct {
	Action  string `json:"action"`
	Request string `json:"request"`
	Reason  string `json:"reason"`
}

type ServerMessageRoomClosed struct {
	Action string `json:"action"`
	RoomID RoomId `json:"roomId"`
}

// ClientMessage represents messages sent from client to server.
type ClientMessage struct {
	Action string `json:"action"`
}

// wire envelope used while dispatching, keeps the parsing in one place.
type clientEnvelope struct {
	Action               string                            `json:"action"`
	RtpCapabilities      mediasoupgo.RtpCapabilities       `json:"rtpCapabilities"`
	DtlsParameters       mediasoupgo.DtlsParameters        `json:"dtlsParameters"`
	Kind                 mediasoupgo.MediaKind             `json:"kind"`
	RtpParameters        mediasoupgo.RtpParameters         `json:"rtpParameters"`
	SctpStreamParameters *mediasoupgo.SctpStreamParameters `json:"sctpStreamParameters"`
	ProducerID           ProducerId                        `json:"producerId"`
	DataProducerID       DataProducerId                    `json:"dataProducerId"`
	ID                   string                            `json:"id"`
	Label                string                            `json:"label"`
	Protocol             string                            `json:"protocol"`
	Paused               *bool                             `json:"paused"`
	Payload              json.RawMessage                   `json:"payload"`
	Bitrate              int                               `json:"bitrate"`
}

// Specific client message types
type ClientMessageInit struct {
	RtpCapabilities mediasoupgo.RtpCapabilities `json:"rtpCapabilities"`
	Action          string                      `json:"action"`
}

type ClientMessageConnectProducerTransport struct {
	DtlsParameters mediasoupgo.DtlsParameters `json:"dtlsParameters"`
	Action         string                     `json:"action"`
}

type ClientMessageProduce struct {
	Kind          mediasoupgo.MediaKind     `json:"kind"`
	RtpParameters mediasoupgo.RtpParameters `json:"rtpParameters"`
	Action        string                    `json:"action"`
}

type ClientMessageConnectConsumerTransport struct {
	DtlsParameters mediasoupgo.DtlsParameters `json:"dtlsParameters"`
	Action         string                     `json:"action"`
}

type ClientMessageConsume struct {
	ProducerID ProducerId `json:"producerId"`
	Action     string     `json:"action"`
}

type ClientMessageConsumerResume struct {
	ID     ConsumerId `json:"id"`
	Action string     `json:"action"`
}

type ClientMessageConsumerPause struct {
	ID     ConsumerId `json:"id"`
	Action string     `json:"action"`
}

type ClientMessageProducerPause struct {
	ID     ProducerId `json:"id"`
	Action string     `json:"action"`
}

type ClientMessageProducerResume struct {
	ID     ProducerId `json:"id"`
	Action string     `json:"action"`
}

type ClientMessageProducerClose struct {
	ID     ProducerId `json:"id"`
	Action string     `json:"action"`
}

type ClientMessageDataProduce struct {
	Label    string `json:"label"`
	Protocol string `json:"protocol"`
	Paused   *bool  `json:"paused"`
	Action   string `json:"action"`
}

type ClientMessageDataConsume struct {
	DataProducerID DataProducerId `json:"dataProducerId"`
	Action         string         `json:"action"`
}

type ClientMessageDataSend struct {
	DataProducerID DataProducerId `json:"dataProducerId"`
	Payload        string         `json:"payload"`
	Action         string         `json:"action"`
}

type ClientMessageRestartIce struct {
	ID     TransportId `json:"id"`
	Action string      `json:"action"`
}

type ClientMessageSetMaxIncomingBitrate struct {
	Bitrate int    `json:"bitrate"`
	Action  string `json:"action"`
}

type ClientMessageSetMaxOutgoingBitrate struct {
	Bitrate int    `json:"bitrate"`
	Action  string `json:"action"`
}

type ClientMessageGetTransportStats struct {
	Action string `json:"action"`
}

// ClientActions lists every action the server understands, kept in one place so
// that ParseClientMessage and the dispatcher can never drift apart.
var ClientActions = []string{
	"Init",
	"ConnectProducerTransport",
	"Produce",
	"ConnectConsumerTransport",
	"Consume",
	"ConsumerResume",
	"ConsumerPause",
	"ProducerPause",
	"ProducerResume",
	"ProducerClose",
	"DataProduce",
	"DataConsume",
	"DataSend",
	"RestartIce",
	"SetMaxIncomingBitrate",
	"SetMaxOutgoingBitrate",
	"GetTransportStats",
}

// ServerActions lists every action the server may send to a client.
var ServerActions = []string{
	"Init",
	"ProducerAdded",
	"ProducerRemoved",
	"ConnectedProducerTransport",
	"Produced",
	"ProducerPaused",
	"ProducerResumed",
	"ProducerClosed",
	"ConnectedConsumerTransport",
	"Consumed",
	"ConsumerResumed",
	"ConsumerPaused",
	"ConsumerClosed",
	"DataProducerAdded",
	"DataProducerRemoved",
	"DataProduced",
	"DataConsumed",
	"DataSent",
	"ProducerIceRestarted",
	"ConsumerIceRestarted",
	"MaxIncomingBitrateSet",
	"MaxOutgoingBitrateSet",
	"TransportStats",
	"AudioLevel",
	"ActiveSpeaker",
	"RoomClosed",
	"Error",
}

// ParseClientMessage validates that d is a well formed client message and that
// the action is known. The typed payload is decoded by decodeClientMessage.
func ParseClientMessage(d []byte) (string, error) {
	var m ClientMessage
	if err := json.Unmarshal(d, &m); err != nil {
		return "", fmt.Errorf("invalid client message: %w", err)
	}
	if m.Action == "" {
		return "", errors.New("client message without action")
	}
	for _, a := range ClientActions {
		if a == m.Action {
			return m.Action, nil
		}
	}

	return "", fmt.Errorf("unknown client action %q", m.Action)
}

func decodeClientMessage(d []byte) (*clientEnvelope, error) {
	var env clientEnvelope
	if err := json.Unmarshal(d, &env); err != nil {
		return nil, fmt.Errorf("invalid client message: %w", err)
	}

	return &env, nil
}

// ParseServerMessage validates a server message, it is used by the tests and by
// the examples to keep the wire format honest.
func ParseServerMessage(d []byte) (string, error) {
	var m ServerMessage
	if err := json.Unmarshal(d, &m); err != nil {
		return "", fmt.Errorf("invalid server message: %w", err)
	}
	if m.Action == "" {
		return "", errors.New("server message without action")
	}
	for _, a := range ServerActions {
		if a == m.Action {
			return m.Action, nil
		}
	}

	return "", fmt.Errorf("unknown server action %q", m.Action)
}
