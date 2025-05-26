/**
 * Wire protocol shared with the Go server in `examples/videoroom`.
 *
 * The Go side is the source of truth: `examples/videoroom/message.go` declares
 * `ClientActions` / `ServerActions` and the structs below mirror the JSON those
 * structs produce. Keep the two in sync, `src/protocol.test.ts` asserts that
 * every action of the Go lists is handled here.
 */
import type {
	DataConsumerOptions,
	DtlsParameters,
	MediaKind,
	RtpCapabilities,
	RtpParameters,
	SctpStreamParameters,
	TransportOptions
} from 'mediasoup-client/types';

type Brand<K, T> = K & { __brand: T };

export type RoomId = Brand<string, 'RoomId'>;
export type ParticipantId = Brand<string, 'ParticipantId'>;
export type ConsumerId = Brand<string, 'ConsumerId'>;
export type ProducerId = Brand<string, 'ProducerId'>;
export type DataProducerId = Brand<string, 'DataProducerId'>;
export type DataConsumerId = Brand<string, 'DataConsumerId'>;
export type TransportId = Brand<string, 'TransportId'>;

// --- server -> client -------------------------------------------------------

export interface ServerInit
{	action: 'Init';
	roomId: RoomId;
	participantId: ParticipantId;
	consumerTransportOptions: TransportOptions;
	producerTransportOptions: TransportOptions;
	routerRtpCapabilities: RtpCapabilities;
	existingProducers?: ServerProducerAdded[];
}

export type ProducerType = 'simple' | 'simulcast' | 'svc';
export type ConsumerType = 'simple' | 'simulcast' | 'svc' | 'pipe';

export interface ServerProducerAdded
{
	action: 'ProducerAdded';
	participantId: ParticipantId;
	producerId: ProducerId;
	kind?: MediaKind;
	type?: ProducerType;
}

export interface ServerProducerRemoved
{
	action: 'ProducerRemoved';
	participantId: ParticipantId;
	producerId: ProducerId;
}

export interface ServerConnectedProducerTransport
{
	action: 'ConnectedProducerTransport';
}

export interface ServerMaxIncomingBitrateSet
{
	action: 'MaxIncomingBitrateSet';
	bitrate: number;
}

export interface ServerMaxOutgoingBitrateSet
{
	action: 'MaxOutgoingBitrateSet';
	bitrate: number;
}

export interface ServerTransportStatsPayload
{
	recvBitrate: number;
	sendBitrate: number;
	rtpRecvBitrate: number;
	rtpSendBitrate: number;
	maxIncomingBitrate?: number;
	maxOutgoingBitrate?: number;
	minOutgoingBitrate?: number;
}

export interface ServerTransportStats
{
	action: 'TransportStats';
	producer?: ServerTransportStatsPayload;
	consumer?: ServerTransportStatsPayload;
}

export interface ServerProduced
{
	action: 'Produced';
	id: ProducerId;
	type?: ProducerType;
}

export interface ServerProducerPaused
{
	action: 'ProducerPaused';
}

export interface ServerProducerResumed
{
	action: 'ProducerResumed';
}

export interface ServerProducerClosed
{
	action: 'ProducerClosed';
}

export interface ServerConnectedConsumerTransport
{
	action: 'ConnectedConsumerTransport';
}

export interface ServerConsumed
{
	action: 'Consumed';
	id: ConsumerId;
	producerId: ProducerId;
	kind: MediaKind;
	type?: ConsumerType;
	rtpParameters: RtpParameters;
	producerPaused?: boolean;
}

export interface ServerConsumerResumed
{
	action: 'ConsumerResumed';
}

export interface ServerConsumerPaused
{
	action: 'ConsumerPaused';
}

export interface ServerConsumerClosed
{
	action: 'ConsumerClosed';
	id: ConsumerId;
	producerId: ProducerId;
}

export interface ServerDataProducerAdded
{
	action: 'DataProducerAdded';
	participantId: ParticipantId;
	dataProducerId: DataProducerId;
	sctpStreamParameters?: SctpStreamParameters;
	label?: string;
	protocol?: string;
	paused?: boolean;
}

export interface ServerDataProducerRemoved
{
	action: 'DataProducerRemoved';
	participantId: ParticipantId;
	dataProducerId: DataProducerId;
}

export interface ServerDataProduced
{
	action: 'DataProduced';
	id: DataProducerId;
}

export interface ServerDataConsumed
{
	action: 'DataConsumed';
	id: DataConsumerId;
	dataProducerId: DataProducerId;
	sctpStreamParameters?: SctpStreamParameters;
	label?: string;
	protocol?: string;
	paused?: boolean;
}

export interface ServerDataSent
{
	action: 'DataSent';
}

export interface ServerProducerIceRestarted
{
	action: 'ProducerIceRestarted';
}

export interface ServerConsumerIceRestarted
{
	action: 'ConsumerIceRestarted';
}

export interface ServerAudioLevel
{
	action: 'AudioLevel';
	producerId: ProducerId;
	participantId: ParticipantId;
	volume: number;
	db: number;
}

export interface ServerActiveSpeaker
{
	action: 'ActiveSpeaker';
	participantId: ParticipantId;
}

export interface ServerRoomClosed
{
	action: 'RoomClosed';
	roomId: RoomId;
}

export interface ServerError
{
	action: 'Error';
	request: string;
	reason: string;
}

export type ServerMessage =
	| ServerInit
	| ServerProducerAdded
	| ServerProducerRemoved
	| ServerConnectedProducerTransport
	| ServerMaxIncomingBitrateSet
	| ServerMaxOutgoingBitrateSet
	| ServerTransportStats
	| ServerProduced
	| ServerProducerPaused
	| ServerProducerResumed
	| ServerProducerClosed
	| ServerConnectedConsumerTransport
	| ServerConsumed
	| ServerConsumerResumed
	| ServerConsumerPaused
	| ServerConsumerClosed
	| ServerDataProducerAdded
	| ServerDataProducerRemoved
	| ServerDataProduced
	| ServerDataConsumed
	| ServerDataSent
	| ServerProducerIceRestarted
	| ServerConsumerIceRestarted
	| ServerAudioLevel
	| ServerActiveSpeaker
	| ServerRoomClosed
	| ServerError;

// --- client -> server -------------------------------------------------------

export interface ClientInit
{
	action: 'Init';
	rtpCapabilities: RtpCapabilities;
}

export interface ClientConnectProducerTransport
{
	action: 'ConnectProducerTransport';
	dtlsParameters: DtlsParameters;
}

export interface ClientConnectConsumerTransport
{
	action: 'ConnectConsumerTransport';
	dtlsParameters: DtlsParameters;
}

export interface ClientProduce
{
	action: 'Produce';
	kind: MediaKind;
	rtpParameters: RtpParameters;
}

export interface ClientConsume
{
	action: 'Consume';
	producerId: ProducerId;
}

export interface ClientConsumerResume
{
	action: 'ConsumerResume';
	id: ConsumerId;
}

export interface ClientConsumerPause
{
	action: 'ConsumerPause';
	id: ConsumerId;
}

export interface ClientProducerPause
{
	action: 'ProducerPause';
	id: ProducerId;
}

export interface ClientProducerResume
{
	action: 'ProducerResume';
	id: ProducerId;
}

export interface ClientProducerClose
{
	action: 'ProducerClose';
	id: ProducerId;
}

export interface ClientDataProduce
{
	action: 'DataProduce';
	label?: string;
	protocol?: string;
	paused?: boolean;
	/** Negotiated client side, the worker rejects the request without them. */
	sctpStreamParameters: SctpStreamParameters;
}

export interface ClientDataConsume
{
	action: 'DataConsume';
	dataProducerId: DataProducerId;
}

export interface ClientDataSend
{
	action: 'DataSend';
	dataProducerId: DataProducerId;
	payload: string;
}

export interface ClientRestartIce
{
	action: 'RestartIce';
}

export interface ClientSetMaxIncomingBitrate
{
	action: 'SetMaxIncomingBitrate';
	bitrate: number;
}

export interface ClientSetMaxOutgoingBitrate
{
	action: 'SetMaxOutgoingBitrate';
	bitrate: number;
}

export interface ClientGetTransportStats
{
	action: 'GetTransportStats';
}

export type ClientMessage =
	| ClientInit
	| ClientConnectProducerTransport
	| ClientConnectConsumerTransport
	| ClientProduce
	| ClientConsume
	| ClientConsumerResume
	| ClientConsumerPause
	| ClientProducerPause
	| ClientProducerResume
	| ClientProducerClose
	| ClientDataProduce
	| ClientDataConsume
	| ClientDataSend
	| ClientRestartIce
	| ClientSetMaxIncomingBitrate
	| ClientSetMaxOutgoingBitrate
	| ClientGetTransportStats;

/** Every action the Go server declares in `ClientActions`. */
export const CLIENT_ACTIONS = [
	'Init',
	'ConnectProducerTransport',
	'Produce',
	'ConnectConsumerTransport',
	'Consume',
	'ConsumerResume',
	'ConsumerPause',
	'ProducerPause',
	'ProducerResume',
	'ProducerClose',
	'DataProduce',
	'DataConsume',
	'DataSend',
	'RestartIce',
	'SetMaxIncomingBitrate',
	'SetMaxOutgoingBitrate',
	'GetTransportStats'
] as const satisfies readonly ClientMessage['action'][];

/** Every action the Go server declares in `ServerActions`. */
export const SERVER_ACTIONS = [
	'Init',
	'ProducerAdded',
	'ProducerRemoved',
	'ConnectedProducerTransport',
	'Produced',
	'ProducerPaused',
	'ProducerResumed',
	'ProducerClosed',
	'ConnectedConsumerTransport',
	'Consumed',
	'ConsumerResumed',
	'ConsumerPaused',
	'ConsumerClosed',
	'DataProducerAdded',
	'DataProducerRemoved',
	'DataProduced',
	'DataConsumed',
	'DataSent',
	'ProducerIceRestarted',
	'ConsumerIceRestarted',
	'MaxIncomingBitrateSet',
	'MaxOutgoingBitrateSet',
	'TransportStats',
	'AudioLevel',
	'ActiveSpeaker',
	'RoomClosed',
	'Error'
] as const satisfies readonly ServerMessage['action'][];

/**
 * Server messages that answer a client request. Everything else is a
 * notification emitted by the room.
 */
export const RESPONSE_ACTIONS = [
	'ConnectedProducerTransport',
	'Produced',
	'ProducerPaused',
	'ProducerResumed',
	'ProducerClosed',
	'ConnectedConsumerTransport',
	'Consumed',
	'ConsumerResumed',
	'ConsumerPaused',
	'DataProduced',
	'DataConsumed',
	'DataSent',
	'ProducerIceRestarted',
	'ConsumerIceRestarted',
	'MaxIncomingBitrateSet',
	'MaxOutgoingBitrateSet',
	'TransportStats',
	'Error'
] as const satisfies readonly ServerMessage['action'][];

export function isServerMessage(value: unknown): value is ServerMessage
{
	return (
		typeof value === 'object' &&
		value !== null &&
		typeof (value as { action?: unknown }).action === 'string' &&
		(SERVER_ACTIONS as readonly string[]).includes((value as ServerMessage).action)
	);
}

/** Narrowing helper used by the client to build consume options. */
export type ServerConsumedOptions = DataConsumerOptions & {
	producerId: ProducerId;
};
