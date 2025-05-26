/* eslint-disable no-console */
/**
 * videoroom example client.
 *
 * The server is `examples/videoroom` in the mediasoupgo repository, the wire
 * protocol is described in `protocol.ts` and asserted against the Go side in
 * `protocol.test.ts`.
 *
 * The page expects the Go server to be reachable through the bun dev server
 * (`bun run start` proxies /ws to http://localhost:3000), so the websocket url
 * is resolved relative to the page and can be overridden with `?ws=`.
 */
import { Device } from 'mediasoup-client';
import type {
	Consumer,
	DataConsumer,
	DataProducer,
	Producer,
	ProducerOptions,
	SctpStreamParameters,
	Transport
} from 'mediasoup-client/types';

import { Participants } from './participants';
import {
	CLIENT_ACTIONS,
	type ConsumerId,
	type DataConsumerId,
	type DataProducerId,
	type ParticipantId,
	type ProducerId,
	type ServerConsumed,
	type ServerDataConsumed,
	type ServerDataProduced,
	type ServerError,
	type ServerMaxIncomingBitrateSet,
	type ServerMaxOutgoingBitrateSet,
	type ServerMessage,
	type ServerInit,
	type ServerProduced,
	type ServerTransportStats
} from './protocol';
import { VideoroomSocket } from './socket';

/** Resolve `ws://` url of the Go server, honouring `?ws=` and same-origin. */
function resolveSocketUrl(): string
{
	const params = new URLSearchParams(location.search);
	const explicit = params.get('ws');

	if (explicit)
	{
		return explicit;
	}

	const url = new URL(location.href);

	url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:';
	url.pathname = '/ws';
	url.hash = '';

	return url.toString();
}

type PublishMode = 'simple' | 'simulcast' | 'svc';

class VideoroomClient
{
	private readonly socket: VideoroomSocket;
	private readonly participants: Participants;
	private readonly sendPreview: HTMLVideoElement;

	private device?: Device;
	private producerTransport?: Transport;
	private consumerTransport?: Transport;
	private sendStream?: MediaStream;

	private readonly producers = new Map<ProducerId, Producer>();
	private readonly consumers = new Map<ConsumerId, Consumer>();
	private readonly dataProducers = new Map<DataProducerId, DataProducer>();
	private readonly dataConsumers = new Map<DataConsumerId, DataConsumer>();

	private readonly consumerIdToProducerId = new Map<ConsumerId, ProducerId>();

	private readonly status: HTMLElement;
	private readonly log: HTMLElement;

	constructor()
	{
		const container = document.querySelector<HTMLElement>('#container');

		if (!container)
		{
			throw new Error('#container element is missing');
		}

		this.participants = new Participants(container);
		this.sendPreview = document.querySelector<HTMLVideoElement>('#preview-send') as HTMLVideoElement;
		this.status = document.querySelector<HTMLElement>('#status') as HTMLElement;
		this.log = document.querySelector<HTMLElement>('#log') as HTMLElement;

		this.sendPreview.onloadedmetadata = () =>
		{
			void this.sendPreview.play().catch(() => undefined);
		};

		this.socket = new VideoroomSocket(resolveSocketUrl(), {
			onNotification : (message) => this.onNotification(message),
			onError        : (error) => this.onServerError(error),
			onClose        : (error) =>
			{
				this.setStatus(error ? `disconnected: ${error.message}` : 'disconnected');
				this.setupControls();
			}
		});

		this.setupControls();
	}

	async start(): Promise<void>
	{
		await this.socket.opened();
		this.setStatus('connected, waiting for Init');
		// The server sends Init right after the connection is established.
		this.socket.send({ action: 'Init', rtpCapabilities: { codecs: [] } });
	}

	private setStatus(text: string): void
	{
		this.status.textContent = text;
	}

	private appendLog(text: string): void
	{
		const line = document.createElement('div');

		line.textContent = `${new Date().toLocaleTimeString()} ${text}`;
		this.log.append(line);

		while (this.log.childElementCount > 200)
		{
			this.log.firstElementChild?.remove();
		}
		this.log.scrollTop = this.log.scrollHeight;
	}

	// --- notifications ------------------------------------------------------

	private async onNotification(message: ServerMessage): Promise<void>
	{
		switch (message.action)
		{
			case 'Init':
				await this.onInit(message);
				break;
			case 'ProducerAdded':
				await this.onProducerAdded(message);
				break;
			case 'ProducerRemoved':
				this.onProducerRemoved(message);
				break;
			case 'ConsumerClosed':
				this.onConsumerClosed(message);
				break;
			case 'DataProducerAdded':
				await this.onDataProducerAdded(message);
				break;
			case 'DataProducerRemoved':
				this.onDataProducerRemoved(message);
				break;
			case 'AudioLevel':
				this.onAudioLevel(message);
				break;
			case 'ActiveSpeaker':
				this.participants.setActiveSpeaker(message.participantId);
				break;
			case 'RoomClosed':
				this.onRoomClosed();
				break;
			default:
				console.warn('unhandled notification', message);
		}
	}

	private async onInit(init: ServerInit): Promise<void>
	{
		const url = new URL(location.href);

		url.searchParams.set('roomId', init.roomId);
		history.pushState({}, '', url.toString());

		this.setStatus(`room ${init.roomId} as participant ${init.participantId.slice(0, 8)}`);
		this.appendLog(`Init room=${init.roomId} participant=${init.participantId}`);

		this.device = new Device();
		await this.device.load({ routerRtpCapabilities: init.routerRtpCapabilities });

		// Announce our capabilities so the server can build consumers, it is
		// what the Consume action relies on.
		this.socket.send({ action: 'Init', rtpCapabilities: this.device.rtpCapabilities });

		this.producerTransport = this.device.createSendTransport(init.producerTransportOptions);
		this.producerTransport.on('connect', ({ dtlsParameters }, callback, errback) =>
		{
			this.socket
				.request('ConnectedProducerTransport', { action: 'ConnectProducerTransport', dtlsParameters })
				.then(() =>
				{
					callback();
					this.appendLog('producer transport connected');
				})
				.catch((error: Error) => errback(error));
		});
		this.producerTransport.on('produce', ({ kind, rtpParameters }, callback, errback) =>
		{
			this.socket
				.request('Produced', { action: 'Produce', kind, rtpParameters })
				.then((response) =>
				{
					const produced = response as ServerProduced;

					callback({ id: produced.id });
					this.appendLog(`${kind} producer created: ${produced.id}`);
				})
				.catch((error: Error) => errback(error));
		});
		this.producerTransport.on('producedata', ({ sctpStreamParameters, label, protocol }, callback, errback) =>
		{
			this.socket
				.request('DataProduced', {
					action               : 'DataProduce',
					label,
					protocol,
					sctpStreamParameters : sctpStreamParameters as SctpStreamParameters
				})
				.then((response) =>
				{
					const produced = response as ServerDataProduced;

					callback({ id: produced.id });
					this.appendLog(`data producer created: ${produced.id}`);
				})
				.catch((error: Error) => errback(error));
		});
		this.producerTransport.on('connectionstatechange', (state) =>
		{
			this.appendLog(`producer transport state: ${state}`);
		});

		this.consumerTransport = this.device.createRecvTransport(init.consumerTransportOptions);
		this.consumerTransport.on('connect', ({ dtlsParameters }, callback, errback) =>
		{
			this.socket
				.request('ConnectedConsumerTransport', { action: 'ConnectConsumerTransport', dtlsParameters })
				.then(() =>
				{
					callback();
					this.appendLog('consumer transport connected');
				})
				.catch((error: Error) => errback(error));
		});
		this.consumerTransport.on('connectionstatechange', (state) =>
		{
			this.appendLog(`consumer transport state: ${state}`);
		});

		// Producers that already exist in the room are listed in Init, the
		// server also replays them as ProducerAdded notifications, consuming
		// twice is harmless: the second Consume for the same producer is
		// rejected by the server and reported as an error.
		for (const existing of init.existingProducers ?? [])
		{
			await this.consume(existing.participantId, existing.producerId);
		}

		this.setupControls();
	}

	private async onProducerAdded(message: { participantId: ParticipantId; producerId: ProducerId }): Promise<void>
	{
		this.appendLog(`ProducerAdded ${message.producerId} (participant ${message.participantId.slice(0, 8)})`);
		await this.consume(message.participantId, message.producerId);
	}

	private async consume(participantId: ParticipantId, producerId: ProducerId): Promise<void>
	{
		if (!this.consumerTransport)
		{
			this.appendLog('cannot consume before Init');

			return;
		}

		if (this.consumerIdToProducerId.size > 0 &&
			[ ...this.consumerIdToProducerId.values() ].includes(producerId))
		{
			return;
		}

		let response;

		try
		{
			response = await this.socket.request('Consumed', { action: 'Consume', producerId });
		}
		catch (error)
		{
			this.appendLog(`consume ${producerId} failed: ${(error as Error).message}`);

			return;
		}

		const consumed = response as ServerConsumed;
		const consumer = await this.consumerTransport.consume({
			id               : consumed.id,
			producerId       : consumed.producerId,
			kind             : consumed.kind,
			rtpParameters    : consumed.rtpParameters,
			appData          : {}
		});

		this.consumers.set(consumed.id as ConsumerId, consumer);
		this.consumerIdToProducerId.set(consumed.id as ConsumerId, consumed.producerId);
		this.participants.addTrack(participantId, consumed.producerId, consumer.track);

		// The server creates consumers paused, resume them right away so audio
		// and video start flowing.
		try
		{
			await this.socket.request('ConsumerResumed', { action: 'ConsumerResume', id: consumed.id });
			this.appendLog(`${consumed.kind} consumer resumed: ${consumed.id}`);
		}
		catch (error)
		{
			this.appendLog(`resume ${consumed.id} failed: ${(error as Error).message}`);
		}
	}

	private onProducerRemoved(message: { participantId: ParticipantId; producerId: ProducerId }): void
	{
		this.appendLog(`ProducerRemoved ${message.producerId}`);
		this.participants.deleteTrack(message.participantId, message.producerId);
	}

	private onConsumerClosed(message: { id: ConsumerId; producerId: ProducerId }): void
	{
		const consumer = this.consumers.get(message.id);
		const participantId = this.participants.participantOfProducer(message.producerId);

		if (consumer)
		{
			consumer.close();
			this.consumers.delete(message.id);
			this.consumerIdToProducerId.delete(message.id);
		}

		if (participantId)
		{
			this.participants.deleteTrack(participantId, message.producerId);
		}

		this.appendLog(`ConsumerClosed ${message.id}`);
	}

	private async onDataProducerAdded(message: { participantId: ParticipantId; dataProducerId: DataProducerId }): Promise<void>
	{
		this.appendLog(`DataProducerAdded ${message.dataProducerId}`);

		if (!this.consumerTransport)
		{
			return;
		}

		try
		{
			const response = await this.socket.request('DataConsumed', {
				action         : 'DataConsume',
				dataProducerId : message.dataProducerId
			});
			const consumed = response as ServerDataConsumed;

			if (!consumed.sctpStreamParameters)
			{
				this.appendLog(`DataConsumed ${consumed.id} has no sctpStreamParameters`);

				return;
			}

			const dataConsumer = await this.consumerTransport.consumeData({
				id                   : consumed.id,
				dataProducerId       : consumed.dataProducerId,
				sctpStreamParameters : consumed.sctpStreamParameters,
				label                : consumed.label,
				protocol             : consumed.protocol
			});

			dataConsumer.on('message', (event) =>
			{
				this.appendLog(`data channel message: ${String(event)}`);
			});
			this.dataConsumers.set(consumed.id as DataConsumerId, dataConsumer);
			this.appendLog(`data consumer created: ${consumed.id}`);
		}
		catch (error)
		{
			this.appendLog(`DataConsume ${message.dataProducerId} failed: ${(error as Error).message}`);
		}
	}

	private onDataProducerRemoved(message: { dataProducerId: DataProducerId }): void
	{
		this.appendLog(`DataProducerRemoved ${message.dataProducerId}`);

		for (const [ id, dataConsumer ] of this.dataConsumers)
		{
			if (dataConsumer.dataProducerId === message.dataProducerId)
			{
				dataConsumer.close();
				this.dataConsumers.delete(id);
				this.appendLog(`data consumer closed: ${id}`);
			}
		}
	}

	private onAudioLevel(message: { producerId: ProducerId; participantId: ParticipantId; volume: number }): void
	{
		// The observer only reports producers above its threshold (-50 dBov);
		// the volume itself is a negative dBov value.
		this.participants.setAudioLevel(message.participantId, message.volume);
	}

	private onServerError(error: ServerError): void
	{
		this.appendLog(`server error on ${error.request}: ${error.reason}`);
	}

	private onRoomClosed(): void
	{
		this.setStatus('room closed by server');
		this.participants.clear();
		this.consumers.forEach((consumer) => consumer.close());
		this.consumers.clear();
		this.consumerIdToProducerId.clear();
		this.producers.forEach((producer) => producer.close());
		this.producers.clear();
		this.dataConsumers.forEach((dataConsumer) => dataConsumer.close());
		this.dataConsumers.clear();
		this.setupControls();
	}

	// --- local controls -----------------------------------------------------

	private setupControls(): void
	{
		const bindPublish = (selector: string, mode: PublishMode): void =>
		{
			const button = document.querySelector<HTMLButtonElement>(selector);

			if (!button)
			{
				return;
			}
			button.onclick = () =>
			{
				void this.publish(mode).catch((error) =>
				{
					this.appendLog(`publish (${mode}) failed: ${(error as Error).message}`);
				});
			};
		};

		bindPublish('#publish', 'simple');
		bindPublish('#publish-simulcast', 'simulcast');
		bindPublish('#publish-svc', 'svc');

		const stopButton = document.querySelector<HTMLButtonElement>('#stop');
		const dataButton = document.querySelector<HTMLButtonElement>('#send-data');
		const limitButton = document.querySelector<HTMLButtonElement>('#limit-bandwidth');
		const statsButton = document.querySelector<HTMLButtonElement>('#get-stats');
		const closeButton = document.querySelector<HTMLButtonElement>('#close');

		if (stopButton)
		{
			stopButton.onclick = () =>
			{
				void this.stopPublishing().catch((error) =>
				{
					this.appendLog(`stop publishing failed: ${(error as Error).message}`);
				});
			};
		}
		if (dataButton)
		{
			dataButton.onclick = () =>
			{
				void this.enableDataChannel().catch((error) =>
				{
					this.appendLog(`data channel failed: ${(error as Error).message}`);
				});
			};
		}
		if (limitButton)
		{
			limitButton.onclick = () =>
			{
				void this.applyBandwidthLimit().catch((error) =>
				{
					this.appendLog(`bandwidth limit failed: ${(error as Error).message}`);
				});
			};
		}
		if (statsButton)
		{
			statsButton.onclick = () =>
			{
				void this.getTransportStats().catch((error) =>
				{
					this.appendLog(`get stats failed: ${(error as Error).message}`);
				});
			};
		}
		if (closeButton)
		{
			closeButton.onclick = () =>
			{
				this.socket.close();
				this.setStatus('closed locally');
			};
		}
	}

	async publish(mode: PublishMode = 'simple'): Promise<void>
	{
		if (!this.producerTransport)
		{
			this.appendLog('cannot publish before Init');

			return;
		}

		if (this.sendStream)
		{
			this.appendLog('already publishing');

			return;
		}

		this.sendStream = await navigator.mediaDevices.getUserMedia({
			audio : true,
			video : {
				width     : { ideal: 1280 },
				height    : { ideal: 720 },
				frameRate : { ideal: 30 }
			}
		});

		this.sendPreview.srcObject = this.sendStream;
		this.appendLog(`publishing with mode: ${mode}`);

		for (const track of this.sendStream.getTracks())
		{
			const options: ProducerOptions = { track };

			if (track.kind === 'video' && mode === 'simulcast')
			{
				options.codec = {
					kind                 : 'video',
					mimeType             : 'video/VP8',
					preferredPayloadType : 0,
					clockRate            : 90000,
					parameters           : {}
				};
				options.encodings = [
					{ rid: 'r0', scaleResolutionDownBy: 4, maxBitrate: 150_000 },
					{ rid: 'r1', scaleResolutionDownBy: 2, maxBitrate: 400_000 },
					{ rid: 'r2', scaleResolutionDownBy: 1, maxBitrate: 1_200_000 }
				];
			}
			else if (track.kind === 'video' && mode === 'svc')
			{
				options.codec = {
					kind                 : 'video',
					mimeType             : 'video/VP9',
					preferredPayloadType : 0,
					clockRate            : 90000,
					parameters           : { 'profile-id': 0 }
				};
				options.encodings = [
					{ scalabilityMode: 'L3T3', maxBitrate: 1_500_000 }
				];
			}

			const producer = await this.producerTransport.produce(options);

			this.producers.set(producer.id as ProducerId, producer);

			producer.on('transportclose', () =>
			{
				this.producers.delete(producer.id as ProducerId);
			});
		}

		this.setStatus('publishing');
	}

	/** Apply the same max bitrate to incoming and outgoing transports. */
	async applyBandwidthLimit(): Promise<void>
	{
		const input = document.querySelector<HTMLInputElement>('#bitrate-limit');
		const bitrate = Number(input?.value);

		if (!Number.isFinite(bitrate) || bitrate <= 0)
		{
			this.appendLog(`invalid bitrate: ${input?.value ?? ''}`);

			return;
		}

		const incoming = await this.socket.request('MaxIncomingBitrateSet', {
			action : 'SetMaxIncomingBitrate',
			bitrate
		}) as ServerMaxIncomingBitrateSet;
		const outgoing = await this.socket.request('MaxOutgoingBitrateSet', {
			action : 'SetMaxOutgoingBitrate',
			bitrate
		}) as ServerMaxOutgoingBitrateSet;

		this.appendLog(
			`bandwidth limit set: incoming=${incoming.bitrate} outgoing=${outgoing.bitrate}`
		);
	}

	/** Ask the server for producer/consumer transport bitrate information. */
	async getTransportStats(): Promise<void>
	{
		const stats = await this.socket.request('TransportStats', {
			action : 'GetTransportStats'
		}) as ServerTransportStats;
		const producer = stats.producer;
		const consumer = stats.consumer;

		this.appendLog(
			`stats producer recv=${producer?.recvBitrate ?? 0} maxIn=${producer?.maxIncomingBitrate ?? 0}` +
			` | consumer send=${consumer?.sendBitrate ?? 0} maxOut=${consumer?.maxOutgoingBitrate ?? 0}`
		);
	}

	async stopPublishing(): Promise<void>
	{
		if (!this.sendStream && this.producers.size === 0)
		{
			return;
		}

		// Close every producer server side so the other participants receive
		// ProducerRemoved / ConsumerClosed and stop rendering our tracks.
		for (const producer of [ ...this.producers.values() ])
		{
			try
			{
				await this.socket.request('ProducerClosed', { action: 'ProducerClose', id: producer.id as ProducerId });
				this.appendLog(`producer closed: ${producer.id}`);
			}
			catch (error)
			{
				this.appendLog(`close ${producer.id} failed: ${(error as Error).message}`);
			}
			producer.close();
			this.producers.delete(producer.id as ProducerId);
		}

		if (this.sendStream)
		{
			for (const track of this.sendStream.getTracks())
			{
				track.stop();
			}
			this.sendStream = undefined;
			this.sendPreview.srcObject = null;
		}
		this.setStatus('stopped publishing');
	}

	/** Create a data producer (once) and send a message through it. */
	async enableDataChannel(): Promise<void>
	{
		if (!this.producerTransport)
		{
			this.appendLog('cannot open a data channel before Init');

			return;
		}

		// Reuse the existing data producer so repeated clicks send more
		// messages instead of creating a new stream each time. It also lets a
		// second click send after remote DataConsumers have been created.
		let dataProducer = [ ...this.dataProducers.values() ][0];

		if (!dataProducer)
		{
			dataProducer = await this.producerTransport.produceData({
				label    : 'mediasoup-datachannel',
				protocol : 'chat'
			});
			this.dataProducers.set(dataProducer.id as DataProducerId, dataProducer);
		}

		dataProducer.send(JSON.stringify({ hello: 'world', at: Date.now() }));
		this.appendLog('data channel message sent');
	}
}

// `ServerInit` and `ServerProduced` / `ServerDataProduced` are only used
// through type assertions above, keep the imports referenced for the typecheck.
export const ACTIONS_HANDLED: readonly string[] = CLIENT_ACTIONS;

void new VideoroomClient().start().catch((error) =>
{
	console.error('failed to start videoroom client', error);
});
