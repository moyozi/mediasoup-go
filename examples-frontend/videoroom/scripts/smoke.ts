/**
 * End-to-end smoke test of the videoroom server, driven through the bun dev
 * server's /ws relay exactly like the browser does.
 *
 *   bun run scripts/smoke.ts [--url ws://localhost:3001/ws] [--room demo]
 *
 * It walks the protocol the client in src/index.ts implements and prints one
 * line per step, it exits non zero as soon as a step does not behave.
 */
const args = process.argv.slice(2);

function arg(name: string, fallback: string): string
{
	const index = args.indexOf(`--${name}`);

	return index !== -1 && args[index + 1] ? args[index + 1] : fallback;
}

const url = arg('url', 'ws://localhost:3001/ws');
const roomId = arg('room', `smoke-${Date.now()}`);

let failures = 0;

function step(ok: boolean, label: string, detail = ''): void
{
	if (!ok)
	{
		failures++;
	}
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${label}${detail ? ` — ${detail}` : ''}`);
}

/** Collect messages, resolve when one with `action` arrives. */
class Wire
{
	readonly #ws: WebSocket;
	readonly #queue: Record<string, any>[] = [];
	readonly #waiters: { action: string; resolve: (m: any) => void; reject: (e: Error) => void }[] = [];

	constructor(target: string)
	{
		this.#ws = new WebSocket(target);
		this.#ws.onmessage = (event) =>
		{
			const message = JSON.parse(String(event.data)) as Record<string, any>;
			const index = this.#waiters.findIndex((w) => w.action === message.action);

			if (index !== -1)
			{
				const waiter = this.#waiters.splice(index, 1)[0];

				waiter.resolve(message);

				return;
			}
			this.#queue.push(message);
		};
	}

	open(): Promise<void>
	{
		return new Promise((resolve, reject) =>
		{
			this.#ws.onopen = () => resolve();
			this.#ws.onerror = () => reject(new Error('websocket failed to open'));
		});
	}

	send(message: Record<string, unknown>): void
	{
		this.#ws.send(JSON.stringify(message));
	}

	expect(action: string, timeout = 10_000): Promise<Record<string, any>>
	{
		const index = this.#queue.findIndex((m) => m.action === action);

		if (index !== -1)
		{
			return Promise.resolve(this.#queue.splice(index, 1)[0]);
		}

		return new Promise((resolve, reject) =>
		{
			const timer = setTimeout(() =>
			{
				const at = this.#waiters.findIndex((w) => w.action === action);

				if (at !== -1)
				{
					this.#waiters.splice(at, 1);
				}
				reject(new Error(`timeout waiting for ${action}`));
			}, timeout);

			this.#waiters.push({
				action,
				resolve : (m) =>
				{
					clearTimeout(timer);
					resolve(m);
				},
				reject  : (e) =>
				{
					clearTimeout(timer);
					reject(e);
				}
			});
		});
	}

	close(): void
	{
		this.#ws.close();
	}
}

const wire = new Wire(`${url}?roomId=${roomId}`);

await wire.open();
step(true, 'websocket connected', `${url}?roomId=${roomId}`);

const init = await wire.expect('Init');

step(init.roomId === roomId, 'Init carries the room id', String(init.roomId));
step(Boolean(init.participantId), 'Init carries a participant id', String(init.participantId));
step(
	Boolean(init.producerTransportOptions?.iceParameters && init.producerTransportOptions?.dtlsParameters),
	'Init carries producer transport options'
);
step(
	Boolean(init.consumerTransportOptions?.iceParameters && init.consumerTransportOptions?.dtlsParameters),
	'Init carries consumer transport options'
);
step(Boolean(init.routerRtpCapabilities?.codecs?.length), 'Init carries router rtp capabilities');

// The client announces its capabilities right after Init.
wire.send({ action: 'Init', rtpCapabilities: { codecs: [] } });

// Connect the producer transport with the DTLS parameters from Init.
wire.send({
	action         : 'ConnectProducerTransport',
	dtlsParameters : init.producerTransportOptions.dtlsParameters
});
const connected = await wire.expect('ConnectedProducerTransport');

step(connected.action === 'ConnectedProducerTransport', 'ConnectProducerTransport answered');

// Connecting twice must produce an Error instead of hanging the client.
wire.send({
	action         : 'ConnectProducerTransport',
	dtlsParameters : init.producerTransportOptions.dtlsParameters
});
const error = await wire.expect('Error');

step(
	error.request === 'ConnectProducerTransport',
	'second ConnectProducerTransport is rejected',
	String(error.reason)
);

// A Consume for a producer that does not exist must answer too.
wire.send({ action: 'Consume', producerId: 'no-such-producer' });
const consumeError = await wire.expect('Error');

step(consumeError.request === 'Consume', 'unknown producer is reported as an error', String(consumeError.reason));

// Unknown actions are rejected, the connection stays usable.
wire.send({ action: 'ThisDoesNotExist' });
const unknownError = await wire.expect('Error');

step(Boolean(unknownError.reason), 'unknown action is reported', String(unknownError.reason));

// Consumer transport connects the same way as the producer one.
wire.send({
	action         : 'ConnectConsumerTransport',
	dtlsParameters : init.consumerTransportOptions.dtlsParameters
});
const consumerConnected = await wire.expect('ConnectedConsumerTransport');

step(consumerConnected.action === 'ConnectedConsumerTransport', 'ConnectConsumerTransport answered');

// Resume for an unknown consumer is an error, not silence.
wire.send({ action: 'ConsumerResume', id: 'no-such-consumer' });
const resumeError = await wire.expect('Error');

step(resumeError.request === 'ConsumerResume', 'unknown consumer is reported as an error', String(resumeError.reason));

// DataProduce without the negotiated SCTP stream parameters is rejected, with
// them the worker accepts it.
wire.send({ action: 'DataProduce', label: 'chat', protocol: 'smoke' });
const dataError = await wire.expect('Error');

step(
	dataError.request === 'DataProduce' && /sctpStreamParameters/i.test(String(dataError.reason)),
	'DataProduce without sctpStreamParameters is rejected',
	String(dataError.reason)
);

wire.send({
	action               : 'DataProduce',
	label                : 'chat',
	protocol             : 'smoke',
	sctpStreamParameters : { streamId: 0, ordered: true }
});
const dataProduced = await wire.expect('DataProduced');

step(Boolean(dataProduced.id), 'DataProduce created a data producer', String(dataProduced.id));

wire.send({ action: 'DataSend', dataProducerId: dataProduced.id, payload: 'hello' });
const dataSent = await wire.expect('DataSent');

step(dataSent.action === 'DataSent', 'DataSend acknowledged');

// Transport bitrate limits and stats.
wire.send({ action: 'SetMaxIncomingBitrate', bitrate: 250000 });
const maxIncoming = await wire.expect('MaxIncomingBitrateSet');

step(maxIncoming.bitrate === 250000, 'SetMaxIncomingBitrate acknowledged', String(maxIncoming.bitrate));

wire.send({ action: 'SetMaxOutgoingBitrate', bitrate: 350000 });
const maxOutgoing = await wire.expect('MaxOutgoingBitrateSet');

step(maxOutgoing.bitrate === 350000, 'SetMaxOutgoingBitrate acknowledged', String(maxOutgoing.bitrate));

wire.send({ action: 'SetMaxIncomingBitrate', bitrate: 0 });
const invalidBitrate = await wire.expect('Error');

step(
	invalidBitrate.request === 'SetMaxIncomingBitrate' && /bitrate/i.test(String(invalidBitrate.reason)),
	'invalid bitrate is rejected',
	String(invalidBitrate.reason)
);

wire.send({ action: 'GetTransportStats' });
const transportStats = await wire.expect('TransportStats');

step(
	transportStats.producer?.maxIncomingBitrate === 250000,
	'TransportStats reports max incoming bitrate',
	String(transportStats.producer?.maxIncomingBitrate)
);
step(
	transportStats.consumer?.maxOutgoingBitrate === 350000,
	'TransportStats reports max outgoing bitrate',
	String(transportStats.consumer?.maxOutgoingBitrate)
);

// ICE restart is supported on both transports.
wire.send({ action: 'RestartIce' });
const producerIce = await wire.expect('ProducerIceRestarted');

step(producerIce.action === 'ProducerIceRestarted', 'RestartIce restarted the producer transport');
const consumerIce = await wire.expect('ConsumerIceRestarted');

step(consumerIce.action === 'ConsumerIceRestarted', 'RestartIce restarted the consumer transport');

wire.close();
step(failures === 0, 'all smoke steps passed', failures === 0 ? '' : `${failures} failure(s)`);

process.exit(failures === 0 ? 0 : 1);
