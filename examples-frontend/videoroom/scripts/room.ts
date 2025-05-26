/**
 * Two-participant smoke test: participant B joins the room after A produced a
 * track and must receive the ProducerAdded notification for it.
 *
 *   bun run scripts/room.ts [--url ws://localhost:3001/ws]
 */
const args = process.argv.slice(2);

function arg(name: string, fallback: string): string
{
	const index = args.indexOf(`--${name}`);

	return index !== -1 && args[index + 1] ? args[index + 1] : fallback;
}

const url = arg('url', 'ws://localhost:3001/ws');
const room = `room-${Date.now()}`;

let failures = 0;

function step(ok: boolean, label: string, detail = ''): void
{
	if (!ok)
	{
		failures++;
	}
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${label}${detail ? ` — ${detail}` : ''}`);
}

class Wire
{
	readonly #ws: WebSocket;
	readonly #queue: Record<string, any>[] = [];
	readonly #waiters: { action: string; resolve: (m: any) => void }[] = [];

	constructor(target: string)
	{
		this.#ws = new WebSocket(target);
		this.#ws.onmessage = (event) =>
		{
			const message = JSON.parse(String(event.data)) as Record<string, any>;
			const index = this.#waiters.findIndex((w) => w.action === message.action);

			if (index !== -1)
			{
				this.#waiters.splice(index, 1)[0].resolve(message);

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
			const timer = setTimeout(() => reject(new Error(`timeout waiting for ${action}`)), timeout);

			this.#waiters.push({
				action,
				resolve : (m) =>
				{
					clearTimeout(timer);
					resolve(m);
				}
			});
		});
	}

	/** Number of messages with `action` that arrived and were not consumed. */
	pending(action: string): number
	{
		return this.#queue.filter((m) => m.action === action).length;
	}

	close(): void
	{
		this.#ws.close();
	}
}

const rtpParameters = {
	mid    : '0',
	codecs : [ {
		payloadType  : 111,
		mimeType     : 'audio/opus',
		clockRate    : 48000,
		channels     : 2,
		parameters   : { minptime: 10, useinbandfec: 1 },
		rtcpFeedback : [ { type: 'nack' } ]
	} ],
	headerExtensions : [
		{ uri: 'urn:ietf:params:rtp-hdrext:sdes:mid', id: 1, encrypt: false },
		{ uri: 'urn:3gpp:video-orientation', id: 2, encrypt: false }
	],
	encodings : [ { ssrc: 22222222, codecPayloadType: 111 } ],
	rtcp      : { cname: 'room-test', reducedSize: true }
};

/**
 * The capabilities a browser would send. The consumer is built against them, so
 * an empty codec list makes the worker answer "no compatible media codecs".
 */
const rtpCapabilities = {
	codecs : [ {
		kind       : 'audio',
		mimeType   : 'audio/opus',
		preferredPayloadType : 111,
		clockRate  : 48000,
		channels   : 2,
		parameters : { minptime: 10, useinbandfec: 1 }
	} ],
	headerExtensions : [
		{ kind: 'audio', uri: 'urn:ietf:params:rtp-hdrext:sdes:mid', preferredId: 1 },
		{ kind: 'audio', uri: 'urn:3gpp:video-orientation', preferredId: 2 }
	]
};

// Participant A joins and produces.
const a = new Wire(`${url}?roomId=${room}`);

await a.open();

const initA = await a.expect('Init');

step(initA.roomId === room, 'participant A joined the room', String(initA.roomId));
a.send({ action: 'Init', rtpCapabilities });
a.send({
	action         : 'ConnectProducerTransport',
	dtlsParameters : initA.producerTransportOptions.dtlsParameters
});
await a.expect('ConnectedProducerTransport');
a.send({ action: 'Produce', kind: 'audio', rtpParameters });

const produced = await a.expect('Produced');

step(Boolean(produced.id), 'participant A produced an audio track', String(produced.id));

// Participant B joins afterwards and must learn about A's producer.
const b = new Wire(`${url}?roomId=${room}`);

await b.open();

const initB = await b.expect('Init');

step(initB.roomId === room, 'participant B joined the same room', String(initB.roomId));
step(initB.participantId !== initA.participantId, 'the two participants have different ids');

const existing = (initB.existingProducers ?? []) as Record<string, any>[];

step(
	existing.some((p) => p.producerId === produced.id),
	'Init lists the existing producer for participant B',
	`${existing.length} listed`
);
step(
	existing.some((p) => p.participantId === initA.participantId),
	'the existing producer is attributed to participant A'
);

// B announces capabilities and consumes A's producer.
b.send({ action: 'Init', rtpCapabilities });
b.send({
	action         : 'ConnectConsumerTransport',
	dtlsParameters : initB.consumerTransportOptions.dtlsParameters
});
await b.expect('ConnectedConsumerTransport');
b.send({ action: 'Consume', producerId: produced.id });

const consumed = await b.expect('Consumed');

step(Boolean(consumed.id), 'participant B consumed the producer', String(consumed.id));
step(consumed.producerId === produced.id, 'Consumed echoes the producer id');
b.send({ action: 'ConsumerResume', id: consumed.id });
await b.expect('ConsumerResumed');
step(true, 'participant B resumed the consumer');

// When A closes the producer, B is told about it.
a.send({ action: 'ProducerClose', id: produced.id });
await a.expect('ProducerClosed');

const removed = await b.expect('ProducerRemoved', 15_000);

step(removed.producerId === produced.id, 'participant B got ProducerRemoved', String(removed.producerId));

// And B"s consumer for it is closed server side as well.
const consumerClosed = await b.expect('ConsumerClosed', 15_000);

step(consumerClosed.id === consumed.id, 'participant B got ConsumerClosed', String(consumerClosed.id));

// When the last participant leaves the room is reclaimed, a new participant
// with the same room id gets a fresh room.
b.close();
a.close();
await new Promise((resolve) => setTimeout(resolve, 500));

const c = new Wire(`${url}?roomId=${room}`);

await c.open();

const initC = await c.expect('Init');

step(
	(initC.existingProducers ?? []).length === 0,
	'the room was reclaimed after the last participant left',
	`${(initC.existingProducers ?? []).length} existing producer(s)`
);
c.close();

step(failures === 0, 'all room steps passed', failures === 0 ? '' : `${failures} failure(s)`);

process.exit(failures === 0 ? 0 : 1);
