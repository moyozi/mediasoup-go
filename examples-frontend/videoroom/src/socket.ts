/**
 * Thin WebSocket client for the videoroom protocol.
 *
 * The Go server answers every request with either its success message or an
 * `Error` message, so `request()` can always be awaited. That removes the
 * `waitingForResponse` map the old example used, where a server side failure
 * left the promise pending forever.
 */
import type { ClientMessage, ServerError, ServerMessage } from './protocol';

type Action = ServerMessage['action'];

interface Pending
{
	resolve: (message: ServerMessage) => void;
	reject: (error: Error) => void;
	/** Which client request this waiter is for, used to attribute errors. */
	request: string;
}

export interface VideoroomSocketHandlers
{
	/** Called for every server notification (i.e. not a response). */
	onNotification?: (message: ServerMessage) => void | Promise<void>;
	/** Called when the socket closes, `error` is set for abnormal closes. */
	onClose?: (error?: Error) => void;
	/** Called for every server `Error` message, even when it answers a request. */
	onError?: (error: ServerError) => void;
}

export class VideoroomSocket
{
	#ws: WebSocket;
	#pending = new Map<Action, Pending[]>();
	#handlers: VideoroomSocketHandlers;
	#queue: Promise<void> = Promise.resolve();
	#closed = false;

	constructor(url: string, handlers: VideoroomSocketHandlers = {})
	{
		this.#handlers = handlers;
		this.#ws = new WebSocket(url);

		this.#ws.onmessage = (event) =>
		{
			let message: ServerMessage;

			try
			{
				message = JSON.parse(String(event.data)) as ServerMessage;
			}
			catch (error)
			{
				console.error('failed to parse server message', error, event.data);

				return;
			}

			this.#onMessage(message);
		};

		this.#ws.onerror = () =>
		{
			// `onclose` always follows, it is where the error is reported.
		};

		this.#ws.onclose = (event) =>
		{
			const error = event.wasClean
				? undefined
				: new Error(`websocket closed: code=${event.code} reason=${event.reason || '<none>'}`);

			for (const list of this.#pending.values())
			{
				for (const pending of list)
				{
					pending.reject(error ?? new Error('websocket closed'));
				}
			}
			this.#pending.clear();
			this.#closed = true;
			this.#handlers.onClose?.(error);
		};
	}

	get closed(): boolean
	{
		return this.#closed;
	}

	/** Resolves once the underlying socket is open. */
	opened(): Promise<void>
	{
		if (this.#ws.readyState === WebSocket.OPEN)
		{
			return Promise.resolve();
		}

		return new Promise((resolve, reject) =>
		{
			const onOpen = (): void =>
			{
				cleanup();
				resolve();
			};
			const onClose = (): void =>
			{
				cleanup();
				reject(new Error('websocket closed before it was opened'));
			};
			const onError = (): void =>
			{
				cleanup();
				reject(new Error('websocket failed to open'));
			};
			const cleanup = (): void =>
			{
				this.#ws.removeEventListener('open', onOpen);
				this.#ws.removeEventListener('close', onClose);
				this.#ws.removeEventListener('error', onError);
			};

			this.#ws.addEventListener('open', onOpen);
			this.#ws.addEventListener('close', onClose);
			this.#ws.addEventListener('error', onError);
		});
	}

	/** Fire and forget, used for messages that are not answered. */
	send(message: ClientMessage): void
	{
		if (this.#ws.readyState !== WebSocket.OPEN)
		{
			throw new Error(`cannot send ${message.action}: socket is not open`);
		}

		this.#ws.send(JSON.stringify(message));
	}

	/**
	 * Send a request and wait for the matching response.
	 *
	 * @param expected the action of the response that resolves the promise
	 * @param message the request, `message.action` is what the server reports
	 *   back inside an `Error` message
	 */
	request(expected: Action, message: ClientMessage): Promise<ServerMessage>
	{
		return new Promise((resolve, reject) =>
		{
			const list = this.#pending.get(expected) ?? [];

			list.push({ resolve, reject, request: message.action });
			this.#pending.set(expected, list);

			try
			{
				this.send(message);
			}
			catch (error)
			{
				this.#takePending(expected);
				reject(error as Error);
			}
		});
	}

	close(code = 1000, reason = 'bye'): void
	{
		if (this.#ws.readyState === WebSocket.CONNECTING || this.#ws.readyState === WebSocket.OPEN)
		{
			this.#ws.close(code, reason);
		}
	}

	#takePending(action: Action): Pending | undefined
	{
		const list = this.#pending.get(action);

		if (!list || list.length === 0)
		{
			return undefined;
		}

		const pending = list.shift();

		if (list.length === 0)
		{
			this.#pending.delete(action);
		}

		return pending;
	}

	#onMessage(message: ServerMessage): void
	{
		// An Error answers the request named in `request`, reject every waiter
		// for that request so a server side failure never leaves the caller
		// hanging. `Error` is not in the pending map: it can answer any request.
		if (message.action === 'Error')
		{
			this.#handlers.onError?.(message);

			for (const [ action, list ] of [ ...this.#pending ])
			{
				const matching = list.filter((pending) => pending.request === message.request);

				if (matching.length === 0)
				{
					continue;
				}

				const rest = list.filter((pending) => pending.request !== message.request);

				if (rest.length === 0)
				{
					this.#pending.delete(action);
				}
				else
				{
					this.#pending.set(action, rest);
				}

				for (const pending of matching)
				{
					pending.reject(new Error(`${message.request} failed: ${message.reason}`));
				}
			}

			return;
		}

		const pending = this.#takePending(message.action);

		if (pending)
		{
			pending.resolve(message);

			return;
		}

		// Notifications are handled strictly in order so that a ProducerAdded
		// is never consumed before the previous one finished.
		this.#queue = this.#queue
			.then(() => this.#handlers.onNotification?.(message))
			.catch((error) =>
			{
				console.error('failed to handle notification', message, error);
			});
	}
}
