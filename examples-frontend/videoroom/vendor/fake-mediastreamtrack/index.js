/**
 * Minimal offline stub of `fake-mediastreamtrack`.
 *
 * mediasoup-client re-exports `FakeHandler` from its entry point, and
 * `FakeHandler` requires this package at module load time. `FakeHandler` is only
 * used by mediasoup-client's own tests and by the `deviceFactory` test hook, the
 * browser code path never constructs it, so a stub is enough for the examples to
 * load while the real package cannot be downloaded.
 *
 * Keep the surface in sync with
 * https://github.com/ibc/fake-mediastreamtrack if you ever need the real thing.
 */
'use strict';

/** Very small EventTarget look-alike, mediasoup-client only relies on `on()`. */
class Emitter
{
	constructor()
	{
		this._listeners = new Map();
	}

	on(event, listener)
	{
		if (!this._listeners.has(event))
		{
			this._listeners.set(event, []);
		}

		this._listeners.get(event).push(listener);

		return this;
	}

	once(event, listener)
	{
		const wrapper = (...args) =>
		{
			this.off(event, wrapper);
			listener(...args);
		};

		return this.on(event, wrapper);
	}

	off(event, listener)
	{
		const list = this._listeners.get(event);

		if (list)
		{
			const index = list.indexOf(listener);

			if (index !== -1)
			{
				list.splice(index, 1);
			}
		}

		return this;
	}

	emit(event, ...args)
	{
		for (const listener of [...(this._listeners.get(event) ?? [])])
		{
			try
			{
				listener(...args);
			}
			catch (error)
			{
				// eslint-disable-next-line no-console
				console.error(`fake-mediastreamtrack: listener for "${event}" failed`, error);
			}
		}

		return this;
	}
}

let nextId = 1;

class FakeMediaStreamTrack extends Emitter
{
	constructor({ id, kind = 'audio' } = {})
	{
		super();

		this.id = id ?? `fake-track-${nextId++}`;
		this.kind = kind;
		this.label = `fake ${kind} track`;
		this.enabled = true;
		this.muted = false;
		this.readyState = 'live';
	}

	stop()
	{
		if (this.readyState === 'ended')
		{
			return;
		}

		this.readyState = 'ended';
		this.emit('ended');
	}

	clone()
	{
		return new FakeMediaStreamTrack({ kind: this.kind });
	}

	getSettings()
	{
		return {};
	}

	getCapabilities()
	{
		return {};
	}

	getConstraints()
	{
		return {};
	}

	applyConstraints()
	{
		return Promise.resolve();
	}
}

class FakeMediaStream extends Emitter
{
	constructor(tracks = [])
	{
		super();

		this.id = `fake-stream-${nextId++}`;
		this._tracks = [...tracks];

		for (const track of this._tracks)
		{
			track.on('ended', () => this.emit('removetrack', { track }));
		}
	}

	getTracks()
	{
		return [...this._tracks];
	}

	getAudioTracks()
	{
		return this._tracks.filter((track) => track.kind === 'audio');
	}

	getVideoTracks()
	{
		return this._tracks.filter((track) => track.kind === 'video');
	}

	getTrackById(id)
	{
		return this._tracks.find((track) => track.id === id) ?? null;
	}

	addTrack(track)
	{
		if (this._tracks.includes(track))
		{
			return;
		}

		this._tracks.push(track);
		track.on('ended', () => this.emit('removetrack', { track }));
		this.emit('addtrack', { track });
	}

	removeTrack(track)
	{
		const index = this._tracks.indexOf(track);

		if (index === -1)
		{
			return;
		}

		this._tracks.splice(index, 1);
		this.emit('removetrack', { track });
	}

	clone()
	{
		return new FakeMediaStream(this._tracks.map((track) => track.clone()));
	}
}

module.exports = { FakeMediaStreamTrack, FakeMediaStream };
module.exports.default = FakeMediaStreamTrack;
