/**
 * DOM rendering of the remote participants.
 *
 * Each participant gets one <figure> with a <video> that plays every track
 * consumed for them. A participant can have several producers (audio + video,
 * or several video tracks), so tracks are added and removed individually.
 *
 * The figure also renders the server side AudioLevelObserver volume and the
 * ActiveSpeakerObserver dominant speaker notification.
 */
import type { MediaKind } from 'mediasoup-client/types';
import type { ParticipantId, ProducerId } from './protocol';

/** Clamp a dBov volume to a meter percentage (silence around -60 dBov). */
function volumeToPercent(volume: number): number
{
	return Math.max(0, Math.min(100, ((volume + 60) / 60) * 100));
}

export class Participant
{
	readonly id: ParticipantId;

	private readonly figure: HTMLElement;
	private readonly preview: HTMLVideoElement;
	private readonly caption: HTMLElement;
	private readonly stream = new MediaStream();
	private readonly audioMutedIndicator: HTMLElement;
	private readonly activeSpeakerBadge: HTMLElement;
	private readonly audioMeter: HTMLElement;
	private readonly audioMeterFill: HTMLElement;
	private readonly volumeLabel: HTMLElement;
	private speaking = false;
	private activeSpeaker = false;

	constructor(id: ParticipantId, container: HTMLElement)
	{
		this.id = id;

		this.figure = document.createElement('figure');
		this.figure.dataset.participantId = id;

		this.preview = document.createElement('video');
		this.preview.muted = true;
		this.preview.controls = true;
		this.preview.autoplay = true;
		this.preview.playsInline = true;
		this.preview.onloadedmetadata = () =>
		{
			void this.preview.play().catch(() =>
			{
				// Autoplay may be blocked until the user interacts, the controls
				// are there so it can still be started manually.
			});
		};

		this.audioMeter = document.createElement('div');
		this.audioMeter.className = 'audio-meter';
		this.audioMeter.setAttribute('role', 'meter');
		this.audioMeter.setAttribute('aria-label', `Audio level for participant ${id.slice(0, 8)}`);
		this.audioMeter.setAttribute('aria-valuemin', '-127');
		this.audioMeter.setAttribute('aria-valuemax', '0');
		this.audioMeter.setAttribute('aria-valuenow', '-127');

		this.audioMeterFill = document.createElement('div');
		this.audioMeterFill.className = 'audio-meter-fill';
		this.audioMeter.append(this.audioMeterFill);

		this.caption = document.createElement('figcaption');
		this.audioMutedIndicator = document.createElement('span');
		this.audioMutedIndicator.className = 'badge';
		this.audioMutedIndicator.hidden = true;
		this.audioMutedIndicator.textContent = 'muted';

		this.activeSpeakerBadge = document.createElement('span');
		this.activeSpeakerBadge.className = 'badge active-speaker-badge';
		this.activeSpeakerBadge.hidden = true;
		this.activeSpeakerBadge.textContent = 'active speaker';

		this.volumeLabel = document.createElement('span');
		this.volumeLabel.className = 'volume-label';
		this.volumeLabel.textContent = '-127 dB';

		this.caption.append(
			document.createTextNode(`Participant ${id.slice(0, 8)}`),
			this.audioMutedIndicator,
			this.activeSpeakerBadge,
			this.volumeLabel
		);
		this.figure.append(this.preview, this.audioMeter, this.caption);
		container.append(this.figure);
	}

	public addTrack(track: MediaStreamTrack): void
	{
		// A track may be added twice when a consume request is retried.
		if (this.stream.getTracks().some((existing) => existing.id === track.id))
		{
			return;
		}

		this.stream.addTrack(track);
		this.preview.srcObject = this.stream;
	}

	public deleteTrack(track: MediaStreamTrack): void
	{
		this.stream.removeTrack(track);
		this.preview.srcObject = this.stream;
	}

	public hasTracks(): boolean
	{
		return this.stream.getTracks().length > 0;
	}

	/** Highlight the participant while the server reports speech-level audio. */
	public setSpeaking(speaking: boolean): void
	{
		if (this.speaking === speaking)
		{
			return;
		}

		this.speaking = speaking;
		this.figure.classList.toggle('speaking', speaking);
		this.figure.dataset.speaking = String(speaking);
	}

	/** Update the audio level meter and label from a dBov volume. */
	public setAudioLevel(volume: number): void
	{
		const percent = volumeToPercent(volume);

		this.audioMeterFill.style.width = `${percent.toFixed(1)}%`;
		this.audioMeter.setAttribute('aria-valuenow', String(volume));
		this.volumeLabel.textContent = `${Math.round(volume)} dB`;
		this.figure.dataset.audioLevel = String(volume);
		this.setSpeaking(volume > -50);
	}

	/** Mark or unmark this participant as the active speaker. */
	public setActiveSpeaker(active: boolean): void
	{
		if (this.activeSpeaker === active)
		{
			return;
		}

		this.activeSpeaker = active;
		this.figure.classList.toggle('active-speaker', active);
		this.figure.dataset.activeSpeaker = String(active);
		this.activeSpeakerBadge.hidden = !active;
	}

	/** Reflect a pause/resume of every producer of that kind. */
	public setKindPaused(kind: MediaKind, paused: boolean): void
	{
		if (kind !== 'audio')
		{
			return;
		}

		this.audioMutedIndicator.hidden = !paused;
	}

	public destroy(): void
	{
		this.preview.srcObject = null;
		this.figure.remove();
	}
}

export class Participants
{
	private readonly participants = new Map<ParticipantId, Participant>();
	private readonly producerIdToTrack = new Map<ProducerId, MediaStreamTrack>();
	private readonly producerIdToParticipant = new Map<ProducerId, ParticipantId>();
	private readonly audioLevels = new Map<ParticipantId, number>();
	private activeSpeakerId?: ParticipantId;

	constructor(private readonly container: HTMLElement) {}

	public addTrack(
		participantId: ParticipantId,
		producerId: ProducerId,
		track: MediaStreamTrack): void
	{
		this.producerIdToTrack.set(producerId, track);
		this.producerIdToParticipant.set(producerId, participantId);
		this.getOrCreateParticipant(participantId).addTrack(track);
	}

	public deleteTrack(participantId: ParticipantId, producerId: ProducerId): void
	{
		const track = this.producerIdToTrack.get(producerId);

		if (track)
		{
			const participant = this.getOrCreateParticipant(participantId);

			participant.deleteTrack(track);
			this.producerIdToTrack.delete(producerId);
			this.producerIdToParticipant.delete(producerId);

			if (!participant.hasTracks())
			{
				this.participants.delete(participantId);
				participant.destroy();
				this.clearParticipantState(participantId);
			}

			return;
		}

		// The producer may have been removed before its consumer was created:
		// the participant is still worth dropping when it has nothing left.
		const participant = this.participants.get(participantId);

		if (participant && !participant.hasTracks())
		{
			this.participants.delete(participantId);
			participant.destroy();
			this.clearParticipantState(participantId);
		}
	}

	public setAudioLevel(participantId: ParticipantId, volume: number): void
	{
		this.audioLevels.set(participantId, volume);
		this.participants.get(participantId)?.setAudioLevel(volume);
	}

	public setActiveSpeaker(participantId: ParticipantId): void
	{
		if (this.activeSpeakerId && this.activeSpeakerId !== participantId)
		{
			this.participants.get(this.activeSpeakerId)?.setActiveSpeaker(false);
		}
		this.activeSpeakerId = participantId;
		for (const [ id, participant ] of this.participants)
		{
			participant.setActiveSpeaker(id === participantId);
		}
	}

	public setSpeaking(participantId: ParticipantId, speaking: boolean): void
	{
		this.participants.get(participantId)?.setSpeaking(speaking);
	}

	public setKindPaused(participantId: ParticipantId, kind: MediaKind, paused: boolean): void
	{
		this.participants.get(participantId)?.setKindPaused(kind, paused);
	}

	public participantOfProducer(producerId: ProducerId): ParticipantId | undefined
	{
		return this.producerIdToParticipant.get(producerId);
	}

	public removeParticipant(participantId: ParticipantId): void
	{
		const participant = this.participants.get(participantId);

		if (!participant)
		{
			return;
		}

		for (const [ producerId, id ] of this.producerIdToParticipant)
		{
			if (id === participantId)
			{
				this.producerIdToParticipant.delete(producerId);
				this.producerIdToTrack.delete(producerId);
			}
		}

		this.participants.delete(participantId);
		participant.destroy();
		this.clearParticipantState(participantId);
	}

	public clear(): void
	{
		for (const participant of this.participants.values())
		{
			participant.destroy();
		}

		this.participants.clear();
		this.producerIdToTrack.clear();
		this.producerIdToParticipant.clear();
		this.audioLevels.clear();
		this.activeSpeakerId = undefined;
	}

	private clearParticipantState(participantId: ParticipantId): void
	{
		this.audioLevels.delete(participantId);
		if (this.activeSpeakerId === participantId)
		{
			this.activeSpeakerId = undefined;
		}
	}

	getOrCreateParticipant(id: ParticipantId): Participant
	{
		let participant = this.participants.get(id);

		if (!participant)
		{
			participant = new Participant(id, this.container);
			this.participants.set(id, participant);
			if (this.audioLevels.has(id))
			{
				participant.setAudioLevel(this.audioLevels.get(id) as number);
			}
			if (this.activeSpeakerId === id)
			{
				participant.setActiveSpeaker(true);
			}
		}

		return participant;
	}

	public get size(): number
	{
		return this.participants.size;
	}
}
