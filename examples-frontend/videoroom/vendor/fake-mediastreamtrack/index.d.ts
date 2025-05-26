export declare class FakeMediaStreamTrack
{
	constructor(options?: { id?: string; kind?: 'audio' | 'video' });
	readonly id: string;
	readonly kind: 'audio' | 'video';
	readonly label: string;
	enabled: boolean;
	readonly muted: boolean;
	readonly readyState: 'live' | 'ended';
	on(event: string, listener: (...args: any[]) => void): this;
	once(event: string, listener: (...args: any[]) => void): this;
	off(event: string, listener: (...args: any[]) => void): this;
	stop(): void;
	clone(): FakeMediaStreamTrack;
}

export declare class FakeMediaStream
{
	constructor(tracks?: FakeMediaStreamTrack[]);
	readonly id: string;
	getTracks(): FakeMediaStreamTrack[];
	getAudioTracks(): FakeMediaStreamTrack[];
	getVideoTracks(): FakeMediaStreamTrack[];
	getTrackById(id: string): FakeMediaStreamTrack | null;
	addTrack(track: FakeMediaStreamTrack): void;
	removeTrack(track: FakeMediaStreamTrack): void;
	clone(): FakeMediaStream;
}
