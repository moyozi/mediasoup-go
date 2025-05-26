/**
 * Browser feature test for the videoroom example, driven through
 * chrome-devtools-mcp (the same MCP server agents use for browser automation).
 *
 * It requires the Go backend from examples/videoroom on :3000 and this frontend
 * dev server on :3001, then checks:
 *   - VP8 simulcast publishing, consume type and remote playback
 *   - VP9 SVC publishing with L3T3 and consume type / remote playback
 *   - bandwidth limit actions and transport stats UI
 *   - AudioLevelObserver meter + ActiveSpeakerObserver badge in the DOM
 *
 *   bun run browser [--base http://localhost:3001]
 */
import { spawn } from 'node:child_process';
import { existsSync, writeFileSync } from 'node:fs';
import { join } from 'node:path';

const args = process.argv.slice(2);

function arg(name: string, fallback: string): string
{
	const index = args.indexOf(`--${name}`);

	return index !== -1 && args[index + 1] ? args[index + 1] : fallback;
}

const baseUrl = arg('base', process.env.BASE_URL ?? 'http://localhost:3001');
const backendUrl = arg('backend', process.env.BACKEND_URL ?? 'http://localhost:3000');

function findExecutable(envName: string, candidates: string[]): string
{
	const fromEnv = process.env[envName];

	if (fromEnv)
	{
		return fromEnv;
	}
	for (const candidate of candidates)
	{
		const found = Bun.which(candidate) ?? (existsSync(candidate) ? candidate : null);

		if (found)
		{
			return found;
		}
	}
	throw new Error(`cannot find ${envName}; set ${envName} to its executable path`);
}

const mcpBin = findExecutable('CHROME_DEVTOOLS_MCP', [
	'chrome-devtools-mcp',
	`${process.env.HOME}/.local/bin/chrome-devtools-mcp`
]);
const chromeBin = findExecutable('CHROME_BIN', [ 'google-chrome', 'chromium', '/usr/bin/google-chrome' ]);

// Generate a loud 440Hz WAV so AudioLevelObserver and ActiveSpeakerObserver fire.
const wavPath = join('/tmp', 'mediasoupgo-videoroom-browser-audio.wav');

if (!existsSync(wavPath))
{
	const sampleRate = 48000;
	const seconds = 30;
	const data = Buffer.alloc(44 + sampleRate * seconds * 2);

	data.write('RIFF', 0);
	data.writeUInt32LE(36 + sampleRate * seconds * 2, 4);
	data.write('WAVE', 8);
	data.write('fmt ', 12);
	data.writeUInt32LE(16, 16);
	data.writeUInt16LE(1, 20);
	data.writeUInt16LE(1, 22);
	data.writeUInt32LE(sampleRate, 24);
	data.writeUInt32LE(sampleRate * 2, 28);
	data.writeUInt16LE(2, 32);
	data.writeUInt16LE(16, 34);
	data.write('data', 36);
	data.writeUInt32LE(sampleRate * seconds * 2, 40);
	for (let i = 0; i < sampleRate * seconds; i++)
	{
		data.writeInt16LE(Math.round(12000 * Math.sin((2 * Math.PI * 440 * i) / sampleRate)), 44 + i * 2);
	}
	writeFileSync(wavPath, data);
}

const sleep = (ms: number): Promise<void> => new Promise((resolve) => setTimeout(resolve, ms));
let failures = 0;

function step(ok: boolean, label: string, detail = ''): void
{
	if (!ok)
	{
		failures++;
	}
	console.log(`${ok ? 'ok  ' : 'FAIL'} ${label}${detail ? ` — ${detail}` : ''}`);
}

const proc = spawn(mcpBin, [
	'--headless',
	`--executablePath=${chromeBin}`,
	'--chromeArg=--no-sandbox',
	'--chromeArg=--disable-setuid-sandbox',
	'--chromeArg=--disable-dev-shm-usage',
	'--no-usage-statistics',
	'--chromeArg=--use-fake-device-for-media-stream',
	'--chromeArg=--use-fake-ui-for-media-stream',
	`--chromeArg=--use-file-for-fake-audio-capture=${wavPath}`,
	'--chromeArg=--autoplay-policy=no-user-gesture-required',
	'--viewport=1280x720'
], { stdio: [ 'pipe', 'pipe', 'pipe' ] });

let lineBuffer = '';
let nextId = 1;
const pending = new Map<number, (message: any) => void>();
let stderr = '';

proc.stderr.on('data', (chunk) => { stderr += chunk.toString(); });
proc.stdout.on('data', (chunk) =>
{
	lineBuffer += chunk.toString();
	let index: number;
	while ((index = lineBuffer.indexOf('\n')) !== -1)
	{
		const line = lineBuffer.slice(0, index);
		lineBuffer = lineBuffer.slice(index + 1);
		if (!line.trim()) continue;
		const message = JSON.parse(line);
		if (message.id && pending.has(message.id))
		{
			const resolve = pending.get(message.id)!;
			pending.delete(message.id);
			resolve(message);
		}
	}
});

function rpc(method: string, params: unknown): Promise<any>
{
	const id = nextId++;
	return new Promise((resolve, reject) =>
	{
		const timer = setTimeout(() =>
		{
			if (pending.has(id))
			{
				pending.delete(id);
				reject(new Error(`MCP timeout on ${method}`));
			}
		}, 30000);
		pending.set(id, (message) =>
		{
			clearTimeout(timer);
			resolve(message);
		});
		proc.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', id, method, params })}\n`);
	});
}

function notify(method: string, params: unknown): void
{
	proc.stdin.write(`${JSON.stringify({ jsonrpc: '2.0', method, params })}\n`);
}

interface ToolResult
{
	text: string;
	isError: boolean;
}

async function tool(name: string, argsObject: Record<string, unknown> = {}): Promise<ToolResult>
{
	const message = await rpc('tools/call', { name, arguments: argsObject });
	if (message.error)
	{
		throw new Error(`MCP error ${name}: ${JSON.stringify(message.error)}`);
	}
	const result = message.result ?? {};
	const text = (result.content ?? [])
		.filter((item: any) => item.type === 'text')
		.map((item: any) => item.text)
		.join('\n');

	return { text, isError: Boolean(result.isError) };
}

function parseEval(text: string): any
{
	const match = text.match(/```json\n([\s\S]*?)\n```/) ?? text.match(/```\n([\s\S]*?)\n```/);

	return match ? JSON.parse(match[1]) : undefined;
}

async function evalJS(pageId: number, fn: string): Promise<any>
{
	const result = await tool('evaluate_script', {
		pageId,
		'function': fn,
		waitForStableDom: false
	});
	if (result.isError) throw new Error(`evaluate_script failed: ${result.text}`);

	return parseEval(result.text);
}

async function waitFor(pageId: number, fn: string, label: string, timeout = 20000): Promise<any>
{
	const start = Date.now();
	let last: unknown;

	while (Date.now() - start < timeout)
	{
		try
		{
			last = await evalJS(pageId, fn);
			if (last) return last;
		}
		catch (error)
		{
			last = (error as Error).message;
		}
		await sleep(120);
	}
	throw new Error(`timeout waiting for ${label} (last=${JSON.stringify(last)})`);
}

async function newPage(): Promise<number>
{
	const result = await tool('new_page', { url: 'about:blank' });
	const match = result.text.match(/(\d+):[^\n]*\[selected\]/);

	if (!match) throw new Error(`cannot parse new page id: ${result.text}`);
	return Number(match[1]);
}

const wsLogScript = `(() => {
	const NativeWS = window.WebSocket;
	window.__wsLog = [];
	window.WebSocket = class extends NativeWS {
		constructor(...args) {
			super(...args);
			this.addEventListener('message', (event) => {
				let data;
				try { data = JSON.parse(String(event.data)); } catch { data = String(event.data); }
				window.__wsLog.push({ dir: 'in', data });
			});
		}
		send(data) {
			let parsed;
			try { parsed = JSON.parse(String(data)); } catch { parsed = String(data); }
			window.__wsLog.push({ dir: 'out', data: parsed });
			return super.send(data);
		}
	};
})();`;

async function navigate(pageId: number, url: string): Promise<void>
{
	const result = await tool('navigate_page', {
		pageId,
		type: 'url',
		url,
		timeout: 15000,
		initScript: wsLogScript
	});
	if (result.isError) throw new Error(`navigate_page failed: ${result.text}`);
}

async function snapshotClick(pageId: number, label: string): Promise<void>
{
	const snapshot = await tool('take_snapshot', { pageId });
	const line = snapshot.text.split('\n').find((item) => item.includes(`button "${label}"`));

	if (!line) throw new Error(`button "${label}" not found in snapshot`);
	const match = line.match(/uid=([^\s]+)/);

	if (!match) throw new Error(`cannot parse uid from: ${line}`);
	const result = await tool('click', { pageId, uid: match[1], includeSnapshot: false });

	if (result.isError) throw new Error(`click failed: ${result.text}`);
}

const logText = (pageId: number): Promise<string> => evalJS(
	pageId,
	`() => Array.from(document.querySelectorAll('#log div')).map((d) => d.textContent).join('\\n')`
);
const wsIn = (pageId: number): Promise<any[]> => evalJS(
	pageId,
	`() => window.__wsLog.filter((m) => m.dir === 'in').map((m) => m.data)`
);
const wsOut = (pageId: number): Promise<any[]> => evalJS(
	pageId,
	`() => window.__wsLog.filter((m) => m.dir === 'out').map((m) => m.data)`
);

const pages: number[] = [];

try
{
	const init = await rpc('initialize', {
		protocolVersion: '2025-03-26',
		capabilities: { roots: { listChanged: false } },
		clientInfo: { name: 'mediasoupgo-videoroom-browser-test', version: '1.0' }
	});

	if (init.error) throw new Error(`MCP initialize failed: ${JSON.stringify(init.error)}`);
	notify('notifications/initialized', {});

	const roomId = `browser-features-${Date.now()}`;
	const pageUrl = `${baseUrl}/?roomId=${encodeURIComponent(roomId)}`;

	const pageA = await newPage(); pages.push(pageA);
	await navigate(pageA, pageUrl);
	await waitFor(pageA, `() => document.querySelector('#status')?.textContent?.includes('room ')`, 'A Init');
	const initA = await evalJS(pageA, `() => window.__wsLog.find((m) => m.dir === 'in' && m.data.action === 'Init')?.data`);

	step(
		initA.routerRtpCapabilities.codecs.some((c: any) => c.mimeType === 'video/VP8') &&
		initA.routerRtpCapabilities.codecs.some((c: any) => c.mimeType === 'video/VP9'),
		'router advertises VP8 and VP9 codecs'
	);

	const pageB = await newPage(); pages.push(pageB);
	await navigate(pageB, pageUrl);
	await waitFor(pageB, `() => document.querySelector('#status')?.textContent?.includes('room ')`, 'B Init');

	const figureA = `#container figure[data-participant-id="${initA.participantId}"]`;

	// --- Simulcast ---------------------------------------------------------
	await snapshotClick(pageA, 'Publish simulcast');
	await waitFor(pageA, `() => document.querySelector('#status')?.textContent === 'publishing'`, 'simulcast publishing', 20000);

	const outA = await wsOut(pageA);
	const inA = await wsIn(pageA);
	const simulcastProduce = outA.find((m) => m.action === 'Produce' && m.kind === 'video');

	step(
		simulcastProduce?.rtpParameters?.encodings?.length === 3 &&
		simulcastProduce.rtpParameters.encodings.every((e: any) => typeof e.rid === 'string'),
		'simulcast sends 3 RID encodings',
		JSON.stringify(simulcastProduce?.rtpParameters?.encodings?.map((e: any) => e.rid))
	);
	step(
		inA.some((m) => m.action === 'Produced' && m.type === 'simulcast'),
		'server reports simulcast producer type'
	);
	await waitFor(
		pageB,
		`() => { const v = document.querySelector('${figureA} video'); return v && v.srcObject && v.srcObject.getTracks().length === 2 && v.videoWidth > 0; }`,
		'remote simulcast video',
		25000
	);
	const inB = await wsIn(pageB);

	step(
		inB.some((m) => m.action === 'Consumed' && m.kind === 'video' && m.type === 'simulcast'),
		'remote consumes simulcast consumer'
	);

	// --- Audio level + active speaker DOM ----------------------------------
	await waitFor(
		pageB,
		`() => { const f = document.querySelector('${figureA}'); return f && Number(f.dataset.audioLevel) > -50; }`,
		'remote audio level',
		10000
	);
	const ui = await evalJS(pageB, `() => {
		const f = document.querySelector('${figureA}');
		return {
			level: f.dataset.audioLevel,
			volume: f.querySelector('.volume-label')?.textContent,
			fill: f.querySelector('.audio-meter-fill')?.style.width,
			speaking: f.classList.contains('speaking'),
			active: f.classList.contains('active-speaker'),
			badgeHidden: f.querySelector('.active-speaker-badge')?.hidden,
			badgeText: f.querySelector('.active-speaker-badge')?.textContent
		};
	}`);

	step(ui.speaking && parseFloat(ui.fill) > 0, 'audio level meter and speaking class update', JSON.stringify(ui));
	await waitFor(
		pageB,
		`() => { const f = document.querySelector('${figureA}'); return f && f.classList.contains('active-speaker') && f.querySelector('.active-speaker-badge')?.hidden === false; }`,
		'active speaker highlight',
		10000
	);
	step(true, 'active speaker badge and class are displayed');

	// --- Bandwidth limit ---------------------------------------------------
	await evalJS(pageA, `() => { document.querySelector('#bitrate-limit').value = '300000'; return true; }`);
	await snapshotClick(pageA, 'Limit bandwidth');
	await waitFor(pageA, `() => document.querySelector('#log')?.textContent?.includes('bandwidth limit set')`, 'bandwidth limit log', 10000);

	const inAAfterLimit = await wsIn(pageA);

	step(inAAfterLimit.some((m) => m.action === 'MaxIncomingBitrateSet' && m.bitrate === 300000), 'incoming bitrate limit acknowledged');
	step(inAAfterLimit.some((m) => m.action === 'MaxOutgoingBitrateSet' && m.bitrate === 300000), 'outgoing bitrate limit acknowledged');

	await snapshotClick(pageA, 'Get stats');
	await waitFor(pageA, `() => document.querySelector('#log')?.textContent?.includes('maxIn=300000')`, 'stats log', 10000);
	const statsLine = (await logText(pageA)).split('\n').find((line) => line.includes('stats producer')) ?? '';

	step(statsLine.includes('maxIn=300000') && statsLine.includes('maxOut=300000'), 'stats UI shows configured bitrate limits', statsLine.trim());

	// --- Stop then SVC -----------------------------------------------------
	await snapshotClick(pageA, 'Stop publishing');
	await waitFor(pageA, `() => document.querySelector('#status')?.textContent === 'stopped publishing'`, 'stop publishing');
	await waitFor(pageB, `() => !document.querySelector('${figureA}')`, 'remote figure removed', 10000);

	await snapshotClick(pageA, 'Publish SVC');
	await waitFor(pageA, `() => document.querySelector('#status')?.textContent === 'publishing'`, 'SVC publishing', 25000);
	const outASvc = await wsOut(pageA);
	const inASvc = await wsIn(pageA);
	const svcProduce = [ ...outASvc ].reverse().find((m) => m.action === 'Produce' && m.kind === 'video');

	step(
		svcProduce?.rtpParameters?.codecs?.some((c: any) => c.mimeType === 'video/VP9'),
		'SVC uses VP9 codec'
	);
	step(
		String(svcProduce?.rtpParameters?.encodings?.[0]?.scalabilityMode).startsWith('L3T'),
		'SVC sends L3Tx scalabilityMode',
		String(svcProduce?.rtpParameters?.encodings?.[0]?.scalabilityMode)
	);
	step(inASvc.some((m) => m.action === 'Produced' && m.type === 'svc'), 'server reports svc producer type');
	await waitFor(
		pageB,
		`() => { const v = document.querySelector('${figureA} video'); return v && v.srcObject && v.srcObject.getTracks().length === 2 && v.videoWidth > 0; }`,
		'remote SVC video',
		25000
	);
	const inBSvc = await wsIn(pageB);

	step(inBSvc.some((m) => m.action === 'Consumed' && m.kind === 'video' && m.type === 'svc'), 'remote consumes svc consumer');

	// --- Console + cleanup -------------------------------------------------
	for (const [ name, pageId ] of [ [ 'A', pageA ], [ 'B', pageB ] ] as const)
	{
		const consoles = await tool('list_console_messages', { pageId, types: [ 'error' ] });
		const listed = consoles.text
			.split('\n')
			.filter((line) => /\berror\b/i.test(line) && !/no console messages/i.test(line) && !/^##/.test(line));

		step(listed.length === 0, `${name} has no console errors`, listed.slice(0, 2).join(' | '));
	}

	await snapshotClick(pageA, 'Close');
	await waitFor(pageA, `() => ['closed locally', 'disconnected'].includes(document.querySelector('#status')?.textContent)`, 'A closed');
	await snapshotClick(pageB, 'Close');
	await waitFor(pageB, `() => ['closed locally', 'disconnected'].includes(document.querySelector('#status')?.textContent)`, 'B closed');
	await sleep(600);

	const health = await (await fetch(`${backendUrl}/health`)).json();

	step(health.conns === 0 && health.rooms === 0, 'room reclaimed after closing browsers', JSON.stringify(health));
}
catch (error)
{
	failures++;
	console.error('FAIL browser test aborted:', (error as Error).stack ?? error);
	console.error(stderr.split('\n').slice(-10).join('\n'));
}
finally
{
	for (const pageId of pages.reverse())
	{
		try { await tool('close_page', { pageId }); } catch { /* ignore */ }
	}
	try { proc.kill('SIGTERM'); } catch { /* ignore */ }
}

step(failures === 0, 'all browser feature steps passed', failures === 0 ? '' : `${failures} failure(s)`);
process.exit(failures === 0 ? 0 : 1);
