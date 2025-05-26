/**
 * Build and dev-server script for the videoroom example, run with bun.
 *
 * Replaces the previous webpack + ts-loader setup: bun bundles TypeScript
 * directly, so there is no `webpack.config.js` and no loader to configure.
 *
 *   bun run ./build.ts            -> one shot build into ./dist
 *   bun run ./build.ts --watch    -> rebuild on change, serve ./dist + ./public
 *   bun run ./build.ts --serve    -> build + serve, relays /ws to the Go server
 */
import { watch } from 'node:fs';
import { mkdir, rm } from 'node:fs/promises';
import { join } from 'node:path';

const root = import.meta.dir;
const outdir = join(root, 'dist');

const args = new Set(process.argv.slice(2));
const isWatch = args.has('--watch');
const isServe = args.has('--serve') || isWatch;

/** Where the Go videoroom server listens (see examples/videoroom/main.go). */
const backend = process.env.BACKEND_URL ?? 'http://localhost:3000';
const port = Number(process.env.PORT ?? 3001);

async function bundle()
{
	await rm(outdir, { recursive: true, force: true });
	await mkdir(outdir, { recursive: true });

	const result = await Bun.build({
		entrypoints : [ join(root, 'src', 'index.ts') ],
		outdir,
		naming      : 'bundle.[ext]',
		target      : 'browser',
		format      : 'esm',
		sourcemap   : 'external'
	});

	if (!result.success)
	{
		for (const log of result.logs)
		{
			console.error(log);
		}
		process.exitCode = 1;

		return false;
	}

	console.log(`[build] dist/bundle.js (${result.outputs.length} output(s))`);

	return true;
}

interface WSData
{
	/** Url of the Go server websocket this connection relays to. */
	upstream: string;
	/** Upstream socket, created in `open()`. */
	target?: WebSocket;
}

const server = isServe
	? Bun.serve<WSData>({
		port,
		development : true,
		fetch(request, srv)
		{
			const url = new URL(request.url);

			// The WebSocket endpoint lives on the Go server, relay it so the page
			// can keep using a same-origin relative url.
			if (url.pathname === '/ws')
			{
				if (srv.upgrade(request, {
					data : { upstream: `${backend.replace(/^http/, 'ws')}/ws${url.search}` }
				}))
				{
					return undefined;
				}

				return new Response('websocket upgrade failed', { status: 500 });
			}

			if (url.pathname === '/health')
			{
				return fetch(`${backend}/health`);
			}

			// Browsers request /favicon.ico automatically; answer it so the
			// console does not log a failed 500 request.
			if (url.pathname === '/favicon.ico')
			{
				return new Response(null, { status: 204 });
			}

			// index.html at the root, everything else from the project directory.
			const file = url.pathname === '/'
				? join(root, 'index.html')
				: join(root, decodeURIComponent(url.pathname.replace(/^\/+/, '')));

			return new Response(Bun.file(file));
		},
		websocket : {
			open(ws)
			{
				const target = new WebSocket(ws.data.upstream);

				ws.data.target = target;

				target.addEventListener('message', (event) =>
				{
					ws.send(String(event.data));
				});
				target.addEventListener('close', () =>
				{
					ws.close();
				});
				target.addEventListener('error', () =>
				{
					ws.close(1011, 'upstream error');
				});
			},
			message(ws, message)
			{
				if (ws.data.target?.readyState === WebSocket.OPEN)
				{
					ws.data.target.send(message);
				}
			},
			close(ws)
			{
				ws.data.target?.close();
			}
		}
	})
	: undefined;

if (server)
{
	console.log(`[serve] http://localhost:${server.port} -> ${backend}`);
}

const built = await bundle();

if (built && isWatch)
{
	const watcher = watch(join(root, 'src'), { recursive: true }, async () =>
	{
		try
		{
			await bundle();
		}
		catch (error)
		{
			console.error('[build] failed', error);
		}
	});

	process.on('SIGINT', () =>
	{
		watcher.close();
		server?.stop(true);
		process.exit(0);
	});
}
