# Examples frontend

Complementary browser examples for the mediasoupgo library. The backend they
talk to lives in `examples/videoroom` (Go) and follows the same protocol as the
upstream mediasoup Rust videoroom example.

> Note: these examples are simplified and provided for demo purposes only, they
> are by no means complete or representative of production-grade software, use
> them for educational purposes only.

## Tooling

Everything is driven by [bun](https://bun.sh) (`bun@1.3.10` or newer). There is
no npm and no webpack: bun bundles TypeScript directly, `build.ts` replaces the
previous `webpack.config.js`, `ts-loader` and `webpack-dev-server`.

```bash
cd videoroom
bun install
bun run start      # build + serve, relays /ws to http://localhost:3000
```

Then open <http://localhost:3001>. The page connects to the Go server through
the dev server, so the websocket url stays relative and needs no CORS setup.

## Scripts

| Script | What it does |
| --- | --- |
| `bun run start` | Build and serve on :3001, proxy `/ws` to the Go server on :3000 |
| `bun run dev` | Same as `start` and rebuilds when `src/` changes |
| `bun run build` | One shot build into `dist/bundle.js` |
| `bun run typecheck` | `tsc --noEmit` |
| `bun run test` | Protocol tests, asserts parity with `examples/videoroom/message.go` |
| `bun run check` | `typecheck` + `build` + `test`, the command to run before committing |
| `bun run smoke` | `scripts/smoke.ts`, walks the protocol against a running server |
| `bun run room` | `scripts/room.ts`, two-participant room flow against a running server |
| `bun run browser` | `scripts/browser.ts`, Chrome DevTools MCP browser test for simulcast, SVC, bandwidth limits, audio level and active speaker UI |

## Running the backend

The example needs the Go server from `examples/videoroom` running on :3000:

```bash
cd ../..                                   # -> mediasoupgo root
MEDIASOUP_WORKER_BIN=/path/to/mediasoup-worker \
  go run ./examples/videoroom
```

`MEDIASOUP_WORKER_BIN` must point at a compiled `mediasoup-worker`. The server
listens on `:3000` by default (`ADDR` overrides it) and the WebRTC server binds
UDP 2233 (`MEDIASOUP_PORT` overrides it).

If the backend runs elsewhere, point the dev server at it:

```bash
BACKEND_URL=http://localhost:3100 PORT=3101 bun run start
```

## Smoke tests

Two scripts exercise a running server through the same `/ws` relay the browser
uses, printing one line per step so a broken link in the chain is obvious:

```bash
# single participant: Init, transports, data channel, error paths, ICE restart
bun run smoke --url ws://localhost:3001/ws --room demo

# two participants: ProducerAdded/Removed, Consume, ConsumerClosed, room reclaim
bun run room --url ws://localhost:3001/ws

# real browser: simulcast, SVC, bandwidth limits, audio level / active speaker UI
bun run browser --base http://localhost:3001
```

`browser.ts` launches `chrome-devtools-mcp` with fake media devices (set
`CHROME_DEVTOOLS_MCP` and `CHROME_BIN` if they are not on PATH) and needs the
backend and dev server above to be running.

## What the client covers

`src/` implements every client action of the Go server:

- `Init` — device load, producer/consumer transport creation, send capabilities
- `ConnectProducerTransport`, `ConnectConsumerTransport`
- `Produce`, `ProducerPause`, `ProducerResume`, `ProducerClose`
- `Consume`, `ConsumerResume`, `ConsumerPause`
- `DataProduce`, `DataConsume`, `DataSend`
- `RestartIce`
- `SetMaxIncomingBitrate`, `SetMaxOutgoingBitrate`, `GetTransportStats`

The page supports simple VP8, VP8 simulcast and VP9 SVC publishing, bitrate
limits, and renders a per-participant audio level meter plus active speaker
badge from the observer notifications.

and handles every server message, including the `Error` answers that make a
failed request reject instead of hanging, and the `RoomClosed` / `ConsumerClosed`
notifications.

`src/protocol.test.ts` reads `examples/videoroom/message.go` and fails when the
Go `ClientActions` / `ServerActions` lists and `src/protocol.ts` drift apart, so
adding an action on one side cannot silently break the other.

## Offline installs

`mediasoup-client` depends on `fake-mediastreamtrack`, which is only used by its
own test handler (`FakeHandler`, re-exported from the package entry point and
therefore required at load time). When that package cannot be fetched from the
configured registry, `vendor/fake-mediastreamtrack` provides a minimal offline
stub wired in through the `overrides` field of `package.json`. Delete the
`overrides` block to use the real package instead.
