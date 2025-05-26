/**
 * Protocol tests.
 *
 * The Go server is the source of truth: these tests read `../message.go` and
 * assert that both action lists are mirrored by the TypeScript protocol, so a
 * new action added on one side fails the build instead of silently breaking the
 * other side.
 */
import { describe, expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

import {
	CLIENT_ACTIONS,
	RESPONSE_ACTIONS,
	SERVER_ACTIONS,
	isServerMessage
} from './protocol';

// src/ -> examples-frontend/videoroom -> repo root -> examples/videoroom/message.go
const messageGo = readFileSync(
	join(import.meta.dir, '..', '..', '..', 'examples', 'videoroom', 'message.go'),
	'utf8'
);

/** Extract the string literals of a `var X = []string{ ... }` block. */
function goActionList(name: string): string[]
{
	const match = new RegExp(`var ${name} = \\[\\]string\\{([\\s\\S]*?)\\n\\}`).exec(messageGo);

	if (!match)
	{
		throw new Error(`could not find "var ${name}" in message.go`);
	}

	return [ ...match[1].matchAll(/"([^"]+)"/g) ].map((m) => m[1]);
}

/** Sort a readonly action list into a plain `string[]` for comparison. */
function sorted(actions: readonly string[]): string[]
{
	return [ ...actions ].sort();
}

describe('protocol parity with the Go server', () =>
{
	test('client actions match ClientActions in message.go', () =>
	{
		expect(sorted(CLIENT_ACTIONS)).toEqual(sorted(goActionList('ClientActions')));
	});

	test('server actions match ServerActions in message.go', () =>
	{
		expect(sorted(SERVER_ACTIONS)).toEqual(sorted(goActionList('ServerActions')));
	});

	test('every response action is a server action', () =>
	{
		for (const action of RESPONSE_ACTIONS)
		{
			expect(SERVER_ACTIONS).toContain(action);
		}
	});

	test('action lists have no duplicates', () =>
	{
		expect(new Set(CLIENT_ACTIONS).size).toBe(CLIENT_ACTIONS.length);
		expect(new Set(SERVER_ACTIONS).size).toBe(SERVER_ACTIONS.length);
		expect(new Set(RESPONSE_ACTIONS).size).toBe(RESPONSE_ACTIONS.length);
	});
});

describe('isServerMessage', () =>
{
	test('accepts known server messages', () =>
	{
		expect(isServerMessage({ action: 'Init', roomId: 'r1' })).toBe(true);
		expect(isServerMessage({ action: 'Error', request: 'Produce', reason: 'x' })).toBe(true);
		expect(isServerMessage({ action: 'AudioLevel', volume: 3 })).toBe(true);
	});

	test('rejects anything else', () =>
	{
		expect(isServerMessage(null)).toBe(false);
		expect(isServerMessage('Init')).toBe(false);
		expect(isServerMessage({})).toBe(false);
		expect(isServerMessage({ action: 'Produce' })).toBe(false);
		expect(isServerMessage({ action: 42 })).toBe(false);
	});
});
