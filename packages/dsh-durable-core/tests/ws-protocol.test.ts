import assert from 'node:assert/strict';
import test from 'node:test';
import { parseClientWsFrame, parseServerWsFrame } from '../src/ws-protocol.ts';

test('parseClientWsFrame validates ping, session/resume, and rejects oversized or malformed frames', () => {
  assert.deepEqual(parseClientWsFrame(JSON.stringify({ type: 'ping' })), {
    ok: true,
    frame: { type: 'ping' },
  });
  assert.deepEqual(parseClientWsFrame(JSON.stringify({ type: 'session/resume', afterSeq: 5 })), {
    ok: true,
    frame: { type: 'session/resume', afterSeq: 5 },
  });

  const bin = new TextEncoder().encode(JSON.stringify({ type: 'ping' })).buffer;
  assert.deepEqual(parseClientWsFrame(bin), {
    ok: true,
    frame: { type: 'ping' },
  });

  const tooBig = parseClientWsFrame('x'.repeat(200), 64);
  assert.equal(tooBig.ok, false);
  if (!tooBig.ok) assert.equal(tooBig.code, 'FRAME_TOO_LARGE');

  const badUtf8 = parseClientWsFrame(new Uint8Array([0xff, 0xfe]).buffer);
  assert.equal(badUtf8.ok, false);
  if (!badUtf8.ok) assert.equal(badUtf8.code, 'INVALID_FRAME');

  const protoPoison = parseClientWsFrame('{"type":"ping","__proto__":{"polluted":true}}');
  assert.equal(protoPoison.ok, false);
  if (!protoPoison.ok) assert.equal(protoPoison.code, 'INVALID_FRAME');

  const badSeq = parseClientWsFrame(JSON.stringify({ type: 'session/resume', afterSeq: -1 }));
  assert.equal(badSeq.ok, false);
});

test('parseServerWsFrame validates all server frames and rejects malformed payloads', () => {
  assert.deepEqual(parseServerWsFrame(JSON.stringify({ type: 'pong' })), {
    ok: true,
    frame: { type: 'pong' },
  });
  assert.deepEqual(
    parseServerWsFrame(
      JSON.stringify({
        type: 'session/event',
        sessionId: 's-1',
        event: { type: 'turn/start', seq: 0, time: 1000, data: { turn: 1 } },
      }),
    ),
    {
      ok: true,
      frame: {
        type: 'session/event',
        sessionId: 's-1' as never,
        event: { type: 'turn/start', seq: 0, time: 1000, data: { turn: 1 } } as never,
      },
    },
  );
  assert.deepEqual(
    parseServerWsFrame(JSON.stringify({ type: 'session/caught_up', sessionId: 's-1', nextSeq: 3 })),
    { ok: true, frame: { type: 'session/caught_up', sessionId: 's-1' as never, nextSeq: 3 } },
  );
  assert.deepEqual(
    parseServerWsFrame(
      JSON.stringify({
        type: 'harness/event',
        event: { kind: 'session_recovered', sessionId: 's-1', repairedToolCalls: 1 },
      }),
    ),
    {
      ok: true,
      frame: {
        type: 'harness/event',
        event: { kind: 'session_recovered', sessionId: 's-1' as never, repairedToolCalls: 1 },
      },
    },
  );
  assert.deepEqual(
    parseServerWsFrame(JSON.stringify({ type: 'error', code: 'RESUME_FAILED', message: 'not found' })),
    { ok: true, frame: { type: 'error', code: 'RESUME_FAILED', message: 'not found' } },
  );

  assert.equal(parseServerWsFrame(JSON.stringify({ type: 'error', code: 'UNKNOWN', message: 'x' })).ok, false);
  assert.equal(parseServerWsFrame(JSON.stringify({ type: 'session/caught_up', sessionId: '', nextSeq: 0 })).ok, false);
  assert.equal(
    parseServerWsFrame(JSON.stringify({ type: 'harness/event', event: { kind: 'session_forked', newSessionId: 'c1', inheritedEventCount: 1 } })).ok,
    false,
  );
  assert.equal(
    parseServerWsFrame(JSON.stringify({ type: 'harness/event', event: { kind: 'request_failed', requestId: 'r1' } })).ok,
    false,
  );
  assert.equal(
    parseServerWsFrame(JSON.stringify({ type: 'harness/event', event: { kind: 'session_recovered', sessionId: 's1', repairedToolCalls: -1 } })).ok,
    false,
  );

  assert.deepEqual(
    parseClientWsFrame(JSON.stringify({ type: 'presence/set', clientId: 'tab-1', label: 'Alice', status: 'typing' })),
    {
      ok: true,
      frame: { type: 'presence/set', clientId: 'tab-1', label: 'Alice', status: 'typing' },
    },
  );
  assert.equal(parseClientWsFrame(JSON.stringify({ type: 'presence/set', clientId: '' })).ok, false);

  assert.deepEqual(
    parseServerWsFrame(
      JSON.stringify({ type: 'session/delta', sessionId: 's1', turn: 1, step: 1, channel: 'text', delta: 'hi' }),
    ),
    {
      ok: true,
      frame: { type: 'session/delta', sessionId: 's1' as never, turn: 1, step: 1, channel: 'text', delta: 'hi' },
    },
  );
  assert.deepEqual(
    parseServerWsFrame(
      JSON.stringify({
        type: 'presence/update',
        sessionId: 's1',
        clients: [{ clientId: 'tab-1', label: 'Alice', status: 'viewing', updatedAt: 100 }],
      }),
    ),
    {
      ok: true,
      frame: {
        type: 'presence/update',
        sessionId: 's1' as never,
        clients: [{ clientId: 'tab-1', label: 'Alice', status: 'viewing', updatedAt: 100 }],
      },
    },
  );
});
