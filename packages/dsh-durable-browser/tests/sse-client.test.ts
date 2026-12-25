import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import test from 'node:test';
import { DurableSseHttpError, createDurableSseClient } from '../src/sse-client.ts';

test('createDurableSseClient decodes multi-byte UTF-8 and CRLF split byte-by-byte across chunks', async () => {
  const payload = JSON.stringify({
    sessionId: 's-utf8',
    event: { type: 'user/message', seq: 0, time: 1, text: '你好世界 🚀🔥' },
  });
  const sseText = `: heartbeat\r\nevent: session/event\r\ndata: ${payload}\r\n\r\n`;
  const rawBytes = new TextEncoder().encode(sseText);

  const fetchMock: typeof globalThis.fetch = async () => {
    let idx = 0;
    const stream = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (idx >= rawBytes.byteLength) {
          controller.close();
          return;
        }
        controller.enqueue(rawBytes.slice(idx, idx + 1));
        idx += 1;
      },
    });
    return new Response(stream, {
      status: 200,
      headers: { 'content-type': 'text/event-stream' },
    });
  };

  const events: unknown[] = [];
  const errors: unknown[] = [];
  let client!: ReturnType<typeof createDurableSseClient>;
  await new Promise<void>(resolve => {
    client = createDurableSseClient({
      url: 'http://127.0.0.1:9999/sessions/s-utf8/events',
      fetch: fetchMock,
      reconnect: false,
      onEvent(ev) {
        events.push(ev);
        resolve();
      },
      onError(err) {
        errors.push(err);
      },
    });
  });
  client.close();
  assert.equal(errors.length, 0);
  assert.equal(events.length, 1);
  assert.deepEqual(events[0], { type: 'user/message', seq: 0, time: 1, text: '你好世界 🚀🔥' });
  assert.equal(client.nextSeq, 1);
});

test('createDurableSseClient fails closed and cancels reader on oversized line or event', async () => {
  let readerCancelled = false;
  const fetchMock: typeof globalThis.fetch = async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(`data: ${'x'.repeat(256)}\n\n`));
      },
      cancel() {
        readerCancelled = true;
      },
    });
    return new Response(stream, { status: 200 });
  };

  const errors: unknown[] = [];
  const states: string[] = [];
  const client = createDurableSseClient({
    url: 'http://127.0.0.1:9999/sessions/s-big/events',
    fetch: fetchMock,
    maxEventBytes: 64,
    reconnect: true,
    onError(err) {
      errors.push(err);
    },
    onStateChange(st) {
      states.push(st);
    },
  });

  for (let i = 0; i < 30; i += 1) {
    if (client.state === 'closed') break;
    await new Promise(r => setTimeout(r, 10));
  }
  assert.equal(client.state, 'closed');
  assert.equal(readerCancelled, true);
  assert.ok(errors.some(e => e instanceof RangeError));
  assert.equal(states.includes('reconnecting'), false);
});

test('createDurableSseClient stops without spin-reconnect on 401/403', async () => {
  let attempts = 0;
  const fetchMock: typeof globalThis.fetch = async (_url, init) => {
    attempts += 1;
    const headers = new Headers(init?.headers);
    assert.equal(headers.get('authorization'), 'Bearer secret-token');
    return new Response(JSON.stringify({ error: 'unauthorized' }), {
      status: 401,
      headers: { 'content-type': 'application/json' },
    });
  };

  const errors: unknown[] = [];
  const client = createDurableSseClient({
    url: 'http://127.0.0.1:9999/sessions/s-auth/events',
    fetch: fetchMock,
    headers: async () => ({ authorization: 'Bearer secret-token' }),
    reconnect: true,
    reconnectBaseDelayMs: 10,
    onError(err) {
      errors.push(err);
    },
  });

  for (let i = 0; i < 30; i += 1) {
    if (client.state === 'closed') break;
    await new Promise(r => setTimeout(r, 10));
  }
  await new Promise(r => setTimeout(r, 30));
  assert.equal(attempts, 1);
  assert.equal(client.state, 'closed');
  assert.ok(errors[0] instanceof DurableSseHttpError);
  assert.equal((errors[0] as DurableSseHttpError).status, 401);
});

test('createDurableSseClient reconnects with afterSeq cursor and deduplicates across drop', async () => {
  let connCount = 0;
  const seenAfterSeq: string[] = [];
  const server = createServer((req, res) => {
    connCount += 1;
    const u = new URL(req.url ?? '/', 'http://127.0.0.1');
    seenAfterSeq.push(u.searchParams.get('afterSeq') ?? '');
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    if (connCount === 1) {
      res.write(
        `event: session/event\ndata: ${JSON.stringify({ sessionId: 's-rc', event: { seq: 0, type: 'a' } })}\n\n`,
        () => {
          res.destroy();
        },
      );
      return;
    }
    res.write(`event: session/event\ndata: ${JSON.stringify({ sessionId: 's-rc', event: { seq: 0, type: 'a' } })}\n\n`);
    res.write(`event: session/event\ndata: ${JSON.stringify({ sessionId: 's-rc', event: { seq: 1, type: 'b' } })}\n\n`);
    res.write(`event: session/caught_up\ndata: ${JSON.stringify({ sessionId: 's-rc', nextSeq: 2 })}\n\n`);
  });

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  try {
    const receivedSeqs: number[] = [];
    let caughtUpSeq = -1;
    const client = createDurableSseClient({
      url: `http://127.0.0.1:${port}/sessions/s-rc/events`,
      reconnectBaseDelayMs: 15,
      reconnectMaxDelayMs: 30,
      onEvent(ev) {
        receivedSeqs.push((ev as { seq: number }).seq);
      },
      onCaughtUp(nextSeq) {
        caughtUpSeq = nextSeq;
      },
    });
    for (let i = 0; i < 40; i += 1) {
      if (caughtUpSeq === 2) break;
      await new Promise(r => setTimeout(r, 15));
    }
    client.close();
    assert.deepEqual(receivedSeqs, [0, 1]);
    assert.deepEqual(seenAfterSeq, ['0', '1']);
    assert.equal(caughtUpSeq, 2);
  } finally {
    await new Promise<void>((resolve, reject) => server.close(err => (err ? reject(err) : resolve())));
  }
});

test('createDurableSseClient isolates observer callbacks throwing RangeError without tearing down stream', async () => {
  let connCount = 0;
  const server = createServer((_req, res) => {
    connCount += 1;
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    res.write(`event: session/event\ndata: ${JSON.stringify({ sessionId: 's-iso', event: { seq: 0, type: 'a' } })}\n\n`);
    res.write(
      `event: entity/update\ndata: ${JSON.stringify({ sessionId: 's-iso', entityType: 'plugin:app/todo', entityId: 't1', op: 'put', rev: 1 })}\n\n`,
    );
    res.write(`event: session/event\ndata: ${JSON.stringify({ sessionId: 's-iso', event: { seq: 1, type: 'b' } })}\n\n`);
    res.write(`event: session/caught_up\ndata: ${JSON.stringify({ sessionId: 's-iso', nextSeq: 2 })}\n\n`);
  });

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  try {
    const receivedSeqs: number[] = [];
    let caughtUpSeq = -1;
    const client = createDurableSseClient({
      url: `http://127.0.0.1:${port}/sessions/s-iso/events`,
      reconnect: true,
      onEvent(ev) {
        const seq = (ev as { seq: number }).seq;
        receivedSeqs.push(seq);
        if (seq === 0) {
          throw new RangeError('boom in onEvent');
        }
      },
      onEntityUpdate() {
        throw new RangeError('boom in onEntityUpdate');
      },
      onCaughtUp(nextSeq) {
        caughtUpSeq = nextSeq;
      },
    });
    for (let i = 0; i < 40; i += 1) {
      if (caughtUpSeq === 2) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.equal(connCount, 1);
    assert.notEqual(client.state, 'closed');
    client.close();
    assert.deepEqual(receivedSeqs, [0, 1]);
  } finally {
    await new Promise<void>((resolve, reject) => server.close(err => (err ? reject(err) : resolve())));
  }
});

test('createDurableSseClient tracks afterEntitySeq across reconnects, deduplicates, and fires onEntitySyncTruncated', async () => {
  let connCount = 0;
  const seenAfterEntitySeq: string[] = [];
  const server = createServer((req, res) => {
    connCount += 1;
    const u = new URL(req.url ?? '/', 'http://127.0.0.1');
    seenAfterEntitySeq.push(u.searchParams.get('afterEntitySeq') ?? '');
    res.writeHead(200, { 'content-type': 'text/event-stream' });
    if (connCount === 1) {
      res.write(
        `event: entity/update\ndata: ${JSON.stringify({ entitySeq: 0, sessionId: 's-ent', entityType: 'plugin:app/t', entityId: '1', op: 'put', rev: 1 })}\n\n`,
        () => res.destroy(),
      );
      return;
    }
    res.write(
      `event: entity/update\ndata: ${JSON.stringify({ entitySeq: 0, sessionId: 's-ent', entityType: 'plugin:app/t', entityId: '1', op: 'put', rev: 1 })}\n\n`,
    );
    res.write(
      `event: entity/update\ndata: ${JSON.stringify({ entitySeq: 1, sessionId: 's-ent', entityType: 'plugin:app/t', entityId: '2', op: 'put', rev: 1 })}\n\n`,
    );
    res.write(
      `event: session/caught_up\ndata: ${JSON.stringify({ sessionId: 's-ent', nextSeq: 0, nextEntitySeq: 2, entitySyncTruncated: true })}\n\n`,
    );
  });

  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;

  try {
    const receivedEntityIds: string[] = [];
    let truncatedAt = -1;
    const client = createDurableSseClient({
      url: `http://127.0.0.1:${port}/sessions/s-ent/events`,
      initialAfterEntitySeq: 0,
      reconnectBaseDelayMs: 15,
      reconnectMaxDelayMs: 30,
      onEntityUpdate(u) {
        receivedEntityIds.push(u.entityId);
      },
      onEntitySyncTruncated(nextEntitySeq) {
        truncatedAt = nextEntitySeq;
      },
    });
    for (let i = 0; i < 40; i += 1) {
      if (truncatedAt === 2) break;
      await new Promise(r => setTimeout(r, 15));
    }
    assert.equal(client.nextEntitySeq, 2);
    client.close();
    assert.deepEqual(seenAfterEntitySeq, ['0', '1']);
    assert.deepEqual(receivedEntityIds, ['1', '2']);
    assert.equal(truncatedAt, 2);
  } finally {
    await new Promise<void>((resolve, reject) => server.close(err => (err ? reject(err) : resolve())));
  }
});
