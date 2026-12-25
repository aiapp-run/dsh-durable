import { createDurableControlPlaneClient } from '../../packages/dsh-durable/dist/browser.js';

export async function runNodeLocalClientDemo(baseUrl, token = 'dev-token', sessionId = 'demo:hello-1') {
  const client = createDurableControlPlaneClient({
    baseUrl,
    headers: { authorization: `Bearer ${token}` },
  });

  await client.createSession({ id: sessionId, createdAt: Date.now() });

  const deltas = [];
  let caughtUp = false;
  const sub = client.subscribeSession(sessionId, {
    transport: 'sse',
    onDelta(d) {
      deltas.push(`${d.channel}:${d.delta}`);
    },
    onCaughtUp() {
      caughtUp = true;
    },
  });

  for (let i = 0; i < 40; i += 1) {
    if (caughtUp) break;
    await new Promise(r => setTimeout(r, 15));
  }

  const turn = await client.submitTurn(sessionId, {
    requestId: `req-${Date.now()}`,
    prompt: 'Hello node-local!',
  });

  for (let i = 0; i < 40; i += 1) {
    if (deltas.length >= 2) break;
    await new Promise(r => setTimeout(r, 15));
  }

  sub.close();
  const deleted = await client.deleteSession(sessionId);
  return { turn, deltas, deleted };
}
