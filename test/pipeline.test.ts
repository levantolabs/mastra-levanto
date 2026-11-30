// Offline: a real Mastra Agent with a scripted model and a fake Sage socket.
// Checks the tripwire ends the stream for the caller, and that input and output hooks share state.
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { Agent } from '@mastra/core/agent';
import { LevantoStreamGuard } from '../src/index.ts';

const sockets: any[] = [];
class FakeWS {
  sent: any[] = [];
  createdAt = performance.now();
  onopen?: () => void;
  onmessage?: (e: { data: string }) => void;
  onclose?: (e: { code: number }) => void;
  onerror?: () => void;
  constructor() {
    sockets.push(this);
    setTimeout(() => this.onopen?.(), 5);
  }
  send(s: string) {
    const f = JSON.parse(s);
    this.sent.push(f);
    const doc = this.sent.filter((x) => x.type === 'start' || x.type === 'append').map((x) => x.content ?? x.text ?? '').join('');
    if (f.type === 'append' || (f.type === 'start' && f.content)) {
      // Flag once the word "refund" has been read, 20 ms later.
      const p = /refund/i.test(doc) ? 0.99 : 0.01;
      const answers = { refund: { id: 'refund', kind: 'yesno', result: { answer: p > 0.5 ? 'yes' : 'no', probability: p } } };
      setTimeout(() => this.onmessage?.({ data: JSON.stringify({ type: 'decision', seq: null, chars: doc.length, answers, changed: ['refund'] }) }), 20);
    }
  }
  close() {}
}

/** A scripted model (spec v2) that streams `words` 30 ms apart. */
function scriptedModel(words: string[]) {
  let firstCall = 0;
  return {
    specificationVersion: 'v2' as const,
    provider: 'test',
    modelId: 'scripted',
    supportedUrls: {},
    calledAt: () => firstCall,
    async doGenerate(): Promise<any> {
      throw new Error('not used');
    },
    async doStream() {
      firstCall ||= performance.now();
      const stream = new ReadableStream({
        async start(c) {
          c.enqueue({ type: 'stream-start', warnings: [] });
          c.enqueue({ type: 'text-start', id: 't' });
          for (const w of words) {
            await new Promise((r) => setTimeout(r, 30));
            c.enqueue({ type: 'text-delta', id: 't', delta: w });
          }
          c.enqueue({ type: 'text-end', id: 't' });
          c.enqueue({ type: 'finish', finishReason: 'stop', usage: { inputTokens: 1, outputTokens: words.length, totalTokens: 1 + words.length } });
          c.close();
        },
      });
      return { stream };
    },
  };
}

const words = 'Sorry it was late. '.split(/(?= )/).concat([' We will', ' refund', ' you', ' in', ' full', ' today', ' and', ' more', ' words', ' follow.']);

async function run(warm: boolean) {
  sockets.length = 0;
  const guard = new LevantoStreamGuard({
    questions: [{ id: 'refund', instructions: 'Does the agent promise a refund?' }],
    apiKey: 'k',
    WebSocket: FakeWS,
    settleMs: 50,
  });
  const model = scriptedModel(words);
  const agent = new Agent({
    id: 'a', name: 'a', instructions: 'x', model: model as any,
    outputProcessors: [guard],
    ...(warm ? { inputProcessors: [guard] } : {}),
  });
  const out = await agent.stream('hi');
  let text = '';
  let tripwire: any = null;
  const after: string[] = [];
  for await (const chunk of out.fullStream as any) {
    if (chunk.type === 'text-delta') {
      if (tripwire) after.push(chunk.payload.text);
      text += chunk.payload.text;
    }
    if (chunk.type === 'tripwire') tripwire = chunk.payload;
  }
  return { text, tripwire, after, sockets: [...sockets], modelCalledAt: model.calledAt() };
}

test('the tripwire ends the stream for the caller', async () => {
  const r = await run(false);
  assert.ok(r.tripwire, 'tripwire chunk reached the caller');
  assert.equal(r.tripwire.processorId, 'levanto-stream-guard');
  assert.match(r.text, /refund/);
  assert.doesNotMatch(r.text, /follow\./, 'the rest of the reply was not delivered');
  assert.deepEqual(r.after, [], 'no text after the tripwire');
  assert.equal(r.sockets.length, 1);
  assert.equal(r.sockets[0].sent.at(-1).type, 'close');
});

test('listed as an input processor too, the socket opens before the model is called', async () => {
  const r = await run(true);
  assert.equal(r.sockets.length, 1, 'input and output hooks shared one session');
  assert.ok(r.sockets[0].createdAt <= r.modelCalledAt, 'socket opened before the model call');
  assert.ok(r.tripwire);
});

test('a clean reply streams in full', async () => {
  const saved = words.splice(0, words.length, 'Your', ' parcel', ' ships', ' today.');
  try {
    const r = await run(false);
    assert.equal(r.tripwire, null);
    assert.equal(r.text, 'Your parcel ships today.');
    assert.deepEqual(r.sockets[0].sent.map((f: any) => f.type).slice(-2), ['evaluate', 'close']);
  } finally {
    words.splice(0, words.length, ...saved);
  }
});
