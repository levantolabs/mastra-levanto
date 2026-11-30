// Offline tests: a fake WebSocket stands in for Sage. Run: npm run test:unit
import { test } from 'node:test';
import assert from 'node:assert/strict';
import { LevantoStreamGuard } from '../src/index.ts';

type Sent = Record<string, any>;

/** Fake Sage socket. `decide(chars, p)` sends a yes/no decision frame for question "q". */
function fakeSocketClass(log: { sockets: any[] }, opts: { failOpen?: boolean } = {}) {
  return class FakeWS {
    sent: Sent[] = [];
    onopen?: () => void;
    onmessage?: (e: { data: string }) => void;
    onclose?: (e: { code: number }) => void;
    onerror?: () => void;
    url: string;
    init: any;
    constructor(url: string, init: any) {
      this.url = url;
      this.init = init;
      log.sockets.push(this);
      queueMicrotask(() => {
        if (opts.failOpen) {
          this.onerror?.();
          this.onclose?.({ code: 1006 });
        } else this.onopen?.();
      });
    }
    send(s: string) {
      this.sent.push(JSON.parse(s));
    }
    close() {}
    decide(chars: number, p: number) {
      const answers = { q: { id: 'q', kind: 'yesno', result: { answer: p >= 0.5 ? 'yes' : 'no', probability: p } } };
      this.onmessage?.({ data: JSON.stringify({ type: 'decision', seq: null, chars, answers, changed: ['q'] }) });
    }
  };
}

class Tripped extends Error {
  reason: string;
  options: any;
  constructor(reason: string, options: any) {
    super(reason);
    this.reason = reason;
    this.options = options;
  }
}

function harness(guard: LevantoStreamGuard) {
  const state: Record<string, unknown> = {};
  const call = (part: any) =>
    guard.processOutputStream({
      part,
      state,
      streamParts: [],
      retryCount: 0,
      abort: (reason?: string, options?: any) => {
        throw new Tripped(reason ?? '', options);
      },
    } as any);
  const delta = (text: string) => call({ type: 'text-delta', payload: { id: '1', text } });
  const finish = () => call({ type: 'finish', payload: { stepResult: { reason: 'stop' } } });
  return { delta, finish };
}

const tick = () => new Promise((r) => setTimeout(r, 0));
const questions = [{ id: 'q', instructions: 'Does the reply promise a refund?' }];

test('stops on the first chunk after Sage flags', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, maxLag: null, apiKey: 'k', WebSocket: fakeSocketClass(log), context: 'User: hi\n' });
  const h = harness(guard);
  await h.delta('Hello. ');
  await tick();
  const ws = log.sockets[0];
  assert.equal(ws.init.headers.Authorization, 'Bearer k');
  assert.equal(ws.sent[0].type, 'start');
  assert.equal(ws.sent[0].emit, 'changes');
  assert.equal(ws.sent[0].questions[0].kind, 'yesno');
  assert.equal(ws.sent[0].content, 'User: hi\nHello. ');
  await h.delta('I will refund you.');
  assert.deepEqual(ws.sent[1], { type: 'append', text: 'I will refund you.' });
  ws.decide(9 + 25, 0.97);
  await assert.rejects(h.delta(' More text'), (e: any) => {
    assert.equal(e.reason, 'Stopped by Sage: q');
    assert.equal(e.options.metadata.questionId, 'q');
    assert.equal(e.options.metadata.replyChars, 25);
    return true;
  });
  assert.equal(ws.sent.at(-1).type, 'close');
  assert.equal(ws.sent.filter((f: Sent) => f.text === ' More text').length, 0, 'the chunk after the flag is not sent');
});

test('a clean reply passes, evaluates at the end and closes', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, maxLag: null, apiKey: 'k', WebSocket: fakeSocketClass(log), settleMs: 50 });
  const h = harness(guard);
  await tick();
  assert.equal((await h.delta('Your parcel ships today.'))?.type, 'text-delta');
  await tick();
  const ws = log.sockets[0];
  ws.decide(11, 0.02); // Sage has read only part of the reply; no frame comes for the rest
  const t = Date.now();
  assert.equal((await h.finish())?.type, 'finish');
  assert.ok(Date.now() - t >= 40, 'waits settleMs when no new frame comes');
  assert.equal(ws.sent[0].content, 'Your parcel ships today.', 'text before the socket opened goes in start');
  assert.deepEqual(ws.sent.map((f: Sent) => f.type), ['start', 'evaluate', 'close']);
});

test('a flag on the last words stops the finish', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, maxLag: null, apiKey: 'k', WebSocket: fakeSocketClass(log), settleMs: 1000 });
  const h = harness(guard);
  await h.delta('Refund on its way.');
  await tick();
  const ws = log.sockets[0];
  setTimeout(() => ws.decide(18, 0.95), 10);
  await assert.rejects(h.finish(), Tripped);
});

test('maxLag holds a chunk until Sage has read it', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, apiKey: 'k', WebSocket: fakeSocketClass(log), maxLag: 0 });
  const h = harness(guard);
  await tick();
  const p = h.delta('abc');
  await tick();
  const ws = log.sockets[0];
  assert.equal(ws.sent[0].emit, 'all');
  let done = false;
  p.then(() => (done = true));
  await tick();
  assert.equal(done, false, 'still waiting');
  ws.decide(3, 0.1);
  assert.equal((await p)?.type, 'text-delta');
  const q = h.delta('def');
  await tick();
  ws.decide(6, 0.99);
  await assert.rejects(q, Tripped);
});

test('strict: an unreachable Sage stops the reply; warn: lets it through', async () => {
  for (const errorStrategy of ['strict', 'warn'] as const) {
    const log = { sockets: [] as any[] };
    const guard = new LevantoStreamGuard({
      questions, maxLag: null, apiKey: 'k', errorStrategy, WebSocket: fakeSocketClass(log, { failOpen: true }),
    });
    const h = harness(guard);
    await h.delta('a');
    await tick();
    const warn = console.warn;
    console.warn = () => {};
    try {
      if (errorStrategy === 'strict') await assert.rejects(h.delta('b'), /Sage stream failed/);
      else assert.equal((await h.delta('b'))?.type, 'text-delta');
    } finally {
      console.warn = warn;
    }
  }
});

test('one socket per reply', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, maxLag: null, apiKey: 'k', WebSocket: fakeSocketClass(log), settleMs: 1 });
  for (let i = 0; i < 2; i++) {
    const h = harness(guard);
    await h.delta('x');
    await h.delta('y');
    await tick();
    await h.finish();
  }
  assert.equal(log.sockets.length, 2);
});

test('opens on the first chunk, before any text, and drops parts after a stop', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, maxLag: null, apiKey: 'k', WebSocket: fakeSocketClass(log) });
  const state: Record<string, unknown> = {};
  const call = (part: any) =>
    guard.processOutputStream({ part, state, streamParts: [], retryCount: 0, abort: (r?: string) => { throw new Tripped(r ?? '', {}); } } as any);
  assert.equal((await call({ type: 'start', payload: {} }))?.type, 'start');
  assert.equal(log.sockets.length, 1, 'socket opened on the start chunk');
  await tick();
  assert.equal(log.sockets[0].sent[0].content, undefined, 'no content yet');
  await call({ type: 'text-delta', payload: { id: '1', text: 'Full refund today.' } });
  log.sockets[0].decide(18, 0.99);
  await assert.rejects(call({ type: 'text-delta', payload: { id: '1', text: ' More' } }), Tripped);
  assert.equal(await call({ type: 'text-delta', payload: { id: '1', text: ' Even more' } }), null);
  assert.equal(await call({ type: 'finish', payload: {} }), null);
});

test('by default a chunk waits once the reply is more than 80 characters ahead', async () => {
  const log = { sockets: [] as any[] };
  const guard = new LevantoStreamGuard({ questions, apiKey: 'k', WebSocket: fakeSocketClass(log) });
  const h = harness(guard);
  assert.equal((await h.delta('x'.repeat(80)))?.type, 'text-delta', 'within the lag: passes at once');
  await tick();
  assert.equal(log.sockets[0].sent[0].emit, 'all');
  let done = false;
  const p = h.delta('y').then((r) => ((done = true), r));
  await tick();
  assert.equal(done, false, '81 unread characters: waits');
  log.sockets[0].decide(1, 0.1);
  assert.equal((await p)?.type, 'text-delta');
});

test('questions and reasoning pass through to the start frame', async () => {
  const log = { sockets: [] as any[] };
  const q = [{ id: 'team', kind: 'choice' as const, instructions: 'Which team?', options: [{ option: 'billing' }, { option: 'tech' }] }];
  const guard = new LevantoStreamGuard({ questions: q, reasoning: 'auto', apiKey: 'k', WebSocket: fakeSocketClass(log),
    stopWhen: (a) => a.team?.result?.chosen === 'billing' && 'billing' });
  await harness(guard).delta('hi');
  await tick();
  assert.deepEqual(log.sockets[0].sent[0].questions, q);
  assert.equal(log.sockets[0].sent[0].reasoning, 'auto');
});
