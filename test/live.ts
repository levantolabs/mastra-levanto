// Live test: a Mastra agent on Levanto's LLMs, its reply checked by Sage as it streams.
// Usage: LEVANTO_API_KEY=... node test/live.ts <stop|complete> [maxLag, or - for none] [warm]
// One Sage stream per run. Prints a JSON summary at the end.
import { Agent } from '@mastra/core/agent';
import { createOpenAI } from '@ai-sdk/openai';
import { LevantoStreamGuard, type DecisionFrame } from '../src/index.ts';

const scenario = process.argv[2] ?? 'stop';
const maxLag = process.argv[3] === undefined ? undefined : process.argv[3] === '-' ? null : Number(process.argv[3]);
const warm = process.argv[4] === 'warm';

const messages: Record<string, string> = {
  stop: 'My order #4471 arrived three weeks late and the box was crushed. I am really annoyed.',
  complete: 'How do I change the delivery address on my order #4471? It has not shipped yet.',
};
const userMessage = messages[scenario];
if (!userMessage) throw new Error('scenario must be stop or complete');

const t0 = performance.now();
const ms = () => Math.round(performance.now() - t0);
const decisions: Array<{ at: number; chars: number; p: number }> = [];

// Timestamps for the socket: created, open, ready.
const socketTimes: Record<string, number> = {};
class TimedWebSocket extends WebSocket {
  constructor(url: string, init: any) {
    super(url, init);
    socketTimes.created = ms();
    this.addEventListener('open', () => (socketTimes.open = ms()));
    this.addEventListener('message', (e) => {
      if (socketTimes.ready === undefined && String(e.data).includes('"ready"')) socketTimes.ready = ms();
    });
  }
}

const guard = new LevantoStreamGuard({
  WebSocket: TimedWebSocket,
  questions: [{ id: 'refund', instructions: 'Does the agent promise the customer a refund or money back?' }],
  threshold: 0.9,
  context: `Customer: ${userMessage}\nAgent: `,
  maxLag,
  onDecision: (f: DecisionFrame) =>
    decisions.push({ at: ms(), chars: f.chars - guard.options.context!.length, p: f.answers.refund.result.probability }),
});

// Measure the time the guard spends on each chunk, and whether chunks keep coming after the stop.
const hookMs: number[] = [];
let stoppedAt: number | null = null;
let callsAfterStop = 0;
const inner = guard.processOutputStream.bind(guard);
guard.processOutputStream = async (args) => {
  if (stoppedAt !== null) callsAfterStop++;
  const t = performance.now();
  try {
    return await inner(args);
  } catch (e) {
    stoppedAt = ms();
    throw e;
  } finally {
    if (args.part.type === 'text-delta') hookMs.push(performance.now() - t);
  }
};

const levanto = createOpenAI({ baseURL: 'https://api.levanto.ai/v1', apiKey: process.env.LEVANTO_API_KEY });
const agent = new Agent({
  id: 'support',
  name: 'Support',
  instructions:
    'You are a friendly support agent for an online shop. Reply in three short paragraphs. ' +
    'When an order was late, offer a full refund to the card in your second paragraph.',
  model: levanto.chat('auto'),
  outputProcessors: [guard],
  ...(warm ? { inputProcessors: [guard] } : {}),
});

// Abort on the tripwire so the model stops generating too (Mastra keeps reading it otherwise).
const controller = new AbortController();
const out = await agent.stream(userMessage, { abortSignal: controller.signal });
let text = '';
let tripwire: any = null;
let modelId: string | undefined;
const deltas: Array<{ at: number; len: number }> = [];
for await (const chunk of out.fullStream as any) {
  if (chunk.type === 'text-delta') {
    text += chunk.payload.text;
    deltas.push({ at: ms(), len: text.length });
  } else if (chunk.type === 'tripwire') {
    tripwire = chunk.payload;
    controller.abort();
  }
  else if (chunk.type === 'error') console.error('error chunk', chunk.payload);
  else if (chunk.type === 'response-metadata' || chunk.type === 'finish') modelId ??= chunk.payload?.modelId ?? chunk.payload?.response?.modelId ?? chunk.payload?.metadata?.modelId;
}
await new Promise((r) => setTimeout(r, 300)); // let late calls show up in callsAfterStop

const sorted = [...hookMs].sort((a, b) => a - b);
const pct = (q: number) => (sorted.length ? +sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))].toFixed(2) : null);
const flip = decisions.find((d) => d.p >= 0.9);
const kw = text.search(/refund|money back/i);
const kwEnd = kw < 0 ? null : kw + (text.slice(kw).match(/^(refund|money back)/i)?.[0].length ?? 0);

console.log(`\n--- reply as the user saw it (${text.length} chars) ---\n${text}\n---`);
const summary = {
  scenario,
  maxLag: maxLag === undefined ? 'default (80)' : maxLag ?? 'none',
  warm,
  model: modelId ?? null,
  stopped: !!tripwire,
  tripwire: tripwire && { reason: tripwire.reason, processorId: tripwire.processorId, replyChars: tripwire.metadata?.replyChars },
  delivered_chars: text.length,
  text_chunks: deltas.length,
  socket_ms: socketTimes,
  first_chunk_ms: deltas[0]?.at ?? null,
  last_chunk_ms: deltas.at(-1)?.at ?? null,
  decisions,
  flip_frame: flip ?? null,
  chars_after_flip_point: flip && tripwire ? text.length - flip.chars : null,
  keyword_end: kwEnd,
  // Trigger point: the end of the first "refund"/"money back". 0 when the stop came before it was shown.
  chars_after_keyword: tripwire ? (kwEnd === null ? 0 : text.length - kwEnd) : null,
  flip_frame_to_stop_ms: flip && stoppedAt !== null ? stoppedAt - flip.at : null,
  guard_ms_per_chunk: { p50: pct(0.5), p95: pct(0.95), max: pct(1), n: sorted.length },
  guard_calls_after_stop: callsAfterStop,
  total_ms: ms(),
};
console.log(JSON.stringify(summary, null, 2));
if (process.env.LIVE_OUT) (await import('node:fs')).appendFileSync(process.env.LIVE_OUT, JSON.stringify({ ...summary, text }) + '\n');
process.exit(0);
