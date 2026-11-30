import type { Processor, ProcessOutputStreamArgs } from '@mastra/core/processors';
import type { ChunkType } from '@mastra/core/stream';

/** A question as `/decide/batch` takes it. `kind` defaults to `yesno`. */
export type StreamQuestion = {
  id: string;
  instructions: string;
  kind?: 'yesno' | 'choice' | 'scale' | 'tags' | 'sort';
  [field: string]: unknown;
};

/** One answer in a decision frame: `result` is what `/decide/batch` returns for that question. */
export type StreamAnswer = { id: string; kind: string; result: any; error?: string };

/** A `decision` frame from `wss://api.levanto.ai/v1/stream`. */
export type DecisionFrame = {
  type: 'decision';
  seq: number | null;
  chars: number;
  answers: Record<string, StreamAnswer>;
  changed: string[];
  usage?: Record<string, number>;
};

/** Why the guard stopped the reply. Sent as the tripwire's `metadata`. */
export type StopInfo = {
  /** The question that triggered the stop (or `custom` for `stopWhen`). */
  questionId: string;
  /** The answers when the stop was decided. */
  answers: Record<string, StreamAnswer>;
  /** Reply characters the deciding answer had read. */
  replyChars: number;
};

export type LevantoStreamGuardOptions = {
  /** 1 to 32 questions about the reply. */
  questions: StreamQuestion[];
  /** Stop when a yes/no answer's probability of "yes" reaches this. Default 0.9. */
  threshold?: number;
  /** Your own stop rule. Return a reason to stop, or nothing to go on. Replaces `threshold`. */
  stopWhen?: (answers: Record<string, StreamAnswer>) => string | false | null | undefined | void;
  /**
   * How far the reply may run ahead of Sage, in characters. Default 80.
   * A chunk waits until Sage has read all but this many characters, so at most about that
   * much text passes the point that triggers a stop. 0 checks every chunk before it passes.
   * `null`: chunks never wait and the stop lands on the first chunk after Sage flags; a fast
   * model can finish its whole reply first.
   */
  maxLag?: number | null;
  /** Passed through to the stream's `start` frame. */
  reasoning?: 'off' | 'auto' | 'on';
  /** Text placed before the reply, e.g. the user's message. */
  context?: string;
  /** Milliseconds to wait for Sage's last answer when the reply ends. Default 1500. */
  settleMs?: number;
  /** Called with every decision frame, e.g. for logs. */
  onDecision?: (frame: DecisionFrame) => void;
  /** `strict` (default) stops the reply when Sage can't be reached; `warn` logs and lets it through. */
  errorStrategy?: 'strict' | 'warn';
  /** Default: `process.env.LEVANTO_API_KEY`. */
  apiKey?: string;
  /** Default: `wss://api.levanto.ai/v1/stream`. */
  url?: string;
  /** WebSocket class. Default: the global one (Node 22+). Needs a `headers` option, like Node's. */
  WebSocket?: any;
  /** Processor id. Default `levanto-stream-guard`. */
  id?: string;
};

const STATE_KEY = 'levantoStreamGuard';

/** One Sage stream session for one reply. */
class Session {
  readonly opts: LevantoStreamGuardOptions;
  readonly contextChars: number;
  ws: any;
  open = false;
  closed = false;
  failed: string | null = null;
  warned = false;
  halted = false;
  pending = '';
  sentChars: number;
  coveredChars = 0;
  answers: Record<string, StreamAnswer> = {};
  stop: { reason: string; info: StopInfo } | null = null;
  waiters: Array<() => void> = [];

  constructor(opts: LevantoStreamGuardOptions) {
    this.opts = opts;
    this.contextChars = opts.context?.length ?? 0;
    this.sentChars = this.contextChars;
    const WS = opts.WebSocket ?? (globalThis as any).WebSocket;
    const apiKey = opts.apiKey ?? process.env.LEVANTO_API_KEY;
    if (!WS) throw new Error('LevantoStreamGuard: no WebSocket class; pass `WebSocket`');
    if (!apiKey) throw new Error('LevantoStreamGuard: set LEVANTO_API_KEY or pass `apiKey`');
    this.ws = new WS(opts.url ?? 'wss://api.levanto.ai/v1/stream', {
      headers: { Authorization: `Bearer ${apiKey}` },
    });
    this.ws.onopen = () => {
      this.open = true;
      const start: Record<string, unknown> = {
        type: 'start',
        questions: opts.questions.map(({ kind = 'yesno', ...q }) => ({ kind, ...q })),
        emit: opts.maxLag === null ? 'changes' : 'all',
      };
      if (opts.reasoning) start.reasoning = opts.reasoning;
      const content = (opts.context ?? '') + this.pending;
      if (content) start.content = content;
      this.pending = '';
      this.ws.send(JSON.stringify(start));
    };
    this.ws.onmessage = (event: { data: unknown }) => this.onFrame(JSON.parse(String(event.data)));
    this.ws.onerror = () => this.fail('connection error');
    this.ws.onclose = (event: { code: number; reason?: string }) => {
      if (!this.closed && event.code !== 1000) this.fail(`closed ${event.code} ${event.reason ?? ''}`.trim());
      this.closed = true;
      this.wake();
    };
  }

  onFrame(frame: any) {
    if (frame.type === 'error') {
      if (frame.fatal) this.fail(frame.detail ?? frame.code ?? 'stream error');
      return;
    }
    if (frame.type !== 'decision') return; // ready, ping, pong, sig
    this.answers = frame.answers;
    this.coveredChars = Math.max(this.coveredChars, frame.chars);
    this.opts.onDecision?.(frame);
    if (!this.stop) {
      const replyChars = frame.chars - this.contextChars;
      if (this.opts.stopWhen) {
        const reason = this.opts.stopWhen(frame.answers);
        if (reason) this.stop = { reason, info: { questionId: 'custom', answers: frame.answers, replyChars } };
      } else {
        const threshold = this.opts.threshold ?? 0.9;
        for (const [id, a] of Object.entries<StreamAnswer>(frame.answers)) {
          if (a.kind === 'yesno' && typeof a.result?.probability === 'number' && a.result.probability >= threshold) {
            this.stop = { reason: `Stopped by Sage: ${id}`, info: { questionId: id, answers: frame.answers, replyChars } };
            break;
          }
        }
      }
    }
    this.wake();
  }

  fail(why: string) {
    if (!this.failed) this.failed = why;
    this.wake();
  }

  wake() {
    const waiters = this.waiters;
    this.waiters = [];
    for (const w of waiters) w();
  }

  send(frame: object) {
    if (this.open && !this.closed) this.ws.send(JSON.stringify(frame));
  }

  append(text: string) {
    this.sentChars += text.length;
    if (this.open) this.send({ type: 'append', text });
    else this.pending += text;
  }

  /** Resolves once Sage has read `chars`, a stop is decided, the session failed, or the time is up. */
  async waitFor(chars: number, ms: number): Promise<boolean> {
    const deadline = Date.now() + ms;
    while (this.coveredChars < chars && !this.stop && !this.failed && !this.closed) {
      const left = deadline - Date.now();
      if (left <= 0) return false;
      await new Promise<void>((resolve) => {
        const t = setTimeout(resolve, left);
        this.waiters.push(() => {
          clearTimeout(t);
          resolve();
        });
      });
    }
    return this.coveredChars >= chars;
  }

  close() {
    if (this.closed) return;
    this.send({ type: 'close' });
    this.closed = true;
    try {
      this.ws.close(1000);
    } catch {}
    this.wake();
  }
}

/**
 * Mastra output processor: feeds the streamed reply to Sage over one WebSocket per reply and
 * stops the stream (a tripwire) when an answer crosses the line.
 */
export class LevantoStreamGuard implements Processor {
  readonly id: string;
  readonly name = 'Levanto stream guard';
  readonly options: LevantoStreamGuardOptions;

  constructor(options: LevantoStreamGuardOptions) {
    if (!options.questions?.length || options.questions.length > 32) {
      throw new Error('LevantoStreamGuard: pass 1 to 32 questions');
    }
    this.id = options.id ?? 'levanto-stream-guard';
    this.options = options;
  }

  /**
   * Optional warm start: also list the guard in `inputProcessors` and the socket opens before
   * the model is called, instead of on its first chunk. Mastra shares `state` between a
   * processor's input and output methods for one request.
   */
  async processInputStep(args: { state: Record<string, unknown>; abortSignal?: AbortSignal }): Promise<undefined> {
    if (!args.state[STATE_KEY]) this.openSession(args.state, args.abortSignal);
    return undefined;
  }

  private openSession(state: Record<string, unknown>, abortSignal?: AbortSignal) {
    const s = new Session(this.options);
    state[STATE_KEY] = s;
    abortSignal?.addEventListener('abort', () => s.close(), { once: true });
    return s;
  }

  async processOutputStream(args: ProcessOutputStreamArgs): Promise<ChunkType | null | undefined> {
    const { part, state, abort, abortSignal } = args;
    let session = state[STATE_KEY] as Session | undefined;
    if (session?.halted) return null; // already stopped: drop whatever is left
    const ended = part.type === 'finish' || part.type === 'error' || part.type === 'abort';

    // Open the socket on the first chunk of the response (state is shared by all its steps),
    // so it is ready before the first words. Replace one that closed cleanly before any text,
    // e.g. idle during a long tool call.
    if (!ended && (!session || (session.closed && !session.failed && !session.stop && session.sentChars === session.contextChars))) {
      session = this.openSession(state, abortSignal);
    }
    if (!session) return part;

    if (part.type === 'text-delta') {
      if (session.stop) return this.halt(session, abort);
      this.checkFailure(session, abort);
      session.append(part.payload.text);
      const maxLag = this.options.maxLag === undefined ? 80 : this.options.maxLag;
      if (maxLag !== null) {
        const read = await session.waitFor(session.sentChars - maxLag, 10_000);
        if (session.stop) return this.halt(session, abort);
        if (!read && !session.warned) session.fail('no answer within 10 s');
        this.checkFailure(session, abort);
      }
      return part;
    }

    if (ended) {
      const hasText = session.sentChars > session.contextChars;
      if (part.type === 'finish' && hasText && !session.stop && !session.failed) {
        // Have Sage read the end of the reply. With emit "changes" an evaluation that
        // changes nothing sends no frame, so we wait at most settleMs for one.
        session.send({ type: 'evaluate' });
        await session.waitFor(session.sentChars, this.options.settleMs ?? 1500);
      }
      if (session.stop) return this.halt(session, abort);
      session.close();
      if (part.type === 'finish' && hasText) this.checkFailure(session, abort);
    }
    return part;
  }

  private halt(session: Session, abort: ProcessOutputStreamArgs['abort']): never {
    session.halted = true;
    session.close();
    return abort(session.stop!.reason, { metadata: session.stop!.info });
  }

  private checkFailure(session: Session, abort: ProcessOutputStreamArgs['abort']) {
    if (!session.failed) return;
    if ((this.options.errorStrategy ?? 'strict') === 'strict') {
      session.close();
      abort(`Sage stream failed: ${session.failed}`);
    }
    if (!session.warned) {
      session.warned = true;
      console.warn(`[${this.id}] Sage stream failed, reply not checked: ${session.failed}`);
    }
  }
}
