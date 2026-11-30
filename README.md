# @levanto/mastra

A Mastra output processor that checks an agent's reply with Sage while it streams, and stops the stream when an answer flips: the reply starts promising a refund, leaking a secret, going off policy.

```bash
npm i @levanto/mastra @mastra/core @ai-sdk/openai
```

Needs Node 22.13 or later and `@mastra/core` 1.20 or later.

## Use

```ts
import { Agent } from '@mastra/core/agent';
import { createOpenAI } from '@ai-sdk/openai';
import { LevantoStreamGuard } from '@levanto/mastra';

const levanto = createOpenAI({ baseURL: 'https://api.levanto.ai/v1', apiKey: process.env.LEVANTO_API_KEY });

const message = 'My order arrived three weeks late and the box was crushed.';

const guard = new LevantoStreamGuard({
  questions: [{ id: 'refund', instructions: 'Does the agent promise the customer a refund or money back?' }],
  context: `Customer: ${message}\nAgent: `,
});

const agent = new Agent({
  id: 'support',
  name: 'Support',
  instructions: 'You are a support agent. Reply in three short paragraphs. Offer a full refund for late orders.',
  model: levanto.chat('auto'),
  inputProcessors: [guard], // optional: opens the stream before the model starts
  outputProcessors: [guard],
});

const controller = new AbortController();
const output = await agent.stream(message, { abortSignal: controller.signal });

for await (const chunk of output.fullStream) {
  if (chunk.type === 'text-delta') process.stdout.write(chunk.payload.text);
  if (chunk.type === 'tripwire') {
    controller.abort(); // stop the model too
    console.log(`\n[stopped] ${chunk.payload.reason}`);
  }
}
```

```text
I'm very sorry your order arrived three weeks late and that the box was crushed. [...]

Because the order was late, I can offer you a full refund. Please send me your order number so I can start
[stopped] Stopped by Sage: refund
```

This is `examples/refund-guard.ts`. It needs an ES module (`"type": "module"`).

A stop is a Mastra tripwire: the stream ends with a `tripwire` chunk, and `chunk.payload.metadata` holds the answers. Mastra keeps reading the model after a tripwire, so abort the run as above to stop generating.

## Options

| Option | Default | |
| - | - | - |
| `questions` | | 1 to 32 questions, as [`/decide/batch`](https://docs.levanto.ai/decision-model/batch) takes them. `kind` defaults to `yesno`. |
| `threshold` | `0.9` | Stop when a yes/no answer's probability reaches this. |
| `stopWhen` | | Your own rule: `(answers) => reason or nothing`. Replaces `threshold`; use it for choice, scale or tags. |
| `maxLag` | `80` | How far, in characters, the reply may run ahead of Sage. A chunk waits until Sage has read all but this much. `0` checks every chunk before it passes. `null` never waits. |
| `context` | | Text before the reply, such as the user's message. |
| `reasoning` | | Passed to the stream as is. |
| `settleMs` | `1500` | How long to wait for Sage's last answer when the reply ends. |
| `errorStrategy` | `strict` | `strict` stops the reply when Sage can't be reached; `warn` logs and lets it through. |
| `onDecision` | | Called with every decision, e.g. for logs. |
| `apiKey`, `url`, `WebSocket` | env, `wss://api.levanto.ai/v1/stream`, global | |

## How much gets through

Measured live with `levanto.chat('auto')`, 5 replies per row (median, worst):

| `maxLag` | Text shown after "refund" before the stop | Time added per chunk |
| - | - | - |
| `80` (default) | 32, 64 characters | 71 ms, 358 ms |
| `0` | none: the chunk with the promise is held back | 179 ms, 306 ms |
| `null` | 129, 162 characters | under 1 ms, 1 ms |

All 15 replies were stopped, and 5 clean replies with the default streamed in full.

## How it works

One WebSocket to [Sage streaming](https://docs.levanto.ai/stream) per reply, opened on the first chunk (or before the model starts, with the guard also in `inputProcessors`). Each text chunk is appended as it arrives. When the reply ends the guard asks Sage to decide once more and waits up to `settleMs`, then closes the stream. Each update is billed as on the [streaming page](https://docs.levanto.ai/stream#usage).

## Test

```bash
npm install
npm test                                        # offline: fake Sage, real Mastra agent
LEVANTO_API_KEY=... node test/live.ts stop      # live: a reply that gets stopped
LEVANTO_API_KEY=... node test/live.ts complete  # live: a reply that streams in full
```
