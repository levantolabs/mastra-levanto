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
