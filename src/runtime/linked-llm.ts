import { randomUUID } from 'node:crypto';
import type { N8nItem } from './n8n-helper';

export type ModelTransport = 'chat-completions' | 'ollama';

interface Model {
  id: string;
  transport: ModelTransport;
  model: string;
  options: Record<string, unknown>;
}

interface ConnectedModel extends Model {
  endpoint: URL;
  apiKey?: string;
}

interface ChainOptions {
  primary: Model;
  fallback?: Model;
  batchSize: number;
  delay: number;
}

interface ChatMessage {
  role: 'system' | 'user' | 'assistant';
  content: string;
}

function readConnections(): Record<string, unknown> {
  try {
    const value: unknown = JSON.parse(process.env.N8N_LANGUAGE_MODEL_CONNECTIONS ?? '{}');
    if (value && typeof value === 'object' && !Array.isArray(value)) return value as Record<string, unknown>;
  } catch {}
  throw new Error('Language model connections must be a JSON object');
}

function connect(model: Model, settings: Record<string, unknown>): ConnectedModel {
  const config = Object.hasOwn(settings, model.id) ? settings[model.id] : undefined;
  if (!config || typeof config !== 'object' || !('baseUrl' in config) || typeof config.baseUrl !== 'string') {
    throw new Error('Missing language model connection configuration');
  }
  let endpoint: URL;
  try {
    endpoint = new URL(config.baseUrl);
  } catch {
    throw new Error('Invalid language model connection URL');
  }
  if (!['http:', 'https:'].includes(endpoint.protocol) || endpoint.username || endpoint.password || endpoint.search || endpoint.hash) {
    throw new Error('Invalid language model connection URL');
  }
  const route = model.transport === 'ollama' ? '/api/chat' : '/chat/completions';
  endpoint.pathname = endpoint.pathname.replace(/\/+$/, '') + route;
  let apiKey: string | undefined;
  if ('apiKeyEnv' in config) {
    if (typeof config.apiKeyEnv !== 'string' || !config.apiKeyEnv || !process.env[config.apiKeyEnv]) {
      throw new Error('Missing environment variable for a language model connection');
    }
    apiKey = process.env[config.apiKeyEnv];
  }
  if (!model.model || Object.values(model.options).some(value => typeof value !== 'number' || !Number.isFinite(value))) {
    throw new Error('Invalid language model parameters');
  }
  return { ...model, endpoint, apiKey };
}

interface Completion {
  message?: { content?: unknown };
  choices?: Array<{ message?: { content?: unknown }; finish_reason?: unknown }>;
  usage?: { prompt_tokens?: unknown; completion_tokens?: unknown; completion_tokens_details?: { reasoning_tokens?: unknown } };
  done_reason?: unknown;
  prompt_eval_count?: unknown;
  eval_count?: unknown;
}

function count(value: unknown): number | undefined {
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

const finishReasons = new Set(['stop', 'length', 'load', 'unload', 'tool_calls', 'content_filter', 'function_call']);

// A stalled provider never fails by itself, so the fallback would never run. Each attempt gets its own deadline.
// Without a valid positive value the request stays unbounded, as before; larger values would overflow timers.
function modelDeadline(): AbortSignal | undefined {
  const value = process.env.N8N_TO_FASTIFY_MODEL_DEADLINE_MS ?? '';
  if (!/^[1-9][0-9]*$/.test(value) || Number(value) > 2_147_483_647) return undefined;
  return AbortSignal.timeout(Number(value));
}

async function requestModel(
  connection: ConnectedModel, messages: ChatMessage[], group: string | undefined, slot: 'primary' | 'fallback',
): Promise<string> {
  const { endpoint, model, options, transport, apiKey } = connection;
  const ollama = transport === 'ollama';
  const body = ollama ? { model, messages, options, stream: false } : { model, messages, ...options };
  const started = performance.now();
  let httpStatus: number | undefined;
  let result: Completion | null = null;
  let completed = false;
  try {
    const signal = modelDeadline();
    const response = await fetch(endpoint, {
      method: 'POST',
      redirect: 'error',
      headers: { 'content-type': 'application/json', ...(apiKey ? { authorization: `Bearer ${apiKey}` } : {}) },
      body: JSON.stringify(body),
      ...(signal ? { signal } : {}),
    });
    httpStatus = response.status;
    if (!response.ok) {
      await response.body?.cancel().catch(() => {});
      throw new Error('Model HTTP failure');
    }
    result = await response.json() as Completion | null;
    const content = ollama ? result?.message?.content : result?.choices?.[0]?.message?.content;
    if (typeof content === 'string') {
      completed = true;
      return content.trim();
    }
  } catch {
    // The error exposed to workflows deliberately omits endpoint and payload details.
  } finally {
    if (group) {
      const reason = ollama ? result?.done_reason : result?.choices?.[0]?.finish_reason;
      try {
        console.info(JSON.stringify({
          type: 'workflow.model.attempt', schemaVersion: 1, group, slot, transport, httpStatus,
          completed, durationMs: Math.round(performance.now() - started),
          finishReason: typeof reason === 'string' && finishReasons.has(reason) ? reason : undefined,
          inputTokens: count(ollama ? result?.prompt_eval_count : result?.usage?.prompt_tokens),
          outputTokens: count(ollama ? result?.eval_count : result?.usage?.completion_tokens),
          reasoningTokens: count(result?.usage?.completion_tokens_details?.reasoning_tokens),
        }));
      } catch {
        // Observability must not affect the model result or trigger a fallback.
      }
    }
  }
  throw new Error('Language model request failed');
}

export async function runLinkedLlmChain(
  items: N8nItem[],
  messagesFor: (item: N8nItem) => ChatMessage[],
  optionsFor: (first: N8nItem) => ChainOptions,
): Promise<N8nItem[]> {
  if (!items.length) return [];
  const { primary, fallback, batchSize, delay } = optionsFor(items[0]);
  if (!Number.isSafeInteger(batchSize) || batchSize < 1 || !Number.isSafeInteger(delay) || delay < 0) {
    throw new Error('Invalid language model batch settings');
  }
  const settings = readConnections();
  const first = connect(primary, settings);
  const second = fallback && connect(fallback, settings);
  const output: N8nItem[] = [];
  for (let offset = 0; offset < items.length; offset += batchSize) {
    const responses = await Promise.allSettled(items.slice(offset, offset + batchSize).map(async item => {
      const messages = messagesFor(item);
      const group = process.env.N8N_TO_FASTIFY_TRACE === '1' ? randomUUID() : undefined;
      try {
        return await requestModel(first, messages, group, 'primary');
      } catch (error) {
        if (!second) throw error;
        return requestModel(second, messages, group, 'fallback');
      }
    }));
    for (const [index, response] of responses.entries()) {
      if (response.status === 'rejected') throw response.reason;
      output.push({ json: { text: response.value }, pairedItem: { item: offset + index } });
    }
    if (batchSize > 1 && delay > 0 && offset + batchSize < items.length) {
      await new Promise(resolve => setTimeout(resolve, delay));
    }
  }
  return output;
}
