/**
 * Thin client for Sarvam's chat completions.
 *
 * sarvam-105b is a reasoning model: it spends its budget in `reasoning_content`
 * and only then fills `content`, so a short max_tokens returns an empty answer.
 * sarvam-105b-conversations replies directly and is the default here.
 *
 * sarvam-105b-conversations holds 32,000 tokens including the answer, and the
 * API rejects the whole request rather than truncating, so callers must budget
 * the passages they send. See MAX_CONTEXT_CHARS in lib/ai-context.
 */
const ENDPOINT = "https://api.sarvam.ai/v1/chat/completions";

export const CHAT_MODELS = {
  fast: "sarvam-105b-conversations",
  reasoning: "sarvam-105b",
} as const;

export type ChatModelId = (typeof CHAT_MODELS)[keyof typeof CHAT_MODELS];

export type ChatTurn = { role: "system" | "user" | "assistant"; content: string };

export class SarvamChatError extends Error {
  constructor(message: string, readonly status: number, readonly body: unknown) {
    super(message);
  }
}

const WINDOW_TOKENS = 32_000;
/** Scripture on this corpus runs about 2.4 characters per token (see lib/ai-context). */
const CHARS_PER_TOKEN = 2.4;

/**
 * The reasoning model thinks before it answers, and a fixed 4,000 tokens was
 * often all spent thinking, leaving no answer at all. It gets whatever the
 * window has left after the prompt, up to 16,000.
 */
function reasoningBudget(messages: ChatTurn[]) {
  const promptTokens = Math.ceil(messages.reduce((n, m) => n + m.content.length, 0) / CHARS_PER_TOKEN) + 500;
  return Math.max(4000, Math.min(16_000, WINDOW_TOKENS - promptTokens - 1000));
}

type ChatOpts = {
  messages: ChatTurn[];
  model?: ChatModelId;
  maxTokens?: number;
  temperature?: number;
};

/**
 * If the reasoning model still runs out of room before writing anything, the
 * question is asked again of the direct model, so the reader gets an answer
 * instead of an error.
 */
export async function chat(opts: ChatOpts) {
  try {
    return await chatOnce(opts);
  } catch (e) {
    if (e instanceof SarvamChatError && e.status === 502 && (opts.model ?? CHAT_MODELS.fast) === CHAT_MODELS.reasoning) {
      console.warn("sarvam reasoning model gave no answer; retrying with", CHAT_MODELS.fast);
      return chatOnce({ ...opts, model: CHAT_MODELS.fast, maxTokens: undefined });
    }
    throw e;
  }
}

/**
 * Sarvam answers 429 when too many requests arrive at once (a vishay with ten
 * kosh entries sends ten). Instead of failing the entry, wait and ask again:
 * 1.5 s, then 3.5 s, then 8 s, or as long as the reply's Retry-After says (up to 8 s),
 * so that with the callers' own retries a vishay stays inside the server's
 * time limit.
 */
const RATE_LIMIT_WAITS_MS = [1500, 3500, 8000];

async function chatOnce(opts: ChatOpts) {
  for (let attempt = 0; ; attempt += 1) {
    try {
      return await chatRequest(opts);
    } catch (e) {
      if (!(e instanceof SarvamChatError) || e.status !== 429 || attempt >= RATE_LIMIT_WAITS_MS.length) throw e;
      const asked = Number((e.body as { retryAfter?: number })?.retryAfter);
      const wait = Number.isFinite(asked) && asked > 0 ? Math.min(8_000, asked * 1000) : RATE_LIMIT_WAITS_MS[attempt];
      await new Promise((resolve) => setTimeout(resolve, wait + Math.random() * 400));
    }
  }
}

async function chatRequest(opts: ChatOpts) {
  const key = process.env.SARVAM_API_KEY;
  if (!key) throw new Error("Missing SARVAM_API_KEY");

  const model = opts.model ?? CHAT_MODELS.fast;
  const maxTokens = opts.maxTokens ?? (model === CHAT_MODELS.reasoning ? reasoningBudget(opts.messages) : 2000);

  const res = await fetch(ENDPOINT, {
    method: "POST",
    headers: { "api-subscription-key": key, "Content-Type": "application/json" },
    body: JSON.stringify({
      model,
      messages: opts.messages,
      max_tokens: maxTokens,
      temperature: opts.temperature ?? 0.2,
    }),
  });

  const text = await res.text();
  let body: unknown;
  try { body = JSON.parse(text); } catch { body = text; }
  if (!res.ok) {
    const msg = (body as { error?: { message?: string } })?.error?.message ?? `The anuvaad service failed (${res.status})`;
    const retryAfter = Number(res.headers.get("retry-after"));
    throw new SarvamChatError(msg, res.status, Number.isFinite(retryAfter) && retryAfter > 0 ? { retryAfter, body } : body);
  }

  const choice = (body as { choices?: Array<{ finish_reason?: string; message?: { content?: string | null } }> })?.choices?.[0];
  const content = choice?.message?.content ?? "";
  const usage = (body as { usage?: { total_tokens?: number } })?.usage ?? {};

  if (!content) {
    throw new SarvamChatError(
      choice?.finish_reason === "length"
        ? "The answer ran out of room. Please ask again."
        : "An empty answer came back. Please try again.",
      502,
      body
    );
  }

  return { content, model, usage, finishReason: choice?.finish_reason ?? "stop" };
}

export type StreamHandlers = {
  /** The model's chain of thought, as it arrives (reasoning model only). */
  onThinking?: (delta: string) => void;
  /** The answer, as it arrives. */
  onAnswer?: (delta: string) => void;
  /** The reasoning model gave nothing, and the direct model is being asked instead. */
  onRestart?: () => void;
};

/**
 * chat(), streamed: the same budget and the same fallback to the direct model,
 * with each piece of thinking and answer handed on as it arrives.
 */
export async function chatStream(opts: ChatOpts & StreamHandlers) {
  try {
    return await chatStreamOnce(opts);
  } catch (e) {
    if (e instanceof SarvamChatError && e.status === 502 && (opts.model ?? CHAT_MODELS.fast) === CHAT_MODELS.reasoning) {
      console.warn("sarvam reasoning model gave no answer; retrying with", CHAT_MODELS.fast);
      opts.onRestart?.();
      return chatStreamOnce({ ...opts, model: CHAT_MODELS.fast, maxTokens: undefined });
    }
    throw e;
  }
}

type StreamChunk = {
  choices?: Array<{ finish_reason?: string | null; delta?: { content?: string | null; reasoning_content?: string | null } }>;
  usage?: Record<string, unknown> | null;
};

async function chatStreamOnce(opts: ChatOpts & StreamHandlers) {
  const key = process.env.SARVAM_API_KEY;
  if (!key) throw new Error("Missing SARVAM_API_KEY");

  const model = opts.model ?? CHAT_MODELS.fast;
  const maxTokens = opts.maxTokens ?? (model === CHAT_MODELS.reasoning ? reasoningBudget(opts.messages) : 2000);

  const res = await fetch(ENDPOINT, {
    method: "POST",
    headers: { "api-subscription-key": key, "Content-Type": "application/json" },
    body: JSON.stringify({
      model,
      messages: opts.messages,
      max_tokens: maxTokens,
      temperature: opts.temperature ?? 0.2,
      stream: true,
    }),
  });

  if (!res.ok || !res.body) {
    const text = await res.text().catch(() => "");
    let body: unknown;
    try { body = JSON.parse(text); } catch { body = text; }
    const msg = (body as { error?: { message?: string } })?.error?.message ?? `The anuvaad service failed (${res.status})`;
    throw new SarvamChatError(msg, res.status || 502, body);
  }

  let content = "";
  let thinking = "";
  let finishReason = "stop";
  let usage: Record<string, unknown> = {};
  const decoder = new TextDecoder();
  const reader = res.body.getReader();
  let buffer = "";

  const take = (line: string) => {
    const data = line.startsWith("data:") ? line.slice(5).trim() : "";
    if (!data || data === "[DONE]") return;
    let chunk: StreamChunk;
    try { chunk = JSON.parse(data) as StreamChunk; } catch { return; }
    if (chunk.usage) usage = chunk.usage;
    const choice = chunk.choices?.[0];
    if (!choice) return;
    if (choice.finish_reason) finishReason = choice.finish_reason;
    const r = choice.delta?.reasoning_content;
    if (r) { thinking += r; opts.onThinking?.(r); }
    const c = choice.delta?.content;
    if (c) { content += c; opts.onAnswer?.(c); }
  };

  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    buffer += decoder.decode(value, { stream: true });
    let nl: number;
    while ((nl = buffer.indexOf("\n")) >= 0) {
      take(buffer.slice(0, nl).trim());
      buffer = buffer.slice(nl + 1);
    }
  }
  take(buffer.trim());

  if (!content.trim()) {
    throw new SarvamChatError(
      finishReason === "length"
        ? "The answer ran out of room. Please ask again."
        : "An empty answer came back. Please try again.",
      502,
      { finishReason, usage }
    );
  }

  return { content, thinking, model, usage, finishReason };
}
