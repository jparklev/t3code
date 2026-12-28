import { parseJsonSafe } from "./inferenceMeter.ts";

const OPENROUTER_MODELS_URL = "https://openrouter.ai/api/v1/models";
const CATALOG_TTL_MS = 30 * 60_000;
const CATALOG_FETCH_TIMEOUT_MS = 3_000;
const DEFAULT_MAX_TOKENS = 8_192;
const MIN_RESERVE_MICRO = 1_000;
const FIXED_IMAGE_TOKENS = 2_000;
const PER_MESSAGE_OVERHEAD_TOKENS = 64;
const PRICE_MARGIN_MULTIPLIER = 1.25;
const CHEAP_MODEL_HINT = /\b(?:deepseek|qwen|glm|llama|mini|flash|nano|haiku|gemma|mistral)\b/i;
const BUILTIN_SEARCH_MODEL_HINT = /(?:^|\/)(?:perplexity\/sonar|openai\/gpt-[^/]*search)/i;

const utf8Encoder = new TextEncoder();

export interface ModelUnitPricing {
  /** USD per 1,000,000 prompt tokens (= microUSD per token). */
  readonly promptUsdPerMillion: number;
  /** USD per 1,000,000 completion tokens (= microUSD per token). */
  readonly completionUsdPerMillion: number;
  /** USD per input image (0 when the model has no per-image surcharge). */
  readonly imageUsd: number;
}

export interface OpenRouterPriceCache {
  readonly getPricing: (modelId: string, signal?: AbortSignal) => Promise<ModelUnitPricing>;
}

/** Splits `provider/model:variant1:variant2` into full normalized ID, base model ID, and variants. */
function parseModelVariants(raw: string): {
  readonly fullModelId: string;
  readonly baseModelId: string;
  readonly variants: ReadonlyArray<string>;
} {
  const trimmed = raw.trim().replace(/^openrouter\//i, "");
  const parts = trimmed.split(":");
  const baseModelId = (parts[0] ?? "").trim().toLowerCase();
  const variants = parts
    .slice(1)
    .map((v) => v.trim().toLowerCase())
    .filter((v) => v.length > 0);
  const fullModelId = variants.length > 0 ? `${baseModelId}:${variants.join(":")}` : baseModelId;
  return { fullModelId, baseModelId, variants };
}

function fallbackPricingForModel(modelId: string): ModelUnitPricing {
  const { baseModelId } = parseModelVariants(modelId);
  const isCheap = CHEAP_MODEL_HINT.test(baseModelId);
  return isCheap
    ? { promptUsdPerMillion: 2, completionUsdPerMillion: 6, imageUsd: 0 }
    : { promptUsdPerMillion: 15, completionUsdPerMillion: 60, imageUsd: 0 };
}

function roundCapUsdPerMillion(value: number): number {
  return Math.max(0.01, Math.ceil(value * 10_000) / 10_000);
}

function roundCapUsd(value: number): number {
  if (value <= 0) return 0;
  return Math.ceil(value * 1_000_000) / 1_000_000;
}

function readMaxPricing(
  pricing: Record<string, unknown> | undefined,
  topLevelOverrides?: unknown,
): ModelUnitPricing | undefined {
  if (!pricing) return undefined;
  let maxPrompt = Number(pricing.prompt);
  let maxCompletion = Number(pricing.completion);
  const imageOutput = pricing.image_output !== undefined ? Number(pricing.image_output) : 0;
  const audioOutput = pricing.audio_output !== undefined ? Number(pricing.audio_output) : 0;
  let maxImage = pricing.image !== undefined ? Number(pricing.image) : 0;
  if (
    !Number.isFinite(maxPrompt) ||
    maxPrompt < 0 ||
    !Number.isFinite(maxCompletion) ||
    maxCompletion < 0
  ) {
    return undefined;
  }
  if (Number.isFinite(imageOutput) && imageOutput > maxCompletion) {
    maxCompletion = imageOutput;
  }
  if (Number.isFinite(audioOutput) && audioOutput > maxCompletion) {
    maxCompletion = audioOutput;
  }
  if (!Number.isFinite(maxImage) || maxImage < 0) maxImage = 0;

  // OpenRouter documents tiered conditional rates inside `pricing.overrides` (with top-level fallback).
  const scanOverrides = (node: unknown) => {
    if (!node || typeof node !== "object") return;
    if (Array.isArray(node)) {
      for (const item of node) scanOverrides(item);
      return;
    }
    const rec = node as Record<string, unknown>;
    const p = Number(rec.prompt);
    const c = Number(rec.completion);
    const io = Number(rec.image_output);
    const ao = Number(rec.audio_output);
    const img = Number(rec.image);
    if (Number.isFinite(p) && p > maxPrompt) maxPrompt = p;
    if (Number.isFinite(c) && c > maxCompletion) maxCompletion = c;
    if (Number.isFinite(io) && io > maxCompletion) maxCompletion = io;
    if (Number.isFinite(ao) && ao > maxCompletion) maxCompletion = ao;
    if (Number.isFinite(img) && img > maxImage) maxImage = img;
    for (const val of Object.values(rec)) {
      if (val && typeof val === "object") scanOverrides(val);
    }
  };
  scanOverrides(pricing.overrides);
  scanOverrides(topLevelOverrides);

  return {
    promptUsdPerMillion: roundCapUsdPerMillion(maxPrompt * 1_000_000 * PRICE_MARGIN_MULTIPLIER),
    completionUsdPerMillion: roundCapUsdPerMillion(
      maxCompletion * 1_000_000 * PRICE_MARGIN_MULTIPLIER,
    ),
    imageUsd: maxImage > 0 ? roundCapUsd(maxImage * PRICE_MARGIN_MULTIPLIER) : 0,
  };
}

export function createOpenRouterPriceCache(
  fetchFn: typeof fetch,
  nowMs: () => number = () => performance.now(),
): OpenRouterPriceCache {
  let cachedAt = 0;
  let catalog: Map<string, ModelUnitPricing> | undefined;
  let inflight: Promise<Map<string, ModelUnitPricing>> | undefined;

  const loadCatalog = async (signal?: AbortSignal): Promise<Map<string, ModelUnitPricing>> => {
    const now = nowMs();
    if (catalog && now - cachedAt < CATALOG_TTL_MS) {
      return catalog;
    }
    if (inflight) return inflight;
    inflight = (async () => {
      const next = new Map<string, ModelUnitPricing>();
      try {
        const timeoutSignal = AbortSignal.timeout(CATALOG_FETCH_TIMEOUT_MS);
        const fetchSignal = signal ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal;
        const res = await fetchFn(OPENROUTER_MODELS_URL, { signal: fetchSignal });
        const contentType = res.headers.get("content-type") ?? "";
        if (res.ok && contentType.toLowerCase().includes("json")) {
          const parsed = parseJsonSafe(await res.text());
          const data = Array.isArray(parsed?.data) ? parsed.data : [];
          for (const item of data) {
            if (typeof item !== "object" || item === null) continue;
            const rec = item as {
              readonly id?: unknown;
              readonly pricing?: Record<string, unknown>;
              readonly overrides?: unknown;
            };
            if (typeof rec.id !== "string") continue;
            const unit = readMaxPricing(rec.pricing, rec.overrides);
            if (!unit) continue;
            // Key by FULL lowercase model ID so `:free` / `:batch` variants NEVER overwrite base model prices,
            // while `:tee` or other paid variants preserve their own higher pricing!
            const { fullModelId } = parseModelVariants(rec.id);
            next.set(fullModelId, unit);
          }
        }
      } catch {
        // Offline or unreachable catalog: fall back safely to per-tier caps.
      }
      if (next.size > 0) {
        catalog = next;
        cachedAt = nowMs();
      }
      return catalog ?? next;
    })();
    try {
      return await inflight;
    } finally {
      inflight = undefined;
    }
  };

  return {
    getPricing: async (modelId: string, signal?: AbortSignal) => {
      const { fullModelId, baseModelId } = parseModelVariants(modelId);
      const map = await loadCatalog(signal);
      return map.get(fullModelId) ?? map.get(baseModelId) ?? fallbackPricingForModel(modelId);
    },
  };
}

function isImagePart(part: Record<string, unknown>): boolean {
  const type = typeof part.type === "string" ? part.type.toLowerCase() : "";
  return (
    type === "image_url" ||
    type === "input_image" ||
    type === "image" ||
    "image_url" in part ||
    "input_image" in part
  );
}

function isUnsupportedPaidMediaPart(part: Record<string, unknown>): boolean {
  const type = typeof part.type === "string" ? part.type.toLowerCase() : "";
  return (
    type === "file" ||
    type === "input_audio" ||
    type === "audio" ||
    type === "video_url" ||
    type === "video" ||
    "file" in part ||
    "video_url" in part
  );
}

function inspectContent(content: unknown): {
  readonly tokens: number;
  readonly imageCount: number;
  readonly hasUnsupportedMedia: boolean;
} {
  if (typeof content === "string") {
    return {
      tokens: utf8Encoder.encode(content).byteLength,
      imageCount: 0,
      hasUnsupportedMedia: false,
    };
  }
  if (!Array.isArray(content)) {
    return {
      tokens: content == null ? 0 : utf8Encoder.encode(JSON.stringify(content)).byteLength,
      imageCount: 0,
      hasUnsupportedMedia: false,
    };
  }
  let tokens = 0;
  let imageCount = 0;
  let hasUnsupportedMedia = false;
  for (const part of content) {
    if (typeof part === "string") {
      tokens += utf8Encoder.encode(part).byteLength;
      continue;
    }
    if (typeof part !== "object" || part === null) continue;
    const rec = part as Record<string, unknown>;
    if (isUnsupportedPaidMediaPart(rec)) {
      hasUnsupportedMedia = true;
      continue;
    }
    if (isImagePart(rec)) {
      tokens += FIXED_IMAGE_TOKENS;
      imageCount += 1;
      continue;
    }
    if (typeof rec.text === "string") {
      tokens += utf8Encoder.encode(rec.text).byteLength;
      continue;
    }
    tokens += utf8Encoder.encode(JSON.stringify(rec)).byteLength;
  }
  return { tokens, imageCount, hasUnsupportedMedia };
}

function inspectChatPayload(parsed: Record<string, unknown>): {
  readonly inputTokens: number;
  readonly imageCount: number;
  readonly hasUnsupportedMedia: boolean;
} {
  let total = 0;
  let imageCount = 0;
  let hasUnsupportedMedia = false;
  if (Array.isArray(parsed.messages)) {
    for (const msg of parsed.messages) {
      total += PER_MESSAGE_OVERHEAD_TOKENS;
      if (typeof msg !== "object" || msg === null) continue;
      const rec = msg as Record<string, unknown>;
      const inspected = inspectContent(rec.content);
      total += inspected.tokens;
      imageCount += inspected.imageCount;
      if (inspected.hasUnsupportedMedia) hasUnsupportedMedia = true;
      if (rec.tool_calls !== undefined) {
        total += utf8Encoder.encode(JSON.stringify(rec.tool_calls)).byteLength;
      }
    }
  }
  if (Array.isArray(parsed.tools)) {
    total += utf8Encoder.encode(JSON.stringify(parsed.tools)).byteLength;
  }
  if (total === 0) {
    total = utf8Encoder.encode(JSON.stringify(parsed)).byteLength;
  }
  return { inputTokens: Math.max(100, total), imageCount, hasUnsupportedMedia };
}

export type BoundedChatBodyResult =
  | {
      readonly ok: true;
      readonly body: string;
      readonly maxTokens: number;
      readonly estimatedMaxMicro: number;
    }
  | { readonly ok: false; readonly error: string };

export async function prepareBoundedChatBody(
  rawBody: string,
  options: {
    readonly attachOpenRouterMaxPrice: boolean;
    readonly priceCache?: OpenRouterPriceCache;
    readonly signal?: AbortSignal;
  },
): Promise<BoundedChatBodyResult> {
  const parsed = parseJsonSafe(rawBody);
  if (!parsed) {
    return { ok: true, body: rawBody, maxTokens: DEFAULT_MAX_TOKENS, estimatedMaxMicro: 500_000 };
  }

  const model = typeof parsed.model === "string" ? parsed.model.trim() : "";
  const fallbackModels = Array.isArray(parsed.models)
    ? parsed.models.filter((entry): entry is string => typeof entry === "string")
    : [];
  const allModels = [model, ...fallbackModels].filter((m) => m.length > 0);
  const inspected = inspectChatPayload(parsed);

  if (options.attachOpenRouterMaxPrice) {
    if (
      allModels.some(
        (entry) =>
          parseModelVariants(entry).variants.includes("online") ||
          BUILTIN_SEARCH_MODEL_HINT.test(parseModelVariants(entry).baseModelId),
      )
    ) {
      return {
        ok: false,
        error:
          "OpenRouter web-search models cannot be price-capped under the monthly allowance. Use built-in search or a standard model.",
      };
    }
    if (Array.isArray(parsed.plugins) && parsed.plugins.length > 0) {
      return {
        ok: false,
        error:
          "OpenRouter paid plugins cannot be price-capped under the monthly allowance. Remove plugins or use built-in tools.",
      };
    }
    if (parsed.web_search_options !== undefined && parsed.web_search_options !== null) {
      return {
        ok: false,
        error:
          "OpenRouter web_search_options cannot be price-capped under the monthly allowance. Use built-in search instead.",
      };
    }
    if (
      (typeof parsed.preset === "string" && parsed.preset.trim().length > 0) ||
      allModels.some(
        (entry) =>
          entry.toLowerCase().includes("@preset/") ||
          /^fusion(?:$|[-:])/i.test(parseModelVariants(entry).baseModelId),
      )
    ) {
      return {
        ok: false,
        error:
          "OpenRouter presets and multi-model fusion pipelines cannot be price-capped under the monthly allowance. Specify a single model directly.",
      };
    }
    if (typeof parsed.n === "number" && parsed.n > 1) {
      return {
        ok: false,
        error:
          "Multi-choice completions (n > 1) cannot be price-capped under the monthly allowance. Send separate bounded requests instead.",
      };
    }
    if (
      Array.isArray(parsed.tools) &&
      parsed.tools.some((tool) => {
        if (typeof tool !== "object" || tool === null) return true;
        const rawType = (tool as { readonly type?: unknown }).type;
        return typeof rawType !== "string" || rawType.trim().toLowerCase() !== "function";
      })
    ) {
      return {
        ok: false,
        error:
          "Only client-side function tools can be price-capped under the monthly allowance. Remove provider server-side tools or use built-in tools instead.",
      };
    }
    if (inspected.hasUnsupportedMedia) {
      return {
        ok: false,
        error:
          "PDF file, audio, and video parts cannot be price-capped under the monthly allowance (OpenRouter may charge separate OCR/media fees). Extract text locally or send images instead.",
      };
    }
  }

  const rawMaxTokens =
    typeof parsed.max_tokens === "number" &&
    Number.isFinite(parsed.max_tokens) &&
    parsed.max_tokens > 0
      ? Math.round(parsed.max_tokens)
      : undefined;
  const rawMaxCompletionTokens =
    typeof parsed.max_completion_tokens === "number" &&
    Number.isFinite(parsed.max_completion_tokens) &&
    parsed.max_completion_tokens > 0
      ? Math.round(parsed.max_completion_tokens)
      : undefined;

  const maxTokens =
    rawMaxTokens !== undefined && rawMaxCompletionTokens !== undefined
      ? Math.max(rawMaxTokens, rawMaxCompletionTokens)
      : (rawMaxTokens ?? rawMaxCompletionTokens ?? DEFAULT_MAX_TOKENS);

  let promptUsdPerMillion = 0;
  let completionUsdPerMillion = 0;
  let imageUsd = 0;
  const modelsToPrice = allModels.length > 0 ? allModels : ["default"];
  for (const candidate of modelsToPrice) {
    const unit = options.priceCache
      ? await options.priceCache.getPricing(candidate, options.signal)
      : fallbackPricingForModel(candidate);
    promptUsdPerMillion = Math.max(promptUsdPerMillion, unit.promptUsdPerMillion);
    completionUsdPerMillion = Math.max(completionUsdPerMillion, unit.completionUsdPerMillion);
    imageUsd = Math.max(imageUsd, unit.imageUsd);
  }

  const rawMicro =
    inspected.inputTokens * promptUsdPerMillion +
    maxTokens * completionUsdPerMillion +
    inspected.imageCount * imageUsd * 1_000_000;

  const { max_completion_tokens: _dropped, ...rest } = parsed;
  let next: Record<string, unknown> = { ...rest, max_tokens: maxTokens };
  if (options.attachOpenRouterMaxPrice) {
    const existingProvider =
      typeof next.provider === "object" && next.provider !== null && !Array.isArray(next.provider)
        ? (next.provider as Record<string, unknown>)
        : {};
    next = {
      ...next,
      provider: {
        ...existingProvider,
        max_price: {
          prompt: promptUsdPerMillion,
          completion: completionUsdPerMillion,
          request: 0,
          image: imageUsd,
        },
      },
    };
  }

  return {
    ok: true,
    body: JSON.stringify(next),
    maxTokens,
    estimatedMaxMicro: Math.max(MIN_RESERVE_MICRO, Math.ceil(rawMicro)),
  };
}
