import type { ServerProviderModel } from "@t3tools/contracts/server";
import { createModelCapabilities } from "@t3tools/shared/model";

export const DEFAULT_TEMPO_BOUNDLESS_URL = "https://api.inference.boundless.network/mpp";
const BOUNDLESS_CATALOG_URL = "https://inference.boundless.network/api/catalog";

const BOUNDLESS_CACHE_TTL_MS = 10 * 60_000;
const BOUNDLESS_FETCH_TIMEOUT_MS = 4_000;
const BOUNDLESS_DEFAULT_CONTEXT_TOKENS = 200_000;
const BOUNDLESS_DEFAULT_MAX_OUTPUT_TOKENS = 16_384;

export interface BoundlessModelEntry {
  readonly id: string;
  readonly name: string;
  readonly contextTokens: number;
  readonly inputPerMillionTokens: number;
  readonly outputPerMillionTokens: number;
  readonly cachedInputPerMillionTokens: number;
  readonly reasoning: boolean;
  readonly vision: boolean;
}

export interface BoundlessPiModelConfig {
  readonly id: string;
  readonly name: string;
  readonly api: "openai-completions";
  readonly reasoning: boolean;
  readonly input: ReadonlyArray<"text" | "image">;
  readonly cost: {
    readonly input: number;
    readonly output: number;
    readonly cacheRead: number;
    readonly cacheWrite: number;
  };
  readonly contextWindow: number;
  readonly maxTokens: number;
}

export function isBoundlessGatewayUrl(url: string): boolean {
  try {
    const host = new URL(url).hostname.toLowerCase();
    return host === "api.inference.boundless.network" || host.endsWith(".boundless.network");
  } catch {
    return false;
  }
}

function finiteNonNeg(value: unknown, fallback = 0): number {
  return typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : fallback;
}

function parseBoundlessCatalog(raw: unknown): ReadonlyArray<BoundlessModelEntry> {
  const data =
    typeof raw === "object" && raw !== null && Array.isArray((raw as { data?: unknown }).data)
      ? (raw as { data: ReadonlyArray<unknown> }).data
      : [];
  const models: Array<BoundlessModelEntry> = [];
  const seen = new Set<string>();
  for (const item of data) {
    if (typeof item !== "object" || item === null) continue;
    const rec = item as Record<string, unknown>;
    if (rec.serving === false) continue;
    const id = typeof rec.id === "string" ? rec.id.trim() : "";
    if (!id || seen.has(id)) continue;
    seen.add(id);
    const name = typeof rec.name === "string" && rec.name.trim().length > 0 ? rec.name.trim() : id;
    const supports = Array.isArray(rec.supports)
      ? rec.supports.filter((v): v is string => typeof v === "string").map((v) => v.toLowerCase())
      : [];
    const contextTokens = Math.max(
      4_096,
      Math.round(finiteNonNeg(rec.contextTokens, BOUNDLESS_DEFAULT_CONTEXT_TOKENS)),
    );
    models.push({
      id,
      name,
      contextTokens,
      inputPerMillionTokens: finiteNonNeg(rec.inputPerMillionTokens),
      outputPerMillionTokens: finiteNonNeg(rec.outputPerMillionTokens),
      cachedInputPerMillionTokens: finiteNonNeg(rec.cachedInputPerMillionTokens),
      reasoning: supports.includes("reasoning"),
      vision: supports.includes("vision") || supports.includes("image input"),
    });
  }
  return models;
}

const BOUNDLESS_REASONING_CAPABILITIES = createModelCapabilities({
  optionDescriptors: [
    {
      id: "thinking",
      label: "Thinking",
      type: "select",
      options: [
        { id: "off", label: "Off" },
        { id: "minimal", label: "Minimal" },
        { id: "low", label: "Low" },
        { id: "medium", label: "Medium" },
        { id: "high", label: "High" },
      ],
    },
  ],
});

const BOUNDLESS_EMPTY_CAPABILITIES = createModelCapabilities({ optionDescriptors: [] });

export function toBoundlessServerModels(
  entries: ReadonlyArray<BoundlessModelEntry>,
): ReadonlyArray<ServerProviderModel> {
  return entries.map((entry) => ({
    slug: `boundless/${entry.id}`,
    name: entry.name,
    subProvider: "boundless",
    isCustom: false,
    ...(entry.inputPerMillionTokens > 0 || entry.outputPerMillionTokens > 0
      ? {
          pricing: {
            input: entry.inputPerMillionTokens,
            output: entry.outputPerMillionTokens,
          },
        }
      : {}),
    capabilities: entry.reasoning ? BOUNDLESS_REASONING_CAPABILITIES : BOUNDLESS_EMPTY_CAPABILITIES,
  }));
}

export function toBoundlessPiModels(
  entries: ReadonlyArray<BoundlessModelEntry>,
): ReadonlyArray<BoundlessPiModelConfig> {
  return entries.map((entry) => ({
    id: entry.id,
    name: entry.name,
    api: "openai-completions",
    reasoning: entry.reasoning,
    input: entry.vision ? ["text", "image"] : ["text"],
    cost: {
      input: entry.inputPerMillionTokens,
      output: entry.outputPerMillionTokens,
      cacheRead: entry.cachedInputPerMillionTokens,
      cacheWrite: 0,
    },
    contextWindow: entry.contextTokens,
    maxTokens: BOUNDLESS_DEFAULT_MAX_OUTPUT_TOKENS,
  }));
}

interface BoundlessCatalogCache {
  readonly getModels: (signal?: AbortSignal) => Promise<ReadonlyArray<BoundlessModelEntry>>;
  readonly hasModel: (modelId: string, signal?: AbortSignal) => Promise<boolean>;
}

export function createBoundlessCatalogCache(fetchFn: typeof fetch = fetch): BoundlessCatalogCache {
  let cached: ReadonlyArray<BoundlessModelEntry> | undefined;
  let fetchedAt = 0;
  let inFlight: Promise<ReadonlyArray<BoundlessModelEntry>> | undefined;

  const load = async (signal?: AbortSignal): Promise<ReadonlyArray<BoundlessModelEntry>> => {
    const now = performance.now();
    if (cached && now - fetchedAt < BOUNDLESS_CACHE_TTL_MS) {
      return cached;
    }
    if (!inFlight) {
      const timeoutSignal = AbortSignal.timeout(BOUNDLESS_FETCH_TIMEOUT_MS);
      const runSignal = signal ? AbortSignal.any([signal, timeoutSignal]) : timeoutSignal;
      inFlight = (async () => {
        try {
          const res = await fetchFn(BOUNDLESS_CATALOG_URL, {
            headers: { accept: "application/json" },
            signal: runSignal,
          });
          if (!res.ok) return cached ?? [];
          const parsed = parseBoundlessCatalog(await res.json());
          if (parsed.length > 0) {
            cached = parsed;
            fetchedAt = performance.now();
          }
          return cached ?? parsed;
        } catch {
          return cached ?? [];
        } finally {
          inFlight = undefined;
        }
      })();
    }
    return inFlight;
  };

  return {
    getModels: load,
    hasModel: async (modelId, signal) => {
      const trimmed = modelId.trim();
      if (!trimmed) return false;
      const models = await load(signal);
      return models.some((m) => m.id === trimmed);
    },
  };
}
