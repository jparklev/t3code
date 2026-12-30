const GENERATION_LOOKUP_TIMEOUT_MS = 3_000;
export const OPENROUTER_API_BASE = "https://openrouter.ai/api/v1";
const ROUTING_REJECTION_PATTERN =
  /\bno (?:allowed )?providers?\b|\bno endpoints? found\b|\bnot available for this request\b/i;

export function parseJsonSafe(raw: string): Record<string, unknown> | undefined {
  try {
    const parsed: unknown = JSON.parse(raw);
    return typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : undefined;
  } catch {
    return undefined;
  }
}

function extractObservedUsage(payload: Record<string, unknown>): {
  readonly costMicro?: number;
  readonly inputTokens?: number;
  readonly outputTokens?: number;
} {
  const usage = payload.usage as
    | {
        readonly cost?: unknown;
        readonly prompt_tokens?: unknown;
        readonly completion_tokens?: unknown;
      }
    | undefined;
  if (!usage || typeof usage !== "object") return {};
  const cost =
    typeof usage.cost === "number" && Number.isFinite(usage.cost) && usage.cost >= 0
      ? Math.round(usage.cost * 1_000_000)
      : undefined;
  const inputTokens =
    typeof usage.prompt_tokens === "number" && Number.isFinite(usage.prompt_tokens)
      ? Math.max(0, Math.round(usage.prompt_tokens))
      : undefined;
  const outputTokens =
    typeof usage.completion_tokens === "number" && Number.isFinite(usage.completion_tokens)
      ? Math.max(0, Math.round(usage.completion_tokens))
      : undefined;
  return {
    ...(cost !== undefined ? { costMicro: cost } : {}),
    ...(inputTokens !== undefined ? { inputTokens } : {}),
    ...(outputTokens !== undefined ? { outputTokens } : {}),
  };
}

function extractErrorMessage(error: unknown): string {
  if (typeof error === "string" && error.trim().length > 0) return error.trim();
  if (typeof error === "object" && error !== null) {
    const msg = (error as { readonly message?: unknown }).message;
    if (typeof msg === "string" && msg.trim().length > 0) return msg.trim();
  }
  return "Upstream model returned an error.";
}

function extractChoiceError(parsed: Record<string, unknown>): string | undefined {
  if (!Array.isArray(parsed.choices)) return undefined;
  for (const choice of parsed.choices) {
    if (typeof choice !== "object" || choice === null) continue;
    const rec = choice as { readonly error?: unknown; readonly finish_reason?: unknown };
    if (rec.error !== undefined && rec.error !== null) {
      return extractErrorMessage(rec.error);
    }
    if (rec.finish_reason === "error") {
      return "Upstream model stream terminated with an error.";
    }
  }
  return undefined;
}

function hasChoiceFinishReason(parsed: Record<string, unknown>): boolean {
  if (!Array.isArray(parsed.choices)) return false;
  return parsed.choices.some(
    (choice) =>
      typeof choice === "object" &&
      choice !== null &&
      typeof (choice as { readonly finish_reason?: unknown }).finish_reason === "string" &&
      (choice as { readonly finish_reason: string }).finish_reason.length > 0 &&
      (choice as { readonly finish_reason: string }).finish_reason !== "error",
  );
}

function readHeaderGenerationId(response: Response): string | undefined {
  const header = response.headers.get("x-generation-id")?.trim();
  return header && header.length > 0 ? header : undefined;
}

interface SseStreamState {
  text: string;
  observedCostMicro: number | undefined;
  inputTokens: number | undefined;
  outputTokens: number | undefined;
  generationId: string | undefined;
  sawTerminalEvent: boolean;
  errorMessage: string | undefined;
}

/** Single shared SSE line scanner used by BOTH `meterUpstreamResponse` and `readChatCompletionResponse`. */
function createSseLineScanner() {
  const decoder = new TextDecoder();
  let lineBuffer = "";
  const state: SseStreamState = {
    text: "",
    observedCostMicro: undefined,
    inputTokens: undefined,
    outputTokens: undefined,
    generationId: undefined,
    sawTerminalEvent: false,
    errorMessage: undefined,
  };

  const scanLine = (rawLine: string) => {
    const line = rawLine.trim();
    if (!line.startsWith("data:")) return;
    const payload = line.slice(5).trim();
    if (!payload) return;
    if (payload === "[DONE]") {
      state.sawTerminalEvent = true;
      return;
    }
    const parsed = parseJsonSafe(payload);
    if (!parsed) return;
    if (parsed.error !== undefined && parsed.error !== null) {
      state.errorMessage = extractErrorMessage(parsed.error);
    }
    const choiceError = extractChoiceError(parsed);
    if (choiceError !== undefined) {
      state.errorMessage = choiceError;
    }
    if (!state.generationId && typeof parsed.id === "string" && parsed.id.trim().length > 0) {
      state.generationId = parsed.id.trim();
    }
    if (hasChoiceFinishReason(parsed)) {
      state.sawTerminalEvent = true;
    }
    const choices = Array.isArray(parsed.choices) ? parsed.choices : [];
    const delta = (choices[0] as { readonly delta?: { readonly content?: unknown } } | undefined)
      ?.delta?.content;
    if (typeof delta === "string") state.text += delta;
    const usage = extractObservedUsage(parsed);
    if (usage.costMicro !== undefined) state.observedCostMicro = usage.costMicro;
    if (usage.inputTokens !== undefined) state.inputTokens = usage.inputTokens;
    if (usage.outputTokens !== undefined) state.outputTokens = usage.outputTokens;
  };

  return {
    state,
    push(chunk: Uint8Array) {
      lineBuffer += decoder.decode(chunk, { stream: true });
      const lines = lineBuffer.split("\n");
      lineBuffer = lines.pop() ?? "";
      for (const line of lines) scanLine(line);
    },
    flush() {
      lineBuffer += decoder.decode();
      if (lineBuffer.length > 0) {
        scanLine(lineBuffer);
        lineBuffer = "";
      }
    },
  };
}

export type MeterOutcome =
  | { readonly status: "rejected" }
  | {
      readonly status: "completed";
      readonly observedCostMicro: number | undefined;
      readonly inputTokens?: number;
      readonly outputTokens?: number;
      readonly generationId?: string;
    }
  | {
      readonly status: "uncertain";
      readonly httpStatus?: number;
      readonly observedCostMicro?: number;
      readonly inputTokens?: number;
      readonly outputTokens?: number;
      readonly generationId?: string;
    };

/**
 * Meters an upstream Chat Completions response (JSON or SSE) into an explicit 3-state outcome:
 * - `rejected`: 4xx, or 503 whose body explicitly confirms pre-execution routing failure ($0).
 * - `completed`: 200 JSON without error, or 200 SSE that reached `[DONE]` or `finish_reason` cleanly without errors.
 * - `uncertain`: 5xx, stream error, abort, cancel, or truncated SSE EOF (never trusts partial `$0` usage).
 */
export async function meterUpstreamResponse(
  response: Response,
  onFinished: (outcome: MeterOutcome) => Promise<void> | void,
  streamController?: AbortController,
): Promise<Response> {
  const headerGenId = readHeaderGenerationId(response);

  if (!response.ok) {
    const bodyText = await response.text().catch(() => "");
    const parsedErr = parseJsonSafe(bodyText);
    const errUsage = parsedErr ? extractObservedUsage(parsedErr) : {};
    const bodyGenId =
      typeof parsedErr?.id === "string" && parsedErr.id.trim().length > 0
        ? parsedErr.id.trim()
        : undefined;
    const genId = headerGenId ?? bodyGenId;
    const hasPositiveCost = errUsage.costMicro !== undefined && errUsage.costMicro > 0;
    const hasPositiveTokens =
      (errUsage.inputTokens !== undefined && errUsage.inputTokens > 0) ||
      (errUsage.outputTokens !== undefined && errUsage.outputTokens > 0);
    const isFreeRejection =
      !hasPositiveCost &&
      !hasPositiveTokens &&
      !genId &&
      ((response.status >= 400 && response.status < 500) ||
        (response.status === 503 && ROUTING_REJECTION_PATTERN.test(bodyText)));

    if (hasPositiveCost) {
      await onFinished({
        status: "completed",
        observedCostMicro: errUsage.costMicro,
        ...(errUsage.inputTokens !== undefined ? { inputTokens: errUsage.inputTokens } : {}),
        ...(errUsage.outputTokens !== undefined ? { outputTokens: errUsage.outputTokens } : {}),
        ...(genId ? { generationId: genId } : {}),
      });
    } else if (isFreeRejection) {
      await onFinished({ status: "rejected" });
    } else {
      // Do not forward non-positive observedCostMicro on a generation-bearing error so lookup runs.
      const trustedErrCost =
        errUsage.costMicro !== undefined && errUsage.costMicro > 0 ? errUsage.costMicro : undefined;
      await onFinished({
        status: "uncertain",
        httpStatus: response.status,
        ...(trustedErrCost !== undefined ? { observedCostMicro: trustedErrCost } : {}),
        ...(errUsage.inputTokens !== undefined ? { inputTokens: errUsage.inputTokens } : {}),
        ...(errUsage.outputTokens !== undefined ? { outputTokens: errUsage.outputTokens } : {}),
        ...(genId ? { generationId: genId } : {}),
      });
    }
    return new Response(bodyText, {
      status: response.status,
      headers: {
        "content-type": response.headers.get("content-type") ?? "application/json",
        "cache-control": "no-store",
      },
    });
  }

  const contentType = response.headers.get("content-type") ?? "";
  if (contentType.includes("text/event-stream") && response.body) {
    const reader = response.body.getReader();
    const scanner = createSseLineScanner();
    if (headerGenId) scanner.state.generationId = headerGenId;
    let cancelled = false;
    let finishPromise: Promise<void> | undefined;

    const finishOnce = (completedCleanly: boolean) => {
      if (!finishPromise) {
        const { state } = scanner;
        const isValidCompletion =
          completedCleanly &&
          !cancelled &&
          !streamController?.signal.aborted &&
          state.sawTerminalEvent &&
          state.errorMessage === undefined;
        const outcome: MeterOutcome = isValidCompletion
          ? {
              status: "completed",
              observedCostMicro: state.observedCostMicro,
              ...(state.inputTokens !== undefined ? { inputTokens: state.inputTokens } : {}),
              ...(state.outputTokens !== undefined ? { outputTokens: state.outputTokens } : {}),
              ...(state.generationId ? { generationId: state.generationId } : {}),
            }
          : {
              status: "uncertain",
              ...(state.inputTokens !== undefined ? { inputTokens: state.inputTokens } : {}),
              ...(state.outputTokens !== undefined ? { outputTokens: state.outputTokens } : {}),
              ...(state.generationId ? { generationId: state.generationId } : {}),
            };
        finishPromise = Promise.resolve(onFinished(outcome));
      }
      return finishPromise;
    };

    const onAbort = () => {
      cancelled = true;
      void reader.cancel("aborted").catch(() => {});
      void finishOnce(false);
    };
    streamController?.signal.addEventListener("abort", onAbort, { once: true });

    const metered = new ReadableStream<Uint8Array>({
      async pull(controller) {
        try {
          if (cancelled || streamController?.signal.aborted) {
            cancelled = true;
            await reader.cancel("aborted").catch(() => {});
            await finishOnce(false);
            controller.close();
            return;
          }
          const { done, value } = await reader.read();
          if (cancelled || streamController?.signal.aborted) {
            await finishOnce(false);
            controller.close();
            return;
          }
          if (done) {
            scanner.flush();
            streamController?.signal.removeEventListener("abort", onAbort);
            await finishOnce(!cancelled && !streamController?.signal.aborted);
            controller.close();
            return;
          }
          scanner.push(value);
          controller.enqueue(value);
        } catch (error) {
          streamController?.signal.removeEventListener("abort", onAbort);
          await finishOnce(false);
          controller.error(error);
        }
      },
      async cancel(reason) {
        cancelled = true;
        streamController?.signal.removeEventListener("abort", onAbort);
        scanner.flush();
        await reader.cancel(reason).catch(() => {});
        await finishOnce(false);
      },
    });
    return new Response(metered, {
      status: response.status,
      headers: { "content-type": "text/event-stream", "cache-control": "no-store" },
    });
  }

  let text: string;
  try {
    text = await response.text();
  } catch (error) {
    await onFinished({
      status: "uncertain",
      ...(headerGenId ? { generationId: headerGenId } : {}),
    });
    throw error;
  }
  const parsed = parseJsonSafe(text);
  const hasJsonError =
    (parsed?.error !== undefined && parsed.error !== null) ||
    (parsed !== undefined && extractChoiceError(parsed) !== undefined);
  const usage = parsed ? extractObservedUsage(parsed) : {};
  const genId =
    (typeof parsed?.id === "string" && parsed.id.trim().length > 0
      ? parsed.id.trim()
      : undefined) ?? headerGenId;
  await onFinished(
    hasJsonError
      ? {
          status: "uncertain",
          ...(usage.inputTokens !== undefined ? { inputTokens: usage.inputTokens } : {}),
          ...(usage.outputTokens !== undefined ? { outputTokens: usage.outputTokens } : {}),
          ...(genId ? { generationId: genId } : {}),
        }
      : {
          status: "completed",
          observedCostMicro: usage.costMicro,
          ...(usage.inputTokens !== undefined ? { inputTokens: usage.inputTokens } : {}),
          ...(usage.outputTokens !== undefined ? { outputTokens: usage.outputTokens } : {}),
          ...(genId ? { generationId: genId } : {}),
        },
  );
  return new Response(text, {
    status: response.status,
    headers: { "content-type": contentType || "application/json", "cache-control": "no-store" },
  });
}

/**
 * Shared Chat Completions response reader used by `t3_run_model`.
 * Throws on JSON errors, mid-stream errors, or truncated SSE streams without `[DONE]`/`finish_reason`
 * so `t3_run_model` never presents failed/truncated responses as successful `$0` completions.
 */
export async function readChatCompletionResponse(
  response: Response,
  signal?: AbortSignal,
): Promise<{
  readonly text: string;
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly costUsd: number;
}> {
  const contentType = response.headers.get("content-type") ?? "";
  if (!contentType.includes("text/event-stream")) {
    const parsed = parseJsonSafe(await response.text());
    if (parsed?.error !== undefined && parsed.error !== null) {
      throw new Error(extractErrorMessage(parsed.error));
    }
    const choiceError = parsed ? extractChoiceError(parsed) : undefined;
    if (choiceError !== undefined) {
      throw new Error(choiceError);
    }
    const choices = Array.isArray(parsed?.choices) ? parsed.choices : [];
    const first = choices[0] as { readonly message?: { readonly content?: unknown } } | undefined;
    const usage = parsed ? extractObservedUsage(parsed) : {};
    return {
      text: typeof first?.message?.content === "string" ? first.message.content : "",
      inputTokens: usage.inputTokens ?? 0,
      outputTokens: usage.outputTokens ?? 0,
      costUsd: usage.costMicro !== undefined ? usage.costMicro / 1_000_000 : 0,
    };
  }

  const reader = response.body?.getReader();
  if (!reader) {
    throw new Error("Upstream model stream closed without a response body.");
  }
  let cancelled = false;
  const onAbort = () => {
    cancelled = true;
    void reader.cancel().catch(() => {});
  };
  signal?.addEventListener("abort", onAbort, { once: true });

  const scanner = createSseLineScanner();
  try {
    while (true) {
      if (cancelled || signal?.aborted) {
        cancelled = true;
        await reader.cancel().catch(() => {});
        throw new Error("Model call was cancelled.");
      }
      const { done, value } = await reader.read();
      if (cancelled || signal?.aborted) {
        throw new Error("Model call was cancelled.");
      }
      if (done) {
        scanner.flush();
        break;
      }
      scanner.push(value);
    }
    const { state } = scanner;
    if (state.errorMessage !== undefined) {
      throw new Error(state.errorMessage);
    }
    if (!state.sawTerminalEvent) {
      throw new Error("Model stream ended unexpectedly before completion.");
    }
    return {
      text: state.text,
      inputTokens: state.inputTokens ?? 0,
      outputTokens: state.outputTokens ?? 0,
      costUsd: state.observedCostMicro !== undefined ? state.observedCostMicro / 1_000_000 : 0,
    };
  } finally {
    signal?.removeEventListener("abort", onAbort);
  }
}

export type OpenRouterGenerationLookup =
  | { readonly status: "found"; readonly costMicro: number }
  | { readonly status: "not_found" }
  | { readonly status: "unavailable" };

export async function lookupOpenRouterGenerationCostMicro(
  fetchFn: typeof fetch,
  apiKey: string,
  generationId: string,
): Promise<OpenRouterGenerationLookup> {
  try {
    const res = await fetchFn(
      `${OPENROUTER_API_BASE}/generation?id=${encodeURIComponent(generationId)}`,
      {
        headers: { authorization: `Bearer ${apiKey}` },
        signal: AbortSignal.timeout(GENERATION_LOOKUP_TIMEOUT_MS),
      },
    );
    if (res.status === 404) return { status: "not_found" };
    if (!res.ok) return { status: "unavailable" };
    const parsed = parseJsonSafe(await res.text());
    const data =
      parsed && typeof parsed.data === "object" && parsed.data !== null
        ? (parsed.data as Record<string, unknown>)
        : parsed;
    const totalCost = data?.total_cost;
    if (typeof totalCost === "number" && Number.isFinite(totalCost) && totalCost >= 0) {
      return { status: "found", costMicro: Math.round(totalCost * 1_000_000) };
    }
  } catch {
    // Fall back to held cap if lookup fails or times out.
  }
  return { status: "unavailable" };
}
