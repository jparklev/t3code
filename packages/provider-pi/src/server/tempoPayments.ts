// oxlint-disable effecttsgo/global-fetch -- The mppx session manager uses the Fetch API for signed requests and SSE.
import * as Schema from "effect/Schema";
import * as Predicate from "effect/Predicate";
import { Challenge, Credential } from "mppx";
import { tempo as payment } from "mppx/client";
import { Session } from "mppx/tempo";
import { createPublicClient, formatUnits, http, parseEventLogs, type Hex } from "viem";
import { tempo } from "viem/chains";
import { Actions } from "viem/tempo";
import { mach, tempoDailyWindow, type TempoWallet } from "./tempoAuth.ts";
import { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { formatMach } from "@t3tools/shared/usageFormat";
import { acquireTempoWallet, connect } from "./tempoWallet.ts";
import { tempoModelId, tempoRegistrationRequired } from "./tempoModel.ts";

const endpoint = "https://openrouter.mpp.tempo.xyz/v1/chat/completions";
const payee = "0xca4e835f803cb0b7c428222b3a3b98518d4779fe";
const escrow = Session.Precompile.Constants.tip20ChannelEscrow;
const rpc = createPublicClient({ chain: tempo, transport: http(undefined, { retryCount: 1 }) });

export class TempoError extends Schema.TaggedError<TempoError>()("TempoError", {
  message: Schema.String,
  dailyLimit: Schema.optional(ServerProviderUsageWindow),
  registrationRequired: Schema.optional(Schema.Literal(true)),
  uncharged: Schema.optional(Schema.Literal(true)),
}) {}

interface TempoCall {
  readonly wallet: TempoWallet;
  readonly tokens: number;
  readonly available: () => number;
  readonly signal: AbortSignal;
  readonly reserve: (channel: Hex, deposit: number) => void;
  readonly decline: (channel: Hex) => void;
  readonly settle: (
    channel: Hex,
    paid: number,
    tx: Hex,
    deposit: number,
    allowance: Awaited<ReturnType<typeof Actions.accessKey.getRemainingLimit>> | undefined,
    balance: bigint | undefined,
  ) => void;
  readonly emit: (data: string) => void;
}

export function tempoDeposit(
  amount: number,
  cap: number,
  remaining: bigint,
  balance: bigint,
  tools = false,
) {
  if (amount > cap)
    throw new TempoError({
      message: `OpenRouter needs a ${formatMach(amount / 1e6)} deposit. This thread has ${formatMach(cap / 1e6)} left. Raise the budget in the model picker to continue.`,
    });
  if (BigInt(amount) > remaining)
    throw new TempoError({
      message:
        "The quote exceeds your Tempo key allowance. Refunded deposits still count against this limit.",
    });
  if (BigInt(amount) > balance)
    throw new TempoError({
      message: `Your Tempo wallet has ${formatMach(Number(balance) / 1e6)}. This message needs a ${formatMach(amount / 1e6)} deposit.`,
      uncharged: true,
    });
  // The key cannot top up. Leave room for a final voucher and, with tools, a follow-up.
  return Math.min(amount * (tools ? 3 : 2), cap, Number(remaining), Number(balance));
}

async function getQuote(init: RequestInit, signal: AbortSignal) {
  const quote = await fetch(endpoint, { ...init, redirect: "error", signal });
  await quote.body?.cancel();
  const offer =
    quote.status === 402 &&
    Challenge.fromResponseList(quote).find(
      ({ method, intent, request }) =>
        method === "tempo" &&
        intent === "session" &&
        String(request.currency).toLowerCase() === mach &&
        String(request.recipient).toLowerCase() === payee &&
        request.unitType === "request",
    );
  const details = offer && offer.request.methodDetails;
  if (
    !offer ||
    !details ||
    typeof details !== "object" ||
    !("chainId" in details) ||
    details.chainId !== tempo.id ||
    !("feePayer" in details) ||
    details.feePayer !== true ||
    !("escrowContract" in details) ||
    String(details.escrowContract).toLowerCase() !== escrow
  )
    throw new TempoError({
      message:
        "OpenRouter did not offer a supported Tempo session. No payment sent for this request.",
    });
  const amount = Number(offer.request.amount);
  if (!Number.isSafeInteger(amount) || amount <= 0)
    throw new TempoError({ message: "OpenRouter returned an invalid deposit amount." });
  return { amount, header: Challenge.serialize(offer) };
}

function openSession(
  call: TempoCall,
  { client, pending }: Awaited<ReturnType<typeof connect>>,
  deposit: number,
) {
  const { wallet, reserve, decline, settle: record } = call;
  const { account } = client;
  const key = { account: wallet.account, accessKey: account.accessKeyAddress };
  let channel: Hex | undefined;
  let probe: string | undefined;
  let request:
    | { body: string; cumulative: bigint; signal: AbortSignal; release: () => void }
    | undefined;
  const manager = payment.session.manager({
    account,
    client,
    allowedChainIds: [tempo.id],
    currencies: [mach],
    bootstrap: false,
    autoSwap: false,
    credentialContext: { depositRaw: String(deposit) },
    maxDeposit: formatUnits(BigInt(deposit), 6),
    fetch: async (input, options) => {
      if (String(input) !== endpoint)
        throw new TempoError({ message: "Unexpected Tempo endpoint." });

      if (probe) {
        const challenge = probe;
        probe = undefined;
        return new Response(null, { status: 402, headers: { "www-authenticate": challenge } });
      }
      const headers = new Headers(options?.headers);
      const { payload } =
        Credential.fromRequest<Session.Precompile.Protocol.SessionCredentialPayload>(
          new Request(endpoint, { headers }),
        );

      // Only the fresh quote may authorize a prompt. Consume it before sending, even on failure.
      if (
        request &&
        options?.body === request.body &&
        ((payload.action === "open" &&
          !channel &&
          payload.descriptor.payer.toLowerCase() === wallet.account.toLowerCase() &&
          payload.descriptor.token.toLowerCase() === mach &&
          payload.descriptor.payee.toLowerCase() === payee) ||
          (payload.action === "voucher" && channel && payload.channelId === channel)) &&
        BigInt(payload.cumulativeAmount) === request.cumulative &&
        request.cumulative <= BigInt(deposit)
      ) {
        const { body, signal, release } = request;
        request = undefined;
        signal.throwIfAborted();
        if (!channel) {
          reserve(payload.channelId, deposit);
          channel = payload.channelId;
        }
        const response = await fetch(endpoint, {
          method: "POST",
          body,
          headers,
          redirect: "error",
          signal,
        });
        if (pending && payload.action === "open" && response.status === 402) {
          const problem: unknown = await response
            .clone()
            .json()
            .catch(() => undefined);
          if (
            Predicate.isObject(problem) &&
            problem.detail ===
              "Payment verification failed: credential source is not authenticated by transaction signature."
          ) {
            const state = await Session.Precompile.Chain.getChannelState(rpc, channel);
            if (state.deposit === 0n && (await connect(wallet)).pending) {
              decline(channel);
              channel = undefined;
              throw new TempoError({
                registrationRequired: true,
                message: tempoRegistrationRequired,
              });
            }
          }
        }
        release();
        return response;
      }
      if (
        (payload.action === "voucher" || payload.action === "close") &&
        options?.body == null &&
        channel &&
        payload.channelId === channel &&
        BigInt(payload.cumulativeAmount) <= BigInt(deposit)
      ) {
        return fetch(endpoint, {
          headers,
          method: "POST",
          redirect: "error",
          signal:
            payload.action === "close" ? AbortSignal.timeout(15000) : (options?.signal ?? null),
        });
      }
      throw new TempoError({ message: "Tempo blocked an additional payment." });
    },
  });
  async function settle() {
    if (channel) {
      if (!manager.opened) throw new TempoError({ message: "Tempo channel opening unconfirmed." });
      const closed = await manager.close();
      if (!closed?.txHash || closed.channelId !== channel)
        throw new TempoError({ message: "Missing Tempo settlement receipt." });
      const receipt = await rpc.waitForTransactionReceipt({ hash: closed.txHash, timeout: 15000 });
      const [event] = parseEventLogs({
        abi: Session.Precompile.escrowAbi,
        eventName: "ChannelClosed",
        logs: receipt.logs.filter(
          (log) => log.address.toLowerCase() === escrow && log.topics[1] === channel,
        ),
      });
      const args = event?.args;
      if (
        receipt.status !== "success" ||
        !args ||
        args.channelId !== channel ||
        args.payer.toLowerCase() !== wallet.account.toLowerCase() ||
        args.payee.toLowerCase() !== payee ||
        args.settledToPayee + args.refundedToPayer !== BigInt(deposit)
      )
        throw new TempoError({ message: "Tempo settlement did not match the session." });
      const [allowance, balance] = await Promise.all([
        Actions.accessKey
          .getRemainingLimit(rpc, {
            ...key,
            token: mach,
            blockNumber: receipt.blockNumber,
          })
          .catch(() => undefined),
        Actions.token
          .getBalance(rpc, {
            account: wallet.account,
            token: mach,
            decimals: 6,
            blockNumber: receipt.blockNumber,
          })
          .catch(() => undefined),
      ]);
      record(
        channel,
        Number(args.settledToPayee),
        closed.txHash,
        deposit,
        allowance,
        balance?.amount,
      );
    }
  }

  return {
    fits(next: TempoWallet, amount: number) {
      return (
        wallet.account === next.account &&
        wallet.key === next.key &&
        manager.cumulative + BigInt(amount) <= BigInt(deposit)
      );
    },
    settle,
    async stream(
      init: RequestInit & { body: string },
      quote: Awaited<ReturnType<typeof getQuote>>,
      { signal, emit }: TempoCall,
      release: () => void,
    ) {
      probe = quote.header;
      request = {
        body: init.body,
        signal,
        release,
        cumulative: manager.cumulative + BigInt(quote.amount),
      };
      let done = false;
      let tools = false;
      try {
        const stream = await manager.sse(endpoint, { ...init, signal });
        for await (const data of stream) {
          if (!data.trim() || data.startsWith(":")) continue;
          if (data === "[DONE]") done = true;
          else {
            const chunk: unknown = JSON.parse(data);
            if (!Predicate.isObject(chunk) || chunk.error)
              throw new TempoError({ message: "OpenRouter returned a stream error." });
            // mppx omits the OpenAI [DONE] sentinel when wrapping an SSE response.
            const first: unknown = Array.isArray(chunk.choices) ? chunk.choices[0] : undefined;
            if (Predicate.isObject(first) && typeof first.finish_reason === "string") {
              done = true;
              tools = first.finish_reason === "tool_calls";
            }
            emit(data);
          }
        }
      } catch (error) {
        if (error instanceof Error && error.message.startsWith("requested voucher amount "))
          throw new TempoError({
            message: `OpenRouter requested more than the ${formatMach(deposit / 1e6)} deposit.`,
          });
        throw error;
      } finally {
        request = undefined;
        probe = undefined;
      }
      if (!done) throw new TempoError({ message: "The model stream ended early." });
      return tools;
    },
  };
}

export function tempoPayments() {
  let session: ReturnType<typeof openSession> | undefined;
  async function close() {
    const current = session;
    session = undefined;
    await current?.settle();
  }
  async function stream(body: Record<string, unknown>, call: TempoCall) {
    const { wallet, signal } = call;
    const init = {
      method: "POST",
      headers: { "Content-Type": "application/json", Accept: "text/event-stream" },
      body: JSON.stringify({
        messages: body.messages,
        tools: body.tools,
        tool_choice: body.tool_choice,
        model: tempoModelId,
        stream: true,
        stream_options: { include_usage: true },
        max_tokens: call.tokens,
        reasoning: { enabled: false },
      }),
    };

    const existing = session ? await getQuote(init, signal) : undefined;
    if (existing && session?.fits(wallet, existing.amount)) {
      if (!(await session.stream(init, existing, call, () => {}))) await close();
      return;
    }
    if (session) {
      await close();
    }
    const available = call.available();
    const release = await acquireTempoWallet(wallet.account, signal);
    try {
      signal.throwIfAborted();
      const [quote, { amount: balance }, { connection, limit }] = await Promise.all([
        existing ?? getQuote(init, signal),
        Actions.token.getBalance(rpc, { account: wallet.account, token: mach, decimals: 6 }),
        connect(wallet).then(async (connection) => ({
          connection,
          limit: connection.pending
            ? { remaining: BigInt(wallet.daily ?? 0) }
            : await Actions.accessKey.getRemainingLimit(rpc, {
                account: wallet.account,
                accessKey: connection.client.account.accessKeyAddress,
                token: mach,
              }),
        })),
      ]);
      const { remaining } = limit;
      if (wallet.daily && remaining < BigInt(quote.amount))
        throw new TempoError({
          dailyLimit: tempoDailyWindow(wallet.daily, limit, !connection.pending, balance),
          message:
            remaining === 0n
              ? "Tempo daily deposit limit reached. Refunds return to your wallet but still count toward the daily limit."
              : `Tempo needs a ${formatMach(quote.amount / 1e6)} deposit. You have ${formatMach(Number(remaining) / 1e6)} left today. Try a lower Output per call.`,
        });
      if (remaining === 0n)
        throw new TempoError({
          message: "Tempo key allowance exhausted. Sign in again to authorize a new key.",
        });

      const deposit = tempoDeposit(
        quote.amount,
        available,
        remaining,
        balance,
        Array.isArray(body.tools) && body.tools.length > 0,
      );
      session = openSession(call, connection, deposit);
      if (!(await session.stream(init, quote, call, release))) await close();
    } finally {
      release();
    }
  }
  return { stream, close };
}
