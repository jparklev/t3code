// oxlint-disable effecttsgo/global-fetch -- The mppx session manager uses the Fetch API for signed requests and SSE.
import * as Schema from "effect/Schema";
import * as Predicate from "effect/Predicate";
import { Challenge, Credential } from "mppx";
import { tempo as payment } from "mppx/client";
import { Session } from "mppx/tempo";
import { createPublicClient, formatUnits, http, parseEventLogs, type Hex } from "viem";
import { tempo } from "viem/chains";
import { Actions } from "viem/tempo";
import { mach, type TempoWallet } from "./tempoAuth.ts";
import { connect } from "./tempoWallet.ts";
import { tempoModelId } from "./tempoModel.ts";

const endpoint = "https://openrouter.mpp.tempo.xyz/v1/chat/completions";
const payee = "0xca4e835f803cb0b7c428222b3a3b98518d4779fe";
const escrow = Session.Precompile.Constants.tip20ChannelEscrow;
const rpc = createPublicClient({ chain: tempo, transport: http(undefined, { retryCount: 1 }) });

export class TempoError extends Schema.TaggedError<TempoError>()("TempoError", {
  message: Schema.String,
}) {}

interface TempoCall {
  readonly wallet: TempoWallet;
  readonly tokens: number;
  readonly cap: number;
  readonly signal: AbortSignal;
  readonly reserve: (channel: Hex, deposit: number) => void;
  readonly decline: (channel: Hex) => void;
  readonly settle: (
    channel: Hex,
    paid: number,
    tx: Hex,
    deposit: number,
    allowance: number | undefined,
  ) => void;
  readonly emit: (data: string) => void;
}

export function tempoDeposit(amount: number, cap: number, remaining: bigint, balance: bigint) {
  if (!Number.isSafeInteger(amount) || amount <= 0)
    throw new TempoError({ message: "OpenRouter returned an invalid deposit amount." });
  if (amount > cap)
    throw new TempoError({
      message: `OpenRouter needs a ${(amount / 1e6).toFixed(6)} MACH deposit. This thread has ${(cap / 1e6).toFixed(6)} MACH left. Raise the budget in the model picker to continue.`,
    });
  if (BigInt(amount) > remaining)
    throw new TempoError({
      message:
        "The quote exceeds your Tempo key allowance. Refunded deposits still count against this limit.",
    });
  if (BigInt(amount) > balance)
    throw new TempoError({
      message: "Insufficient MACH for the OpenRouter quote. No payment sent.",
    });
  // The final voucher can exceed the quote. The key permits opening but not topping up,
  // and even refunded deposits consume its daily limit, so reserve at most one extra quote.
  return Math.min(amount * 2, cap, Number(remaining), Number(balance));
}

export async function payForStream(body: Record<string, unknown>, call: TempoCall) {
  const { wallet, signal } = call;
  const { client, pending } = await connect(wallet);
  const { account } = client;
  const key = { account: wallet.account, accessKey: account.accessKeyAddress };
  const [{ remaining }, { amount: balance }] = await Promise.all([
    pending
      ? { remaining: BigInt(wallet.daily ?? 0) }
      : Actions.accessKey.getRemainingLimit(rpc, { ...key, token: mach }),
    Actions.token.getBalance(rpc, { account: wallet.account, token: mach, decimals: 6 }),
  ]);
  if (remaining === 0n)
    throw new TempoError({
      message: wallet.daily
        ? "Tempo daily deposit limit reached. Wait for the next daily reset."
        : "Tempo key allowance exhausted. Sign in again to authorize a new key.",
    });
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
  const quote = await fetch(endpoint, { ...init, redirect: "error", signal });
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
  await quote.body?.cancel();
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
      message: "OpenRouter did not offer a supported Tempo session. No payment sent.",
    });
  const amount = Number(offer.request.amount);
  const deposit = tempoDeposit(amount, call.cap, remaining, balance);
  let channel: Hex | undefined;
  let probe = true;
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
        probe = false;
        return new Response(null, {
          status: 402,
          headers: { "www-authenticate": Challenge.serialize(offer) },
        });
      }
      const headers = new Headers(options?.headers);
      const { payload } =
        Credential.fromRequest<Session.Precompile.Protocol.SessionCredentialPayload>(
          new Request(endpoint, { headers }),
        );
      if (
        payload.action === "open" &&
        !channel &&
        BigInt(payload.cumulativeAmount) === BigInt(amount) &&
        payload.descriptor.payer.toLowerCase() === wallet.account.toLowerCase() &&
        payload.descriptor.token.toLowerCase() === mach &&
        payload.descriptor.payee.toLowerCase() === payee
      ) {
        signal.throwIfAborted();
        call.reserve(payload.channelId, deposit);
        channel = payload.channelId;
        const response = await fetch(endpoint, { ...init, headers, redirect: "error", signal });
        if (pending && response.status === 402) {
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
              call.decline(channel);
              channel = undefined;
              throw new TempoError({
                message:
                  "OpenRouter declined sponsored registration. In Settings → Providers, open the Pi account menu and choose “Pay up to 0.006 pathUSD once”, then resend your prompt.",
              });
            }
          }
        }
        return response;
      }
      // Never replay the prompt or fund another channel.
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
            payload.action === "close" ? AbortSignal.timeout(15000) : (options?.signal ?? signal),
        });
      }
      throw new TempoError({ message: "Tempo blocked an additional payment." });
    },
  });
  async function settle() {
    if (channel && manager.opened) {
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
      const allowance = await Actions.accessKey
        .getRemainingLimit(rpc, {
          ...key,
          token: mach,
          blockNumber: receipt.blockNumber,
        })
        .then(
          (limit) => Number(limit.remaining),
          () => undefined,
        );
      call.settle(channel, Number(args.settledToPayee), closed.txHash, deposit, allowance);
    }
  }
  let done = false;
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
        if (Predicate.isObject(first) && typeof first.finish_reason === "string") done = true;
        call.emit(data);
      }
    }
  } catch (error) {
    if (error instanceof Error && error.message.startsWith("requested voucher amount "))
      throw new TempoError({
        message: `OpenRouter requested more than the ${(deposit / 1e6).toFixed(6)} MACH deposit.`,
      });
    throw error;
  } finally {
    await settle();
  }
  if (!done) throw new TempoError({ message: "The model stream ended early." });
}
