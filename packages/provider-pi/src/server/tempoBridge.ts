// oxlint-disable effecttsgo/node-builtin-import -- Pi needs a scoped loopback HTTP listener with a per-session bearer secret.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import * as NodeSqlite from "node:sqlite";
import type { OrchestrationV2PaymentReceipt } from "@t3tools/contracts/orchestrationV2";
import * as Predicate from "effect/Predicate";
import * as Schema from "effect/Schema";
import { tempoModelId } from "./tempoModel.ts";
import { tempoDailyWindow, type TempoWallet } from "./tempoAuth.ts";
import { makeProviderFailure } from "@t3tools/provider-core/server/failure";
import { formatMach } from "@t3tools/shared/usageFormat";
import { TEMPO_REGISTRATION_CODE } from "@t3tools/shared/usageLimits";
import type { ServerProviderUsageWindow } from "@t3tools/contracts/providerUsageLimits";
import { tempoPayments, TempoError } from "./tempoPayments.ts";

const isTempoError = Schema.is(TempoError);

export function formatTempoTurnError(
  error: unknown,
  receipts: ReadonlyArray<Pick<OrchestrationV2PaymentReceipt, "usd">>,
  previousCount: number,
  existingError?: string,
) {
  let message = isTempoError(error) ? error.message : "Tempo request failed.";
  if (existingError) return existingError;
  if (receipts.length > previousCount) {
    const settled = receipts.slice(previousCount).reduce((sum, r) => sum + r.usd, 0);
    message += ` Tempo settled ${formatMach(settled)}. Retrying may charge again.`;
  } else if (receipts.length === 0 && isTempoError(error) && error.uncharged) {
    message += " Nothing was charged.";
  }
  return message;
}

export function tempoLedger(path: string) {
  const db = new NodeSqlite.DatabaseSync(path);
  db.exec(`PRAGMA busy_timeout=1000;
    CREATE TABLE IF NOT EXISTS payments (
      channel TEXT PRIMARY KEY, thread TEXT NOT NULL, deposit INTEGER NOT NULL,
      paid INTEGER, tx TEXT UNIQUE
    );
    CREATE INDEX IF NOT EXISTS byThread ON payments(thread);`);
  const reserve = db.prepare(`INSERT INTO payments(channel, thread, deposit)
    SELECT ?, ?, ? WHERE (SELECT count(*)=count(paid) AND coalesce(sum(paid),0)+?<=?
      FROM payments WHERE thread=?)`);
  const settle = db.prepare(
    "UPDATE payments SET paid=?, tx=? WHERE channel=? AND paid IS NULL AND deposit>=?",
  );
  const balance = db.prepare(`SELECT count(*)-count(paid) AS pending, coalesce(sum(paid),0) AS spent
    FROM payments WHERE thread=?`);
  function available(thread: string, cap: number) {
    const row = balance.get(thread);
    if (row?.pending)
      throw new TempoError({
        message: "Tempo settlement pending. Check your wallet before starting another thread.",
      });
    const left = cap - Number(row?.spent);
    if (left <= 0)
      throw new TempoError({
        message: "Thread budget reached. Raise the budget in the model picker to continue.",
      });
    return left;
  }
  return {
    available,
    reserve(thread: string, channel: string, deposit: number, cap: number) {
      if (!reserve.run(channel, thread, deposit, deposit, cap, thread).changes)
        throw new TempoError({
          message:
            "Tempo payment pending or thread budget too low. Check your wallet and thread budget before retrying.",
        });
    },
    decline(channel: string) {
      db.prepare("DELETE FROM payments WHERE channel=? AND paid IS NULL").run(channel);
    },
    settle(channel: string, paid: number, tx: string) {
      if (!settle.run(paid, tx, channel, paid).changes)
        throw new TempoError({ message: "Could not reconcile Tempo payment." });
      return Number(
        db
          .prepare(
            "SELECT sum(paid) AS spent FROM payments WHERE thread=(SELECT thread FROM payments WHERE channel=?)",
          )
          .get(channel)?.spent,
      );
    },
    close: () => db.close(),
  };
}

type Turn = {
  thread: string;
  cap: number;
  tokens: number;
  receipts: OrchestrationV2PaymentReceipt[];
  payments: ReturnType<typeof tempoPayments>;
  held: boolean;
  idle?: AbortController;
  closing?: Promise<void>;
  pending?: Promise<void>;
  error?: string;
  daily?: ServerProviderUsageWindow;
  limitCode?: string;
  abort: AbortController;
};

const unconfirmed =
  "Tempo settlement unconfirmed. This thread is paused. Check your wallet before retrying.";

async function settle(turn: Turn) {
  turn.idle?.abort();
  if (turn.closing) return turn.closing;
  try {
    await turn.payments.close();
  } catch {
    turn.error = unconfirmed;
  }
  if (turn.held) turn.error = unconfirmed;
}

export async function makeTempoBridge(
  path: string,
  readWallet: () => Promise<TempoWallet | undefined>,
) {
  const token = NodeCrypto.randomUUID();
  const ledger = tempoLedger(path);
  let current: Turn | undefined;
  async function respond(turn: Turn, req: NodeHttp.IncomingMessage, res: NodeHttp.ServerResponse) {
    res.once("close", () => {
      if (!res.writableEnded) turn.abort.abort();
    });
    const previous = turn.receipts.length;
    try {
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of req) {
        size += chunk.length;
        if (size > 8 * 1024 * 1024) throw new TempoError({ message: "Tempo request too large." });
        chunks.push(chunk);
      }
      const body: unknown = JSON.parse(Buffer.concat(chunks).toString());
      if (
        !Predicate.isObject(body) ||
        body.model !== tempoModelId ||
        body.stream !== true ||
        !Array.isArray(body.messages)
      )
        throw new TempoError({ message: "Invalid Tempo model request." });
      turn.idle?.abort();
      await turn.closing;
      delete turn.closing;
      if (turn.error) throw new TempoError({ message: turn.error });
      const wallet = await readWallet();
      if (!wallet)
        throw new TempoError({
          message: "Sign in with Tempo in Pi settings. The key is missing or expired.",
        });
      await turn.payments.stream(body, {
        wallet,
        available: () => ledger.available(turn.thread, turn.cap),
        tokens: turn.tokens,
        signal: AbortSignal.any([turn.abort.signal, AbortSignal.timeout(180000)]),
        reserve(channel, deposit) {
          ledger.reserve(turn.thread, channel, deposit, turn.cap);
          turn.held = true;
        },
        decline(channel) {
          ledger.decline(channel);
          turn.held = false;
        },
        settle(channel, paid, tx, deposit, allowance, balance) {
          const spent = ledger.settle(channel, paid, tx);
          turn.held = false;
          if (wallet.daily && allowance)
            turn.daily = tempoDailyWindow(wallet.daily, allowance, true, balance);
          turn.receipts.push({
            url: `https://explore.tempo.xyz/tx/${tx}`,
            usd: paid / 1e6,
            services: ["OpenRouter · Tempo"],
            tempo: {
              deposit,
              remaining: Math.max(0, turn.cap - spent),
              ...(allowance === undefined ? {} : { allowance: Number(allowance.remaining) }),
            },
            transactionUrls: [],
          });
        },
        emit(data) {
          if (!res.headersSent)
            res.writeHead(200, {
              "content-type": "text/event-stream",
              "cache-control": "no-store",
            });
          res.write("data: " + data + "\n\n");
        },
      });
      if (turn.held) {
        // Never hold a deposit through a long tool or approval wait.
        turn.idle = new AbortController();
        AbortSignal.timeout(15000).addEventListener(
          "abort",
          () => {
            turn.closing = settle(turn);
          },
          { signal: turn.idle.signal, once: true },
        );
      }
      res.end("data: [DONE]\n\n");
    } catch (error) {
      await settle(turn);
      if (!turn.error && isTempoError(error)) {
        if (error.dailyLimit) {
          turn.daily = error.dailyLimit;
          turn.limitCode = error.dailyLimit.id;
        } else if (error.registrationRequired && turn.receipts.length === 0 && !res.headersSent) {
          turn.limitCode = TEMPO_REGISTRATION_CODE;
        }
      }
      const message = formatTempoTurnError(error, turn.receipts, previous, turn.error);
      turn.error = message;
      const json = JSON.stringify({ error: { message } });
      if (res.headersSent) res.end("data: " + json + "\n\n");
      else res.writeHead(400, { "content-type": "application/json" }).end(json);
    }
  }
  const server = NodeHttp.createServer((req, res) => {
    const turn = current;
    if (
      req.method !== "POST" ||
      req.url !== "/v1/chat/completions" ||
      req.headers.authorization !== `Bearer ${token}` ||
      !turn ||
      turn.pending ||
      turn.error
    ) {
      res.writeHead(403).end();
      return;
    }
    turn.pending = respond(turn, req, res).finally(() => {
      delete turn.pending;
    });
  });
  const port = await new Promise<number>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => {
      const address = server.address();
      if (address && typeof address !== "string") resolve(address.port);
    });
  });
  async function finish() {
    const turn = current;
    current = undefined;
    turn?.abort.abort();
    await turn?.pending;
    if (turn) await settle(turn);
    if (!turn) return;
    const failure = turn.error
      ? makeProviderFailure({
          message: turn.error,
          class: turn.limitCode ? "usage_limit" : "provider_error",
          ...(turn.limitCode
            ? { code: turn.limitCode, resetAt: turn.daily?.resetsAt ?? null, retryable: false }
            : {}),
        })
      : undefined;
    return { receipts: turn.receipts, failure, daily: turn.daily };
  }
  return {
    environment: { T3_PI_TEMPO_URL: `http://127.0.0.1:${port}/v1`, T3_PI_TEMPO_TOKEN: token },
    start(thread: string, limits: { cap: number; tokens: number }) {
      current = {
        thread,
        ...limits,
        payments: tempoPayments(),
        held: false,
        receipts: [],
        abort: new AbortController(),
      };
    },
    finish,
    async close() {
      server.close();
      server.closeAllConnections();
      await finish();
      ledger.close();
    },
  };
}
