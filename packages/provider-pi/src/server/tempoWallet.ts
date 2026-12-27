import { Accounts, Permissions, Store } from "accounts/lite";
import { device } from "accounts/plugins";
import { KeyAuthorization } from "ox/tempo";
import { createClient, http, zeroAddress } from "viem";
import { getGasPrice } from "viem/actions";
import { tempo } from "viem/chains";
import { Account, Actions, Addresses, Scopes, Selectors } from "viem/tempo";
import { mach, tempoDailyWindow, type TempoWallet } from "./tempoAuth.ts";

const feeToken = Addresses.pathUsd;
const reserve = Scopes.contract(Addresses.tip20ChannelReserve, Selectors.tip20ChannelReserve);

const feeCap = 6000n;

// Bridges are per thread, but registration and new deposits share the wallet's allowance.
const opening = new Map<string, Promise<void>>();
export async function acquireTempoWallet(account: string, signal: AbortSignal) {
  signal.throwIfAborted();
  const previous = opening.get(account);
  const { promise, resolve } = Promise.withResolvers<void>();
  opening.set(account, promise);
  const release = () => {
    if (opening.get(account) === promise) opening.delete(account);
    resolve();
  };
  if (!previous) return release;
  const ready = Promise.withResolvers<void>();
  const cancel = () => ready.reject(signal.reason);
  signal.addEventListener("abort", cancel, { once: true });
  void previous.then(() => {
    signal.removeEventListener("abort", cancel);
    if (signal.aborted) release();
    else ready.resolve();
  });
  await ready.promise;
  return release;
}

const scopes = [Scopes.tip20(feeToken).transfer(), reserve.open()];

export async function signIn(
  daily: number,
  signal: AbortSignal,
  onCode: NonNullable<device.Options["onCode"]>,
) {
  const limits = [
    { token: mach, limit: BigInt(daily), period: 86400 },
    { token: feeToken, limit: feeCap, period: undefined },
  ] as const;
  const accounts = Accounts.create({
    chain: tempo.id,
    clientId: "cli:t3-code",
    store: Store.memory(),
    plugins: [device({ onCode })],
  });
  const session = await accounts.device.signIn({
    signal,
    device: "T3 Code · Pi",
    accessKey: { expiry: "30d", limits, scopes },
  });
  const access = session.accessKey;
  if (!access?.privateKey || access.chainId !== tempo.id) throw new Error("Missing Tempo key");
  const { account, privateKey: key, keyAuthorization } = access;
  const expires = Number(keyAuthorization.expiry) * 1000;
  const approved = Permissions.fromAccessKey(access);
  const calls = approved.scopes;
  if (
    approved.chainId !== tempo.id ||
    approved.limits?.length !== limits.length ||
    !limits.every(({ token, limit, period }) =>
      approved.limits?.some(
        (l) =>
          l.token.toLowerCase() === token.toLowerCase() && l.limit === limit && l.period === period,
      ),
    ) ||
    !calls ||
    calls === "any" ||
    calls.length !== scopes.length ||
    !scopes.every(({ address, selector }) =>
      calls.some(
        (call) =>
          call.address.toLowerCase() === address.toLowerCase() && call.selector === selector,
      ),
    )
  )
    throw new Error("Unexpected Tempo authorization");
  const authorization = KeyAuthorization.serialize(KeyAuthorization.fromRpc(keyAuthorization));
  return { account, key, expires, daily, authorization };
}

export async function connect(wallet: TempoWallet) {
  const account = Account.fromSecp256k1(wallet.key, { access: wallet.account });
  const transport = http(undefined, { retryCount: 0 });
  const client = createClient({ account, chain: tempo, transport });
  const accessKey = account.accessKeyAddress;
  const metadata = await Actions.accessKey.getMetadata(client, { accessKey });
  if (metadata.isRevoked) throw new Error("Tempo key revoked");
  if (metadata.address.toLowerCase() === accessKey.toLowerCase()) return { client, pending: false };
  if (metadata.address !== zeroAddress || !wallet.authorization)
    throw new Error("Unknown Tempo key");
  const auth = KeyAuthorization.deserialize(wallet.authorization);
  if (!auth.signature || auth.address.toLowerCase() !== accessKey.toLowerCase())
    throw new Error("Invalid Tempo authorization");
  const signer = Account.fromSecp256k1(wallet.key, {
    access: wallet.account,
    keyAuthorization: { ...auth, signature: auth.signature },
  });
  return { client: createClient({ account: signer, chain: tempo, transport }), pending: true };
}

export async function readDailyWindow(wallet: TempoWallet) {
  if (!wallet.daily) return;
  const { client, pending } = await connect(wallet);
  const [limit, balance] = await Promise.all([
    pending
      ? { remaining: BigInt(wallet.daily) }
      : Actions.accessKey.getRemainingLimit(client, {
          account: wallet.account,
          accessKey: client.account.accessKeyAddress,
          token: mach,
        }),
    Actions.token
      .getBalance(client, { account: wallet.account, token: mach, decimals: 6 })
      .catch(() => undefined),
  ]);
  return tempoDailyWindow(wallet.daily, limit, !pending, balance?.amount);
}

export async function register(wallet: TempoWallet, abort: AbortSignal): Promise<TempoWallet> {
  const release = await acquireTempoWallet(wallet.account, abort);
  try {
    return await registerKey(wallet, abort);
  } finally {
    release();
  }
}

async function registerKey(wallet: TempoWallet, abort: AbortSignal): Promise<TempoWallet> {
  const { client, pending } = await connect(wallet);
  if (!pending) return wallet;
  const { account, key, expires, daily } = wallet;
  const args = { token: feeToken, to: account, feeToken, amount: 0n } as const;
  const gas = (await Actions.token.transfer.estimateGas(client, args)) + 100000n;
  const maxFeePerGas = (await getGasPrice(client)) + 100000000n;
  if (gas * maxFeePerGas > feeCap * 10n ** 12n) throw new Error("Registration exceeds limit");
  abort.throwIfAborted();
  const { receipt } = await Actions.token.transferSync(client, {
    ...args,
    gas,
    maxFeePerGas,
    maxPriorityFeePerGas: 0n,
  });
  if (receipt.status !== "success") throw new Error("Registration failed");
  const { args: authorized } = Actions.accessKey.authorize.extractEvent(
    receipt.logs.filter(
      (log) => log.address.toLowerCase() === Addresses.accountKeychain.toLowerCase(),
    ),
  );
  if (
    authorized.account.toLowerCase() !== account.toLowerCase() ||
    authorized.publicKey.toLowerCase() !== client.account.accessKeyAddress.toLowerCase()
  )
    throw new Error("Registration mismatch");
  const fee = Number((receipt.gasUsed * receipt.effectiveGasPrice + 10n ** 12n - 1n) / 10n ** 12n);
  return { account, key, expires, daily, fee, registration: receipt.transactionHash };
}
