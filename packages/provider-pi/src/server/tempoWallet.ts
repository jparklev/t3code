import { Accounts, Permissions, Store } from "accounts/lite";
import { device, viem } from "accounts/plugins";
import { http } from "viem";
import { getGasPrice } from "viem/actions";
import { tempo } from "viem/chains";
import { Actions, Addresses, Scopes, Selectors } from "viem/tempo";
import { mach, type TempoWallet } from "./tempoAuth.ts";

const feeToken = Addresses.pathUsd;
const reserve = Scopes.contract(Addresses.tip20ChannelReserve, Selectors.tip20ChannelReserve);

const feeCap = 6000n;
const limits = [
  { token: mach, limit: 10000n },
  { token: feeToken, limit: feeCap },
] as const;
const scopes = [Scopes.tip20(feeToken).transfer(), reserve.open()];

export async function signIn(signal: AbortSignal, onCode: NonNullable<device.Options["onCode"]>) {
  const accounts = Accounts.create({
    chain: tempo.id,
    clientId: "cli:t3-code",
    store: Store.memory(),
    plugins: [
      device({ onCode }),
      viem({ chain: tempo, transport: http(undefined, { retryCount: 0 }) }),
    ],
  });
  const session = await accounts.device.signIn({
    signal,
    device: "T3 Code · Pi",
    accessKey: { expiry: "1h", limits, scopes },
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
    !limits.every(({ token, limit }) =>
      approved.limits?.some(
        (l) => l.token.toLowerCase() === token.toLowerCase() && l.limit === limit && !l.period,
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
  return {
    expires,
    async register(abort: AbortSignal): Promise<TempoWallet> {
      const client = accounts.viem({ retry: false, session });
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
        authorized.publicKey.toLowerCase() !== keyAuthorization.keyId.toLowerCase()
      )
        throw new Error("Registration mismatch");
      const fee = Number(
        (receipt.gasUsed * receipt.effectiveGasPrice + 10n ** 12n - 1n) / 10n ** 12n,
      );
      return { account, key, expires, fee, registration: receipt.transactionHash };
    },
  };
}
