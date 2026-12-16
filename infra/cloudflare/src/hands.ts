import type { DurableObjectNamespace } from "@cloudflare/workers-types";
import { Contracts, Remote } from "nanocode-ts";
import type { HandRelay } from "nanocode-ts/cloudflare";

const maxFrameBytes = 4 * 1024 * 1024;
const wire = { upgrade: "websocket", [Remote.wireHeader]: Remote.wireProtocol };
const brainUrl = "https://relay.internal/?role=brain";

export type AttachedHands = {
  readonly attached: readonly { connection: string; hand: string }[];
  readonly remote: NonNullable<Contracts.RuntimeOptions["remote"]>;
};

export async function connectHands(
  relays: DurableObjectNamespace<HandRelay>,
  names: readonly string[],
): Promise<AttachedHands> {
  const executors = new Map<string, Remote.Executor>();
  const attached: { connection: string; hand: string }[] = [];

  await Promise.all(
    names.map(async (name) => {
      const executor = await Remote.connect(
        async () => {
          const { webSocket } = await relays.getByName(name).fetch(brainUrl, { headers: wire });
          if (!webSocket) throw new Error("Hand relay refused brain connection");
          webSocket.accept();
          return webSocket as unknown as Contracts.MessageSocket;
        },
        { max_frame_bytes: maxFrameBytes, timeout_ms: 5000 },
      ).catch(() => undefined);
      if (!executor) return;
      if (executor.catalog && Remote.toolsOnly(executor.catalog)) {
        await executor.dispose().catch(() => {});
        return;
      }
      executors.set(name, executor);
      attached.push({ connection: name, hand: name });
    }),
  );

  attached.sort((a, b) => a.hand.localeCompare(b.hand));

  const remote: NonNullable<Contracts.RuntimeOptions["remote"]> = {
    failed: () => Array.from(executors.values()).every((executor) => Boolean(executor.failure)),
    async execute(request, id) {
      const op = (request as { op?: string }).op;
      const connection = (request as { connection?: string }).connection;
      if (op === "remote_recover") return { status: "missing" };
      if (op === "remote_record") return null;
      const executor = connection ? executors.get(connection) : undefined;
      if (!executor) throw new Contracts.RemoteRefusalError("hand is not connected");
      return executor.execute(request, id);
    },
    cancel(id) {
      for (const executor of executors.values()) executor.cancel(id);
    },
    async dispose() {
      await Promise.all(
        Array.from(executors.values(), (executor) => executor.dispose().catch(() => {})),
      );
      executors.clear();
    },
  };

  return { attached, remote };
}
