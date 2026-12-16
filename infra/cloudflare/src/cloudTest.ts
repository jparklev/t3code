// Lazy, ephemeral Cloudflare Containers fallback with normal package-install egress.
import { Container } from "@cloudflare/containers";
import type { DurableObjectNamespace } from "@cloudflare/workers-types";
import type { Contracts } from "nanocode-ts";
import { validCommand, validTimeout } from "../cloud-test/commands.ts";
export type CloudTestNamespace = DurableObjectNamespace<CloudTestContainer>;

const failure = (stderr: string, exitCode = 1, truncated = false): Contracts.ShellOutput => ({
  exit_code: exitCode,
  stdout: "",
  stderr,
  truncated,
});

function parseShellOutput(raw: string): Contracts.ShellOutput | null {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (!parsed || typeof parsed !== "object") return null;
    const candidate = parsed as Record<string, unknown>;
    if (
      typeof candidate.stdout !== "string" ||
      typeof candidate.stderr !== "string" ||
      typeof candidate.exit_code !== "number" ||
      typeof candidate.truncated !== "boolean"
    ) {
      return null;
    }
    return {
      stdout: candidate.stdout,
      stderr: candidate.stderr,
      exit_code: candidate.exit_code,
      truncated: candidate.truncated,
    };
  } catch {
    return null;
  }
}

// Ephemeral Linux container DO. Receives no Worker secrets and destroys its microVM after each run.
export class CloudTestContainer extends Container<unknown> {
  override defaultPort = 8080;
  override sleepAfter = "2m";
  override enableInternet = true;
  override envVars = {};

  private queue: Promise<unknown> = Promise.resolve();

  override async fetch() {
    return new Response(null, { status: 405 });
  }

  async runProject(
    command: string,
    seconds: number,
    body: ReadableStream<Uint8Array>,
  ): Promise<Contracts.ShellOutput> {
    if (!validCommand(command) || !validTimeout(seconds))
      return failure("Invalid command or timeout.");
    const run = this.queue.then(() => this.execute(command, seconds, body));
    this.queue = run.catch(() => undefined);
    return run;
  }

  private async execute(
    command: string,
    seconds: number,
    body: ReadableStream<Uint8Array>,
  ): Promise<Contracts.ShellOutput> {
    const controller = new AbortController();
    let timedOut = false;
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound container cold-start and command execution.
    const timer = setTimeout(
      () => {
        timedOut = true;
        controller.abort();
      },
      (seconds + 120) * 1000,
    );

    try {
      const response = await this.containerFetch("http://runner.internal/run", {
        method: "POST",
        headers: {
          "content-type": "application/octet-stream",
          "x-command": command,
          "x-timeout": String(seconds),
        },
        body,
        signal: controller.signal,
      });
      const text = await response.text();
      const parsed = parseShellOutput(text);
      if (parsed) return parsed;
      if (!response.ok) {
        return failure(
          text.trim().slice(0, 512) || `Cloud container returned HTTP ${response.status}.`,
        );
      }
      return failure("Cloud container returned an invalid response.");
    } catch (error) {
      if (timedOut) {
        return failure(`Cloud container timed out after ${seconds}s.`, 124, true);
      }
      return failure(error instanceof Error ? error.message : "Cloud container unavailable.");
    } finally {
      clearTimeout(timer);
      await this.destroy().catch(() => undefined);
    }
  }
}

export default {
  fetch() {
    return new Response(null, { status: 404 });
  },
};
