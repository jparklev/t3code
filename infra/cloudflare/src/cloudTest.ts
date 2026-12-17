// Lazy, persistent Cloudflare Containers Hand backend with warm package caches.
import { Container } from "@cloudflare/containers";
import type { DurableObjectNamespace } from "@cloudflare/workers-types";
import type { Contracts } from "nanocode-ts";
import { validCommand, validTimeout } from "../cloud-test/commands.ts";
export type CloudTestNamespace = DurableObjectNamespace<CloudTestContainer>;

export type CloudFsRequest =
  | { op: "read"; path: string }
  | { op: "readBytes"; path: string }
  | { op: "write"; path: string; contents: string }
  | { op: "writeBytes"; path: string; bytesBase64: string; append?: boolean }
  | { op: "remove"; path: string };

export type CloudFsResponse = {
  ok?: boolean;
  text?: string | null;
  bytesBase64?: string | null;
  error?: string;
};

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

// Lazy Linux container DO. Receives no Worker secrets; wakes on first Hand call and sleeps after 2m idle.
export class CloudTestContainer extends Container<unknown> {
  override defaultPort = 8080;
  override sleepAfter = "2m";
  override enableInternet = true;
  override envVars = {};

  private queue: Promise<unknown> = Promise.resolve();
  private syncedRevision: string | null = null;

  override onStart() {
    this.syncedRevision = null;
  }

  override onStop() {
    this.syncedRevision = null;
  }

  override onError(error: unknown) {
    this.syncedRevision = null;
    throw error;
  }

  async hasSyncedRevision(revision: string): Promise<boolean> {
    if (this.syncedRevision !== revision) return false;
    const state = await this.getState().catch(() => null);
    if (state?.status === "healthy") return true;
    this.syncedRevision = null;
    return false;
  }

  override async fetch() {
    return new Response(null, { status: 405 });
  }

  private enqueue<T>(run: () => Promise<T>): Promise<T> {
    const next = this.queue.then(run);
    this.queue = next.catch(() => undefined);
    return next;
  }

  async syncWorkspace(
    body: ReadableStream<Uint8Array>,
    revision?: string,
  ): Promise<{ ok: boolean; error?: string }> {
    return this.enqueue(async () => {
      const response = await this.containerFetch("http://runner.internal/sync", {
        method: "POST",
        headers: { "content-type": "application/octet-stream" },
        body,
      });
      const result = (await response
        .json()
        .catch(() => ({ ok: false, error: `HTTP ${response.status}` }))) as {
        ok: boolean;
        error?: string;
      };
      this.syncedRevision = result.ok ? (revision ?? null) : null;
      return result;
    });
  }

  async fs(request: CloudFsRequest): Promise<CloudFsResponse> {
    return this.enqueue(async () => {
      const response = await this.containerFetch("http://runner.internal/fs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(request),
      });
      return (await response
        .json()
        .catch(() => ({ error: `HTTP ${response.status}` }))) as CloudFsResponse;
    });
  }

  async exec(request: {
    command: string;
    cwd?: string;
    timeout_ms?: number | null;
    stdin?: string;
  }): Promise<Contracts.ShellOutput> {
    const seconds = Math.min(Math.max(10, Math.ceil((request.timeout_ms ?? 120_000) / 1000)), 900);
    if (!validCommand(request.command) || !validTimeout(seconds))
      return failure("Invalid command or timeout.");
    return this.enqueue(() =>
      this.executeJson(request.command, request.cwd ?? ".", seconds, request.stdin),
    );
  }

  private async executeJson(
    command: string,
    cwd: string,
    seconds: number,
    stdin?: string,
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
        headers: { "content-type": "application/json" },
        body: JSON.stringify({
          command,
          cwd,
          timeout_ms: seconds * 1000,
          ...(stdin === undefined ? {} : { stdin }),
        }),
        signal: controller.signal,
      });
      const text = await response.text();
      const parsed = parseShellOutput(text);
      if (parsed) return parsed;
      return failure(
        !response.ok
          ? text.trim().slice(0, 512) || `Cloud container returned HTTP ${response.status}.`
          : "Cloud container returned an invalid response.",
      );
    } catch (error) {
      if (timedOut) return failure("Timed out.", 124, true);
      return failure(
        error instanceof Error && error.message.trim()
          ? error.message.trim().slice(0, 512)
          : "Cloud container execution failed.",
      );
    } finally {
      clearTimeout(timer);
    }
  }
}

export default {
  fetch() {
    return new Response(null, { status: 404 });
  },
};
