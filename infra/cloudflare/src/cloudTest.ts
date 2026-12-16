// Lazy, ephemeral Cloudflare Containers fallback for isolated offline native tests.
import { Container } from "@cloudflare/containers";
import type { DurableObjectNamespace } from "@cloudflare/workers-types";
import type { Contracts } from "nanocode-ts";
import type { File } from "./machine.ts";

const CLOUD_TEST_COMMANDS = ["cargo test", "node --test"] as const;
const CLOUD_TEST_LIMITS = {
  maxFiles: 1024,
  maxPathLength: 512,
  maxCheckoutBytes: 2 * 1024 * 1024,
  maxBodyBytes: 4 * 1024 * 1024,

  timeoutMs: 45_000,
} as const;

const SHA256_HEX = /^[0-9a-f]{64}$/;
const BASE64_RE = /^[A-Za-z0-9+/]*={0,2}$/;

export type CloudTestNamespace = DurableObjectNamespace<CloudTestContainer>;

const failure = (stderr: string, exitCode = 1, truncated = false): Contracts.ShellOutput => ({
  exit_code: exitCode,
  stdout: "",
  stderr,
  truncated,
});

function validateJob(command: string, files: readonly File[]): string | null {
  if (!CLOUD_TEST_COMMANDS.includes(command as (typeof CLOUD_TEST_COMMANDS)[number])) {
    return "Only 'cargo test' and 'node --test' are allowed.";
  }
  if (!Array.isArray(files) || files.length > CLOUD_TEST_LIMITS.maxFiles) {
    return "Too many files or path too long.";
  }
  const seen = new Set<string>();
  let totalBytes = 0;
  for (const file of files) {
    if (
      !file ||
      typeof file.path !== "string" ||
      file.path.length === 0 ||
      file.path.length > CLOUD_TEST_LIMITS.maxPathLength ||
      file.path.includes("\0") ||
      file.path.includes("\\") ||
      file.path.split("/").some((part: string) => !part || part === "." || part === "..")
    ) {
      return "Invalid file path.";
    }
    if (seen.has(file.path)) return "Duplicate file path.";
    seen.add(file.path);
    if (typeof file.hash !== "string" || !SHA256_HEX.test(file.hash)) {
      return "Invalid file hash.";
    }
    if (typeof file.data !== "string" || file.data.length % 4 !== 0 || !BASE64_RE.test(file.data)) {
      return "Invalid base64 file data.";
    }
    const padding = file.data.endsWith("==") ? 2 : file.data.endsWith("=") ? 1 : 0;
    totalBytes += (file.data.length / 4) * 3 - padding;
    if (totalBytes > CLOUD_TEST_LIMITS.maxCheckoutBytes) {
      return "Native test checkout exceeds 2 MiB.";
    }
  }
  return null;
}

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

// Ephemeral, offline container DO. Receives no Worker secrets and destroys its microVM after each run.
export class CloudTestContainer extends Container<unknown> {
  override defaultPort = 8080;
  override sleepAfter = "30s";
  override enableInternet = false;
  override envVars = {};

  private queue: Promise<unknown> = Promise.resolve();

  override async fetch() {
    return new Response(null, { status: 405 });
  }

  async runTest(command: string, files: File[]): Promise<Contracts.ShellOutput> {
    const invalid = validateJob(command, files);
    if (invalid) return failure(invalid);

    const payload = JSON.stringify({ command, files });
    if (new TextEncoder().encode(payload).byteLength > CLOUD_TEST_LIMITS.maxBodyBytes) {
      return failure("Native test payload exceeds 4 MiB.");
    }

    const run = this.queue.then(() => this.execute(payload));
    this.queue = run.catch(() => undefined);
    return run;
  }

  private async execute(payload: string): Promise<Contracts.ShellOutput> {
    const controller = new AbortController();
    let timedOut = false;
    // oxlint-disable-next-line effecttsgo/global-timers -- Bound container cold-start and test execution.
    const timer = setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, CLOUD_TEST_LIMITS.timeoutMs);

    try {
      const response = await this.containerFetch("http://runner.internal/run", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: payload,
        signal: controller.signal,
      });
      const text = await response.text();
      const parsed = parseShellOutput(text);
      if (parsed) return parsed;
      if (!response.ok) {
        return failure(
          text.trim().slice(0, 512) || `Cloud test runner returned HTTP ${response.status}.`,
        );
      }
      return failure("Cloud test runner returned an invalid response.");
    } catch (error) {
      if (timedOut) {
        return failure("Cloud test runner timed out.", 124, true);
      }
      return failure(error instanceof Error ? error.message : "Cloud test runner unavailable.");
    } finally {
      clearTimeout(timer);
      await this.destroy().catch(() => undefined);
    }
  }
}
