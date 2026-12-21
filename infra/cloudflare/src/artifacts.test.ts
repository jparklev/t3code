import type { R2Bucket } from "@cloudflare/workers-types";
import { describe, expect, it } from "vite-plus/test";
import {
  ARTIFACT_CSP,
  ArtifactQueryRunner,
  artifactHtmlKey,
  artifactMetaKey,
  copyFromHand,
  listArtifacts,
  makeParents,
  normalizeWorkspaceAssetPath,
  parseArtifactAttachmentId,
  previewMimeType,
  publishArtifact,
  serveArtifactAsset,
  signArtifactAssetUrl,
  signWorkspaceAssetUrl,
} from "./artifacts.ts";
import type { CloudTestNamespace } from "./cloudTest.ts";

function memoryBucket(): R2Bucket {
  const store = new Map<string, { text: string; customMetadata?: Record<string, string> }>();
  return {
    async put(
      key: string,
      value: string | Uint8Array | ArrayBuffer,
      options?: { customMetadata?: Record<string, string> },
    ) {
      const text =
        typeof value === "string"
          ? value
          : new TextDecoder().decode(value instanceof Uint8Array ? value : new Uint8Array(value));
      store.set(key, {
        text,
        ...(options?.customMetadata ? { customMetadata: options.customMetadata } : {}),
      });
      return null;
    },
    async get(key: string) {
      const entry = store.get(key);
      if (entry === undefined) return null;
      return {
        async text() {
          return entry.text;
        },
        async json() {
          return JSON.parse(entry.text) as unknown;
        },
        async arrayBuffer() {
          return new TextEncoder().encode(entry.text).buffer;
        },
      };
    },
    async head(key: string) {
      return store.has(key) ? { key } : null;
    },
    async list(options?: { prefix?: string; limit?: number }) {
      const prefix = options?.prefix ?? "";
      const objects = Array.from(store.entries())
        .filter(([key]) => key.startsWith(prefix))
        .slice(0, options?.limit ?? 1000)
        .map(([key, entry]) => ({
          key,
          uploaded: { getTime: () => 1_700_000_000_000 },
          customMetadata: entry.customMetadata,
        }));
      return { objects, truncated: false };
    },
  } as unknown as R2Bucket;
}

const PROJECT_ID = "12345678-1234-4123-8123-123456789abc";

describe("cloudflare live artifacts", () => {
  it("publishes HTML with bootstrap + inlined Observable Plot + D3 and serves it with strict CSP", async () => {
    const bucket = memoryBucket();
    const published = (await publishArtifact(bucket, PROJECT_ID, {
      title: "Block Times",
      html: "<div id='chart'></div><script>window.Plot && window.d3 && window.t3</script>",
      height: 360,
      libraries: ["plot"],
      queries: {
        latest: {
          cmd: "node -e 'console.log(JSON.stringify({ ok: true }))'",
          params: { limit: "number" },
        },
      },
    })) as {
      htmlRender: {
        attachmentId: string;
        title: string;
        height: number;
        artifact: { projectId: string; artifactId: string };
      };
    };

    const { artifactId } = published.htmlRender.artifact;
    expect(parseArtifactAttachmentId(published.htmlRender.attachmentId)).toEqual({
      projectId: PROJECT_ID,
      artifactId,
    });

    const htmlObj = await bucket.get(artifactHtmlKey(PROJECT_ID, artifactId));
    const htmlText = await htmlObj!.text();
    expect(htmlText).toContain('id="t3-theme"');
    expect(htmlText).toContain("t3/query");
    expect(htmlText).toContain("Plot");
    expect(htmlText).toContain("d3");

    const metaObj = await bucket.get(artifactMetaKey(PROJECT_ID, artifactId));
    expect(await metaObj!.json()).toMatchObject({
      projectId: PROJECT_ID,
      artifactId,
      title: "Block Times",
      libraries: ["plot"],
    });

    const secret = "test-signing-secret";
    const signed = await signArtifactAssetUrl(secret, PROJECT_ID, artifactId, "Block Times.html");
    expect(signed.relativeUrl).toMatch(
      /^\/api\/assets\/[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\/Block-Times\.html$/,
    );

    const res = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${signed.relativeUrl}` },
      bucket,
      secret,
    );
    expect(res.status).toBe(200);
    expect(res.headers.get("Content-Security-Policy")).toBe(ARTIFACT_CSP);
    const servedHtml = await res.text();
    expect(servedHtml).toBe(htmlText);
    expect(servedHtml).toMatch(/--plot-background:\s*var\(--background\)/);
    expect(servedHtml).toMatch(/\[aria-label=tip\][^}]*--plot-background:\s*var\(--popover\)/);
    expect(servedHtml).toContain("var(--muted-foreground)");

    const fullscreenRes = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${signed.relativeUrl}?t3-fullscreen=` },
      bucket,
      secret,
    );
    expect(fullscreenRes.status).toBe(200);
    expect((await fullscreenRes.text()).length).toBeGreaterThan(htmlText.length);

    const tampered = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${signed.relativeUrl.replace(".", "x.")}` },
      bucket,
      secret,
    );
    expect(tampered.status).toBe(403);

    const expired = await signArtifactAssetUrl(secret, PROJECT_ID, artifactId, "x.html", -1000);
    const expiredRes = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${expired.relativeUrl}` },
      bucket,
      secret,
    );
    expect(expiredRes.status).toBe(403);
  });

  it("dispatches declared connector and container stdin queries and rejects undeclared inputs", async () => {
    const bucket = memoryBucket();
    const page = { title: "Live Explorer", html: "<div>explorer</div>", height: 300 };
    const published = (await publishArtifact(bucket, PROJECT_ID, {
      ...page,
      queries: {
        waiting: { tool: "t3_thread_list", input: { query: "", needsUser: true } },
        uptime: { hand: "lab-1", cmd: "uptime" },
        docs: {
          connector: "docs__search",
          input: { scope: "workers" },
          params: { q: "string" },
        },
        compute: {
          cmd: "cat",
          params: { n: "number", flag: "boolean" },
        },
      },
    })) as { htmlRender: { artifact: { artifactId: string } } };
    const { artifactId } = published.htmlRender.artifact;

    const connectorCalls: unknown[] = [];
    const execCalls: unknown[] = [];
    const runner = new ArtifactQueryRunner();
    const deps = {
      bucket,
      cloudTest: {
        getByName: () => ({
          syncWorkspace: async () => ({ ok: true }),
          exec: async (req: { command: string; stdin?: string }) => {
            execCalls.push(req);
            return {
              exit_code: 0,
              stdout: JSON.stringify({ echoed: JSON.parse(req.stdin ?? "{}") }),
              stderr: "",
              truncated: false,
            };
          },
        }),
      } as unknown as CloudTestNamespace,
      callConnector: async (_projectId: string, name: string, input: unknown) => {
        connectorCalls.push({ name, input });
        return { result: JSON.stringify({ hits: 3 }) };
      },
      currentRevision: async () => null,
      fleet: async (tool: string, input: unknown) => ({ tool, input }),
      runOnHand: async (hand: string, cmd: string) => ({
        ok: true,
        output: `{"ran":"${hand} ${cmd}"}`,
      }),
    };

    const mcpRes = await runner.run(PROJECT_ID, artifactId, "docs", { q: "r2" }, deps);
    expect(mcpRes).toEqual({ data: { hits: 3 }, truncated: false });
    expect(connectorCalls).toEqual([
      { name: "docs__search", input: { q: "r2", scope: "workers" } },
    ]);

    const cmdRes = await runner.run(PROJECT_ID, artifactId, "compute", { n: 42, flag: true }, deps);
    expect(cmdRes).toEqual({ data: { echoed: { n: 42, flag: true } }, truncated: false });
    expect(execCalls).toEqual([
      {
        command: "cat",
        cwd: ".",
        timeout_ms: 30_000,
        stdin: JSON.stringify({ n: 42, flag: true }),
      },
    ]);

    expect(await runner.run(PROJECT_ID, artifactId, "waiting", {}, deps)).toEqual({
      data: { tool: "t3_thread_list", input: { query: "", needsUser: true } },
      truncated: false,
    });
    expect(await runner.run(PROJECT_ID, artifactId, "uptime", {}, deps)).toEqual({
      data: { ran: "lab-1 uptime" },
      truncated: false,
    });
    for (const query of [
      { hand: "lab-1" },
      { hand: "lab-1", cmd: "cat", params: { q: "string" } },
      { tool: "machine_claim" },
      { tool: "execution_targets", cmd: "true" },
    ])
      expect(
        await publishArtifact(bucket, PROJECT_ID, { ...page, queries: { bad: query } }),
      ).toHaveProperty("error");

    await expect(runner.run(PROJECT_ID, artifactId, "unknown", {}, deps)).rejects.toThrow(
      /Unknown query/,
    );
    await expect(
      runner.run(PROJECT_ID, artifactId, "compute", { n: "not-a-number" }, deps),
    ).rejects.toThrow(/must be a number/);
    await expect(runner.run(PROJECT_ID, artifactId, "compute", { extra: 1 }, deps)).rejects.toThrow(
      /Undeclared query parameter/,
    );
  });

  it("re-syncs after container sleep, fails on sync error, locks per project, rejects truncated output, and lists artifacts", async () => {
    const bucket = memoryBucket();
    const first = (await publishArtifact(
      bucket,
      PROJECT_ID,
      {
        title: "First Chart",
        html: "<div>1</div>",
        height: 300,
        queries: { slow: { cmd: "echo ok" }, big: { cmd: "echo big" } },
      },
      "thread-alpha",
    )) as { htmlRender: { artifact: { artifactId: string } } };
    const second = (await publishArtifact(
      bucket,
      PROJECT_ID,
      {
        title: "Second Chart",
        html: "<div>2</div>",
        height: 420,
        queries: { fast: { cmd: "echo ok" } },
      },
      "thread-beta",
    )) as { htmlRender: { artifact: { artifactId: string } } };
    // Ensure distinct timestamps deterministically without wall-clock sleeps.
    const secondKey = artifactHtmlKey(PROJECT_ID, second.htmlRender.artifact.artifactId);
    const secondText = await (await bucket.get(secondKey))!.text();
    await bucket.put(secondKey, secondText, {
      customMetadata: {
        threadId: "thread-beta",
        title: "Second Chart",
        height: "420",
        createdAt: String(9_000_000_000_000),
        hasQueries: "1",
      },
    });

    // List artifacts via customMetadata newest-first, preserving threadId.
    const listed = await listArtifacts(bucket, PROJECT_ID);
    expect(listed.map((a) => [a.title, a.threadId])).toEqual([
      ["Second Chart", "thread-beta"],
      ["First Chart", "thread-alpha"],
    ]);
    expect(listed[0]).toMatchObject({
      artifactId: second.htmlRender.artifact.artifactId,
      height: 420,
      hasQueries: true,
    });

    // Legacy R2 artifact without t3-plot-v2 still receives dark-mode Plot CSS at serve time.
    const legacyId = "legacy1234567890";
    await bucket.put(
      artifactHtmlKey(PROJECT_ID, legacyId),
      "<!doctype html><head><style>[class*=plot-]{--plot-background: var(--popover)}</style></head><body></body>",
    );
    const legacySigned = await signArtifactAssetUrl("secret", PROJECT_ID, legacyId, "legacy.html");
    const legacyRes = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${legacySigned.relativeUrl}` },
      bucket,
      "secret",
    );
    expect(await legacyRes.text()).toContain("t3-plot-v2");

    // Failed sync must fail instead of falling through to exec.
    const runner = new ArtifactQueryRunner();
    let execCalled = false;
    let syncedRev: string | null = null;
    const indexJson = JSON.stringify({ links: false, packs: [] });
    const rev = Array.from(
      new Uint8Array(await crypto.subtle.digest("SHA-256", new TextEncoder().encode(indexJson))),
      (n) => n.toString(16).padStart(2, "0"),
    ).join("");
    await bucket.put(`v1/${encodeURIComponent(PROJECT_ID)}/revision/${rev}`, indexJson);
    await expect(
      runner.run(
        PROJECT_ID,
        first.htmlRender.artifact.artifactId,
        "slow",
        {},
        {
          bucket,
          cloudTest: {
            getByName: () => ({
              hasSyncedRevision: async (r: string) => syncedRev === r,
              syncWorkspace: async () => ({ ok: false, error: "disk full" }),
              exec: async () => {
                execCalled = true;
                return { exit_code: 0, stdout: "{}", stderr: "", truncated: false };
              },
            }),
          } as unknown as CloudTestNamespace,
          callConnector: async () => ({}),
          currentRevision: async () => rev,
          fleet: async (tool: string, input: unknown) => ({ tool, input }),
          runOnHand: async (hand: string, cmd: string) => ({
            ok: true,
            output: `{"ran":"${hand} ${cmd}"}`,
          }),
        },
      ),
    ).rejects.toThrow(/disk full/);
    expect(execCalled).toBe(false);

    // Container sleep (syncedRev cleared) forces re-sync; truncated output rejects; concurrent artifact on same project rejects.
    let syncCount = 0;
    let releaseSlow: (() => void) | undefined;
    let markSlowStarted: (() => void) | undefined;
    const slowStarted = new Promise<void>((resolve) => {
      markSlowStarted = resolve;
    });
    const liveDeps = {
      bucket,
      cloudTest: {
        getByName: () => ({
          hasSyncedRevision: async (r: string) => syncedRev === r,
          syncWorkspace: async (_body: unknown, r?: string) => {
            syncCount++;
            syncedRev = r ?? null;
            return { ok: true };
          },
          exec: async (req: { command: string }) => {
            if (req.command === "echo big") {
              return { exit_code: 0, stdout: "{}", stderr: "", truncated: true };
            }
            markSlowStarted?.();
            await new Promise<void>((resolve) => {
              releaseSlow = resolve;
            });
            return { exit_code: 0, stdout: '{"ok":true}', stderr: "", truncated: false };
          },
        }),
      } as unknown as CloudTestNamespace,
      callConnector: async () => ({}),
      currentRevision: async () => rev,
      fleet: async (tool: string, input: unknown) => ({ tool, input }),
      runOnHand: async (hand: string, cmd: string) => ({
        ok: true,
        output: `{"ran":"${hand} ${cmd}"}`,
      }),
    };

    const inFlight = runner.run(
      PROJECT_ID,
      first.htmlRender.artifact.artifactId,
      "slow",
      {},
      liveDeps,
    );
    await slowStarted;
    await expect(
      runner.run(PROJECT_ID, second.htmlRender.artifact.artifactId, "fast", {}, liveDeps),
    ).rejects.toThrow(/already running/);
    releaseSlow?.();
    await expect(inFlight).resolves.toEqual({ data: { ok: true }, truncated: false });
    expect(syncCount).toBe(1);

    // Simulate container 2m sleep resetting container-side revision.
    syncedRev = null;
    await expect(
      runner.run(PROJECT_ID, first.htmlRender.artifact.artifactId, "big", {}, liveDeps),
    ).rejects.toThrow(/truncated|exceeded/i);
    expect(syncCount).toBe(2);
  });

  it("normalizes, signs, and serves workspace media assets with strict headers", async () => {
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, "/workspace/shots/cf-dark.png")).toEqual({
      ok: true,
      relativePath: "shots/cf-dark.png",
    });
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, `/projects/${PROJECT_ID}/a.webp`)).toEqual({
      ok: true,
      relativePath: "a.webp",
    });
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, "./chart.svg")).toEqual({
      ok: true,
      relativePath: "chart.svg",
    });
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, "/tmp/cf-dark.png")).toEqual({
      ok: false,
      kind: "outside",
      checkedPath: "/tmp/cf-dark.png",
    });
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, "../secret.png")).toMatchObject({
      ok: false,
      kind: "invalid",
    });
    expect(normalizeWorkspaceAssetPath(PROJECT_ID, ".git/config.png")).toMatchObject({
      ok: false,
      kind: "invalid",
    });

    expect(previewMimeType("shots/cf-dark.png")).toBe("image/png");
    expect(previewMimeType("report.html")).toBe("text/html; charset=utf-8");
    expect(previewMimeType("notes.txt")).toBeNull();

    const bucket = memoryBucket();
    const secret = "ws-signing-secret";
    const pngBytes = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
    const files = new Map<string, Uint8Array>([[`${PROJECT_ID}:shots/cf-dark.png`, pngBytes]]);
    const readWorkspace = async (projectId: string, relativePath: string) =>
      files.get(`${projectId}:${relativePath}`) ?? null;

    const signed = await signWorkspaceAssetUrl(secret, PROJECT_ID, "shots/cf-dark.png");
    expect(signed.relativeUrl).toMatch(
      /^\/api\/assets\/[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\/cf-dark\.png$/,
    );
    expect(signed.sourcePath).toBe("/workspace/shots/cf-dark.png");

    const res = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${signed.relativeUrl}` },
      bucket,
      secret,
      readWorkspace,
    );
    expect(res.status).toBe(200);
    expect(res.headers.get("Content-Type")).toBe("image/png");
    expect(res.headers.get("X-Content-Type-Options")).toBe("nosniff");
    expect(res.headers.get("Content-Security-Policy")).toContain("sandbox");
    expect(res.headers.get("Content-Disposition")).toBeNull();
    expect(new Uint8Array(await res.arrayBuffer())).toEqual(pngBytes);

    const download = await signWorkspaceAssetUrl(
      secret,
      PROJECT_ID,
      "shots/cf-dark.png",
      "attachment",
    );
    const dlRes = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${download.relativeUrl}` },
      bucket,
      secret,
      readWorkspace,
    );
    expect(dlRes.status).toBe(200);
    expect(dlRes.headers.get("Content-Disposition")).toBe('attachment; filename="cf-dark.png"');

    const missing = await signWorkspaceAssetUrl(secret, PROJECT_ID, "shots/gone.png");
    const missingRes = await serveArtifactAsset(
      { method: "GET", url: `https://example.test${missing.relativeUrl}` },
      bucket,
      secret,
      readWorkspace,
    );
    expect(missingRes.status).toBe(404);
  });

  it("copies binary files from a Hand into /workspace in one call and rejects unsafe paths or oversize files", async () => {
    const written = new Map<string, Uint8Array>();
    const mp4 = new Uint8Array(64 * 1024);
    mp4.set([0x00, 0x00, 0x00, 0x20, 0x66, 0x74, 0x79, 0x70], 0);
    const deps = {
      projectId: PROJECT_ID,
      readHandBytes: async (hand: string, source: string) => {
        if (hand === "lab-1" && source === "/tmp/demo.mp4") return { bytes: mp4 };
        if (hand === "lab-1" && source === "/tmp/huge.bin")
          return { bytes: new Uint8Array(4 * 1024 * 1024 + 1) };
        return { error: "File not found." };
      },
      writeWorkspaceBytes: async (path: string, bytes: Uint8Array) => {
        written.set(path, bytes);
      },
    };

    const ok = await copyFromHand(
      { hand: "lab-1", source: "/tmp/demo.mp4", dest: "shots/demo.mp4" },
      deps,
    );
    expect(ok).toEqual({ ok: true, path: "/workspace/shots/demo.mp4", bytes: 64 * 1024 });
    expect(written.get("/workspace/shots/demo.mp4")).toEqual(mp4);

    const traversal = await copyFromHand(
      { hand: "lab-1", source: "/tmp/demo.mp4", dest: "../escape.mp4" },
      deps,
    );
    expect(traversal).toHaveProperty("error");

    const oversize = await copyFromHand(
      { hand: "lab-1", source: "/tmp/huge.bin", dest: "shots/huge.bin" },
      deps,
    );
    expect(oversize).toHaveProperty("error");

    const missing = await copyFromHand(
      { hand: "lab-1", source: "/tmp/missing.mp4", dest: "shots/missing.mp4" },
      deps,
    );
    expect(missing).toEqual({ error: "File not found." });
  });

  it("lets parallel copies share a new parent directory", async () => {
    const dirs = new Set<string>();
    const fs = {
      stat: async (path: string) => dirs.has(path),
      mkdir: async (path: string) => {
        await Promise.resolve();
        if (dirs.has(path)) throw new Error(`${path}: File exists`);
        dirs.add(path);
      },
    };
    await Promise.all(
      ["/workspace/inv/cert/a.pem", "/workspace/inv/cert/b.pem", "/workspace/inv/c.txt"].map((p) =>
        makeParents(fs, p),
      ),
    );
    expect([...dirs].toSorted()).toEqual(["/workspace/inv", "/workspace/inv/cert"]);
  });
});
