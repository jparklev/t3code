import type { R2Bucket } from "@cloudflare/workers-types";
import { describe, expect, it } from "vite-plus/test";
import {
  ARTIFACT_CSP,
  ArtifactQueryRunner,
  artifactHtmlKey,
  artifactMetaKey,
  parseArtifactAttachmentId,
  publishArtifact,
  serveArtifactAsset,
  signArtifactAssetUrl,
} from "./artifacts.ts";
import type { CloudTestNamespace } from "./cloudTest.ts";

function memoryBucket(): R2Bucket {
  const store = new Map<string, string>();
  return {
    async put(key: string, value: string | Uint8Array | ArrayBuffer) {
      const text =
        typeof value === "string"
          ? value
          : new TextDecoder().decode(value instanceof Uint8Array ? value : new Uint8Array(value));
      store.set(key, text);
      return null;
    },
    async get(key: string) {
      const text = store.get(key);
      if (text === undefined) return null;
      return {
        async text() {
          return text;
        },
        async json() {
          return JSON.parse(text) as unknown;
        },
      };
    },
    async head(key: string) {
      return store.has(key) ? { key } : null;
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
    expect(servedHtml).toMatch(/--plot-background:\s*var\(--popover\)/);
    expect(servedHtml).toContain("stroke:var(--border)");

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
    const published = (await publishArtifact(bucket, PROJECT_ID, {
      title: "Live Explorer",
      html: "<div>explorer</div>",
      height: 300,
      queries: {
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
});
