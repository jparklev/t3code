import { EnvironmentId } from "@t3tools/contracts/baseSchemas";
import { DEFAULT_SERVER_SETTINGS, type ServerSettings } from "@t3tools/contracts/settings";
import { applyServerSettingsPatch } from "@t3tools/shared/serverSettings";
import * as AsyncResult from "effect/reactivity/AsyncResult";
import { describe, expect, it } from "vite-plus/test";

import type { ProvidersEnvironment } from "./providersMatrix.ts";
import {
  buildUsageSourceRows,
  changeUsageSourceKind,
  saveUsageSource,
  usageSourceForm,
  usageSourceId,
  usageSourceView,
} from "./usageSources.ts";

describe("adding usage limit sources", () => {
  it.each([["http://proxy.test:8318/hub-a", "http://proxy.test:8318/hub-b"]])(
    "retains saved configurations for %s and %s",
    (firstUrl, secondUrl) => {
      let settings: ServerSettings = DEFAULT_SERVER_SETTINGS;
      const sources = [
        [firstUrl, "First hub", "first-key"],
        [secondUrl, "Second hub", "second-key"],
        [`${secondUrl}/extra`, "Third hub", "third-key"],
      ] as const;
      for (const [url, label, managementKey] of sources) {
        const id = usageSourceId(url, settings.usageLimitSources);
        settings = applyServerSettingsPatch(settings, {
          usageLimitSources: {
            [id]: { kind: "cliproxy", url, label, managementKey, enabled: true },
          },
        });
      }
      expect(Object.values(settings.usageLimitSources)).toEqual(
        sources.map(([url, label, managementKey]) => ({
          kind: "cliproxy",
          url,
          label,
          managementKey,
          enabled: true,
        })),
      );
    },
  );
});

describe("editing a usage limit source", () => {
  const url = "https://hub.test";
  const environment = (id: string, managementKey: string, enabled: boolean) =>
    ({
      environmentId: EnvironmentId.make(id),
      label: id,
      machine: "laptop",
      online: true,
      canManage: true,
      canWriteSettings: true,
      providers: [],
      config: {
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          usageLimitSources: { [`${id}-hub`]: { kind: "http", url, managementKey, enabled } },
        },
      },
    }) as unknown as ProvidersEnvironment;
  const environments = [environment("a", "marker-a", false), environment("b", "marker-b", true)];
  const [row] = buildUsageSourceRows(environments);

  it.each([
    { patch: { label: "Work" }, keys: ["marker-a", "marker-b"], asksAgain: false },
    { patch: { url: "https://other.test" }, keys: ["", ""], asksAgain: true },
  ])("keeps each environment's own key and switch: $patch", async ({ patch, keys, asksAgain }) => {
    const form = { ...usageSourceForm(environments, row!), ...patch };
    const view = usageSourceView(form, environments);
    expect(view.keyNote !== null).toBe(asksAgain);
    const written: unknown[] = [];
    await saveUsageSource(
      view.targets.chosen,
      form,
      view.source!,
      (id) =>
        environments.find(({ environmentId }) => environmentId === id)?.config?.settings
          .usageLimitSources,
      async (_, { usageLimitSources }) => {
        written.push(usageLimitSources);
        return AsyncResult.success(null);
      },
    );
    const saved = { kind: "http", url, ...patch };
    expect(written).toEqual([
      { "a-hub": { ...saved, managementKey: keys[0], enabled: false } },
      { "b-hub": { ...saved, managementKey: keys[1], enabled: true } },
    ]);
  });

  it("saves OpenRouter preset as kind http and reopens it as openrouter", () => {
    const emptyEnv = {
      environmentId: EnvironmentId.make("env-1"),
      label: "env-1",
      machine: "laptop",
      online: true,
      canManage: true,
      canWriteSettings: true,
      providers: [],
      config: { settings: DEFAULT_SERVER_SETTINGS },
    } as unknown as ProvidersEnvironment;
    const opened = {
      ...usageSourceForm([emptyEnv], null),
      kind: "openrouter" as const,
      key: { sourceId: null, text: "sk-or-v1-test" },
    };
    const view = usageSourceView(opened, [emptyEnv]);
    expect(view.problems.size).toBe(0);
    expect(view.source).toEqual({
      kind: "http",
      label: "OpenRouter",
      url: "https://openrouter.ai/api/v1/credits",
      managementKey: "sk-or-v1-test",
      enabled: true,
    });

    const savedEnv = {
      ...emptyEnv,
      config: {
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          usageLimitSources: { "http-openrouter.ai": view.source! },
        },
      },
    } as unknown as ProvidersEnvironment;
    const [savedRow] = buildUsageSourceRows([savedEnv]);
    expect(savedRow?.kind).toBe("openrouter");
    expect(usageSourceForm([savedEnv], savedRow!).kind).toBe("openrouter");
  });

  it("clears the typed key when switching source type while preserving the typed URL", () => {
    const emptyEnv = {
      environmentId: EnvironmentId.make("env-1"),
      label: "env-1",
      machine: "laptop",
      online: true,
      canManage: true,
      canWriteSettings: true,
      providers: [],
      config: { settings: DEFAULT_SERVER_SETTINGS },
    } as unknown as ProvidersEnvironment;
    const withHubSecret = {
      ...usageSourceForm([emptyEnv], null),
      url: "https://hub.example.ts.net:8318",
      key: { sourceId: null, text: "hub-secret-key" },
    };
    const switched = changeUsageSourceKind(withHubSecret, "openrouter");
    expect(switched.kind).toBe("openrouter");
    expect(switched.key).toEqual({ sourceId: null, text: "" });
    expect(switched.url).toBe("https://hub.example.ts.net:8318");
  });

  it("preserves a legacy openrouter.ai URL on edit and blocks duplicate OpenRouter sources", () => {
    const envWithLegacyKeyUrl = {
      environmentId: EnvironmentId.make("env-1"),
      label: "env-1",
      machine: "laptop",
      online: true,
      canManage: true,
      canWriteSettings: true,
      providers: [],
      config: {
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          usageLimitSources: {
            "http-openrouter": {
              kind: "http" as const,
              label: "OpenRouter",
              url: "https://openrouter.ai/api/v1/key",
              managementKey: "stored-marker",
              enabled: true,
            },
          },
        },
      },
    } as unknown as ProvidersEnvironment;

    const [row] = buildUsageSourceRows([envWithLegacyKeyUrl]);
    expect(row?.kind).toBe("openrouter");
    const editForm = { ...usageSourceForm([envWithLegacyKeyUrl], row!), label: "Team OpenRouter" };
    const editView = usageSourceView(editForm, [envWithLegacyKeyUrl]);
    expect(editView.problems.size).toBe(0);
    expect(editView.source?.url).toBe("https://openrouter.ai/api/v1/key");

    const addAnother = {
      ...usageSourceForm([envWithLegacyKeyUrl], null),
      kind: "openrouter" as const,
      key: { sourceId: null, text: "sk-or-v1-second" },
    };
    const addView = usageSourceView(addAnother, [envWithLegacyKeyUrl]);
    expect(addView.problems.get("url")).toBe("OpenRouter is already added on this environment.");
  });
});

it("lists a loopback quota source once per environment", () => {
  const environment = (id: string, url: string) =>
    ({
      environmentId: EnvironmentId.make(id),
      label: id,
      online: true,
      config: {
        settings: {
          ...DEFAULT_SERVER_SETTINGS,
          usageLimitSources: { quota: { kind: "http", url, managementKey: "", enabled: true } },
        },
      },
    }) as unknown as ProvidersEnvironment;
  const targets = (url: string) =>
    buildUsageSourceRows([environment("a", url), environment("b", url)]).map(({ cells }) =>
      cells.map((cell) => cell.environment.environmentId),
    );
  expect(targets("https://quota.test/quota")).toEqual([["a", "b"]]);
  expect(targets("http://127.0.0.1:9000/quota")).toEqual([["a"], ["b"]]);
});
