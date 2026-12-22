import { describe, expect, it } from "vite-plus/test";
import { planRequest } from "./planRequest.ts";

describe("planRequest", () => {
  const bytes = new TextEncoder().encode('{"model":"x"}');
  // Nanocode sends short conversations as bytes and long ones as a stream.
  it.each([
    ["bytes", bytes],
    ["a stream", new Blob([bytes]).stream()],
  ])("sends %s whole", async (_, body) => {
    const request = await planRequest(
      "antigravity",
      { endpoint: "https://model.test/", headers: [], body },
      new AbortController().signal,
    );
    expect(await request.text()).toBe('{"model":"x"}');
  });
});
