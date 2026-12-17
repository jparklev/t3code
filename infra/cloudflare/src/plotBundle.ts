let cached: string | undefined;

export async function getPlotScripts(): Promise<string> {
  if (cached !== undefined) return cached;
  const bundle = (await import("../plot-bundle.json", { with: { type: "json" } })).default;
  cached = `<script>${bundle.d3}</script><script>${bundle.plot}</script>`;
  return cached;
}
