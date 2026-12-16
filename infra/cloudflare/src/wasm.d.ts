declare module "*.wasm" {
  const module: WebAssembly.Module;
  export default module;
}

declare module "*schema.json" {
  const ddl: readonly string[];
  export default ddl;
}

declare module "cloudflare:workers" {
  export const WorkerEntrypoint: typeof import("@cloudflare/workers-types").CloudflareWorkersModule.WorkerEntrypoint;
  export const DurableObject: typeof import("@cloudflare/workers-types").CloudflareWorkersModule.DurableObject;
}
