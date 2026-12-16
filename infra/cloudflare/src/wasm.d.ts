declare module "*.wasm" {
  const module: WebAssembly.Module;
  export default module;
}

declare module "*schema.json" {
  const ddl: readonly string[];
  export default ddl;
}
