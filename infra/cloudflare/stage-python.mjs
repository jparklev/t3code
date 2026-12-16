import * as NodeFSP from "node:fs/promises";

const source = "node_modules/nanocode-ts/dist/python.data";
const target = "public-python/nanocode-ts/python.data";
const size = await NodeFSP.stat(source).then(
  (file) => file.size,
  () => undefined,
);
if (size === undefined) throw new Error(`Missing ${source}`);
if (size > 25 * 1024 * 1024)
  throw new Error(`${source} is ${size} bytes, over the 25 MiB Cloudflare asset limit`);
await NodeFSP.rm("public-python", { force: true, recursive: true });
await NodeFSP.mkdir("public-python/nanocode-ts", { recursive: true });
await NodeFSP.copyFile(source, target);
