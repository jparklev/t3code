// From a trusted checkout, feed an explicit NUL-separated file list on stdin.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeOS from "node:os";
import { unpack } from "./cloud-test/commands.ts";

const [, , origin, project] = process.argv;
if (!origin || new URL(origin).protocol !== "https:" || !/^[a-f0-9-]{36}$/.test(project))
  throw new Error("Usage: git ls-files -z | node seed.mjs HTTPS_ORIGIN PROJECT_UUID");
const contents = [],
  files = [];
let size = 0;
for (const path of new TextDecoder("utf-8", { fatal: true })
  .decode(NodeFS.readFileSync(0))
  .split("\0")
  .filter(Boolean)) {
  const stat = NodeFS.lstatSync(path);
  if (
    !stat.isFile() ||
    NodeFS.realpathSync(path) !== NodePath.join(process.cwd(), path) ||
    path.split("/").some((p) => !p || p === "." || p === "..")
  )
    throw new Error("Expected plain project files.");
  size += stat.size;
  if (size > 16 * 1024 * 1024) throw new Error("Seed exceeds 16 MiB.");
  contents.push(NodeFS.readFileSync(path));
  files.push({ path, size: stat.size, mode: stat.mode & 0o777 });
}
const data = Buffer.concat(contents);
const hash = NodeCrypto.createHash("sha256").update(data).digest("hex");
const body = Buffer.concat([
  Buffer.from(JSON.stringify({ packs: [{ hash, files }], removed: [] }) + "\n"),
  data,
]);
if (!files.length || body.length > 16 * 1024 * 1024)
  throw new Error("Expected a non-empty checkout under 16 MiB.");
await unpack(body);
const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodePath.join(NodeOS.homedir(), ".config/t3-cloudflare/admin.json"), "utf8"),
);
const response = await fetch(new URL("/admin/projects/" + project + "/seed", origin), {
  method: "POST",
  redirect: "error",
  headers: { authorization: "Bearer " + T3_ADMIN },
  body,
});
if (!response.ok)
  throw new Error(
    "Seed failed (" + response.status + "). Choose an empty project and verify the file list.",
  );
console.log("Seeded", (await response.json()).count, "files,", size, "bytes");
