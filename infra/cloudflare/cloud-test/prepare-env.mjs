// Stages a project's uv.lock and pyproject.toml for the next image build. Runs no project code.
// Usage: node prepare-env.mjs <project directory>
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

const [lock, project] = ["uv.lock", "pyproject.toml"].map((name) => {
  const bytes = NodeFS.readFileSync(NodePath.join(process.argv[2], name));
  // Index and Git URLs can carry a login. Build layers and caches must not.
  if (/:\/\/[^/\s"'?#]*@/.test(bytes.toString("utf8")))
    throw new Error(`${name} has a URL with a login. Remove it first.`);
  return bytes;
});
const digest = NodeCrypto.createHash("sha256").update(lock).digest("hex");
const dir = NodePath.join(import.meta.dirname, "envs", digest);
NodeFS.mkdirSync(dir, { recursive: true });
NodeFS.writeFileSync(NodePath.join(dir, "uv.lock"), lock);
NodeFS.writeFileSync(NodePath.join(dir, "pyproject.toml"), project);
console.log(digest);
