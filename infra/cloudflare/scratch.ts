// oxlint-disable effecttsgo/node-builtin-import -- This bridge needs lstat and exclusive creation.
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as NodeBuffer from "node:buffer";
import type { Files } from "./src/peerRpc.ts";
import { validate } from "./src/proposal.ts";

// T3 has allocated this directory, but hasn't sent the first prompt yet. A retry
// may encounter a partial copy. Never overwrite or follow an existing link.
export async function seed(root: string, cwd: string, files: Files) {
  validate(files);
  const directory = async (path: string) => {
    if (!(await NodeFSP.lstat(path)).isDirectory())
      throw new Error("Expected a scratch directory.");
    return NodeFSP.realpath(path);
  };
  const parent = await directory(root);
  const base = await directory(cwd);
  if (
    !NodePath.isAbsolute(root) ||
    !NodePath.isAbsolute(cwd) ||
    parent === NodePath.parse(parent).root ||
    NodePath.dirname(base) !== parent ||
    NodePath.dirname(cwd) !== NodePath.resolve(root)
  )
    throw new Error("Expected a direct child of the scratch root.");
  const expected = new Map<string, string | null>();
  for (const { path, text } of files) {
    for (let i = path.indexOf("/"); i >= 0; i = path.indexOf("/", i + 1))
      expected.set(path.slice(0, i), null);
    expected.set(path, text);
  }
  const inspect = async (prefix: string) => {
    for (const name of await NodeFSP.readdir(NodePath.join(base, prefix))) {
      const path = prefix + name;
      const text = expected.get(path);
      if (text === undefined) throw new Error("Unexpected scratch entry.");
      const full = NodePath.join(base, path);
      const stat = await NodeFSP.lstat(full);
      if (text === null) {
        if (!stat.isDirectory()) throw new Error("Unexpected scratch directory.");
        await inspect(path + "/");
      } else {
        const bytes = NodeBuffer.Buffer.from(text);
        if (
          !stat.isFile() ||
          stat.nlink !== 1 ||
          stat.size !== bytes.length ||
          !(await NodeFSP.readFile(full)).equals(bytes)
        )
          throw new Error("Scratch file differs from the snapshot.");
      }
      expected.delete(path);
    }
  };
  await inspect("");
  for (const [path, text] of expected) {
    const full = NodePath.join(base, path);
    if ((await directory(NodePath.dirname(full))) !== NodePath.dirname(full))
      throw new Error("Invalid scratch path.");
    if (text === null) await NodeFSP.mkdir(full, { mode: 0o700 });
    else await NodeFSP.writeFile(full, text, { flag: "wx", mode: 0o600 });
  }
}
