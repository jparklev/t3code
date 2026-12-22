// Copy the hosted environment into a new SQLite file: node backup.mjs <file>
// Settings go into the table t3_kv as JSON, without the sign-ins and webhook secrets.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodeSqlite from "node:sqlite";
import { copyFrom, decodePage, encodePage } from "./src/copy.ts";

const { T3_ADMIN } = JSON.parse(
  NodeFS.readFileSync(NodeOS.homedir() + "/.config/t3-cloudflare/admin.json", "utf8"),
);
const secret = /^(asset-signing-key|browser|desktop.*|pair|ticket:.*|webhook-(secret|token):.*)$/;
const db = new NodeSqlite.DatabaseSync(process.argv[2]);
db.exec("PRAGMA synchronous = OFF; CREATE TABLE t3_kv (key TEXT PRIMARY KEY, value TEXT); BEGIN");
const statements = new Map();
const prepared = (sql) => statements.get(sql) ?? statements.set(sql, db.prepare(sql)).get(sql);
const counts = await copyFrom(
  {
    sql: {
      exec: (sql, ...values) => (values.length ? prepared(sql).run(...values) : db.exec(sql)),
    },
    kv: {
      put: (key, value) =>
        secret.test(key) || prepared("INSERT INTO t3_kv VALUES (?, ?)").run(key, encodePage(value)),
    },
  },
  async (table, after) => {
    const query = new URLSearchParams(table === undefined ? {} : { table, after: after ?? "" });
    const response = await fetch("https://t3-cloud.jparklev.workers.dev/admin/copy?" + query, {
      headers: { authorization: "Bearer " + T3_ADMIN },
    });
    if (!response.ok) throw new Error("Cloudflare answered " + response.status);
    return decodePage(await response.text());
  },
);
db.exec("COMMIT");
const [threads, messages] = ["threads", "messages"].map(
  (name) => counts["orchestration_v2_projection_" + name],
);
if (!threads || !messages) throw new Error("The copy has no threads.");
console.log(`Copied ${threads} threads and ${messages} messages from Cloudflare`);
