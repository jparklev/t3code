import * as NodeSqlite from "node:sqlite";
import { expect, it } from "vite-plus/test";
import ddl from "../schema.json" with { type: "json" };
import { copyFrom, decodePage, encodePage, readPage } from "./copy.ts";

// Durable Object storage over Node's SQLite.
const storage = () => {
  const db = new NodeSqlite.DatabaseSync(":memory:");
  const kv = new Map<string, unknown>();
  const exec = (sql: string, ...values: NodeSqlite.SQLInputValue[]) => {
    const rows = db.prepare(sql).all(...values);
    return Object.assign(rows, { toArray: () => rows, one: () => rows[0] });
  };
  return {
    db,
    kv: {
      list: () => kv,
      get: (k: string) => kv.get(k),
      put: (k: string, v: unknown) => kv.set(k, v),
    },
    sql: { exec },
  } as any;
};

it("copies every row, setting and search index, and keeps row numbers", async () => {
  const from = storage();
  for (const statement of ddl) from.db.exec(statement);
  from.kv.put("settings", { bytes: new Uint8Array([1, 2]), on: true });
  const at = "2026-12-01T10:00:00.000Z";
  const insert = (table: string, row: Record<string, string | number>) =>
    from.sql.exec(
      `INSERT INTO ${table}(${Object.keys(row).join()}) VALUES(${Object.keys(row).map(() => "?")})`,
      ...Object.values(row),
    );
  const columns = (table: string) =>
    from.sql.exec(
      `SELECT name, type FROM pragma_table_info('${table}') WHERE "notnull" AND dflt_value IS NULL`,
    );
  const filled = (table: string, row: Record<string, string | number>) =>
    insert(table, {
      ...Object.fromEntries(
        columns(table).map((c: any) => [
          c.name,
          c.type === "INTEGER" ? 1 : c.name.endsWith("_at") ? at : "{}",
        ]),
      ),
      ...row,
    });
  filled("orchestration_v2_projection_threads", { thread_id: "t" });
  for (let i = 0; i < 40; i++)
    filled("orchestration_v2_projection_messages", {
      message_id: `m${i}`,
      thread_id: "t",
      role: "user",
      streaming: 0,
      payload_json: JSON.stringify({ text: `needle${i} ` + "x".repeat(300_000) }),
    });
  from.sql.exec("DELETE FROM orchestration_v2_projection_messages WHERE message_id = 'm3'");

  const to = storage();
  let pages = 0;
  const counts = await copyFrom(
    to,
    async (table, after) => (pages++, decodePage(encodePage(readPage(from, table, after)))),
  );
  expect(counts.orchestration_v2_projection_messages).toBe(39);
  expect(pages).toBeGreaterThan(Object.keys(counts).length + 3);
  expect(to.kv.get("settings")).toEqual(from.kv.get("settings"));
  const all = (s: any, sql: string) => [...s.sql.exec(sql)];
  expect(all(to, "SELECT type, name, sql FROM sqlite_schema ORDER BY 1, 2")).toEqual(
    all(from, "SELECT type, name, sql FROM sqlite_schema ORDER BY 1, 2"),
  );
  for (const table of Object.keys(counts))
    expect(all(to, `SELECT * FROM ${table}`), table).toEqual(all(from, `SELECT * FROM ${table}`));
  const found = `SELECT m.message_id FROM orchestration_v2_message_search s JOIN orchestration_v2_projection_messages m ON m.rowid = s.rowid WHERE orchestration_v2_message_search MATCH 'needle39'`;
  expect(all(to, found)).toEqual([{ message_id: "m39" }]);
  expect(all(from, found)).toEqual([{ message_id: "m39" }]);
});

it("keeps the newer copy of a row that moves while it is being read", async () => {
  const from = storage();
  from.sql.exec("CREATE TABLE t (id TEXT PRIMARY KEY, body TEXT)");
  const put = (id: string, body: string) =>
    from.sql.exec("INSERT OR REPLACE INTO t VALUES (?, ?)", id, body);
  for (const id of ["a", "b", "c"]) put(id, "x".repeat(3_000_000));
  const to = storage();
  await copyFrom(to, async (table, after) => {
    const page = readPage(from, table, after);
    if (table === "t" && !after) put("a", "new");
    return page;
  });
  expect([...to.sql.exec("SELECT id, length(body) AS n FROM t ORDER BY id")]).toEqual([
    { id: "a", n: 3 },
    { id: "b", n: 3_000_000 },
    { id: "c", n: 3_000_000 },
  ]);
});

it("copies integers that are too large for a JavaScript number", async () => {
  const from = storage();
  from.sql.exec("CREATE TABLE t (id INTEGER PRIMARY KEY, n INTEGER, body TEXT)");
  for (const id of ["7929881740205783041", "7929881740205783042", "-9223372036854775808"])
    from.sql.exec(`INSERT INTO t VALUES (${id}, ${id}, ?)`, "x".repeat(5_000_000));
  const to = storage();
  await copyFrom(to, async (table, after) => decodePage(encodePage(readPage(from, table, after))));
  const exact = "SELECT CAST(rowid AS TEXT) AS id, CAST(n AS TEXT) AS n, typeof(n) AS t FROM t";
  expect([...to.sql.exec(exact)]).toEqual([...from.sql.exec(exact)]);
  expect([...to.sql.exec(exact)]).toHaveLength(3);
});
