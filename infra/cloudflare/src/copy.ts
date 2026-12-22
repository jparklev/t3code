import type { DurableObjectStorage, SqlStorageValue } from "@cloudflare/workers-types";

type Row = Record<string, SqlStorageValue>;
type Source = Pick<DurableObjectStorage, "sql" | "kv">;
export type Page =
  | { kind: "schema"; statements: { type: string; name: string; sql: string }[] }
  | { kind: "kv"; entries: [string, unknown][] }
  | { kind: "rows"; table: string; rows: Row[]; next: string | null };

// JSON for a page, with its binary values.
export const encodePage = (page: Page) =>
  JSON.stringify(page, (_, value) =>
    value instanceof ArrayBuffer || value instanceof Uint8Array
      ? { $bytes: Buffer.from(value as Uint8Array).toString("base64") }
      : value,
  );
export const decodePage = (text: string): Page =>
  JSON.parse(text, (_, value) =>
    typeof value?.$bytes === "string" ? new Uint8Array(Buffer.from(value.$bytes, "base64")) : value,
  );

const pageBytes = 4 * 1024 * 1024;
const quoted = (name: string) => `"${name.replaceAll('"', '""')}"`;
const isTable = ({ type, sql }: { type: string; sql: string }) =>
  type === "table" && !/^CREATE\s+VIRTUAL/i.test(sql);

// Reads one Durable Object's whole storage in pages, so a new object elsewhere can become its copy.
// If something writes to the source meanwhile, the copy has some rows from before and some from after.
export function readPage({ sql, kv }: Source, table?: string, after = ""): Page {
  if (table === undefined) {
    const all = sql
      .exec<{ type: string; name: string; sql: string }>(
        "SELECT type, name, sql FROM sqlite_schema WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' AND name NOT LIKE '\\_cf\\_%' ESCAPE '\\'",
      )
      .toArray();
    // A search index keeps its data in tables named after it. Those come back when its rows do.
    const virtual = all.filter((s) => s.type === "table" && !isTable(s)).map((s) => s.name + "_");
    const statements = all.filter(
      (s) => s.type !== "table" || !virtual.some((prefix) => s.name.startsWith(prefix)),
    );
    return { kind: "schema", statements };
  }
  if (table === "") return { kind: "kv", entries: Array.from(kv.list<unknown>()) };
  const name = quoted(table);
  const keyed = !/WITHOUT\s+ROWID\s*$/i.test(
    sql.exec<{ sql: string }>("SELECT sql FROM sqlite_schema WHERE name = ?", table).one().sql,
  );
  const rows: Row[] = [];
  let bytes = 0;
  // Integers beyond a JavaScript number's precision travel as text. Their columns turn them back.
  const exact = (column: string) =>
    `CASE WHEN typeof(${column}) = 'integer' AND ${column} NOT BETWEEN ${Number.MIN_SAFE_INTEGER} AND ${Number.MAX_SAFE_INTEGER} THEN CAST(${column} AS TEXT) ELSE ${column} END`;
  const columns = sql
    .exec<{ name: string }>("SELECT name FROM pragma_table_info(?)", table)
    .toArray()
    .map((c) => `${exact(quoted(c.name))} AS ${quoted(c.name)}`)
    .join();
  // Row numbers must survive: the search indexes point at them.
  const cursor = keyed
    ? sql.exec<Row>(
        `SELECT ${exact("rowid")} AS "rowid ", ${columns} FROM ${name} ${after && "WHERE rowid > CAST(? AS INTEGER)"} ORDER BY rowid`,
        ...(after ? [after] : []),
      )
    : sql.exec<Row>(`SELECT ${columns} FROM ${name} LIMIT -1 OFFSET ?`, Number(after));
  for (const row of cursor) {
    rows.push(row);
    for (const value of Object.values(row))
      bytes +=
        typeof value === "string"
          ? value.length
          : value instanceof ArrayBuffer
            ? value.byteLength
            : 8;
    if (bytes > pageBytes)
      return {
        kind: "rows",
        table,
        rows,
        next: String(keyed ? row["rowid "] : Number(after) + rows.length),
      };
  }
  return { kind: "rows", table, rows, next: null };
}

// Fills an empty object from `read`, which returns the source's pages. Returns each table's row count.
export async function copyFrom(
  { sql, kv }: Source,
  read: (table?: string, after?: string) => Promise<Page>,
) {
  const schema = await read();
  if (schema.kind !== "schema") throw new Error("Expected the schema first.");
  const { statements } = schema;
  // Inserting a message fills the search indexes, so only those triggers run during the copy.
  const early = (s: (typeof statements)[number]) =>
    s.type === "table" || /_search_insert$/.test(s.name);
  for (const s of statements.filter(early)) sql.exec(s.sql);
  const messages = "orchestration_v2_projection_messages";
  const tables = statements.filter(isTable).map((s) => s.name);
  const counts: Record<string, number> = {};
  // Those triggers look at the message's thread, so messages come last.
  for (const table of tables.toSorted((a, b) => Number(a === messages) - Number(b === messages))) {
    counts[table] = 0;
    for (let after: string | null = ""; after !== null;) {
      const page = await read(table, after);
      if (page.kind !== "rows") throw new Error("Expected rows.");
      for (const row of page.rows) {
        const columns = Object.keys(row).map((c) => quoted(c === "rowid " ? "rowid" : c));
        sql.exec(
          `INSERT OR REPLACE INTO ${quoted(table)} (${columns.join()}) VALUES (${columns.map(() => "?").join()})`,
          ...Object.values(row),
        );
      }
      counts[table] += page.rows.length;
      after = page.next;
    }
  }
  for (const type of ["index", "trigger"])
    for (const s of statements) if (s.type === type && !early(s)) sql.exec(s.sql);
  const pairs = await read("");
  if (pairs.kind !== "kv") throw new Error("Expected settings.");
  for (const [key, value] of pairs.entries) kv.put(key, value);
  return counts;
}
