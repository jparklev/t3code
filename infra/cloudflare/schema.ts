import * as NodeServices from "@effect/platform-node/NodeServices";
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";
import * as FileSystem from "effect/FileSystem";
import * as SqlClient from "effect/sql/SqlClient";
import { layerMemory } from "../../apps/server/src/persistence/Sqlite.ts";

// Build an empty schema with T3's migrations. FTS creates its own shadow tables.
export const generate = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const fs = yield* FileSystem.FileSystem;
  const rows = yield* sql<{ sql: string }>`
    SELECT sql FROM sqlite_schema WHERE sql IS NOT NULL
      AND (tbl_name GLOB 'orchestration*' OR tbl_name = 'projection_projects' OR tbl_name = 'pending_settle_scripts')
      AND NOT EXISTS (
        SELECT 1 FROM sqlite_schema v
        WHERE v.sql LIKE 'CREATE VIRTUAL TABLE %'
          AND sqlite_schema.tbl_name GLOB v.tbl_name || '_*'
      )
      ORDER BY rowid
  `;
  const writeIfChanged = Effect.fn("schema.writeIfChanged")(function* (
    file: string,
    content: string,
  ) {
    const current = yield* fs.readFileString(file).pipe(Effect.orElseSucceed(() => null));
    if (current === content) return;
    yield* fs.writeFileString(file, content);
  });
  const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(Schema.String)));
  yield* writeIfChanged(
    import.meta.dirname + "/schema.json",
    yield* encode(rows.map((row) => row.sql)),
  );
  const d3Path = import.meta.dirname + "/node_modules/d3/dist/d3.min.js";
  const plotPath = import.meta.dirname + "/node_modules/@observablehq/plot/dist/plot.umd.min.js";
  const escapeScript = (code: string) => code.replace(/<\/script/gi, "<\\/script");
  const d3 = escapeScript(yield* fs.readFileString(d3Path));
  const plot = escapeScript(yield* fs.readFileString(plotPath));
  yield* writeIfChanged(
    import.meta.dirname + "/plot-bundle.txt",
    `<script>${d3}</script><script>${plot}</script>`,
  );
}).pipe(Effect.provide(layerMemory));
if (import.meta.main) NodeRuntime.runMain(Effect.provide(generate, NodeServices.layer));
