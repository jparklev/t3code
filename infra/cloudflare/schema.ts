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
      AND (tbl_name GLOB 'orchestration*' OR tbl_name = 'projection_projects')
      AND tbl_name NOT GLOB 'orchestration_v2_message_search_*'
      ORDER BY rowid
  `;
  const encode = Schema.encodeEffect(Schema.fromJsonString(Schema.Array(Schema.String)));
  yield* fs.writeFileString(
    import.meta.dirname + "/schema.json",
    yield* encode(rows.map((row) => row.sql)),
  );
}).pipe(Effect.provide(layerMemory));
if (import.meta.main) NodeRuntime.runMain(Effect.provide(generate, NodeServices.layer));
