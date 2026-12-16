import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

// A DO has one SQL connection. Keep the non-worker path of T3's Node adapter.
export const readOnly = <A, E, R>(effect: Effect.Effect<A, E, R>) => effect;
export const withAtomicBatches = <A, E, R>(
  sql: SqlClient.SqlClient,
  use: (batch: SqlClient.SqlClient["batch"]) => Effect.Effect<A, E, R>,
) =>
  sql.withTransaction(
    Effect.suspend(() => use((statements) => sql.withTransaction(sql.batch(statements)))),
  );
