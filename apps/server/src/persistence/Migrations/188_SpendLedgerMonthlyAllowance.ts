import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  const columns = (yield* sql<{ readonly name: string }>`PRAGMA table_info(spend_ledger)`).map(
    (col) => col.name,
  );
  const needsRebuild =
    columns.length > 0 && (!columns.includes("accounting_month") || columns.includes("kind"));

  if (needsRebuild) {
    const hasReason = columns.includes("reason");
    const hasAccountingMonth = columns.includes("accounting_month");
    const hasInputTokens = columns.includes("input_tokens");
    const hasOutputTokens = columns.includes("output_tokens");
    const hasKind = columns.includes("kind");

    yield* sql.unsafe(`
      CREATE TABLE spend_ledger_next (
        id TEXT PRIMARY KEY,
        root_thread_id TEXT NOT NULL,
        thread_id TEXT NOT NULL,
        provider_turn_id TEXT,
        source TEXT NOT NULL,
        label TEXT NOT NULL,
        reason TEXT,
        accounting_month TEXT NOT NULL,
        held_micro INTEGER NOT NULL DEFAULT 0,
        spent_micro INTEGER NOT NULL DEFAULT 0,
        input_tokens INTEGER,
        output_tokens INTEGER,
        confirmed INTEGER NOT NULL DEFAULT 1,
        external_id TEXT,
        url TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL
      )
    `);

    yield* sql.unsafe(`
      INSERT INTO spend_ledger_next (
        id, root_thread_id, thread_id, provider_turn_id, source, label, reason,
        accounting_month, held_micro, spent_micro, input_tokens, output_tokens,
        confirmed, external_id, url, created_at, updated_at
      )
      SELECT
        id,
        root_thread_id,
        thread_id,
        provider_turn_id,
        source,
        label,
        ${hasReason ? "reason" : "NULL"},
        ${hasAccountingMonth ? "accounting_month" : "substr(created_at, 1, 7)"},
        held_micro,
        spent_micro,
        ${hasInputTokens ? "input_tokens" : "NULL"},
        ${hasOutputTokens ? "output_tokens" : "NULL"},
        confirmed,
        external_id,
        url,
        created_at,
        updated_at
      FROM spend_ledger
      ${hasKind ? "WHERE kind = 'charge' OR spent_micro > 0 OR held_micro > 0" : ""}
    `);

    yield* sql.unsafe(`DROP TABLE spend_ledger`);
    yield* sql.unsafe(`ALTER TABLE spend_ledger_next RENAME TO spend_ledger`);
  }

  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS spend_ledger_root_updated_idx
    ON spend_ledger(root_thread_id, updated_at DESC)
  `);

  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS spend_ledger_month_idx
    ON spend_ledger(accounting_month)
  `);

  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS spend_ledger_turn_idx
    ON spend_ledger(provider_turn_id)
    WHERE provider_turn_id IS NOT NULL
  `);

  yield* sql.unsafe(`
    CREATE INDEX IF NOT EXISTS spend_ledger_external_idx
    ON spend_ledger(external_id)
    WHERE external_id IS NOT NULL
  `);
});
