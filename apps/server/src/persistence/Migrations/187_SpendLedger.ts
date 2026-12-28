import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;

  yield* sql.unsafe(`
    CREATE TABLE IF NOT EXISTS spend_ledger (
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

  yield* sql.unsafe(`
    CREATE TABLE IF NOT EXISTS spend_channels (
      channel_key TEXT PRIMARY KEY,
      payload_json TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  `);
});
