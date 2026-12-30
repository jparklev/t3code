import * as Effect from "effect/Effect";
import * as Migrator from "effect/sql/Migrator";
import * as SqlClient from "effect/sql/SqlClient";
import spendLedger from "./SpendMigrations/001_SpendLedger.ts";
import monthlyAllowance from "./SpendMigrations/002_SpendLedgerMonthlyAllowance.ts";

const migrations = {
  "1_SpendLedger": spendLedger,
  "2_SpendLedgerMonthlyAllowance": monthlyAllowance,
};
const loader = Migrator.fromRecord(migrations);
const run = Migrator.make({});

type Row = { readonly id: number; readonly name: string };

export function legacySpendStart(rows: ReadonlyArray<Row>) {
  const index = rows.findIndex(
    ({ id, name }) => (id === 187 || id === 192) && name === "SpendLedger",
  );
  if (index < 1) return;
  const start = rows[index]!.id;
  if (rows[index - 1]!.id !== start - 1) return;
  if (rows.length === index + 1) return start;
  const last = rows.at(-1)!;
  if (
    rows.length === index + 2 &&
    last.id === start + 1 &&
    last.name === "SpendLedgerMonthlyAllowance"
  )
    return start;
}

export const spendMigrationsPending = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{
    id: number;
  }>`SELECT migration_id AS id FROM spend_migrations ORDER BY migration_id DESC LIMIT 1`;
  return (rows[0]?.id ?? 0) < Object.keys(migrations).length;
});

export const migrateSpend = Effect.fn("migrateSpend")(function* (start?: number) {
  const sql = yield* SqlClient.SqlClient;
  const table = "spend_migrations";
  if (start !== undefined) {
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* run({ table, loader: Effect.succeed([]) });
        yield* sql`INSERT INTO spend_migrations (migration_id, name, created_at)
        SELECT migration_id - ${start} + 1, name, created_at FROM effect_sql_migrations
        WHERE (migration_id = ${start} AND name = 'SpendLedger')
           OR (migration_id = ${start + 1} AND name = 'SpendLedgerMonthlyAllowance')`;
        yield* sql`DELETE FROM effect_sql_migrations
        WHERE (migration_id = ${start} AND name = 'SpendLedger')
           OR (migration_id = ${start + 1} AND name = 'SpendLedgerMonthlyAllowance')`;
      }),
    );
  }
  yield* run({ table, loader });
});
