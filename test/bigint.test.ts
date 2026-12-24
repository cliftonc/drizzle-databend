import { eq, sql } from 'drizzle-orm';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { type DatabendBigInt53, DatabendBigInt64Builder } from '../src/databend-core/columns/bigint.ts';
import { bigint, type DatabendDatabase, databendTable, integer } from '../src/index.ts';
import { getDb } from './setup.ts';

const numbers = databendTable('drizzle_test_bigints', {
  id: integer('id').notNull(),
  small: bigint('small'),
  exact: new DatabendBigInt64Builder('exact'),
});

describe('bigint columns', () => {
  let db: DatabendDatabase;

  beforeAll(async () => {
    db = await getDb();
    await db.execute(sql`
      CREATE OR REPLACE TABLE drizzle_test_bigints (
        id INT NOT NULL,
        small BIGINT NULL,
        exact BIGINT NULL
      )
    `);
    await db.insert(numbers).values([
      { id: 1, small: 42, exact: 9007199254740993n },
      { id: 2, small: -7, exact: -9223372036854775808n },
    ]);
  });

  afterAll(async () => {
    await db.execute(sql`DROP TABLE IF EXISTS drizzle_test_bigints`);
  });

  it('maps a driver bigint to the number mode of bigint()', () => {
    const column = numbers.small as unknown as DatabendBigInt53;
    expect(column.mapFromDriverValue(42n)).toBe(42);
    expect(column.mapFromDriverValue(42)).toBe(42);
  });

  it('returns bigint() columns as numbers', async () => {
    const rows = await db.select().from(numbers).orderBy(numbers.id);
    expect(rows.map((row: { small: unknown }) => row.small)).toEqual([42, -7]);
  });

  it('keeps 64-bit values exact in bigint mode', async () => {
    const rows = await db.select().from(numbers).orderBy(numbers.id);
    expect(rows.map((row: { exact: unknown }) => row.exact)).toEqual([9007199254740993n, -9223372036854775808n]);
  });

  it('binds bigint parameters exactly', async () => {
    const rows = await db.select().from(numbers).where(eq(numbers.exact, 9007199254740993n));
    expect(rows.map((row: { id: unknown }) => row.id)).toEqual([1]);
  });
});
