import { mkdirSync, writeFileSync } from 'node:fs';
import pg from 'pg';
import { seller, type Strategy } from '../src/sell.ts';
import { newSale, startDistance, startPostgres } from './lab.ts';

// 1,000 people buying at the same time, for as long as the tickets last. Which way of locking the
// one stock row sells the most per second?
const SECONDS = 3;
const ROUNDS = 3;
const BUYERS = 1000;

const postgres = await startPostgres();
const admin = new pg.Pool({ connectionString: postgres.url, max: 1 });
const rows: Record<string, { median: number; runs: number[] }> = {};

for (const distanceMs of [0, 1, 5]) {
  const distance = await startDistance(distanceMs);
  for (let round = 0; round < ROUNDS; round++) {
    for (const strategy of ['transaction', 'function', 'batch'] satisfies Strategy[]) {
      await newSale(admin, 100_000_000);
      const db = new pg.Pool({
        connectionString: distanceMs ? postgres.farUrl : postgres.url,
        max: 20,
      });
      const sell = seller(db, strategy);
      let next = 1;
      let sold = 0;
      const start = performance.now();
      const until = start + SECONDS * 1000;
      await Promise.all(
        Array.from({ length: BUYERS }, async () => {
          while (performance.now() < until) if (await sell(next++)) sold++;
        }),
      );
      const perSecond = Math.round(sold / ((performance.now() - start) / 1000));
      await db.end();
      const { rows: count } = await admin.query('SELECT count(*)::int AS n FROM orders');
      if (count[0].n !== sold)
        throw new Error(`${strategy}: ${sold} sold, ${count[0].n} in database`);
      const key = `${strategy}, ${distanceMs} ms`;
      const entry = (rows[key] ??= { median: 0, runs: [] });
      entry.runs.push(perSecond);
      entry.median = [...entry.runs].sort((a, b) => a - b)[entry.runs.length >> 1]!;
    }
  }
  distance.stop();
}
console.table(
  Object.fromEntries(
    Object.entries(rows).map(([k, v]) => [k, { median: v.median, runs: v.runs.join(' ') }]),
  ),
);
mkdirSync('results', { recursive: true });
writeFileSync('results/sell.json', `${JSON.stringify(rows, null, 2)}\n`);
await admin.end();
await postgres.stop();
