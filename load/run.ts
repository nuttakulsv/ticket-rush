import { execFileSync, type ChildProcess } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { cpus, totalmem } from 'node:os';
import { parseArgs } from 'node:util';
import { Worker } from 'node:worker_threads';
import pg from 'pg';
import type { CrowdInput, CrowdResult } from './crowd.ts';
import { Histogram } from './histogram.ts';
import { newSale, startDistance, startGate, startPostgres } from './lab.ts';

const { values } = parseArgs({
  options: {
    users: { type: 'string', default: '100000' },
    tickets: { type: 'string', default: '50000' },
    admit: { type: 'string', default: '1000' },
    arrive: { type: 'string', default: '60' },
    gates: { type: 'string', default: '2' },
    threads: { type: 'string', default: '2' },
    distance: { type: 'string', default: '1' },
    edge: { type: 'boolean', default: false },
    kill: { type: 'string' },
    'crash-db': { type: 'string' },
    'max-p99': { type: 'string' },
    save: { type: 'string' },
  },
});
const users = Number(values.users);
const ticketCount = Number(values.tickets);
const accountSecret = 'also-only-for-the-load-test-12345';
const threads = Number(values.threads);
const distanceMs = Number(values.distance);

const postgres = await startPostgres();
const distance = await startDistance(distanceMs);
const db = new pg.Pool({ connectionString: postgres.url, max: 1 });
db.on('error', () => {});
await newSale(db, ticketCount, Number(values.admit));

const env = {
  DATABASE_URL: distanceMs ? postgres.farUrl : postgres.url,
  QUEUE_SECRET: 'only-for-the-load-test-0123456789',
  ACCOUNT_SECRET: accountSecret,
};
const ports = Array.from({ length: Number(values.gates) }, (_, i) => 4200 + i);
const gates = new Map<number, ChildProcess>();
for (const port of ports) gates.set(port, await startGate(port, env));

const startAt = Date.now() + 1500;
const sample = watch();
// What was asked for has to happen, and to be repaired, or the run proves nothing.
const faults: Promise<void>[] = [];
const wait = (seconds: number) => new Promise((r) => setTimeout(r, seconds * 1000));
const happened: Record<string, number> = {};
let left = users;
if (values.kill) {
  faults.push(
    (async () => {
      await wait(Number(values.kill) + 1.5);
      gates.get(ports[0]!)!.kill('SIGKILL');
      happened['gate killed'] = left;
      await wait(5);
      gates.set(ports[0]!, await startGate(ports[0]!, env));
    })(),
  );
}
if (values['crash-db']) {
  faults.push(
    (async () => {
      await wait(Number(values['crash-db']) + 1.5);
      await postgres.crash();
      happened['database crashed'] = left;
      await wait(3);
      await postgres.restart();
    })(),
  );
}

const crowds = await Promise.all(
  Array.from(
    { length: threads },
    (_, i) =>
      new Promise<CrowdResult>((resolve, fail) => {
        const done = (result: CrowdResult) => {
          left -= result.users;
          resolve(result);
        };
        const workerData: CrowdInput = {
          users: Math.floor(users / threads) + (i < users % threads ? 1 : 0),
          arriveOverMs: Number(values.arrive) * 1000,
          gates: ports.map((p) => `http://127.0.0.1:${p}`),
          connections: 64,
          startAt,
          edge: values.edge,
          name: `p${i}`,
          accountSecret,
          giveUpAt: startAt + 14 * 60_000,
        };
        new Worker(new URL('./crowd.ts', import.meta.url), { workerData })
          .once('message', done)
          .once('error', fail);
      }),
  ),
);
const seconds = (Date.now() - startAt) / 1000;
await Promise.all(faults);
const gatePeakMb = sample();

const sum = (
  key:
    | 'soldOut'
    | 'gaveUp'
    | 'tooEarly'
    | 'shed'
    | 'unreachable'
    | 'requests'
    | 'fromEdge'
    | 'wrongNumber',
) => crowds.reduce((n, c) => n + c[key], 0);
const latency = (key: 'join' | 'status' | 'buy') => {
  const h = new Histogram();
  for (const c of crowds) h.merge(c[key]);
  return {
    count: h.total,
    p50: h.percentile(0.5),
    p95: h.percentile(0.95),
    p99: h.percentile(0.99),
  };
};

// The crowd's story against the database's.
const promised = crowds.flatMap((c) => c.tickets);
const { rows: orders } = await db.query<{ number: string; created_at: Date }>(
  'SELECT number, created_at FROM orders ORDER BY created_at',
);
const inDatabase = new Set(orders.map((o) => Number(o.number)));
const { rows: stock } = await db.query('SELECT left_over FROM stock');
const { rows: queue } = await db.query(
  'SELECT count(*)::int AS places, (SELECT next_number::int - 1 FROM dispenser) AS given FROM places',
);
const checks: Record<string, boolean> = {
  'one number per person, and none left out': queue[0].places === queue[0].given,
  'never more orders than tickets': orders.length <= ticketCount,
  'stock and orders add up': orders.length + stock[0]!.left_over === ticketCount,
  'every promised ticket exists': promised.every((n) => inDatabase.has(n)),
  'every ticket carries the number of its buyer': !sum('wrongNumber'),
  'as many sold as could be': orders.length === Math.min(users, ticketCount),
  'every fault hit a crowd that was still there': Object.values(happened).every((n) => n > 0),
  'no ticket promised to two people': new Set(promised).size === promised.length,
  'every order reached its buyer': orders.length === promised.length,
  'nobody was left without an answer': promised.length + sum('soldOut') === users && !sum('gaveUp'),
};

const buy = latency('buy');
if (values['max-p99'])
  checks[`p99 of buying under ${values['max-p99']} ms`] =
    buy.count > 0 && buy.p99 <= Number(values['max-p99']);

const result = {
  users,
  tickets: ticketCount,
  gates: ports.length,
  distanceMs,
  admitPerSecond: Number(values.admit),
  machine: `${cpus()[0]!.model}, ${cpus().length} cores, ${Math.round(totalmem() / 2 ** 30)} GB`,
  seconds: Math.round(seconds),
  soldOutAfter: orders.length
    ? Math.round((orders.at(-1)!.created_at.getTime() - startAt) / 1000)
    : null,
  requests: sum('requests'),
  statusFromEdgeCache: sum('fromEdge'),
  requestsPerSecond: Math.round(sum('requests') / seconds),
  sold: orders.length,
  soldOutAnswers: sum('soldOut'),
  tooEarly: sum('tooEarly'),
  shed: sum('shed'),
  unreachable: sum('unreachable'),
  faults: { gateKilledAt: values.kill ?? null, databaseCrashedAt: values['crash-db'] ?? null },
  latencyMs: { join: latency('join'), status: latency('status'), buy },
  gatePeakMb,
  checks,
};
console.log(JSON.stringify(result, null, 2));
if (values.save) {
  mkdirSync('results', { recursive: true });
  writeFileSync(`results/${values.save}.json`, `${JSON.stringify(result, null, 2)}\n`);
}

for (const gate of gates.values()) gate.kill('SIGKILL');
await db.end();
distance.stop();
await postgres.stop();
process.exit(Object.values(checks).every(Boolean) ? 0 : 1);

/** The most memory any gate used, sampled every second. */
function watch() {
  let peakKb = 0;
  const timer = setInterval(() => {
    const pids = [...gates.values()].map((g) => g.pid).join(',');
    try {
      const rss = execFileSync('ps', ['-o', 'rss=', '-p', pids], { encoding: 'utf8' });
      peakKb = Math.max(peakKb, ...rss.trim().split(/\s+/).map(Number));
    } catch {
      // The gate was just killed on purpose.
    }
  }, 1000);
  return () => {
    clearInterval(timer);
    return Math.round(peakKb / 1024);
  };
}
