import { spawn, type ChildProcess } from 'node:child_process';
import { mkdirSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { Consumer, stringDeserializers } from '@platformatic/kafka';
import pg from 'pg';
import { FAILED_TOPIC } from '../src/relay.ts';
import { seller } from '../src/sell.ts';
import { issue } from '../src/worker.ts';
import { KAFKA_BROKER, newSale, startKafka, startPostgres } from './lab.ts';

// Every sold ticket has to be issued by an outside service that is much slower than the sale. What
// happens when buyers wait for it, and what happens when Kafka holds the difference?
const TICKETS = 20_000;
const SLOTS = 50;
const WORK_MS = 100; // 50 at a time, 100 ms each: at most 500 a second

const issued = new Set<string>();
/** Orders the issuer will never accept. */
const poison = (key: string) => Number(key.split(':').at(-1)) % 5000 === 0;
let repeated = 0;
let busy = 0;
let refused = 0;
const issuer = createServer((req, res) => {
  req.resume();
  const key = req.headers['idempotency-key'] as string;
  if (poison(key)) return void res.writeHead(422).end();
  if (busy >= SLOTS) {
    refused++;
    return void res.writeHead(429).end();
  }
  busy++;
  setTimeout(() => {
    busy--;
    if (issued.has(key)) repeated++;
    issued.add(key);
    res.writeHead(201).end();
  }, WORK_MS);
});
await new Promise<void>((done) => issuer.listen(0, '127.0.0.1', done));
const issuerUrl = `http://127.0.0.1:${(issuer.address() as AddressInfo).port}`;

const [postgres, kafka] = await Promise.all([startPostgres(), startKafka()]);
const db = new pg.Pool({ connectionString: postgres.url, max: 10 });
const log = (message: string) =>
  console.log(`${((Date.now() - began) / 1000).toFixed(1)}s ${message}`);
let began = Date.now();

// 1. The buyer waits until the ticket is issued.
await newSale(db, TICKETS);
const sellInline = seller(db, 'batch');
let next = 1;
let inline = 0;
const waits: number[] = [];
const until = Date.now() + 8000;
await Promise.all(
  Array.from({ length: 1000 }, async () => {
    while (Date.now() < until) {
      const number = next++;
      const start = performance.now();
      if (!(await sellInline(number))) throw new Error('sold out too early');
      while ((await issue(issuerUrl, `inline:${number}`)) === 'later');
      waits.push(performance.now() - start);
      if (Date.now() < until) inline++;
    }
  }),
);
waits.sort((a, b) => a - b);
const inlineResult = {
  servedPerSecond: Math.round(inline / 8),
  p50Ms: Math.round(waits[waits.length >> 1]!),
  p99Ms: Math.round(waits[Math.floor(waits.length * 0.99)]!),
  refusedByIssuer: refused,
};
console.log('buyers wait for the issuer:', inlineResult);

// 2. The buyer has the ticket as soon as the order is stored. The rest goes through Kafka.
issued.clear();
refused = repeated = 0;
await newSale(db, TICKETS);
const env = {
  ...process.env,
  DATABASE_URL: postgres.url,
  KAFKA_BROKERS: KAFKA_BROKER,
  ISSUER_URL: issuerUrl,
  CONCURRENCY: '25',
};
const children = new Map<string, ChildProcess>();
let restarts = 0;
/** Runs it, and runs it again a second after it dies, as systemd or Kubernetes would. */
function background(name: string) {
  const child = spawn(
    process.execPath,
    ['--max-old-space-size=128', 'src/background.ts', name.split(' ')[0]!],
    { env, stdio: ['ignore', 'inherit', 'pipe'] },
  );
  let last = '';
  child.stderr!.on('data', (chunk) => (last = String(chunk).trim()));
  child.on('exit', (code) => {
    if (code === null) return; // Killed by this script.
    restarts++;
    log(`${name} ended (${last.split('\n')[0]}), starting it again`);
    setTimeout(() => background(name), 1000);
  });
  children.set(name, child);
}
for (const name of ['relay', 'worker 1', 'worker 2']) background(name);
await sleep(3000);

began = Date.now();
const sell = seller(db, 'batch');
/** Tickets issued, every five seconds. */
const timeline: number[] = [];
const ticker = setInterval(() => timeline.push(issued.size), 5000);
const buying: number[] = [];
next = 1;
let sold = 0;
await Promise.all(
  Array.from({ length: 1000 }, async () => {
    for (let number = next++; number <= TICKETS; number = next++) {
      const start = performance.now();
      if (await sell(number)) sold++;
      buying.push(performance.now() - start);
    }
  }),
);
const soldInMs = Date.now() - began;
buying.sort((a, b) => a - b);
log(`sold ${sold} tickets, ${issued.size} issued`);

await sleep(8000);
children.get('worker 1')!.kill('SIGKILL');
log(`killed a worker, ${issued.size} issued`);
await sleep(5000);
kafka.kill();
log(`killed Kafka, ${issued.size} issued`);
await sleep(5000);
// People can still buy while Kafka is away: the orders wait in the outbox.
await db.query('UPDATE stock SET left_over = 100');
let duringOutage = 0;
for (let i = 1; i <= 100; i++) if (await sell(TICKETS + i)) duringOutage++;
log(`sold ${duringOutage} more without Kafka`);
await kafka.restart();
background('worker 1');
log(`Kafka and the worker are back, ${issued.size} issued`);

const orders = sold + duringOutage;
const rejected = Math.floor(TICKETS / 5000);
const deadline = Date.now() + 90_000;
while (issued.size < orders - rejected && Date.now() < deadline) await sleep(200);
clearInterval(ticker);
const drainedInSeconds = Math.round((Date.now() - began) / 1000);
log(`${issued.size} issued`);

const failed = new Set<string>();
const reader = new Consumer({
  clientId: 'check',
  groupId: 'check',
  bootstrapBrokers: [KAFKA_BROKER],
  deserializers: stringDeserializers,
});
const stream = await reader.consume({
  topics: [FAILED_TOPIC],
  mode: 'earliest',
  autocommit: false,
});
stream.on('data', (m) => failed.add(m.value));
await sleep(3000);
await reader.close(true);

const { rows } = await db.query<{ key: string }>(
  "SELECT sale || ':' || number AS key FROM orders, stock",
);
const { rows: outbox } = await db.query('SELECT FROM outbox');
const checks = {
  'every order was issued or is in the failed topic': rows.every(
    ({ key }) => issued.has(key) !== failed.has(key),
  ),
  'the failed topic holds only what the issuer refused': [...failed].every(poison),
  'the outbox is empty': outbox.length === 0,
  'sold while Kafka was down': duringOutage === 100,
};
const result = {
  issuerPerSecond: (SLOTS * 1000) / WORK_MS,
  buyersWait: inlineResult,
  throughKafka: {
    sold,
    soldInMs,
    p50Ms: Math.round(buying[buying.length >> 1]!),
    p99Ms: Math.round(buying[Math.floor(buying.length * 0.99)]!),
    soldWithoutKafka: duringOutage,
    allIssuedAfterSeconds: drainedInSeconds,
    issuedEveryFiveSeconds: timeline,
    processesRestarted: restarts,
    repeatedRequests: repeated,
    inFailedTopic: failed.size,
  },
  checks,
};
console.log(JSON.stringify(result, null, 2));
mkdirSync('results', { recursive: true });
writeFileSync('results/backlog.json', `${JSON.stringify(result, null, 2)}\n`);

for (const child of children.values()) child.kill('SIGKILL');
kafka.kill();
await db.end();
await postgres.stop();
process.exit(Object.values(checks).every(Boolean) ? 0 : 1);
