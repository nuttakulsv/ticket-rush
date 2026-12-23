import assert from 'node:assert/strict';
import type { AddressInfo } from 'node:net';
import { after, before, test } from 'node:test';
import pg from 'pg';
import { newSale, startDistance, startPostgres } from '../load/lab.ts';
import { moveDoor } from '../src/door.ts';
import { createGate } from '../src/gate.ts';
import { createSale } from '../src/schema.ts';
import { seller, type Strategy } from '../src/sell.ts';
import { Tokens } from '../src/token.ts';

const secret = 'x'.repeat(32);
let postgres: Awaited<ReturnType<typeof startPostgres>>;
let db: pg.Pool;

before(async () => {
  postgres = await startPostgres('test');
  db = new pg.Pool({ connectionString: postgres.url });
});
after(async () => {
  await db.end();
  await postgres.stop();
});

/** The token of the first person in the queue. */
async function firstToken() {
  const { rows } = await db.query('SELECT sale FROM stock');
  return new Tokens(secret, rows[0].sale).issue(1);
}

for (const strategy of ['transaction', 'function', 'batch'] satisfies Strategy[]) {
  test(`${strategy}: 500 buyers who all ask twice, 100 tickets, two gates`, async () => {
    await newSale(db, 100);
    const gates = [seller(db, strategy), seller(db, strategy)];
    const numbers = Array.from({ length: 500 }, (_, i) => i + 1);
    const answers = await Promise.all(gates.map((sell) => Promise.all(numbers.map(sell))));
    const { rows } = await db.query('SELECT number FROM orders');
    const holders = new Set(rows.map((r) => Number(r.number)));
    assert.equal(holders.size, 100);
    // The first answer may come before the other gate's, but a "yes" is always true.
    for (const answer of answers)
      answer.forEach((yes, i) => yes && assert.ok(holders.has(numbers[i]!)));
    // Asking again, after everything is sold, still finds your own ticket.
    for (const sell of gates)
      assert.deepEqual(
        await Promise.all(numbers.map(sell)),
        numbers.map((n) => holders.has(n)),
      );
    assert.equal((await db.query('SELECT left_over FROM stock')).rows[0].left_over, 0);
  });
}

test('a second sale does not wipe the first', async () => {
  await newSale(db, 100);
  await assert.rejects(createSale(db, 5, 1000), /duplicate key/);
  assert.equal((await db.query('SELECT left_over FROM stock')).rows[0].left_over, 100);
});

test('the door moves at the set rate however many gates push it, and never past the queue', async () => {
  await newSale(db, 100);
  await db.query('UPDATE dispenser SET next_number = 100001');
  await db.query("UPDATE door SET moved_at = clock_timestamp() - interval '1 second'");
  const states = await Promise.all(Array.from({ length: 8 }, () => moveDoor(db)));
  const serving = Math.max(...states.map((s) => s.serving));
  assert.ok(serving >= 1000 && serving < 1100, String(serving));
  await db.query('UPDATE dispenser SET next_number = 1011');
  await db.query("UPDATE door SET moved_at = clock_timestamp() - interval '1 hour'");
  assert.equal((await moveDoor(db)).serving, 1010);
});

test('over HTTP: join, wait, buy, ask again, and be turned away', async (t) => {
  await newSale(db, 1);
  const gate = await createGate({ db, secret });
  await new Promise<void>((done) => gate.server.listen(0, '127.0.0.1', done));
  t.after(() => gate.close());
  const base = `http://127.0.0.1:${(gate.server.address() as AddressInfo).port}`;
  const call = async (method: string, path: string, token?: string) => {
    const res = await fetch(base + path, {
      method,
      headers: token ? { 'x-queue-token': token } : {},
    });
    return { status: res.status, headers: res.headers, body: (await res.json()) as any };
  };

  const [first, second] = [await call('POST', '/join'), await call('POST', '/join')];
  assert.equal(first.status, 201);
  assert.equal((await call('POST', '/buy', first.body.token)).status, 425);
  assert.equal((await call('POST', '/buy', 'made.up')).status, 401);
  assert.equal((await call('POST', '/buy', new Tokens('z'.repeat(32), 'a').issue(1))).status, 401);
  while ((await call('GET', '/status')).body.serving < second.body.number)
    await new Promise((r) => setTimeout(r, 50));
  assert.equal((await call('GET', '/status')).headers.get('cache-control'), 'public, max-age=1');

  assert.deepEqual((await call('POST', '/buy', first.body.token)).body, {
    ticket: first.body.number,
  });
  assert.equal((await call('POST', '/buy', first.body.token)).status, 200);
  assert.equal((await call('POST', '/buy', second.body.token)).status, 410);
  while (!(await call('GET', '/status')).body.soldOut) await new Promise((r) => setTimeout(r, 50));
  assert.equal((await call('POST', '/join')).status, 410);
  // Far behind the door, and still told at once that it is over.
  const { rows } = await db.query('SELECT sale FROM stock');
  const late = new Tokens(secret, rows[0].sale).issue(900_000);
  assert.equal((await call('POST', '/buy', late)).status, 410);
  assert.equal((await call('GET', '/nope')).status, 404);
  const metrics = await (await fetch(`${base}/metrics`)).text();
  assert.match(metrics, /duration_seconds_count\{route="\/buy",code="200"\} 2\n/);
  assert.match(metrics, /route="other",code="404"/);
});

test('a quiet gate does not keep early numbers for people who come later', async (t) => {
  await newSale(db, 100);
  const gates = await Promise.all([1, 2].map(() => createGate({ db, secret })));
  t.after(() => Promise.all(gates.map((g) => g.close())));
  const bases = await Promise.all(
    gates.map(async (g) => {
      await new Promise<void>((done) => g.server.listen(0, '127.0.0.1', done));
      return `http://127.0.0.1:${(g.server.address() as AddressInfo).port}`;
    }),
  );
  const numbers: number[] = [];
  for (const i of [0, 1, 1, 1, 0]) {
    const res = await fetch(`${bases[i]}/join`, { method: 'POST' });
    numbers.push(((await res.json()) as { number: number }).number);
  }
  assert.deepEqual(numbers, [1, 2, 3, 4, 5]);
});

test('a full gate refuses new people but still sells', async (t) => {
  await newSale(db, 10);
  await db.query('UPDATE dispenser SET next_number = 2');
  await db.query("UPDATE door SET moved_at = clock_timestamp() - interval '1 second'");
  const gate = await createGate({ db, secret, maxJoining: 0 });
  await new Promise<void>((done) => gate.server.listen(0, '127.0.0.1', done));
  t.after(() => gate.close());
  const base = `http://127.0.0.1:${(gate.server.address() as AddressInfo).port}`;
  const refused = await fetch(`${base}/join`, { method: 'POST' });
  assert.equal(refused.status, 503);
  assert.equal(refused.headers.get('retry-after'), '1');
  const headers = { 'x-queue-token': await firstToken() };
  assert.equal((await fetch(`${base}/buy`, { method: 'POST', headers })).status, 200);
});

test('a database that hangs: people waiting notice nothing, buyers are told to retry', async (t) => {
  await newSale(db, 10);
  await db.query('UPDATE dispenser SET next_number = 101');
  await db.query("UPDATE door SET moved_at = clock_timestamp() - interval '1 second'");
  const wire = await startDistance(0);
  const far = new pg.Pool({ connectionString: postgres.farUrl, query_timeout: 300 });
  far.on('error', () => {});
  const gate = await createGate({ db: far, secret });
  await new Promise<void>((done) => gate.server.listen(0, '127.0.0.1', done));
  const base = `http://127.0.0.1:${(gate.server.address() as AddressInfo).port}`;
  t.after(async () => {
    wire.stop();
    await gate.close();
    await far.end();
  });
  const headers = { 'x-queue-token': await firstToken() };
  const buy = () => fetch(`${base}/buy`, { method: 'POST', headers });

  wire.freeze(true);
  const start = performance.now();
  assert.equal((await fetch(`${base}/status`)).status, 200);
  assert.ok(performance.now() - start < 100);
  assert.equal((await buy()).status, 503);
  assert.ok(performance.now() - start < 1000);
  wire.freeze(false);
  let answer = await buy();
  for (let i = 0; i < 20 && answer.status === 503; i++) answer = await buy();
  assert.equal(answer.status, 200);
  assert.equal((await db.query('SELECT count(*)::int AS n FROM orders')).rows[0].n, 1);
});
