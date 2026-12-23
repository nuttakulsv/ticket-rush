import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import type { AddressInfo } from 'node:net';
import { test } from 'node:test';
import { issue, work } from '../src/worker.ts';

test('only an answer about the order itself refuses it', async (t) => {
  const answers = [401, 500, 201, 422];
  const server = createServer((req, res) => {
    req.resume();
    res.writeHead(answers.shift()!).end();
  });
  await new Promise<void>((done) => server.listen(0, '127.0.0.1', done));
  t.after(() => server.close());
  const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  assert.equal(await issue(url, 'sale:1'), 'issued');
  assert.equal(await issue(url, 'sale:2'), 'refused');
});

test('stopping ends the retries at once', async () => {
  const stop = new AbortController();
  const waiting = issue('http://127.0.0.1:1', 'sale:1', stop.signal);
  setTimeout(() => stop.abort(), 50);
  await assert.rejects(waiting, { name: 'AbortError' });
});

test('settings that would lose orders are refused', async () => {
  const base = { brokers: [], issuerUrl: 'http://x', signal: AbortSignal.abort() };
  for (const concurrency of [0, NaN, 1.5])
    await assert.rejects(work({ ...base, concurrency }), /concurrency/);
  await assert.rejects(work({ ...base, issuerUrl: 'x', concurrency: 1 }), /URL/);
});
