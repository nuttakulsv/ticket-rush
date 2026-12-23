import assert from 'node:assert/strict';
import { test } from 'node:test';
import { Batcher, Overloaded } from '../src/batcher.ts';
import { Tokens } from '../src/token.ts';

const secret = 'x'.repeat(32);

test('a token is only good for the number it was signed for', () => {
  const tokens = new Tokens(secret, 'a');
  const token = tokens.issue(42);
  assert.equal(tokens.read(token), '42');
  const signature = token.split('.')[1];
  for (const forged of [
    `1.${signature}`,
    `042.${signature}`,
    '42.',
    '42',
    '',
    undefined,
    `${token}.x`,
    `.${signature}`,
  ])
    assert.equal(tokens.read(forged), undefined, forged);
  assert.equal(new Tokens('y'.repeat(32), 'a').read(token), undefined);
  assert.equal(new Tokens(secret, 'b').read(token), undefined, 'another sale');
  assert.throws(() => new Tokens('short', 'a'));
});

test('calls that arrive during a batch go out together in the next one', async () => {
  const sizes: number[] = [];
  const batcher = new Batcher<number, number>(async (items) => {
    sizes.push(items.length);
    await new Promise((r) => setTimeout(r, 1));
    return items.map((i) => i * 2);
  }, 50);
  const results = await Promise.all(Array.from({ length: 101 }, (_, i) => batcher.add(i)));
  assert.deepEqual(
    results,
    Array.from({ length: 101 }, (_, i) => i * 2),
  );
  assert.deepEqual(sizes, [1, 50, 50]);
});

test('a full batcher refuses at once, and a failed batch does not stop the next', async () => {
  let fail = true;
  const batcher = new Batcher<number, number>(
    async (items) => {
      await new Promise((r) => setTimeout(r, 1));
      if (fail) throw new Error('away');
      return items;
    },
    1,
    2,
  );
  const calls = [1, 2, 3].map((i) => batcher.add(i));
  await assert.rejects(batcher.add(4), Overloaded);
  for (const call of calls) await assert.rejects(call, /away/);
  fail = false;
  assert.equal(await batcher.add(5), 5);
});
