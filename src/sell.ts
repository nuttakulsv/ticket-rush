import type pg from 'pg';
import { Batcher } from './batcher.ts';

export type Sell = (number: number) => Promise<boolean>;
export type Strategy = 'transaction' | 'function' | 'batch';

/** Three ways to sell the same ticket. All are correct. They differ in how long the row is locked. */
export function seller(db: pg.Pool, strategy: Strategy): Sell {
  const buy = async (numbers: number[]) => {
    const { rows } = await db.query<{ buy: string }>({
      name: 'buy',
      text: 'SELECT buy($1::bigint[])',
      values: [numbers],
    });
    return new Set(rows.map((r) => Number(r.buy)));
  };

  if (strategy === 'batch') {
    const batcher = new Batcher<number, boolean>(async (numbers) => {
      const holders = await buy(numbers);
      return numbers.map((n) => holders.has(n));
    });
    return (number) => batcher.add(number);
  }
  if (strategy === 'function') return async (number) => (await buy([number])).has(number);

  // The usual way: the row stays locked while the application and the database talk.
  return async (number) => {
    const client = await db.connect();
    let failure: Error | undefined;
    client.on('error', onError);
    function onError(err: Error) {
      failure = err;
    }
    try {
      await client.query('BEGIN');
      const stock = await client.query(
        'UPDATE stock SET left_over = left_over - 1 WHERE id = 1 AND left_over > 0',
      );
      const order =
        stock.rowCount &&
        (await client.query(
          `WITH o AS (INSERT INTO orders (number) VALUES ($1) ON CONFLICT DO NOTHING RETURNING number)
           INSERT INTO outbox SELECT number FROM o`,
          [number],
        ));
      if (order && order.rowCount) {
        await client.query('COMMIT');
        return true;
      }
      await client.query('ROLLBACK');
      const mine = await client.query('SELECT FROM orders WHERE number = $1', [number]);
      return mine.rowCount === 1;
    } catch (err) {
      failure = err as Error;
      await client.query('ROLLBACK').catch(() => {});
      throw err;
    } finally {
      client.off('error', onError);
      client.release(failure);
    }
  };
}
