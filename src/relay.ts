import { setTimeout as sleep } from 'node:timers/promises';
import { Admin, Producer, stringSerializers } from '@platformatic/kafka';
import type pg from 'pg';

/** A message is `<sale>:<number>`, which is also the issuer's idempotency key. */
export const TOPIC = 'orders.sold';
export const FAILED_TOPIC = 'orders.failed';

export async function createTopics(brokers: string[], replicas: number) {
  const admin = new Admin({ clientId: 'setup', bootstrapBrokers: brokers });
  // Kafka deletes messages after a week by default. These are orders: they stay.
  const configs = [{ name: 'retention.ms', value: '-1' }];
  const existing = await admin.listTopics();
  for (const [topic, partitions] of [
    [TOPIC, 6],
    [FAILED_TOPIC, 1],
  ] as const)
    if (!existing.includes(topic))
      await admin.createTopics({ topics: [topic], partitions, replicas, configs });
  await admin.close();
}

/**
 * Moves orders from the outbox table to Kafka. The row is only gone once Kafka has the message, so
 * with Kafka away the outbox grows and the sale goes on. A crash between the two sends a message
 * twice, never zero times. Any number of relays may run.
 */
export async function relay(db: pg.Pool, brokers: string[], signal: AbortSignal) {
  const producer = new Producer({
    clientId: 'relay',
    bootstrapBrokers: brokers,
    serializers: stringSerializers,
    acks: -1,
    timeout: 5000,
    retries: 1,
  });
  while (!signal.aborted) {
    const moved = await moveBatch(db, producer).catch((err) => {
      console.error('relay:', err.message);
      return 0;
    });
    if (!moved) await sleep(200, undefined, { signal }).catch(() => {});
  }
  await producer.close(true);
}

async function moveBatch(db: pg.Pool, producer: Producer<string, string, string, string>) {
  const client = await db.connect();
  let failure: Error | undefined;
  // A client that is checked out gets no error handler from the pool, and would end the process.
  const onError = (err: Error) => (failure = err);
  client.on('error', onError);
  try {
    await client.query('BEGIN');
    const { rows } = await client.query<{ key: string }>(
      `DELETE FROM outbox WHERE number IN (
         SELECT number FROM outbox ORDER BY number LIMIT 1000 FOR UPDATE SKIP LOCKED
       ) RETURNING (SELECT sale FROM stock) || ':' || number AS key`,
    );
    if (rows.length) {
      const messages = rows.map(({ key }) => ({ topic: TOPIC, key, value: key }));
      await producer.send({ messages });
    }
    await client.query('COMMIT');
    return rows.length;
  } catch (err) {
    failure = err as Error;
    await client.query('ROLLBACK').catch(() => {});
    throw err;
  } finally {
    client.off('error', onError);
    client.release(failure);
  }
}
