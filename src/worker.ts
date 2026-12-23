import * as http from 'node:http';
import * as https from 'node:https';
import { setTimeout as sleep } from 'node:timers/promises';
import { Consumer, Producer, stringDeserializers, stringSerializers } from '@platformatic/kafka';
import { FAILED_TOPIC, TOPIC } from './relay.ts';

export interface WorkerOptions {
  brokers: string[];
  issuerUrl: string;
  /** Requests to the ticket issuer at the same time. This is what protects it. */
  concurrency: number;
  signal: AbortSignal;
}

/**
 * Sends each sold ticket to a slow outside service, at a rate that service can take. An offset is
 * committed after the work, so a killed worker's orders are done again by the next one. The issuer
 * must recognise the idempotency key.
 *
 * Losing Kafka ends this with an error, and the process with it. Whatever runs the process starts
 * it again. Connecting again in here could leave the old group member alive, holding partitions
 * that nobody reads.
 */
export async function work({ brokers, issuerUrl, concurrency, signal }: WorkerOptions) {
  // With no loops a batch would be "done" at once, and its orders lost.
  if (!Number.isInteger(concurrency) || concurrency < 1) throw new Error('bad concurrency');
  if (!/^https?:/.test(issuerUrl)) throw new Error('bad issuer URL');
  const base = { bootstrapBrokers: brokers, clientId: 'worker', timeout: 5000 };
  const producer = new Producer({ ...base, serializers: stringSerializers, acks: -1 });
  const consumer = new Consumer({
    ...base,
    groupId: 'ticket-issuer',
    deserializers: stringDeserializers,
  });
  const stream = await consumer.consume({
    topics: [TOPIC],
    batch: 500,
    autocommit: false,
    mode: 'committed',
    fallbackMode: 'earliest',
    sessionTimeout: 10_000,
    heartbeatInterval: 1000,
    // Read little ahead: what waits belongs in Kafka and not in this process.
    highWaterMark: 1,
  });
  signal.addEventListener('abort', () => void stream.close().catch(() => {}));

  for await (const batch of stream) {
    const todo = batch.messages.map((m) => m.value);
    const loops = Array.from({ length: concurrency }, async () => {
      for (let key = todo.pop(); key !== undefined; key = todo.pop()) {
        const outcome = await issue(issuerUrl, key, signal);
        if (outcome === 'issued') continue;
        const topic = outcome === 'refused' ? FAILED_TOPIC : TOPIC;
        await producer.send({ messages: [{ topic, key, value: key }] });
      }
    });
    await Promise.all(loops);
    await batch.commit();
  }
  await consumer.close(true);
  await producer.close(true);
}

/**
 * `refused` only for answers about this one order. A 401 or a 500 says something about the issuer
 * or about our settings, so after some tries the order goes to the back of the line (`later`) and
 * does not hold up the others.
 */
export async function issue(
  url: string,
  key: string,
  signal?: AbortSignal,
): Promise<'issued' | 'refused' | 'later'> {
  for (let attempt = 0; attempt < 10; attempt++) {
    signal?.throwIfAborted();
    const status = await post(`${url}/tickets`, { 'idempotency-key': key }, signal).catch(() => 0);
    if (status >= 200 && status < 300) return 'issued';
    if (status === 400 || status === 422) return 'refused';
    const pause = Math.min(5000, 100 * 2 ** attempt) * (0.5 + Math.random() / 2);
    await sleep(pause, undefined, { signal });
  }
  return 'later';
}

const options = { keepAlive: true, maxSockets: 100 };
const agents = { 'http:': new http.Agent(options), 'https:': new https.Agent(options) };

// Not fetch: it opens as many connections as there are calls.
function post(url: string, headers: Record<string, string>, stop?: AbortSignal): Promise<number> {
  const timeout = AbortSignal.timeout(5000);
  const signal = stop ? AbortSignal.any([stop, timeout]) : timeout;
  const secure = url.startsWith('https:');
  const agent = agents[secure ? 'https:' : 'http:'];
  return new Promise((resolve, reject) => {
    (secure ? https : http)
      .request(url, { method: 'POST', agent, headers, signal }, (res) => {
        res
          .resume()
          .once('end', () => resolve(res.statusCode!))
          .once('error', reject);
      })
      .once('error', reject)
      .end();
  });
}
