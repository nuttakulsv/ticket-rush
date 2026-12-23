import pg from 'pg';
import { relay } from './relay.ts';
import { work } from './worker.ts';

// usage: node src/background.ts relay|worker
const { DATABASE_URL, KAFKA_BROKERS = '127.0.0.1:9092', ISSUER_URL } = process.env;
const brokers = KAFKA_BROKERS.split(',');
const stop = new AbortController();
process.once('SIGTERM', () => stop.abort());

if (process.argv[2] === 'relay') {
  if (!DATABASE_URL) throw new Error('Set DATABASE_URL');
  const db = new pg.Pool({
    connectionString: DATABASE_URL,
    max: 2,
    connectionTimeoutMillis: 2000,
    query_timeout: 5000,
  });
  db.on('error', (err) => console.error('database:', err.message));
  await relay(db, brokers, stop.signal);
  await db.end();
} else if (process.argv[2] === 'worker') {
  if (!ISSUER_URL) throw new Error('Set ISSUER_URL');
  const concurrency = Number(process.env.CONCURRENCY ?? 20);
  await work({ brokers, issuerUrl: ISSUER_URL, concurrency, signal: stop.signal }).catch((err) => {
    if (stop.signal.aborted) return;
    console.error('worker:', err.message);
    process.exit(1);
  });
} else {
  throw new Error('usage: node src/background.ts relay|worker');
}
