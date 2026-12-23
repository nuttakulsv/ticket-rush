import pg from 'pg';
import { createGate } from './gate.ts';

const { DATABASE_URL, QUEUE_SECRET, ACCOUNT_SECRET, PORT = '3000' } = process.env;
if (!DATABASE_URL || !QUEUE_SECRET || !ACCOUNT_SECRET)
  throw new Error('Set DATABASE_URL, QUEUE_SECRET and ACCOUNT_SECRET');

const db = new pg.Pool({
  connectionString: DATABASE_URL,
  max: Number(process.env.DB_POOL ?? 10),
  // A database that hangs is worse than one that is down. Never wait for it longer than this.
  connectionTimeoutMillis: 2000,
  query_timeout: 2000,
});
db.on('error', (err) => console.error('database:', err.message));

const gate = await createGate({
  db,
  secret: QUEUE_SECRET,
  accountSecret: ACCOUNT_SECRET,
});
gate.server.listen(Number(PORT), process.env.HOST ?? '127.0.0.1');

process.once('SIGTERM', async () => {
  await gate.close();
  await db.end();
});
