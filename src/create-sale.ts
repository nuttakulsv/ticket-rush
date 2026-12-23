import { parseArgs } from 'node:util';
import pg from 'pg';
import { createTopics } from './relay.ts';
import { createSale } from './schema.ts';

// usage: node src/create-sale.ts --tickets 50000 --per-second 1000 [--replicas 3]
const { values } = parseArgs({
  options: {
    tickets: { type: 'string' },
    'per-second': { type: 'string' },
    replicas: { type: 'string', default: '3' },
  },
});
const { DATABASE_URL, KAFKA_BROKERS = '127.0.0.1:9092' } = process.env;
if (!DATABASE_URL || !values.tickets || !values['per-second'])
  throw new Error('Set DATABASE_URL and give --tickets and --per-second');

// First, because this may run twice and the sale may not.
await createTopics(KAFKA_BROKERS.split(','), Number(values.replicas));
const db = new pg.Pool({ connectionString: DATABASE_URL });
await createSale(db, Number(values.tickets), Number(values['per-second']));
await db.end();
console.log('ready');
