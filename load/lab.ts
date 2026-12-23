import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { existsSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect, createServer, type Socket } from 'node:net';
import { join } from 'node:path';
import { Admin } from '@platformatic/kafka';
import EmbeddedPostgres from 'embedded-postgres';
import type pg from 'pg';
import { createTopics } from '../src/relay.ts';
import { createSale } from '../src/schema.ts';

const PG_PORT = 54340;
const PROXY_PORT = 54341;

/** A real PostgreSQL from a package, so that a run needs no Docker. */
export async function startPostgres(name = 'run') {
  const dir = join(process.cwd(), '.lab', name);
  rmSync(dir, { recursive: true, force: true });
  const server = new EmbeddedPostgres({
    databaseDir: dir,
    user: 'lab',
    password: 'lab',
    port: PG_PORT,
    persistent: false,
    onLog: () => {},
  });
  await server.initialise();
  await server.start();
  return {
    url: `postgres://lab:lab@127.0.0.1:${PG_PORT}/postgres`,
    /** The same database, `ms` away in each direction. */
    farUrl: `postgres://lab:lab@127.0.0.1:${PROXY_PORT}/postgres`,
    /** Ends every connection at once and skips the clean shutdown, so that it has to recover. */
    async crash() {
      const pid = Number(readFileSync(join(dir, 'postmaster.pid'), 'utf8').split('\n')[0]);
      process.kill(pid, 'SIGQUIT');
      while (existsSync(join(dir, 'postmaster.pid'))) await new Promise((r) => setTimeout(r, 20));
    },
    restart: () => server.start(),
    stop: () => server.stop(),
  };
}

/** Holds every chunk between app and database for `ms`. Runs inside the process that calls it. */
export function startDistance(ms: number) {
  const pipe = (from: Socket, to: Socket) => {
    // Timers with the same delay fire in the order they were set, so bytes stay in order.
    from.on('data', (chunk) => setTimeout(() => to.writable && to.write(chunk), ms));
    from.on('error', () => to.destroy());
    from.on('close', () => setTimeout(() => to.destroy(), ms));
  };
  const sockets = new Set<Socket>();
  let frozen = false;
  const server = createServer({ noDelay: true }, (client) => {
    const upstream = connect({ port: PG_PORT, host: '127.0.0.1', noDelay: true });
    for (const s of [client, upstream]) sockets.add(s.on('close', () => sockets.delete(s)));
    pipe(client, upstream);
    pipe(upstream, client);
    if (frozen) for (const s of [client, upstream]) s.pause();
  });
  return new Promise<{ freeze(frozen: boolean): void; stop(): void }>((done) =>
    server.listen(PROXY_PORT, '127.0.0.1', () =>
      done({
        /** A database that accepts connections and then says nothing. */
        freeze: (value) => {
          frozen = value;
          for (const s of sockets)
            if (value) s.pause();
            else s.resume();
        },
        stop: () => {
          server.close();
          for (const s of sockets) s.destroy();
        },
      }),
    ),
  );
}

/** Starts a gate, and starts it again if it dies before it is ready, as a supervisor would. */
export async function startGate(port: number, env: Record<string, string>): Promise<ChildProcess> {
  const start = () =>
    spawn(process.execPath, ['--max-old-space-size=128', 'src/main.ts'], {
      env: { ...process.env, PORT: String(port), ...env },
      stdio: ['ignore', 'inherit', 'ignore'],
    });
  let child = start();
  for (let i = 0; i < 300; i++) {
    if (child.exitCode !== null) child = start();
    const ok = await fetch(`http://127.0.0.1:${port}/health`).then(
      (r) => r.ok,
      () => false,
    );
    if (ok) return child;
    await new Promise((r) => setTimeout(r, 100));
  }
  throw new Error(`gate on ${port} did not start`);
}

/** Only for tests: forgets the last sale. */
export async function newSale(db: pg.Pool, tickets: number, perSecond = 1000) {
  await db.query('DROP TABLE IF EXISTS stock, dispenser, door, orders, outbox, places CASCADE');
  await createSale(db, tickets, perSecond);
}

const KAFKA = join(process.cwd(), '.lab', 'bin', 'kafka_2.13-4.2.2');
export const KAFKA_BROKER = '127.0.0.1:19092';

/** One Kafka broker with a small heap. `npm run kafka:install` downloads it. */
export async function startKafka() {
  if (!existsSync(KAFKA)) throw new Error('Run `npm run kafka:install` first');
  const dir = join(process.cwd(), '.lab', 'kafka');
  const config = join(process.cwd(), '.lab', 'kafka.properties');
  rmSync(dir, { recursive: true, force: true });
  writeFileSync(
    config,
    [
      'process.roles=broker,controller',
      'node.id=1',
      `listeners=PLAINTEXT://${KAFKA_BROKER},CONTROLLER://127.0.0.1:19093`,
      `advertised.listeners=PLAINTEXT://${KAFKA_BROKER}`,
      'controller.listener.names=CONTROLLER',
      'controller.quorum.bootstrap.servers=127.0.0.1:19093',
      `log.dirs=${dir}`,
      'offsets.topic.replication.factor=1',
      'transaction.state.log.replication.factor=1',
      'transaction.state.log.min.isr=1',
      'group.initial.rebalance.delay.ms=0',
      'auto.create.topics.enable=false',
    ].join('\n'),
  );
  const env = {
    ...process.env,
    KAFKA_HEAP_OPTS: '-Xmx512m -Xms256m',
    LOG_DIR: join(process.cwd(), '.lab', 'kafka-logs'),
  };
  const sh = (name: string) => join(KAFKA, 'bin', name);
  const id = execFileSync(sh('kafka-storage.sh'), ['random-uuid'], {
    env,
    encoding: 'utf8',
  }).trim();
  execFileSync(sh('kafka-storage.sh'), ['format', '--standalone', '-t', id, '-c', config], { env });
  let broker: ChildProcess;
  const start = async () => {
    broker = spawn(sh('kafka-server-start.sh'), [config], { env, stdio: 'ignore' });
    for (let i = 0; i < 120; i++) {
      const admin = new Admin({ clientId: 'lab', bootstrapBrokers: [KAFKA_BROKER], retries: 0 });
      const up = await admin.metadata({ topics: [] }).then(
        () => true,
        () => false,
      );
      await admin.close().catch(() => {});
      if (up) return;
      await new Promise((r) => setTimeout(r, 250));
    }
    throw new Error('Kafka did not start');
  };
  await start();
  await createTopics([KAFKA_BROKER], 1);
  return {
    kill: () => broker.kill('SIGKILL'),
    restart: start,
  };
}
