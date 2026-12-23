import { createServer, type IncomingMessage, type Server, type ServerResponse } from 'node:http';
import { setTimeout as sleep } from 'node:timers/promises';
import type pg from 'pg';
import { Batcher, Overloaded } from './batcher.ts';
import { moveDoor, type DoorState } from './door.ts';
import { Metrics } from './metrics.ts';
import { seller } from './sell.ts';
import { accountTokens, Tokens } from './token.ts';

export interface GateOptions {
  db: pg.Pool;
  secret: string;
  /** Shared with the login service, which signs accounts with it. */
  accountSecret: string;
  /** Joins waiting for a number. More get a 503, so that people who may buy still can. */
  maxJoining?: number;
}

export interface Gate {
  server: Server;
  close(): Promise<void>;
}

export async function createGate({
  db,
  secret,
  accountSecret,
  maxJoining,
}: GateOptions): Promise<Gate> {
  const { rows } = await db.query<{ sale: string }>('SELECT sale FROM stock');
  if (!rows[0]) throw new Error('No sale. Run `npm run sale:create` first.');
  const tokens = new Tokens(secret, rows[0].sale);
  const accounts = accountTokens(accountSecret);
  const metrics = new Metrics();
  const sell = seller(db, 'batch');
  // Numbers are given to people who are here now. A gate never keeps some for later: a late
  // arrival at a quiet gate would get an early number.
  const joins = new Batcher<string, number>(
    async (people) => {
      const { rows } = await db.query<{ account: string; number: string }>({
        name: 'join',
        text: 'SELECT * FROM join_queue($1::text[])',
        values: [people],
      });
      const places = new Map(rows.map((r) => [r.account, Number(r.number)]));
      return people.map((account) => places.get(account)!);
    },
    2000,
    maxJoining,
  );
  // Looked up in batches too, so that curious people never hold more than one connection.
  const tickets = new Batcher<string, number | undefined>(async (people) => {
    const { rows } = await db.query<{ account: string; number: string }>(
      'SELECT account, number FROM orders JOIN places USING (number) WHERE account = ANY($1)',
      [people],
    );
    const found = new Map(rows.map((r) => [r.account, Number(r.number)]));
    return people.map((account) => found.get(account));
  });

  let door: DoorState;
  let status: string;
  let doorReadAt = 0;
  const refresh = async () => {
    door = await moveDoor(db);
    status = JSON.stringify(door);
    doorReadAt = performance.now();
  };
  await refresh();
  let refreshing = false;
  const timer = setInterval(async () => {
    if (refreshing) return;
    refreshing = true;
    // With the database away the door stays where it is, and waiting people notice nothing.
    await refresh().catch((err) => console.error('door:', err.message));
    refreshing = false;
  }, 250);

  async function handle(req: IncomingMessage, res: ServerResponse) {
    switch (`${req.method} ${req.url}`) {
      case 'GET /status':
        // The same answer for everyone, so a CDN can give it to all of them.
        res.setHeader('cache-control', 'public, max-age=1');
        return send(res, 200, status);
      case 'POST /join': {
        if (door.soldOut) return send(res, 410, '{"error":"sold_out"}');
        const account = accounts.read(req.headers['x-account-token'] as string | undefined);
        if (!account) return send(res, 401, '{"error":"sign_in"}');
        const number = await joins.add(account);
        return send(res, 201, JSON.stringify({ number, token: tokens.issue(number) }));
      }
      case 'POST /buy': {
        const number = Number(tokens.read(req.headers['x-queue-token'] as string | undefined));
        if (!number) return send(res, 401, '{"error":"bad_token"}');
        // Another gate may have read the door a moment later than this one, and said "your turn".
        if (number > door.serving && number <= door.serving + door.perSecond) await sleep(300);
        // After the last ticket there is nothing to wait for: either you have one or you do not.
        if (number > door.serving && !door.soldOut)
          return send(res, 425, '{"error":"not_your_turn"}');
        // Asking twice is safe: the number is the order's primary key.
        const sold = await sell(number);
        return sold
          ? send(res, 200, `{"ticket":${number}}`)
          : send(res, 410, '{"error":"sold_out"}');
      }
      case 'GET /ticket': {
        // For someone who lost their place's token. The account is enough to find the ticket.
        const account = accounts.read(req.headers['x-account-token'] as string | undefined);
        if (!account) return send(res, 401, '{"error":"sign_in"}');
        const ticket = await tickets.add(account);
        res.setHeader('cache-control', 'no-store');
        return ticket
          ? send(res, 200, `{"ticket":${ticket}}`)
          : send(res, 404, '{"error":"no_ticket"}');
      }
      case 'GET /metrics':
        res.setHeader('content-type', 'text/plain; version=0.0.4');
        return send(
          res,
          200,
          metrics.text({
            door_serving: door.serving,
            door_age_seconds: (performance.now() - doorReadAt) / 1000,
          }),
        );
      case 'GET /health':
        return send(res, 200, '{"ok":true}');
      default:
        return send(res, 404, '{"error":"not_found"}');
    }
  }

  const server = createServer((req, res) => {
    req.resume();
    const start = performance.now();
    res.once('finish', () => {
      const route = ROUTES.has(req.url!) ? req.url! : 'other';
      metrics.record(route, res.statusCode, (performance.now() - start) / 1000);
    });
    handle(req, res).catch((err) => {
      if (!(err instanceof Overloaded)) console.error(err.message);
      res.setHeader('retry-after', '1');
      send(res, 503, '{"error":"try_again"}');
    });
  });
  // Longer than the load balancer's, so that we are never the side that closes an idle connection.
  server.keepAliveTimeout = 75_000;
  server.maxConnections = 10_000;

  return {
    server,
    async close() {
      const closed = new Promise((done) => server.close(done));
      server.closeIdleConnections();
      await closed;
      clearInterval(timer);
    },
  };
}

const ROUTES = new Set(['/status', '/join', '/buy', '/ticket', '/health', '/metrics']);

function send(res: ServerResponse, code: number, body: string) {
  if (res.headersSent) return;
  if (!res.hasHeader('content-type')) res.setHeader('content-type', 'application/json');
  res.writeHead(code, { 'content-length': Buffer.byteLength(body) });
  res.end(body);
}
