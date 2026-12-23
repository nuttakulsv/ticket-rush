import { parentPort, workerData } from 'node:worker_threads';
import { Pool } from 'undici';
import { accountTokens } from '../src/token.ts';
import { Histogram } from './histogram.ts';

/**
 * A crowd of simulated people in one thread. Each one arrives, takes a number, checks the door now
 * and then, and buys when it is their turn. They share connections, as they would behind a load
 * balancer. Every latency counts from the moment the person wanted to act until they got a real
 * answer, retries included, so an outage or a slow generator shows up in the numbers.
 */
export interface CrowdInput {
  users: number;
  arriveOverMs: number;
  gates: string[];
  connections: number;
  startAt: number;
  giveUpAt: number;
  /** Answer /status from a one-second cache, as a CDN location would. */
  edge: boolean;
  /** Makes the accounts of this thread different from the others'. */
  name: string;
  accountSecret: string;
}

export interface CrowdResult {
  join: Uint32Array;
  status: Uint32Array;
  buy: Uint32Array;
  tickets: number[];
  soldOut: number;
  gaveUp: number;
  tooEarly: number;
  shed: number;
  unreachable: number;
  /** Answered by a gate. */
  requests: number;
  fromEdge: number;
  wrongNumber: number;
  users: number;
}

const input = workerData as CrowdInput;
const pools = input.gates.map(
  (url) => new Pool(url, { connections: input.connections, pipelining: 1 }),
);
const latency = { join: new Histogram(), status: new Histogram(), buy: new Histogram() };
const result = {
  soldOut: 0,
  gaveUp: 0,
  tooEarly: 0,
  shed: 0,
  unreachable: 0,
  requests: 0,
  fromEdge: 0,
  wrongNumber: 0,
};
const tickets: number[] = [];

const JOIN = 0;
const WAIT = 1;
const BUY = 2;
const state = new Uint8Array(input.users);
const failures = new Uint8Array(input.users);
const numbers = new Float64Array(input.users);
const accounts = accountTokens(input.accountSecret);
const tokens = new Array<string>(input.users);
/** When the person first wanted what they are still trying to get. 0 when not retrying. */
const since = new Float64Array(input.users);

// A timing wheel: one list of people for every 20 ms. A million timers would cost far more.
const TICK = 20;
const wheel = new Map<number, number[]>();
let slot = Math.floor(input.startAt / TICK);
let left = input.users;

function at(time: number, user: number) {
  // Never a slot that has already been handled.
  const when = Math.max(slot, Math.ceil(time / TICK));
  const list = wheel.get(when);
  if (list) list.push(user);
  else wheel.set(when, [user]);
}

// Most people come at the start: arrivals fall off towards the end of the window.
for (let user = 0; user < input.users; user++) {
  at(input.startAt + input.arriveOverMs * Math.random() ** 2, user);
}

function finish() {
  left--;
}

// One origin request a second for everyone in this thread. A CDN location does the same.
let cached: Promise<[number, any]> | undefined;
let cachedUntil = 0;
function edge(send: () => Promise<[number, any]>) {
  if (cached && Date.now() < cachedUntil) {
    result.fromEdge++;
    return cached;
  }
  cachedUntil = Date.now() + 1000;
  cached = send().catch((err) => {
    cachedUntil = 0;
    throw err;
  });
  return cached;
}

const headersFor: Record<string, (user: number) => Record<string, string>> = {
  join: (user) => ({ 'x-account-token': accounts.issue(`${input.name}-${user}`) }),
  buy: (user) => ({ 'x-queue-token': tokens[user]! }),
};

async function act(user: number, due: number) {
  if (due > input.giveUpAt) {
    result.gaveUp++;
    return finish();
  }
  const kind = state[user] === JOIN ? 'join' : state[user] === WAIT ? 'status' : 'buy';
  const pool = pools[Math.floor(Math.random() * pools.length)]!;
  since[user] ||= due;
  const send = async (): Promise<[number, any]> => {
    const res = await pool.request({
      path: `/${kind}`,
      method: kind === 'status' ? 'GET' : 'POST',
      headers: headersFor[kind]?.(user),
    });
    result.requests++;
    return [res.statusCode, await res.body.json()];
  };
  let code: number;
  let body: any;
  try {
    [code, body] = await (input.edge && kind === 'status' ? edge(send) : send());
  } catch {
    // The gate died. Another one knows everything this one knew.
    result.unreachable++;
    const wait = 200 * 2 ** Math.min(5, failures[user]!++) * (0.5 + Math.random());
    return at(Date.now() + wait, user);
  }
  if (code === 503) {
    result.shed++;
    return at(Date.now() + 1000 + Math.random() * 1000, user);
  }
  if (code === 425) {
    // Still the same attempt to buy: the clock keeps running.
    result.tooEarly++;
    return at(Date.now() + 500, user);
  }
  latency[kind].add(Date.now() - since[user]!);
  since[user] = 0;
  failures[user] = 0;
  if (code === 410) {
    result.soldOut++;
    return finish();
  }
  if (kind === 'join') {
    numbers[user] = body.number;
    tokens[user] = body.token;
    state[user] = WAIT;
    return at(Date.now() + Math.random() * 1000, user);
  }
  if (kind === 'status') {
    if (body.soldOut) {
      result.soldOut++;
      return finish();
    }
    const ahead = numbers[user]! - body.serving;
    if (ahead <= 0) {
      state[user] = BUY;
      return at(Date.now(), user);
    }
    // Half of the expected wait: often enough near the door, rarely far from it.
    const wait = Math.min(30_000, Math.max(1000, (ahead / body.perSecond) * 500));
    return at(Date.now() + wait * (0.8 + Math.random() * 0.4), user);
  }
  if (code !== 200) throw new Error(`unexpected ${code} from ${kind}`);
  if (body.ticket !== numbers[user]) result.wrongNumber++;
  tickets.push(body.ticket);
  finish();
}

await new Promise<void>((done) => {
  const timer = setInterval(() => {
    const now = Math.floor(Date.now() / TICK);
    for (; slot <= now; slot++) {
      const people = wheel.get(slot);
      if (!people) continue;
      wheel.delete(slot);
      for (const user of people) void act(user, slot * TICK);
    }
    if (left === 0) {
      clearInterval(timer);
      done();
    }
  }, TICK / 2);
});

await Promise.all(pools.map((p) => p.close()));
parentPort!.postMessage({
  join: latency.join.counts,
  status: latency.status.counts,
  buy: latency.buy.counts,
  tickets,
  users: input.users,
  ...result,
} satisfies CrowdResult);
