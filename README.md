# Ticket Rush

A million people want 50,000 tickets at the same moment. This is a server for that moment, in TypeScript with one PostgreSQL, and a simulated crowd to prove it holds.

[![CI](https://github.com/nuttakulsv/ticket-rush/actions/workflows/ci.yml/badge.svg)](https://github.com/nuttakulsv/ticket-rush/actions/workflows/ci.yml) · [ภาษาไทย](README.th.md)

|                                             | 100,000 people | 100,000, with both faults | 1,000,000, with both faults |
| ------------------------------------------- | -------------: | ------------------------: | --------------------------: |
| Tickets sold, of 50,000                     |         50,000 |                    50,000 |                      50,000 |
| Sold twice, lost, or left without an answer |              0 |                         0 |                           0 |
| Getting a number, half of the people        |          1.6 s |                     6.7 s |                        75 s |
| Getting a number, 99%                       |          3.6 s |                      34 s |                       134 s |
| Buying when it is your turn, half           |          1.1 s |                     7.7 s |                        19 s |
| Buying when it is your turn, 99%            |          3.6 s |                      33 s |                       131 s |
| Requests answered by the 2 gates            |        428,690 |                   359,711 |                   1,175,581 |
| Most memory a gate used                     |         157 MB |                    233 MB |                      235 MB |

The gates are two Node processes with a 128 MB heap each. The faults are a gate killed without warning, and the database crashed for three seconds. Waiting times include every retry.

The zeros are the result. The waiting times are what one small machine can do: GitHub's runner has 4 cores, and the crowd, the gates and the database all share them. [The numbers in the tables come from this workflow](https://github.com/nuttakulsv/ticket-rush/actions/workflows/measure.yml).

After every run the crowd's story is compared with the database: no more orders than tickets, every promised ticket exists, no ticket promised twice, and nobody left without an answer. If one of these is false the run fails.

## How it works

```mermaid
flowchart LR
  crowd([Crowd]) -->|"GET /status"| cdn[CDN, 1 s cache]
  cdn --> gates
  crowd -->|"POST /join, /buy"| gates[Gates<br/>keep nothing]
  gates -->|people who arrive together<br/>share one call| pg[(PostgreSQL<br/>stock, orders, outbox)]
  pg --> relay[Relay]
  relay --> kafka[[Kafka]]
  kafka --> workers[Workers]
  workers -->|at a rate it can take| issuer[Slow ticket issuer]
```

1. **`/join` gives your account a number**, signed by the server. Ask again, at any gate, and it is the same number. One account, one place, one ticket.
2. **`/status` says which number is being served.** It is the same answer for everyone, so a CDN can give it.
3. **The door opens at a steady rate.** Every gate pushes it and none is the leader.
4. **`/buy` sells to everyone who arrived together in one database call.** Asking again with the same number gives the same ticket.
5. **Slow work goes through Kafka**, after the buyer has the answer.

What happens when each part is full or gone is in [limits.md](docs/limits.md). How to run a sale is in [runbook.md](docs/runbook.md).

## Why one row is enough

All buyers want the same row: the number of tickets left. The usual transaction locks it, and holds the lock while the app and the database talk. So the distance to the database decides how fast you can sell.

1,000 buyers at once, tickets sold per second, median of 3 runs:

|                             | Database next door | 1 ms away | 5 ms away |
| --------------------------- | -----------------: | --------: | --------: |
| A transaction from the app  |                813 |       142 |        35 |
| One function call per buyer |                827 |     1,317 |       640 |
| One function call per batch |             85,605 |    60,999 |    26,540 |

The one-way delay is added by a small proxy. 1 ms is what you may see between zones in one region.

Batching wins because the lock is never held while a message crosses the network, and one lock serves hundreds of buyers. There is no timer: a batch is whoever arrived while the last one was running. With one buyer it is one buyer.

One trap on the way: PostgreSQL makes the plan for a function when it is first used, and at the start of a sale the tables are empty. It kept that plan and read the whole queue for every batch. With 500,000 people in the queue a batch of 100 took 24 ms on my laptop, and 0.7 ms after the fix. [A test](test/sale.test.ts) counts the rows that are read.

## When something behind the sale is slow

Each ticket has to be issued by an outside service that handles 500 a second. 20,000 are for sale.

|                            | Buyers wait for the issuer |                        Through Kafka |
| -------------------------- | -------------------------: | -----------------------------------: |
| Buyers served per second   |                        487 |                  all 20,000 in 0.5 s |
| Slowest 1% waited at least |                       11 s |                               119 ms |
| Last ticket issued         |              with the sale | 74 s later, 17 s of it without Kafka |

In the Kafka run a worker was killed, then Kafka itself. 100 more tickets were sold while Kafka was away. At the end every order was issued, except the 4 that the issuer refuses for good, which are in a topic of their own.

Killing Kafka was worth the trouble. The first time, a worker ended without a sound and the backlog drained at half speed. Then I made it reconnect, and in 2 of some 20 runs a third of the work stood still with no error. I could not catch that one in the act. The likely reason is that the old group member stayed alive and held two of the six partitions. A worker that loses Kafka now ends, and is started again as a new process. It has not happened since.

## Try it

You need Node 24. PostgreSQL comes with `npm ci`.

```bash
git clone https://github.com/nuttakulsv/ticket-rush && cd ticket-rush && npm ci

# 100,000 people, a gate killed at 8 s, the database crashed at 15 s
npm run rush -- --users 100000 --arrive 30 --admit 2000 --kill 8 --crash-db 15

# A million. Needs about 8 GB of memory and a few minutes.
npm run rush -- --edge --users 1000000 --arrive 60 --admit 1000 --kill 10 --crash-db 25

# Three ways to sell from one row
npm run sell

# The slow issuer, with Java 17 or newer for Kafka
npm run kafka:install && npm run backlog
```

## What this does not show

- **Everything ran on one machine**, so nobody knows from this how fast two gates and a database are on their own. On a laptop (Apple M2) half of the 100,000 had their number in 14 ms, on the runner in 1.6 s. The zeros were the same on both.
- **People share connections**, 128 per gate, as they would behind a load balancer. A million real TLS connections are the load balancer's problem and are not tested.
- **In the million run `/status` comes from a simulated CDN**: each of the two crowd threads asks a gate once a second. Without it the crowd needs some 30,000 requests a second, more than one machine can send. The 100,000 runs have no CDN.
- **Not in here:** the login service, payment, a standby database. [What that would take](docs/limits.md#what-is-not-solved-here).

## License

MIT
