# Ticket Rush

A million people want 50,000 tickets at the same moment. This is a server for that moment, in TypeScript with one PostgreSQL, and a simulated crowd to prove it holds.

[![CI](https://github.com/nuttakulsv/ticket-rush/actions/workflows/ci.yml/badge.svg)](https://github.com/nuttakulsv/ticket-rush/actions/workflows/ci.yml) · [ภาษาไทย](README.th.md)

|                                             | 100,000 people | 100,000, with both faults | 1,000,000, with both faults |
| ------------------------------------------- | -------------: | ------------------------: | --------------------------: |
| Tickets sold, of 50,000                     |         50,000 |                    50,000 |                      50,000 |
| Sold twice, lost, or left without an answer |              0 |                         0 |                           0 |
| Getting a number, half of the people        |          13 ms |                     15 ms |                       3.5 s |
| Getting a number, 99%                       |         143 ms |                     3.6 s |                      14.8 s |
| Buying when it is your turn, half           |          17 ms |                     17 ms |                       1.5 s |
| Buying when it is your turn, 99%            |         537 ms |                     3.9 s |                      15.4 s |
| Requests answered by the 2 gates            |        540,921 |                   563,801 |                   1,141,321 |
| Most memory a gate used                     |         131 MB |                    152 MB |                      186 MB |

The gates are two Node processes with a 128 MB heap each. The faults are a gate killed without warning, and the database crashed for three seconds. Waiting times include every retry.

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

1. **`/join` gives you a number**, signed by the server. You keep it, so a million people waiting need no memory, and any gate can serve you.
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
| A transaction from the app  |              5,251 |       162 |        39 |
| One function call per buyer |              9,449 |     6,713 |     1,576 |
| One function call per batch |             82,009 |    62,753 |    25,872 |

The one-way delay is added by a small proxy. 1 ms is what you may see between zones in one region.

Batching wins because the lock is never held while a message crosses the network, and one lock serves hundreds of buyers. There is no timer: a batch is whoever arrived while the last one was running. With one buyer it is one buyer.

## When something behind the sale is slow

Each ticket has to be issued by an outside service that handles 500 a second. 20,000 are for sale.

|                            | Buyers wait for the issuer |                        Through Kafka |
| -------------------------- | -------------------------: | -----------------------------------: |
| Buyers served per second   |                        488 |                  all 20,000 in 0.1 s |
| Slowest 1% waited at least |                     11.7 s |                                19 ms |
| Last ticket issued         |              with the sale | 76 s later, 17 s of it without Kafka |

In the Kafka run a worker was killed, then Kafka itself. 100 more tickets were sold while Kafka was away. At the end every order was issued, except the 4 that the issuer refuses for good, which are in a topic of their own.

Killing Kafka was worth the trouble. The first time, a worker ended without a sound and the backlog drained at half speed. Then I made it reconnect, and in 2 of some 20 runs a third of the work stood still with no error. I could not catch that one in the act. The likely reason is that the old group member stayed alive and held two of the six partitions. A worker that loses Kafka now ends, and is started again as a new process. It has not happened since.

## Try it

You need Node 24. PostgreSQL comes with `npm ci`.

```bash
git clone https://github.com/nuttakulsv/ticket-rush && cd ticket-rush && npm ci

# 100,000 people, a gate killed at 8 s, the database crashed at 15 s
npm run rush -- --users 100000 --arrive 30 --admit 2000 --kill 8 --crash-db 15

# A million. Needs about 8 GB of memory.
npm run rush -- --edge --users 1000000 --arrive 60 --admit 1000 --kill 10 --crash-db 25

# Three ways to sell from one row
npm run sell

# The slow issuer, with Java 17 or newer for Kafka
npm run kafka:install && npm run backlog
```

## What this does not show

- **Everything ran on one laptop** (Apple M2, 8 GB): the crowd, the gates and the database. They compete for the same CPU, so the waiting times say as much about the laptop as about the server. They also vary: in an earlier million run half of the people had their number within 0.1 seconds, and in the one above it took 3.5 s. What did not vary is the first two rows.
- **People share connections**, 128 per gate, as they would behind a load balancer. A million real TLS connections are the load balancer's problem and are not tested.
- **In the million run `/status` comes from a simulated CDN**: each of the two crowd threads asks a gate once a second. Without it the crowd needs some 30,000 requests a second, more than the laptop can send. The 100,000 runs have no CDN.
- **Not in here:** bots, accounts, payment, a standby database. [What that would take](docs/limits.md#what-is-not-solved-here).

## License

MIT
