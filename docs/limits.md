# What runs out, and what happens then

Every server has a limit. The question is whether it says "later" or falls over. This page lists each resource, what guards it, and what to do when the guard is busy all day.

## The guards

| What runs out                    | What guards it                                                                                                                                       | What people notice                                          | Code                            |
| -------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------- | ------------------------------- |
| Room at the checkout             | The door lets a fixed number of people in per second. The rest wait with a number.                                                                   | A place in the queue and a time                             | [door.ts](../src/door.ts)       |
| Requests from people waiting     | `/status` is the same for everyone and may be cached for a second, so a CDN answers it                                                               | Nothing                                                     | [gate.ts](../src/gate.ts)       |
| Memory for the queue             | A place is a signed number that the person keeps. The gates store nothing per person, and the database one small row.                                | Nothing                                                     | [token.ts](../src/token.ts)     |
| Lock time on the stock row       | Buyers who arrive together are sold to in one short database call                                                                                    | Nothing                                                     | [batcher.ts](../src/batcher.ts) |
| Database connections             | 10 per gate, however many people come                                                                                                                | Nothing                                                     | [main.ts](../src/main.ts)       |
| Patience with a hanging database | Every query gives up after 2 seconds                                                                                                                 | "Try again", and the same number still gets the same ticket | [main.ts](../src/main.ts)       |
| A gate's memory                  | At most 10,000 connections, 5,000 joins and 5,000 buyers waiting. The two have separate lines, so a crowd at the entrance cannot block the checkout. | "Try again in a second"                                     | [gate.ts](../src/gate.ts)       |
| A slow outside service           | Kafka holds the work. Workers call the service at a rate it can take.                                                                                | The ticket is theirs at once, the e-mail comes later        | [worker.ts](../src/worker.ts)   |
| Kafka itself                     | Orders wait in a PostgreSQL table until Kafka has them                                                                                               | Nothing                                                     | [relay.ts](../src/relay.ts)     |

Two rules are behind all of them:

- **Every waiting line has a maximum, or lives on disk.** A list in memory without a limit is how a slow minute turns into a crash.
- **Saying no must be cheaper than saying yes.** A 503 here costs no database call.

## Why Kafka comes after the sale and not before it

It is tempting to put every purchase into Kafka and let workers sell at their own pace. I did not, for two reasons.

The buyer needs an answer now. With Kafka in front, "did I get a ticket?" becomes a second system to ask, poll and keep correct.

It also would not make selling faster. The stock row is the limit either way, and batching gives it the thing Kafka would have given: many buyers in one write. The door already flattens the peak.

What does belong in Kafka is work that is slow, that nobody waits for, and that must not be lost.

## When a guard is busy all day

In the order I would do them. Each step is only worth it when the number next to it is reached.

1. **Gates at 70% CPU: add gates.** They share nothing but the database. Watch the connections: 50 gates with 10 each is 500, and then PgBouncer goes in between.
2. **Tickets are issued too slowly: ask the issuer for more, then add workers.** The topic has 6 partitions, so a 7th worker would do nothing until there are more.
3. **The door's rate is too low for the event: raise `per_second` in the `door` table.** It works during a sale. Measure `/buy` first with `npm run rush`.
4. **One database cannot sell fast enough: split the stock.** Ten rows with a tenth of the tickets each lock separately, and then live in separate databases. The price is the end of the sale: some rows are empty while others are not, so buyers have to be sent on, and "sold out" takes longer to know. [The measurements](../README.md#why-one-row-is-enough) say this is far away.
5. **One region is too far from buyers: put gates in more regions, and keep the stock in one.** Batching is what makes distance bearable. Two regions that both sell need two stocks.

## What is not solved here

- **The queue decides who may buy, not who gets the last ticket.** Two people who are let in together race for it.
- **The issuer has to recognise the idempotency key.** An order is sent again after a crash, and without that it is issued twice.
- **Bots.** An account gets one place and one ticket, so whoever has a thousand accounts gets a thousand places. Making accounts expensive is the login service's job.
- **Passing a place on.** Whoever holds the queue token can buy with it. The ticket still belongs to the account that joined.
- **The database's disk.** The crash test ends the PostgreSQL process, not the machine. For that you need a synchronous standby, and every sale then waits for its answer.
- **One Kafka broker** is a test setup. Production needs three, with `min.insync.replicas=2`.
- **Paying.** A ticket here is final. With payment it is a reservation that has to expire, and the stock has to go back.
