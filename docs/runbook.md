# Running a sale

## What we promise

|                         | Target                                                                                                                                  | Where to read it                                                            |
| ----------------------- | --------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| Buying works            | 99.9% of `/buy` answers are not 5xx                                                                                                     | `http_request_duration_seconds_count{route="/buy"}`                         |
| Buying is quick         | 99% of `/buy` under 500 ms                                                                                                              | `http_request_duration_seconds_bucket{route="/buy",le="0.5"}`               |
| The queue moves         | The door was read less than 5 seconds ago                                                                                               | `door_age_seconds`                                                          |
| Tickets are issued      | Within an hour of the sale the outbox is empty, the Kafka lag of the group `ticket-issuer` is 0, and `orders.failed` has been looked at | All three. Lag alone is also 0 when orders are stuck before or after Kafka. |
| No ticket is sold twice | Always. Not a target.                                                                                                                   | The queries below                                                           |

Refusing people at `/join` is not a failure. It is the protection working.

## Before

1. Measure with the machine sizes you will use. `npm run rush` starts everything on one machine, so for this its crowd needs a machine of its own.
2. Create the sale, with a rate of half of what `/buy` managed: `npm run sale:create -- --tickets 50000 --per-second 1000`. It refuses to run on a database that has a sale.
3. Ask the issuer for their limit and set `CONCURRENCY` below it, over all workers together.
4. Check that the CDN caches `/status`: `curl -si` twice, the second is a hit.
5. Run gates, relay and workers under something that starts them again when they end. A worker that loses Kafka ends on purpose.

## During

**`door_age_seconds` grows.** The gates cannot read the database. People waiting see a queue that stands still, and buyers are told to try again. Nothing is lost. Look at the database, not at the gates.

**Many 503 on `/buy`.** The database is slower than the door. Slow the door: `UPDATE door SET per_second = 300`. Every gate follows within a second.

**Many 503 on `/join`.** Add gates. If buying is healthy this can also wait.

**Kafka is down.** The sale goes on. `SELECT count(*) FROM outbox` grows and empties by itself later. Nothing to do for the sale.

**The issuer is down.** The lag grows. Workers keep trying: after ten attempts an order goes to the back of the line. The same happens with a wrong password (401), so look at the issuer's answers.

**Orders arrive in `orders.failed`.** The issuer refused them for good, with a 400 or 422. Find out why, then send them again by hand.

## After

Both must return no rows:

```sql
-- Sold plus left over is what we started with (put the number of tickets in).
SELECT count(*) + (SELECT left_over FROM stock) AS total FROM orders HAVING count(*) + (SELECT left_over FROM stock) <> 50000;
-- Everything has left for Kafka.
SELECT * FROM outbox;
```

A number can only have one order, because it is the primary key.
