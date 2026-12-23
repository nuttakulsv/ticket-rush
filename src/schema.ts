import { randomUUID } from 'node:crypto';
import pg from 'pg';

/**
 * Three hot rows, kept apart so that they never wait for each other: the ticket counter, the
 * number dispenser and the door.
 */
const SCHEMA = `
CREATE TABLE IF NOT EXISTS stock (id int PRIMARY KEY, sale text NOT NULL, left_over int NOT NULL CHECK (left_over >= 0));
CREATE TABLE IF NOT EXISTS dispenser (id int PRIMARY KEY, next_number bigint NOT NULL);
CREATE TABLE IF NOT EXISTS door (
  id int PRIMARY KEY,
  serving double precision NOT NULL,
  per_second double precision NOT NULL CHECK (per_second > 0),
  moved_at timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS orders (number bigint PRIMARY KEY, created_at timestamptz NOT NULL DEFAULT clock_timestamp());
-- Written with the order, emptied by the relay once Kafka has the message.
CREATE TABLE IF NOT EXISTS outbox (number bigint PRIMARY KEY);

-- Sells to a whole batch in one round trip. The stock row is locked for the time this function
-- runs, and never while a message crosses the network. Returns the numbers that hold a ticket.
CREATE OR REPLACE FUNCTION buy(numbers bigint[]) RETURNS SETOF bigint LANGUAGE plpgsql AS $$
DECLARE available int; sold int;
BEGIN
  SELECT left_over INTO available FROM stock WHERE id = 1 FOR UPDATE;
  IF available > 0 THEN
    WITH sold_now AS (
      INSERT INTO orders (number)
        SELECT DISTINCT n FROM unnest(numbers) n
        WHERE NOT EXISTS (SELECT FROM orders o WHERE o.number = n)
        ORDER BY n LIMIT available
        RETURNING orders.number
    )
    INSERT INTO outbox SELECT s.number FROM sold_now s;
    GET DIAGNOSTICS sold = ROW_COUNT;
    UPDATE stock SET left_over = left_over - sold WHERE id = 1;
  END IF;
  RETURN QUERY SELECT o.number FROM orders o WHERE o.number = ANY(numbers);
END $$;
`;

/**
 * One database holds one sale. Fails if there is one already: starting over must be a decision and
 * never a second run of a script.
 */
export async function createSale(db: pg.Pool, tickets: number, perSecond: number) {
  await db.query(SCHEMA);
  // One statement, so all of it happens or nothing.
  await db.query(
    `WITH s AS (INSERT INTO stock VALUES (1, $1, $2)), d AS (INSERT INTO dispenser VALUES (1, 1))
     INSERT INTO door VALUES (1, 0, $3, clock_timestamp())`,
    [randomUUID(), tickets, perSecond],
  );
}
