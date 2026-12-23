import type pg from 'pg';

export interface DoorState {
  /** Everyone with this number or a lower one may buy. */
  serving: number;
  perSecond: number;
  soldOut: boolean;
}

/**
 * Lets people in at a steady rate. Every gate calls this on a timer and there is no leader: the
 * row's own timestamp decides whether it is time to move, so any gate may die at any moment.
 */
export async function moveDoor(db: pg.Pool): Promise<DoorState> {
  // GREATEST, because the subquery may see an older queue than the row that this waited for.
  await db.query(
    `UPDATE door SET
       serving = GREATEST(serving, LEAST(
         (SELECT next_number - 1 FROM dispenser WHERE id = 1),
         serving + per_second * LEAST(2, extract(epoch FROM clock_timestamp() - moved_at)))),
       moved_at = clock_timestamp()
     WHERE id = 1 AND moved_at < clock_timestamp() - interval '200 ms'`,
  );
  const { rows } = await db.query<{ serving: number; per_second: number; left_over: number }>(
    'SELECT serving, per_second, left_over FROM door JOIN stock USING (id) WHERE id = 1',
  );
  const { serving, per_second, left_over } = rows[0]!;
  return { serving: Math.floor(serving), perSecond: per_second, soldOut: left_over === 0 };
}
