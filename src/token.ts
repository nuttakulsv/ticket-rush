import { createHmac, timingSafeEqual } from 'node:crypto';

/**
 * A place in the queue is a signed number. Any gate can check it without asking a database, so
 * a million people waiting costs no memory on the server and nothing is lost when a gate dies.
 */
export class Tokens {
  private readonly secret: string;
  private readonly sale: string;

  /** A number from one sale is worth nothing in the next. */
  constructor(secret: string, sale: string) {
    this.secret = secret;
    this.sale = sale;
    if (secret.length < 32) throw new Error('QUEUE_SECRET needs at least 32 characters');
  }

  issue(number: number): string {
    return `${number}.${this.sign(String(number)).toString('base64url')}`;
  }

  /** The number, or undefined if we did not sign it. */
  read(token: string | undefined): number | undefined {
    const [number = '', signature = ''] = token?.split('.', 2) ?? [];
    if (!/^[1-9]\d{0,14}$/.test(number)) return undefined;
    const given = Buffer.from(signature, 'base64url');
    const expected = this.sign(number);
    return given.length === expected.length && timingSafeEqual(given, expected)
      ? Number(number)
      : undefined;
  }

  private sign(number: string) {
    return createHmac('sha256', this.secret)
      .update(`${this.sale}:${number}`)
      .digest()
      .subarray(0, 16);
  }
}
