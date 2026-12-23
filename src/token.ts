import { createHmac, timingSafeEqual } from 'node:crypto';

/**
 * Signed text: `<value>.<signature>`. Any gate can check it without asking a database. `purpose`
 * keeps a token from being used for something else, such as a place from the last sale.
 */
export class Tokens {
  private readonly secret: string;
  private readonly purpose: string;

  constructor(secret: string, purpose: string) {
    if (secret.length < 32) throw new Error('A secret needs at least 32 characters');
    this.secret = secret;
    this.purpose = purpose;
  }

  issue(value: string | number): string {
    return `${value}.${this.sign(String(value)).toString('base64url')}`;
  }

  /** The value, or undefined if we did not sign it. */
  read(token: string | undefined): string | undefined {
    const dot = token?.lastIndexOf('.') ?? -1;
    if (!token || dot < 1) return undefined;
    const value = token.slice(0, dot);
    const given = Buffer.from(token.slice(dot + 1), 'base64url');
    const expected = this.sign(value);
    return given.length === expected.length && timingSafeEqual(given, expected) ? value : undefined;
  }

  private sign(value: string) {
    return createHmac('sha256', this.secret)
      .update(`${this.purpose}:${value}`)
      .digest()
      .subarray(0, 16);
  }
}

/** What the login service gives to someone who is signed in: their account, signed. */
export const accountTokens = (secret: string) => new Tokens(secret, 'account');
