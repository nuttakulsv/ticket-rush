import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdirSync, writeFileSync } from 'node:fs';

const NAME = 'kafka_2.13-4.2.2';
const SHA512 =
  'acb9961f7ec72f5ff1544afdfbcca39030f2c9ca0d80e8466cf961bd83ae2030bafc28d2577f3f1a099b39c06e6252b8886c1eaf6477f2a2aca8be8b68c0b25e';

// The archive keeps every release. The faster mirrors only have the newest ones.
const res = await fetch(`https://archive.apache.org/dist/kafka/4.2.2/${NAME}.tgz`);
if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
const file = Buffer.from(await res.arrayBuffer());
if (createHash('sha512').update(file).digest('hex') !== SHA512) throw new Error('wrong checksum');
mkdirSync('.lab/bin', { recursive: true });
writeFileSync('.lab/bin/kafka.tgz', file);
execFileSync('tar', ['xzf', 'kafka.tgz'], { cwd: '.lab/bin' });
