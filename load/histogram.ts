/** Latency in whole milliseconds, up to five minutes. Cheap enough to keep for millions of requests. */
export class Histogram {
  counts = new Uint32Array(300_001);

  add(ms: number) {
    this.counts[Math.min(300_000, Math.max(0, Math.round(ms)))]!++;
  }

  merge(other: Uint32Array) {
    for (let i = 0; i < other.length; i++) this.counts[i]! += other[i]!;
  }

  get total() {
    return this.counts.reduce((a, b) => a + b, 0);
  }

  percentile(p: number): number {
    const rank = Math.ceil(this.total * p);
    let seen = 0;
    for (let ms = 0; ms < this.counts.length; ms++) {
      seen += this.counts[ms]!;
      if (seen >= rank && seen) return ms;
    }
    return 0;
  }
}
