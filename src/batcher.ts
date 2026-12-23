export class Overloaded extends Error {}

/**
 * Collects calls while a batch is running and sends them together as the next one. No timer: with
 * little traffic a batch has one item and nobody waits, with heavy traffic batches grow by
 * themselves.
 */
export class Batcher<In, Out> {
  private waiting: { item: In; resolve: (out: Out) => void; reject: (err: unknown) => void }[] = [];
  private running = false;

  private readonly run: (items: In[]) => Promise<Out[]>;
  private readonly maxBatch: number;
  private readonly maxWaiting: number;

  /** Work beyond `maxWaiting` is refused. A quick "try again" is better than a slow time-out. */
  constructor(run: (items: In[]) => Promise<Out[]>, maxBatch = 500, maxWaiting = 5000) {
    this.run = run;
    this.maxBatch = maxBatch;
    this.maxWaiting = maxWaiting;
  }

  add(item: In): Promise<Out> {
    if (this.waiting.length >= this.maxWaiting) return Promise.reject(new Overloaded());
    return new Promise((resolve, reject) => {
      this.waiting.push({ item, resolve, reject });
      if (!this.running) void this.drain();
    });
  }

  private async drain() {
    this.running = true;
    while (this.waiting.length) {
      const batch = this.waiting.splice(0, this.maxBatch);
      try {
        const results = await this.run(batch.map((b) => b.item));
        batch.forEach((b, i) => b.resolve(results[i]!));
      } catch (err) {
        batch.forEach((b) => b.reject(err));
      }
    }
    this.running = false;
  }
}
