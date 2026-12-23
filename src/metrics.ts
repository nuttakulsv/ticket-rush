const BOUNDS = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5];

/** Request counts and durations in Prometheus' text format. */
export class Metrics {
  private readonly series = new Map<string, { buckets: number[]; sum: number; count: number }>();

  record(route: string, code: number, seconds: number) {
    const labels = `route="${route}",code="${code}"`;
    let s = this.series.get(labels);
    if (!s) this.series.set(labels, (s = { buckets: BOUNDS.map(() => 0), sum: 0, count: 0 }));
    s.count++;
    s.sum += seconds;
    BOUNDS.forEach((bound, i) => seconds <= bound && s.buckets[i]!++);
  }

  text(gauges: Record<string, number>): string {
    const lines = Object.entries(gauges).flatMap(([k, v]) => [`# TYPE ${k} gauge`, `${k} ${v}`]);
    lines.push('# TYPE http_request_duration_seconds histogram');
    for (const [labels, s] of this.series) {
      const name = 'http_request_duration_seconds';
      BOUNDS.forEach((bound, i) =>
        lines.push(`${name}_bucket{${labels},le="${bound}"} ${s.buckets[i]}`),
      );
      lines.push(`${name}_bucket{${labels},le="+Inf"} ${s.count}`);
      lines.push(`${name}_sum{${labels}} ${s.sum}`, `${name}_count{${labels}} ${s.count}`);
    }
    return `${lines.join('\n')}\n`;
  }
}
