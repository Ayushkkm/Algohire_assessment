import { config, signToken } from '@parikshahub/shared';
import { bootTestPlatform, runScenario } from './scenario-runner.js';

function percentile(sorted: number[], p: number) {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length));
  return sorted[idx];
}

async function runStage(concurrency: number, durationMs: number, token: string) {
  const latencies: number[] = [];
  let ok = 0;
  let errors = 0;
  const endAt = Date.now() + durationMs;

  const worker = async (workerIdx: number) => {
    let i = workerIdx;
    while (Date.now() < endAt) {
      const candId = `cand-${(i % 25) + 1}`;
      i++;
      const t0 = performance.now();
      try {
        const res = await fetch(`${config.urls.gateway}/api/results/${candId}`, {
          headers: { authorization: `Bearer ${token}` },
        });
        const dt = performance.now() - t0;
        latencies.push(dt);
        if (res.ok) ok++;
        else errors++;
      } catch {
        errors++;
      }
    }
  };

  const tStart = Date.now();
  await Promise.all(Array.from({ length: concurrency }, (_, idx) => worker(idx)));
  const elapsedSec = (Date.now() - tStart) / 1000;
  latencies.sort((a, b) => a - b);

  return {
    concurrency,
    requests: ok + errors,
    ok,
    errors,
    rps: Math.round((ok + errors) / elapsedSec),
    p50Ms: Number(percentile(latencies, 50).toFixed(2)),
    p95Ms: Number(percentile(latencies, 95).toFixed(2)),
    p99Ms: Number(percentile(latencies, 99).toFixed(2)),
  };
}

async function main() {
  const platform = await bootTestPlatform();
  const adminToken = signToken({ id: 'user-admin', email: 'admin@ssrb.gov.in', role: 'admin' });
  const hubToken = signToken({ id: 'user-hub', email: 'hub1@ssrb.gov.in', role: 'hub' });

  // Prepare scored & published results via scenarios 2, 7, 10, 12
  await runScenario(2, 77, adminToken, hubToken);
  await runScenario(7, 77, adminToken, hubToken);
  await runScenario(10, 77, adminToken, hubToken);
  await runScenario(12, 77, adminToken, hubToken, platform.scoreSrv);

  // Advance simulated clock past publishAt so results are live during load test
  await fetch(`${config.urls.gateway}/api/system/clock`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', authorization: `Bearer ${adminToken}` },
    body: JSON.stringify({ isoTime: new Date(Date.now() + 7200_000).toISOString() }),
  });

  console.log('\n--- ParikshaHub Result Lookup Load Test (Read Model, scoring-service STOPPED) ---');
  const stages = [10, 50, 100, 200, 350];
  for (const c of stages) {
    const stats = await runStage(c, 3000, adminToken);
    console.log(
      `Concurrency=${String(stats.concurrency).padEnd(3)} | RPS=${String(stats.rps).padEnd(5)} | p50=${stats.p50Ms}ms | p95=${stats.p95Ms}ms | p99=${stats.p99Ms}ms | err=${stats.errors}/${stats.requests}`
    );
  }

  await platform.stop();
  process.exit(0);
}

main().catch((err) => {
  console.error('Load test failed:', err);
  process.exit(1);
});
