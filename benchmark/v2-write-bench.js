#!/usr/bin/env node
/**
 * v2 Model B write micro-benchmark (main-thread seriesId hot path).
 * Usage: node benchmark/v2-write-bench.js
 */
const path = require('node:path');
const os = require('node:os');
const { createEngine } = require('../libs/engine/create-engine');

async function runCase(label, opts, { events = 500000, pumpWal = false } = {}) {
  const engine = createEngine({
    instanceId: 'bench',
    runS4: false,
    flushIntervalMs: 60_000,
    ringCapacity: 1024 * 1024,
    maxItems: 20000,
    ...opts
  });
  engine.register({
    name: 'bench.hits',
    kind: 'counter',
    labelNames: ['route'],
    critical: true
  });
  const series = [];
  for (let i = 0; i < 100; i++) {
    series.push(engine.ensureSeries('bench.hits', { route: `/r${i}` }));
  }
  if (!opts.disableWal) await engine.start();
  else engine.readiness = 'ready';

  const start = process.hrtime.bigint();
  const now = Date.now();
  for (let i = 0; i < events; i++) {
    engine.record(series[i % series.length].id, 1, now);
    // Keep WAL consumer roughly paced so ring doesn't thrash under critical dropOldest
    if (pumpWal && engine.wal && i % 2048 === 0) {
      engine.wal.enqueueFromRing();
      if (i % 16384 === 0) await engine.wal.flush();
    }
  }
  if (pumpWal && engine.wal) {
    engine.wal.enqueueFromRing();
    await engine.wal.flush();
  }
  const end = process.hrtime.bigint();
  const ms = Number(end - start) / 1e6;
  const rate = Math.round((events / ms) * 1000);
  const result = {
    case: label,
    events,
    ms: Math.round(ms),
    acceptedPerSec: rate,
    ringDropped: engine.ring.dropped,
    model: 'B'
  };
  console.log(JSON.stringify(result, null, 2));
  if (!opts.disableWal) await engine.close();
  return result;
}

async function main() {
  await runCase('memory-only', { disableWal: true }, { events: 500000 });
  await runCase(
    'with-wal-async',
    {
      disableWal: false,
      walDir: path.join(os.tmpdir(), 'stat-v2-bench-wal'),
      batchMs: 5,
      walFsyncInterval: 1000
    },
    { events: 100000, pumpWal: true }
  );
}

main().catch(err => {
  console.error(err);
  process.exit(1);
});
