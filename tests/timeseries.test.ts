import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Buffer } from 'node:buffer';
import { TimeSeries, parseLabelFilter } from '../src/storage/timeseries.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { RDBEncoder, RDBDecoder } from '../src/storage/rdb.ts';
import { CorruptRDBError } from '../src/storage/rdb_types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';

describe('TimeSeries Unit Suite', () => {
  it('validates configuration and handles empty time-series semantics', () => {
    assert.throws(() => new TimeSeries({ retentionMs: -1 }), /invalid retention time/);
    assert.throws(() => new TimeSeries({ retentionMs: 1.5 }), /invalid retention time/);
    assert.throws(() => new TimeSeries({ duplicatePolicy: 'INVALID' as any }), /invalid duplicate policy/);

    const ts = new TimeSeries({
      retentionMs: 60_000,
      duplicatePolicy: 'LAST',
      labels: { env: 'prod', region: 'us-east' },
    });

    assert.equal(ts.length, 0);
    assert.equal(ts.firstTimestamp, 0);
    assert.equal(ts.lastTimestamp, 0);
    assert.equal(ts.get(), null);
    assert.deepEqual(ts.range(0, 10_000), []);
    assert.deepEqual(ts.revRange(0, 10_000), []);
    assert.deepEqual(ts.info(), {
      totalSamples: 0,
      memoryUsage: ts.byteSize,
      firstTimestamp: 0,
      lastTimestamp: 0,
      retentionTime: 60_000,
      duplicatePolicy: 'LAST',
      labels: { env: 'prod', region: 'us-east' },
    });

    assert.throws(() => ts.add(-5, 10), /invalid timestamp/);
    assert.throws(() => ts.add(1000, NaN), /finite float/);
    assert.throws(() => ts.add(1000, Infinity), /finite float/);
    assert.throws(() => ts.range(0, 1000, { count: -1 }), /COUNT must be a non-negative integer/);
  });

  it('enforces sliding retention window, out-of-order inserts, and all duplicate policies', () => {
    // 1. Sliding retention window + out-of-order insert within window
    const retTs = new TimeSeries({ retentionMs: 1000, duplicatePolicy: 'BLOCK' });
    assert.equal(retTs.add(1000, 10), 1000);
    assert.equal(retTs.add(1500, 15), 1500);
    assert.equal(retTs.add(1200, 12), 1200); // out-of-order within window
    assert.deepEqual(retTs.range(0, 5000), [
      { timestamp: 1000, value: 10 },
      { timestamp: 1200, value: 12 },
      { timestamp: 1500, value: 15 },
    ]);

    // Advance latest timestamp to 2200 -> window is [1200, 2200]; 1000 pruned, 1200 kept
    assert.equal(retTs.add(2200, 22), 2200);
    assert.deepEqual(retTs.range(0, 5000), [
      { timestamp: 1200, value: 12 },
      { timestamp: 1500, value: 15 },
      { timestamp: 2200, value: 22 },
    ]);

    // Sample older than cutoff (2200 - 1000 = 1200) must be rejected
    assert.throws(() => retTs.add(1199, 99), /older than retention/);

    // 2. Duplicate policies: BLOCK, FIRST, LAST, MIN, MAX, SUM & per-add ON_DUPLICATE override
    const policies: Array<{
      policy: 'FIRST' | 'LAST' | 'MIN' | 'MAX' | 'SUM';
      values: number[];
      expected: number;
    }> = [
      { policy: 'FIRST', values: [10, 25, 5], expected: 10 },
      { policy: 'LAST', values: [10, 25, 5], expected: 5 },
      { policy: 'MIN', values: [10, 25, 5], expected: 5 },
      { policy: 'MAX', values: [10, 25, 5], expected: 25 },
      { policy: 'SUM', values: [10, 25, 5], expected: 40 },
    ];

    for (const { policy, values, expected } of policies) {
      const series = new TimeSeries({ duplicatePolicy: policy });
      for (const v of values) {
        series.add(5000, v);
      }
      assert.deepEqual(series.get(), { timestamp: 5000, value: expected });
    }

    const blockSeries = new TimeSeries({ duplicatePolicy: 'BLOCK' });
    blockSeries.add(5000, 10);
    assert.throws(() => blockSeries.add(5000, 20), /DUPLICATE_POLICY is set to BLOCK/);
    // Per-call ON_DUPLICATE override succeeds even when default policy is BLOCK
    blockSeries.add(5000, 20, 'SUM');
    assert.deepEqual(blockSeries.get(), { timestamp: 5000, value: 30 });

    // incrBy / decrBy update in-place at same timestamp even under BLOCK policy
    assert.equal(blockSeries.incrBy(7, 5000), 5000);
    assert.deepEqual(blockSeries.get(), { timestamp: 5000, value: 37 });
    assert.equal(blockSeries.decrBy(2, 6000), 6000);
    assert.deepEqual(blockSeries.get(), { timestamp: 6000, value: 35 });
    assert.throws(() => blockSeries.incrBy(1, 5500), /equal to or higher than the maximum/);
  });

  it('computes all 8 time-bucket aggregations, ALIGN modes, COUNT, and revRange accurately', () => {
    const ts = new TimeSeries();
    // Bucket 1000: [10, 30, 20] -> avg=20, sum=60, min=10, max=30, count=3, first=10, last=20, range=20
    ts.add(1000, 10);
    ts.add(1200, 30);
    ts.add(1900, 20);
    // Bucket 2000: [50, 90] -> avg=70, sum=140, min=50, max=90, count=2, first=50, last=90, range=40
    ts.add(2100, 50);
    ts.add(2900, 90);
    // Bucket 4000 (skip empty 3000): [5]
    ts.add(4050, 5);

    const expectedByAgg: Record<string, Array<{ timestamp: number; value: number }>> = {
      avg: [
        { timestamp: 1000, value: 20 },
        { timestamp: 2000, value: 70 },
        { timestamp: 4000, value: 5 },
      ],
      sum: [
        { timestamp: 1000, value: 60 },
        { timestamp: 2000, value: 140 },
        { timestamp: 4000, value: 5 },
      ],
      min: [
        { timestamp: 1000, value: 10 },
        { timestamp: 2000, value: 50 },
        { timestamp: 4000, value: 5 },
      ],
      max: [
        { timestamp: 1000, value: 30 },
        { timestamp: 2000, value: 90 },
        { timestamp: 4000, value: 5 },
      ],
      count: [
        { timestamp: 1000, value: 3 },
        { timestamp: 2000, value: 2 },
        { timestamp: 4000, value: 1 },
      ],
      first: [
        { timestamp: 1000, value: 10 },
        { timestamp: 2000, value: 50 },
        { timestamp: 4000, value: 5 },
      ],
      last: [
        { timestamp: 1000, value: 20 },
        { timestamp: 2000, value: 90 },
        { timestamp: 4000, value: 5 },
      ],
      range: [
        { timestamp: 1000, value: 20 },
        { timestamp: 2000, value: 40 },
        { timestamp: 4000, value: 0 },
      ],
    };

    for (const [type, expected] of Object.entries(expectedByAgg)) {
      const actual = ts.range(0, 10_000, {
        aggregation: { type: type as any, bucketDuration: 1000 },
      });
      assert.deepEqual(actual, expected, `aggregation=${type}`);
    }

    // revRange + COUNT returns top-N latest items / buckets
    assert.deepEqual(ts.revRange(0, 10_000, { count: 2 }), [
      { timestamp: 4050, value: 5 },
      { timestamp: 2900, value: 90 },
    ]);
    assert.deepEqual(
      ts.revRange(0, 10_000, {
        count: 2,
        aggregation: { type: 'max', bucketDuration: 1000 },
      }),
      [
        { timestamp: 4000, value: 5 },
        { timestamp: 2000, value: 90 },
      ]
    );

    // ALIGN '-' aligns buckets to fromTimestamp (1200 -> [1200..2199], [2200..3199], ...)
    const aligned = ts.range(1200, 3000, {
      aggregation: { type: 'sum', bucketDuration: 1000, align: '-' },
    });
    assert.deepEqual(aligned, [
      { timestamp: 1200, value: 100 }, // 1200(30) + 1900(20) + 2100(50)
      { timestamp: 2200, value: 90 },  // 2900(90)
    ]);
  });

  it('evaluates label filter expressions (=, !=, existence, IN, NOT IN)', () => {
    const ts = new TimeSeries({
      labels: { env: 'prod', region: 'us-east', service: 'checkout' },
    });

    assert.equal(ts.matchesFilters([parseLabelFilter('env=prod'), parseLabelFilter('region!=eu-west')]), true);
    assert.equal(ts.matchesFilters([parseLabelFilter('env=staging')]), false);
    assert.equal(ts.matchesFilters([parseLabelFilter('service!=')]), true);      // exists
    assert.equal(ts.matchesFilters([parseLabelFilter('missing=')]), true);       // does not exist
    assert.equal(ts.matchesFilters([parseLabelFilter('env=')]), false);          // env exists
    assert.equal(ts.matchesFilters([parseLabelFilter('region=(us-east,us-west)')]), true);
    assert.equal(ts.matchesFilters([parseLabelFilter('region!=(eu-west,ap-south)')]), true);
    assert.equal(ts.matchesFilters([parseLabelFilter('region!=(us-east,eu-west)')]), false);

    assert.throws(() => parseLabelFilter('invalid_no_operator'), /failed parsing filter/);
    assert.throws(() => parseLabelFilter('=value'), /failed parsing filter/);
  });

  it('roundtrips delta-of-delta binary serialization with compression and rejects corrupt payloads before allocation', () => {
    // 1. Regular 1000ms cadence compresses timestamps to ~1 byte/sample (DoD = 0)
    const regular = new TimeSeries({
      retentionMs: 86_400_000,
      duplicatePolicy: 'MAX',
      labels: { metric: 'cpu', host: 'srv-01', emoji: '🚀' },
    });
    const n = 500;
    const baseTs = 1_700_000_000_000;
    for (let i = 0; i < n; i++) {
      regular.add(baseTs + i * 1000, Math.sin(i / 10) * 50 + 50);
    }

    const bin = regular.toBinary();
    // Uncompressed timestamps + values alone would be 500 * 16 = 8000 bytes;
    // Delta-of-Delta varint keeps it near ~4500 bytes (< 5200 bytes including header + labels)
    assert.ok(bin.length < 5200, `Expected compact delta-encoded payload, got ${bin.length} bytes`);

    const restored = TimeSeries.fromBinary(bin);
    assert.deepEqual(restored.info(), regular.info());
    assert.deepEqual(restored.range(0, Number.MAX_SAFE_INTEGER), regular.range(0, Number.MAX_SAFE_INTEGER));

    // 2. Irregular / jittered timestamps (negative and positive DoDs) + empty + single-sample edge cases
    const jittered = new TimeSeries({ duplicatePolicy: 'SUM' });
    const irregularTs = [100, 105, 500, 501, 10_000, 10_002, 999_999_999];
    for (let i = 0; i < irregularTs.length; i++) {
      jittered.add(irregularTs[i]!, -42.5 + i * 13.25);
    }
    const restoredJitter = TimeSeries.fromBinary(jittered.toBinary());
    assert.deepEqual(
      restoredJitter.range(0, Number.MAX_SAFE_INTEGER),
      jittered.range(0, Number.MAX_SAFE_INTEGER)
    );

    const empty = new TimeSeries({ retentionMs: 5000, duplicatePolicy: 'MIN' });
    assert.deepEqual(TimeSeries.fromBinary(empty.toBinary()).info(), empty.info());

    const single = new TimeSeries();
    single.add(42, 3.14159);
    assert.deepEqual(TimeSeries.fromBinary(single.toBinary()).get(), { timestamp: 42, value: 3.14159 });

    // 3. Corruption and DoS pre-allocation bounds guards
    assert.throws(() => TimeSeries.fromBinary(Buffer.alloc(10)), /too short/);

    const badVer = Buffer.from(bin);
    badVer[0] = 99;
    assert.throws(() => TimeSeries.fromBinary(badVer), /Unsupported TimeSeries binary version/);

    const badPolicy = Buffer.from(bin);
    badPolicy[1] = 250;
    assert.throws(() => TimeSeries.fromBinary(badPolicy), /unknown duplicate policy code/);

    // Huge sampleCount with tiny buffer must fail bounds check BEFORE array allocation
    const crafted = Buffer.alloc(18);
    crafted[0] = 1;
    crafted[1] = 0;
    crafted.writeBigUInt64LE(0n, 2);
    crafted.writeUInt32LE(0, 10);
    crafted.writeUInt32LE(500_000_000, 14);
    assert.throws(() => TimeSeries.fromBinary(crafted), /truncated labels or samples/);

    // Trailing garbage bytes rejected
    assert.throws(() => TimeSeries.fromBinary(Buffer.concat([empty.toBinary(), Buffer.from([0xaa])])), /trailing bytes/);
  });
});

describe('StorageEngine TimeSeries Lifecycle & Label Index Suite', () => {
  it('manages lifecycle, secondary label index queries, TS.MADD, TS.MRANGE, and memory reclamation', () => {
    const engine = new StorageEngine();
    try {
      assert.equal(
        engine.tsCreate('cpu:srv1', {
          retentionMs: 60_000,
          duplicatePolicy: 'LAST',
          labels: { metric: 'cpu', env: 'prod', region: 'us-east' },
        }),
        true
      );
      assert.throws(() => engine.tsCreate('cpu:srv1'), /key already exists/);
      assert.equal(engine.type('cpu:srv1'), 'TSDB-TYPE');
      assert.equal(engine.objectEncoding('cpu:srv1'), 'timeseries');

      const initMem = engine.memoryUsage('cpu:srv1');
      assert.ok(initMem !== null && initMem > 0);

      // Auto-create via TS.ADD
      assert.equal(
        engine.tsAdd('cpu:srv2', 1000, 40.5, {
          labels: { metric: 'cpu', env: 'prod', region: 'eu-west' },
        }),
        1000
      );
      engine.tsAdd('cpu:srv1', 1000, 20.0);
      engine.tsAdd('cpu:srv1', 2000, 30.0);
      engine.tsAdd('cpu:srv2', 2000, 60.5);

      // Auto-create via TS.INCRBY / TS.DECRBY
      engine.tsIncrBy('req:total', 5, { timestamp: 1000, labels: { metric: 'req', env: 'prod' } });
      engine.tsIncrBy('req:total', 3, { timestamp: 1000 });
      engine.tsDecrBy('req:total', 2, { timestamp: 2000 });
      assert.deepEqual(engine.tsGet('req:total'), { timestamp: 2000, value: 6 });

      // TS.MADD batch with existing, missing, and WRONGTYPE keys
      engine.set('plain:str', 'hello');
      const maddRes = engine.tsMAdd([
        { key: 'cpu:srv1', timestamp: 3000, value: 40.0 },
        { key: 'does:not:exist', timestamp: 3000, value: 1.0 },
        { key: 'plain:str', timestamp: 3000, value: 2.0 },
      ]);
      assert.deepEqual(maddRes[0], { timestamp: 3000 });
      assert.ok('error' in maddRes[1]! && /does not exist/.test(maddRes[1]!.error));
      assert.ok('error' in maddRes[2]! && /WRONGTYPE/.test(maddRes[2]!.error));

      // Secondary label index queries
      assert.deepEqual(engine.tsQueryIndex(['env=prod']), ['cpu:srv1', 'cpu:srv2', 'req:total']);
      assert.deepEqual(engine.tsQueryIndex(['metric=cpu', 'env=prod']), ['cpu:srv1', 'cpu:srv2']);
      assert.deepEqual(engine.tsQueryIndex(['region=']), ['req:total']);
      assert.deepEqual(engine.tsQueryIndex(['region!=']), ['cpu:srv1', 'cpu:srv2']);

      // TS.MRANGE with WITHLABELS, SELECTED_LABELS, and AGGREGATION
      const mrangeAll = engine.tsMRange(0, 5000, ['metric=cpu'], {
        withLabels: true,
        aggregation: { type: 'avg', bucketDuration: 5000 },
      });
      assert.deepEqual(mrangeAll, [
        {
          key: 'cpu:srv1',
          labels: [
            ['env', 'prod'],
            ['metric', 'cpu'],
            ['region', 'us-east'],
          ],
          samples: [{ timestamp: 0, value: 30 }],
        },
        {
          key: 'cpu:srv2',
          labels: [
            ['env', 'prod'],
            ['metric', 'cpu'],
            ['region', 'eu-west'],
          ],
          samples: [{ timestamp: 0, value: 50.5 }],
        },
      ]);

      const mrangeSelected = engine.tsMRange(0, 5000, ['env=prod'], {
        selectedLabels: ['region', 'missing_lbl'],
        count: 1,
      });
      assert.equal(mrangeSelected.length, 3);
      assert.deepEqual(mrangeSelected[2]!.labels, [
        ['region', null],
        ['missing_lbl', null],
      ]);

      // Overwriting a TS key with SET cleans up its label index entries
      engine.set('cpu:srv2', 'overwritten');
      assert.deepEqual(engine.tsQueryIndex(['metric=cpu']), ['cpu:srv1']);

      // DEL removes keys from label index and reclaims 100% of memory
      assert.equal(engine.del('cpu:srv1', 'cpu:srv2', 'req:total', 'plain:str'), 4);
      assert.deepEqual(engine.tsQueryIndex(['env=prod']), []);
      assert.equal(engine.stats().memoryEstimateBytes, 0);
    } finally {
      engine.close();
    }
  });

  it('enforces WRONGTYPE, TTL expiration cleanup from label index, FLUSHALL, and OOM rollback', async () => {
    const engine = new StorageEngine();
    try {
      assert.throws(() => engine.tsGet('missing'), /does not exist/);
      assert.throws(() => engine.tsRange('missing', 0, 1000), /does not exist/);
      assert.throws(() => engine.tsRevRange('missing', 0, 1000), /does not exist/);
      assert.throws(() => engine.tsInfo('missing'), /does not exist/);

      engine.set('str', 'val');
      assert.throws(() => engine.tsAdd('str', 1000, 1), WrongTypeError);
      assert.throws(() => engine.tsIncrBy('str', 1), WrongTypeError);
      assert.throws(() => engine.tsDecrBy('str', 1), WrongTypeError);
      assert.throws(() => engine.tsGet('str'), WrongTypeError);
      assert.throws(() => engine.tsRange('str', 0, 1000), WrongTypeError);
      assert.throws(() => engine.tsRevRange('str', 0, 1000), WrongTypeError);
      assert.throws(() => engine.tsInfo('str'), WrongTypeError);

      // TTL expiration removes key from TS.QUERYINDEX and TS.MRANGE
      engine.tsAdd('ttl:metric', 1000, 99, { labels: { ephemeral: 'yes' } });
      assert.deepEqual(engine.tsQueryIndex(['ephemeral=yes']), ['ttl:metric']);
      assert.equal(engine.pexpire('ttl:metric', 30), true);

      await new Promise((r) => setTimeout(r, 60));
      assert.equal(engine.type('ttl:metric'), 'none');
      assert.deepEqual(engine.tsQueryIndex(['ephemeral=yes']), []);
      assert.deepEqual(engine.tsMRange(0, 5000, ['ephemeral=yes']), []);

      // FLUSHALL clears secondary label index cleanly
      engine.tsAdd('flush:metric', 1000, 5, { labels: { group: 'g1' } });
      assert.deepEqual(engine.tsQueryIndex(['group=g1']), ['flush:metric']);
      engine.flushall();
      assert.deepEqual(engine.tsQueryIndex(['group=g1']), []);
    } finally {
      engine.close();
    }

    // OOM rollback leaves memoryEstimateBytes and label index clean
    const tiny = new StorageEngine({ maxmemory: 100, maxmemoryPolicy: 'noeviction' });
    try {
      assert.throws(
        () => tiny.tsCreate('oom:ts', { labels: { env: 'oom' } }),
        OOMError
      );
      assert.equal(tiny.stats().memoryEstimateBytes, 0);
      assert.deepEqual(tiny.tsQueryIndex(['env=oom']), []);
    } finally {
      tiny.close();
    }
  });
});

describe('TimeSeries RDB, DUMP/RESTORE & AOF Persistence Suite', () => {
  const makeTmp = (prefix: string, ext: string) =>
    path.join(
      os.tmpdir(),
      `resp_kv_ts_${prefix}_${Date.now()}_${process.pid}_${Math.random().toString(36).slice(2, 8)}.${ext}`
    );
  const cleanup = (p: string) => {
    if (fs.existsSync(p)) {
      try {
        fs.unlinkSync(p);
      } catch {}
    }
  };

  it('persists and reloads TimeSeries across RDB v11 snapshots with TTL, label index rebuild, and corruption rejection', () => {
    const rdbFile = makeTmp('snapshot', 'rdb');
    const src = new StorageEngine();
    const dst = new StorageEngine();

    try {
      const futureExp = Date.now() + 180_000;
      src.tsCreate('rdb:temp:1', {
        retentionMs: 120_000,
        duplicatePolicy: 'MAX',
        labels: { sensor: 'temp', room: 'lab-1' },
      });
      for (let i = 0; i < 100; i++) {
        src.tsAdd('rdb:temp:1', 10_000 + i * 1000, 20 + i * 0.25);
      }
      src.pexpireat('rdb:temp:1', futureExp);

      RDBEncoder.save(rdbFile, src);
      assert.equal(RDBDecoder.load(rdbFile, dst), true);

      assert.equal(dst.type('rdb:temp:1'), 'TSDB-TYPE');
      assert.equal(dst.objectEncoding('rdb:temp:1'), 'timeseries');
      assert.equal(dst.pexpiretime('rdb:temp:1'), futureExp);
      assert.deepEqual(dst.tsInfo('rdb:temp:1'), src.tsInfo('rdb:temp:1'));
      assert.deepEqual(dst.tsRange('rdb:temp:1', 0, Number.MAX_SAFE_INTEGER), src.tsRange('rdb:temp:1', 0, Number.MAX_SAFE_INTEGER));
      // Secondary label index is rebuilt automatically on RDB restoreEntry
      assert.deepEqual(dst.tsQueryIndex(['sensor=temp', 'room=lab-1']), ['rdb:temp:1']);

      // Tampered RDB buffer throws CorruptRDBError
      const rdbBuf = RDBEncoder.encode(src);
      const tampered = Buffer.from(rdbBuf);
      tampered[tampered.length - 12]! ^= 0xff;
      const errTarget = new StorageEngine();
      try {
        assert.throws(() => RDBDecoder.decode(tampered, errTarget), CorruptRDBError);
      } finally {
        errTarget.close();
      }
    } finally {
      src.close();
      dst.close();
      cleanup(rdbFile);
    }
  });

  it('supports DUMP and RESTORE with TTL, REPLACE, ABSTTL, BUSYKEY, label index sync, and checksum validation', () => {
    const engine = new StorageEngine();
    try {
      engine.tsCreate('dump:src', {
        retentionMs: 60_000,
        duplicatePolicy: 'SUM',
        labels: { tier: 'gold', app: 'billing' },
      });
      engine.tsAdd('dump:src', 1000, 12.5);
      engine.tsAdd('dump:src', 2000, 25.0);

      const payload = engine.dump('dump:src');
      assert.ok(payload && payload.length > 11);

      engine.restore('dump:clone', 30_000, payload);
      assert.equal(engine.type('dump:clone'), 'TSDB-TYPE');
      assert.deepEqual(engine.tsRange('dump:clone', 0, 5000), [
        { timestamp: 1000, value: 12.5 },
        { timestamp: 2000, value: 25.0 },
      ]);
      assert.deepEqual(engine.tsQueryIndex(['tier=gold']), ['dump:clone', 'dump:src']);
      assert.ok(engine.pttl('dump:clone') > 1000 && engine.pttl('dump:clone') <= 30_000);

      assert.throws(() => engine.restore('dump:clone', 0, payload), /BUSYKEY/);

      // Replacing dump:clone with a series having different labels updates the label index cleanly
      engine.tsCreate('dump:silver', { labels: { tier: 'silver' } });
      engine.tsAdd('dump:silver', 3000, 77);
      const silverPayload = engine.dump('dump:silver')!;
      const absFuture = Date.now() + 90_000;
      engine.restore('dump:clone', absFuture, silverPayload, { replace: true, absttl: true });
      assert.equal(engine.pexpiretime('dump:clone'), absFuture);
      assert.deepEqual(engine.tsQueryIndex(['tier=gold']), ['dump:src']);
      assert.deepEqual(engine.tsQueryIndex(['tier=silver']), ['dump:clone', 'dump:silver']);

      const badPayload = Buffer.from(payload);
      badPayload[4]! ^= 0x33;
      assert.throws(() => engine.restore('dump:clone', 0, badPayload, { replace: true }), CorruptRDBError);
    } finally {
      engine.close();
    }
  });

  it('recovers TS commands via AOF replay and compacts cleanly via BGREWRITEAOF', async () => {
    const aofPath = makeTmp('appendonly', 'aof');
    const e1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });

    try {
      e1.tsCreate('aof:cpu', {
        retentionMs: 500_000,
        duplicatePolicy: 'LAST',
        labels: { metric: 'cpu', host: 'a1' },
      });
      for (let i = 0; i < 150; i++) {
        e1.tsAdd('aof:cpu', 1000 + i * 1000, i * 0.5);
      }
      e1.tsMAdd([{ key: 'aof:cpu', timestamp: 151_000, value: 99.5 }]);
      e1.tsIncrBy('aof:counter', 10, { timestamp: 1000, labels: { metric: 'counter' } });
      e1.tsDecrBy('aof:counter', 3, { timestamp: 2000 });
    } finally {
      e1.close();
    }

    // 1. Replay raw command log before compaction
    const eReplay = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    let bloatedSize = 0;
    let compactedSize = 0;

    try {
      assert.equal(eReplay.tsInfo('aof:cpu').totalSamples, 151);
      assert.deepEqual(eReplay.tsGet('aof:cpu'), { timestamp: 151_000, value: 99.5 });
      assert.deepEqual(eReplay.tsGet('aof:counter'), { timestamp: 2000, value: 7 });
      assert.deepEqual(eReplay.tsQueryIndex(['metric=cpu']), ['aof:cpu']);

      bloatedSize = fs.statSync(aofPath).size;
      await eReplay.getAOF()!.rewrite(eReplay);
      compactedSize = fs.statSync(aofPath).size;
      assert.ok(compactedSize < bloatedSize, `Expected ${compactedSize} < ${bloatedSize}`);
    } finally {
      eReplay.close();
    }

    // 2. Recover from compacted delta-encoded RESTORE snapshot
    const eCompacted = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'no',
    });

    try {
      assert.equal(eCompacted.type('aof:cpu'), 'TSDB-TYPE');
      assert.equal(eCompacted.tsInfo('aof:cpu').totalSamples, 151);
      assert.deepEqual(eCompacted.tsGet('aof:cpu'), { timestamp: 151_000, value: 99.5 });
      assert.deepEqual(eCompacted.tsGet('aof:counter'), { timestamp: 2000, value: 7 });
      assert.deepEqual(eCompacted.tsQueryIndex(['host=a1']), ['aof:cpu']);
    } finally {
      eCompacted.close();
      cleanup(aofPath);
    }
  });
});

describe('Server TCP TimeSeries Integration Suite', () => {
  it('executes full suite of TS.* commands, introspection, DUMP/RESTORE, and OCC transactions over live TCP socket', async () => {
    const port = 16460;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const createClient = async () => {
      const socket = net.createConnection({ port, host: '127.0.0.1' });
      await new Promise<void>((resolve, reject) => {
        socket.once('connect', resolve);
        socket.once('error', reject);
      });
      const parser = new RESPParser();
      const responses: any[] = [];
      socket.on('data', (chunk) => {
        parser.feed(chunk);
        for (const frame of parser.parse()) {
          responses.push(frame);
        }
      });
      const send = async (cmds: (string | Buffer)[]) => {
        const target = responses.length + 1;
        socket.write(RESPSerializer.encodeArray(cmds));
        while (responses.length < target) {
          await new Promise((r) => setTimeout(r, 5));
        }
        return responses[target - 1];
      };
      return { socket, send };
    };

    const c1 = await createClient();
    const c2 = await createClient();

    try {
      // 1. TS.CREATE + validation + empty TS.GET
      const rCreate = await c1.send([
        'TS.CREATE',
        'ts:cpu:1',
        'RETENTION',
        '60000',
        'DUPLICATE_POLICY',
        'LAST',
        'LABELS',
        'metric',
        'cpu',
        'region',
        'us-east',
      ]);
      assert.equal(rCreate.value, 'OK');

      const rDup = await c1.send(['TS.CREATE', 'ts:cpu:1']);
      assert.equal(rDup.type, 'error');
      assert.match(rDup.value, /key already exists/);

      const rOddLabels = await c1.send(['TS.CREATE', 'ts:bad', 'LABELS', 'only_key']);
      assert.equal(rOddLabels.type, 'error');

      const rEmptyGet = await c1.send(['TS.GET', 'ts:cpu:1']);
      assert.equal(rEmptyGet.type, 'array');
      assert.equal(rEmptyGet.value.length, 0);

      // 2. TS.ADD (explicit, auto-create with labels, ON_DUPLICATE, and '*' auto-timestamp)
      assert.equal((await c1.send(['TS.ADD', 'ts:cpu:1', '1000', '20'])).value, 1000);
      assert.equal((await c1.send(['TS.ADD', 'ts:cpu:1', '1500', '40'])).value, 1500);
      assert.equal((await c1.send(['TS.ADD', 'ts:cpu:1', '2000', '60'])).value, 2000);
      assert.equal((await c1.send(['TS.ADD', 'ts:cpu:1', '2000', '10', 'ON_DUPLICATE', 'SUM'])).value, 2000);

      const rAutoCreate = await c1.send([
        'TS.ADD',
        'ts:cpu:2',
        '1000',
        '50',
        'DUPLICATE_POLICY',
        'BLOCK',
        'LABELS',
        'metric',
        'cpu',
        'region',
        'eu-west',
      ]);
      assert.equal(rAutoCreate.value, 1000);

      // BLOCK policy violation returns error
      const rBlockErr = await c1.send(['TS.ADD', 'ts:cpu:2', '1000', '99']);
      assert.equal(rBlockErr.type, 'error');
      assert.match(rBlockErr.value, /BLOCK/);

      // '*' timestamp generates valid positive epoch ms
      const rStar = await c1.send(['TS.ADD', 'ts:live', '*', '12.5', 'LABELS', 'metric', 'live']);
      assert.equal(rStar.type, 'integer');
      assert.ok(rStar.value > 1_600_000_000_000);

      // 3. TS.MADD (mixed successes & per-entry errors)
      await c1.send(['SET', 'plain:key', 'not-a-ts']);
      const rMAdd = await c1.send([
        'TS.MADD',
        'ts:cpu:1', '2500', '90',
        'ts:cpu:2', '2000', '70',
        'ts:missing', '2000', '1',
        'plain:key', '2000', '2',
      ]);
      assert.equal(rMAdd.type, 'array');
      assert.equal(rMAdd.value.length, 4);
      assert.equal(rMAdd.value[0].value, 2500);
      assert.equal(rMAdd.value[1].value, 2000);
      assert.equal(rMAdd.value[2].type, 'error');
      assert.equal(rMAdd.value[3].type, 'error');
      assert.match(rMAdd.value[3].value, /^WRONGTYPE/);

      // 4. TS.INCRBY & TS.DECRBY
      assert.equal(
        (await c1.send(['TS.INCRBY', 'ts:hits', '10', 'TIMESTAMP', '1000', 'LABELS', 'metric', 'hits'])).value,
        1000
      );
      assert.equal((await c1.send(['TS.INCRBY', 'ts:hits', '5', 'TIMESTAMP', '1000'])).value, 1000);
      assert.equal((await c1.send(['TS.DECRBY', 'ts:hits', '3.5', 'TIMESTAMP', '2000'])).value, 2000);

      const rHitsGet = await c1.send(['TS.GET', 'ts:hits']);
      assert.equal(rHitsGet.value[0].value, 2000);
      assert.equal(rHitsGet.value[1].value.toString('utf8'), '11.5');

      // 5. TS.RANGE & TS.REVRANGE with COUNT, ALIGN, and AGGREGATION
      const rRange = await c1.send(['TS.RANGE', 'ts:cpu:1', '-', '+', 'AGGREGATION', 'avg', '1000']);
      assert.deepEqual(
        rRange.value.map((pair: any) => [pair.value[0].value, Number(pair.value[1].value.toString('utf8'))]),
        [
          [1000, 30], // avg(20, 40)
          [2000, 80], // avg(70, 90)
        ]
      );

      const rRevRange = await c1.send([
        'TS.REVRANGE',
        'ts:cpu:1',
        '-',
        '+',
        'COUNT',
        '2',
      ]);
      assert.deepEqual(
        rRevRange.value.map((pair: any) => [pair.value[0].value, Number(pair.value[1].value.toString('utf8'))]),
        [
          [2500, 90],
          [2000, 70],
        ]
      );

      const rAlignRange = await c1.send([
        'TS.RANGE',
        'ts:cpu:1',
        '1000',
        '2500',
        'ALIGN',
        '-',
        'AGGREGATION',
        'range',
        '1000',
      ]);
      assert.deepEqual(
        rAlignRange.value.map((pair: any) => [pair.value[0].value, Number(pair.value[1].value.toString('utf8'))]),
        [
          [1000, 20], // 40 - 20
          [2000, 20], // 90 - 70
        ]
      );

      const rBadAlign = await c1.send(['TS.RANGE', 'ts:cpu:1', '-', '+', 'ALIGN', '0']);
      assert.equal(rBadAlign.type, 'error');

      // 6. TS.QUERYINDEX & TS.MRANGE
      const rQueryIdx = await c1.send(['TS.QUERYINDEX', 'metric=cpu']);
      assert.deepEqual(
        rQueryIdx.value.map((v: any) => v.value.toString('utf8')),
        ['ts:cpu:1', 'ts:cpu:2']
      );

      const rMRange = await c1.send([
        'TS.MRANGE',
        '-',
        '+',
        'AGGREGATION',
        'max',
        '5000',
        'WITHLABELS',
        'FILTER',
        'metric=cpu',
      ]);
      assert.equal(rMRange.value.length, 2);
      assert.equal(rMRange.value[0].value[0].value.toString('utf8'), 'ts:cpu:1');
      assert.deepEqual(
        rMRange.value[0].value[1].value.map((p: any) => [
          p.value[0].value.toString('utf8'),
          p.value[1].value.toString('utf8'),
        ]),
        [
          ['metric', 'cpu'],
          ['region', 'us-east'],
        ]
      );
      assert.deepEqual(
        rMRange.value[0].value[2].value.map((p: any) => [
          p.value[0].value,
          Number(p.value[1].value.toString('utf8')),
        ]),
        [[0, 90]]
      );

      const rMRangeSel = await c1.send([
        'TS.MRANGE',
        '-',
        '+',
        'SELECTED_LABELS',
        'region',
        'absent',
        'COUNT',
        '1',
        'FILTER',
        'metric=cpu',
      ]);
      assert.equal(rMRangeSel.value.length, 2);
      assert.equal(rMRangeSel.value[0].value[1].value[1].value[1].type, 'null');

      const rMRangeConflict = await c1.send([
        'TS.MRANGE',
        '-',
        '+',
        'WITHLABELS',
        'SELECTED_LABELS',
        'region',
        'FILTER',
        'metric=cpu',
      ]);
      assert.equal(rMRangeConflict.type, 'error');

      // 7. TS.INFO & Introspection (TYPE, OBJECT ENCODING, MEMORY USAGE)
      const rInfo = await c1.send(['TS.INFO', 'ts:cpu:1']);
      assert.equal(rInfo.value[0].value.toString('utf8'), 'totalSamples');
      assert.equal(rInfo.value[1].value, 4);
      assert.equal(rInfo.value[4].value.toString('utf8'), 'firstTimestamp');
      assert.equal(rInfo.value[5].value, 1000);
      assert.equal(rInfo.value[6].value.toString('utf8'), 'lastTimestamp');
      assert.equal(rInfo.value[7].value, 2500);
      assert.equal(rInfo.value[10].value.toString('utf8'), 'duplicatePolicy');
      assert.equal(rInfo.value[11].value.toString('utf8'), 'last');

      assert.equal((await c1.send(['TYPE', 'ts:cpu:1'])).value, 'TSDB-TYPE');
      assert.equal((await c1.send(['OBJECT', 'ENCODING', 'ts:cpu:1'])).value.toString('utf8'), 'timeseries');
      const rMem = await c1.send(['MEMORY', 'USAGE', 'ts:cpu:1']);
      assert.equal(rMem.type, 'integer');
      assert.ok(rMem.value > 0);

      // 8. DUMP & RESTORE over TCP
      const rDump = await c1.send(['DUMP', 'ts:cpu:1']);
      assert.equal(rDump.type, 'bulk_string');
      assert.equal((await c1.send(['RESTORE', 'ts:cpu:clone', '0', rDump.value])).value, 'OK');
      const rCloneGet = await c1.send(['TS.GET', 'ts:cpu:clone']);
      assert.equal(rCloneGet.value[0].value, 2500);
      assert.equal(rCloneGet.value[1].value.toString('utf8'), '90');

      // 9. WATCH + MULTI/EXEC OCC abort on concurrent TS.ADD
      assert.equal((await c1.send(['WATCH', 'ts:cpu:1'])).value, 'OK');
      assert.equal((await c1.send(['MULTI'])).value, 'OK');
      assert.equal((await c1.send(['TS.ADD', 'ts:cpu:1', '3000', '100'])).value, 'QUEUED');

      await c2.send(['TS.ADD', 'ts:cpu:1', '3000', '88']);
      const rExecAborted = await c1.send(['EXEC']);
      assert.equal(rExecAborted.type, 'null'); // *-1\r\n on OCC conflict
      const rAfterAbort = await c1.send(['TS.GET', 'ts:cpu:1']);
      assert.equal(rAfterAbort.value[1].value.toString('utf8'), '88');

      // 10. WRONGTYPE enforcement
      const rWrongType = await c1.send(['TS.ADD', 'plain:key', '1000', '1']);
      assert.equal(rWrongType.type, 'error');
      assert.match(rWrongType.value, /^WRONGTYPE/);
    } finally {
      c1.socket.destroy();
      c2.socket.destroy();
      await server.stop();
    }
  });
});
