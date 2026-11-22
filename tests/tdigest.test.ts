import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Buffer } from 'node:buffer';
import { TDigest } from '../src/storage/tdigest.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { RDBEncoder, RDBDecoder } from '../src/storage/rdb.ts';
import { CorruptRDBError } from '../src/storage/rdb_types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';

describe('TDigest Streaming Quantile Estimator Unit Suite', () => {
  it('validates configuration and handles empty digest semantics', () => {
    assert.throws(() => new TDigest(0), /ERR compression must be >= 1/);
    assert.throws(() => new TDigest(-10), /ERR compression must be >= 1/);
    assert.throws(() => new TDigest(NaN), /ERR compression must be >= 1/);

    const td = new TDigest(100);
    assert.equal(Number.isNaN(td.min), true);
    assert.equal(Number.isNaN(td.max), true);
    assert.equal(td.totalWeight, 0);
    assert.equal(td.unmergedCount, 0);
    assert.deepEqual(td.info(), {
      compression: 100,
      capacity: 200,
      mergedNodes: 0,
      unmergedNodes: 0,
      mergedWeight: 0,
      unmergedWeight: 0,
      observations: 0,
      totalCompressions: 0,
      memoryUsage: 128,
    });

    assert.equal(Number.isNaN(td.quantile([0.5])[0]), true);
    assert.equal(Number.isNaN(td.cdf([10])[0]), true);
    assert.deepEqual(td.rank([10, 20]), [-2, -2]);
    assert.deepEqual(td.revRank([10, 20]), [-2, -2]);
    assert.equal(Number.isNaN(td.byRank([0])[0]), true);
    assert.equal(Number.isNaN(td.trimmedMean(0.1, 0.9)), true);

    assert.throws(() => td.add([NaN]), /finite float/);
    assert.throws(() => td.add([Infinity]), /finite float/);
    assert.throws(() => td.quantile([-0.1]), /\[0, 1\]/);
    assert.throws(() => td.quantile([1.1]), /\[0, 1\]/);
    assert.throws(() => td.byRank([-1]), /non negative/);
    assert.throws(() => td.trimmedMean(0.8, 0.2), /0 <= low < high <= 1/);
    assert.throws(() => td.trimmedMean(0.5, 0.5), /0 <= low < high <= 1/);
  });

  it('tracks exact discrete quantiles, CDF, rank, revRank, byRank, and trimmedMean', () => {
    const td = new TDigest(100);
    td.add([10, 20, 30, 40, 50]);

    // Buffered before any read triggers flush
    assert.equal(td.unmergedCount, 5);
    assert.equal(td.totalWeight, 5);
    assert.equal(td.min, 10);
    assert.equal(td.max, 50);

    // Query flushes unmerged buffer
    assert.deepEqual(td.quantile([0, 0.5, 1]), [10, 30, 50]);
    assert.equal(td.unmergedCount, 0);
    assert.equal(td.info().totalCompressions, 1);

    assert.deepEqual(td.cdf([5, 10, 30, 50, 60]), [0, 0.1, 0.5, 0.9, 1]);
    assert.deepEqual(td.rank([5, 10, 20, 30, 40, 50, 60]), [-1, 0, 1, 2, 3, 4, 5]);
    assert.deepEqual(td.revRank([5, 10, 20, 30, 40, 50, 60]), [5, 4, 3, 2, 1, 0, -1]);
    assert.deepEqual(td.byRank([0, 2, 4, 5]), [10, 30, 50, Infinity]);
    assert.deepEqual(td.byRevRank([0, 2, 4, 5]), [50, 30, 10, -Infinity]);

    // Trim top and bottom 20% ([20, 30, 40] -> 30)
    assert.equal(td.trimmedMean(0.2, 0.8), 30);

    // Heavy duplicate skew distribution: 500x value 42 plus tails
    const skewed = new TDigest(100);
    for (let i = 0; i < 50; i++) skewed.add([i * 0.1]);
    for (let i = 0; i < 900; i++) skewed.add([42]);
    for (let i = 0; i < 50; i++) skewed.add([100 + i]);
    const [q10, q50, q90] = skewed.quantile([0.1, 0.5, 0.9]);
    assert.equal(q10, 42);
    assert.equal(q50, 42);
    assert.equal(q90, 42);
  });

  it('estimates tail percentiles (p99/p99.9) accurately in bounded memory on large streams', () => {
    // 1. Strictly ascending stream (adversarial order for naive merging)
    const sortedDigest = new TDigest(100);
    const n = 20_000;
    const batch: number[] = [];
    for (let i = 1; i <= n; i++) {
      batch.push(i);
    }
    sortedDigest.add(batch);

    const [p50, p95, p99, p999] = sortedDigest.quantile([0.5, 0.95, 0.99, 0.999]);
    assert.ok(Math.abs(p50! - 10_000.5) / n < 0.005, `p50=${p50}`);
    assert.ok(Math.abs(p95! - 19_000.5) / n < 0.003, `p95=${p95}`);
    assert.ok(Math.abs(p99! - 19_800.5) / n < 0.001, `p99=${p99}`);
    assert.ok(Math.abs(p999! - 19_980.5) / n < 0.0005, `p999=${p999}`);
    assert.ok(sortedDigest.mergedCount <= sortedDigest.capacity);

    // 2. Deterministic heavy-tail latency stream (pseudo-exponential)
    const tailDigest = new TDigest(100);
    const exact: number[] = [];
    let seed = 0x12345678;
    for (let i = 0; i < 15_000; i++) {
      seed = (Math.imul(1664525, seed) + 1013904223) >>> 0;
      const u = Math.max(1e-6, seed / 0xffffffff);
      const latencyMs = -50 * Math.log(u);
      exact.push(latencyMs);
    }
    tailDigest.add(exact);
    exact.sort((a, b) => a - b);

    const trueP99 = exact[Math.floor(0.99 * exact.length)]!;
    const trueP999 = exact[Math.floor(0.999 * exact.length)]!;
    const [estP99, estP999] = tailDigest.quantile([0.99, 0.999]);

    // Quantile error at p99/p99.9 measured in CDF space must be tiny (< 0.2%)
    const cdfAtEstP99 = exact.filter((x) => x <= estP99!).length / exact.length;
    const cdfAtEstP999 = exact.filter((x) => x <= estP999!).length / exact.length;
    assert.ok(Math.abs(cdfAtEstP99 - 0.99) < 0.003, `cdf@estP99=${cdfAtEstP99}, true=${trueP99}, est=${estP99}`);
    assert.ok(Math.abs(cdfAtEstP999 - 0.999) < 0.001, `cdf@estP999=${cdfAtEstP999}, true=${trueP999}, est=${estP999}`);
    assert.ok(tailDigest.mergedCount <= tailDigest.capacity);
  });

  it('supports reset(), multi-digest merge(), and self-merge safely', () => {
    const d1 = new TDigest(100);
    const d2 = new TDigest(100);

    for (let i = 1; i <= 500; i++) d1.add([i]);
    for (let i = 501; i <= 1000; i++) d2.add([i]);

    const merged = new TDigest(100);
    merged.merge([d1, d2]);
    assert.equal(merged.totalWeight, 1000);
    assert.equal(merged.min, 1);
    assert.equal(merged.max, 1000);
    const [p50, p99] = merged.quantile([0.5, 0.99]);
    assert.ok(Math.abs(p50! - 500.5) < 5);
    assert.ok(Math.abs(p99! - 990.5) < 3);

    // Self-merge doubles weight safely without losing bounds
    d1.merge([d1]);
    assert.equal(d1.totalWeight, 1000);
    assert.equal(d1.min, 1);
    assert.equal(d1.max, 500);

    d1.reset();
    assert.equal(d1.totalWeight, 0);
    assert.equal(Number.isNaN(d1.min), true);
    assert.equal(d1.info().mergedNodes, 0);
  });

  it('roundtrips compact binary serialization and rejects malformed payloads before allocation', () => {
    const td = new TDigest(120);
    for (let i = 1; i <= 620; i++) {
      td.add([i * 0.5]);
    }
    // Leave 20 unmerged items in buffer intentionally (620 % 600 = 20)
    assert.ok(td.unmergedCount > 0);

    const bin = td.serialize();
    const restored = TDigest.deserialize(bin);

    assert.deepEqual(restored.info(), td.info());
    assert.equal(restored.min, td.min);
    assert.equal(restored.max, td.max);
    assert.deepEqual(restored.quantile([0.5, 0.99]), td.quantile([0.5, 0.99]));

    // Corruption guards
    assert.throws(() => TDigest.deserialize(Buffer.alloc(16)), /too short/);
    const badVer = Buffer.from(bin);
    badVer[0] = 9;
    assert.throws(() => TDigest.deserialize(badVer), /Unsupported TDigest binary version/);

    // Crafted huge mergedCount with tiny buffer must fail bounds check BEFORE allocation
    const crafted = Buffer.alloc(37);
    crafted[0] = 1;
    crafted.writeDoubleLE(100, 1);
    crafted.writeUInt32LE(500_000_000, 29);
    assert.throws(() => TDigest.deserialize(crafted), /size mismatch/);

    assert.throws(() => TDigest.deserialize(Buffer.concat([bin, Buffer.from([0])])), /size mismatch/);
  });
});

describe('StorageEngine TDigest Lifecycle Suite', () => {
  it('manages lifecycle, OBJECT ENCODING, MEMORY USAGE, MERGE, and DEL reclamation', () => {
    const engine = new StorageEngine();
    try {
      assert.equal(engine.tdigestCreate('lat:api', 100), true);
      assert.throws(() => engine.tdigestCreate('lat:api', 100), /key already exists/);
      assert.equal(engine.type('lat:api'), 'TDigest--');
      assert.equal(engine.objectEncoding('lat:api'), 'tdigest');

      const initMem = engine.memoryUsage('lat:api');
      assert.ok(initMem !== null && initMem > 0);

      const samples: number[] = [];
      for (let i = 1; i <= 1000; i++) samples.push(i);
      engine.tdigestAdd('lat:api', samples);

      assert.equal(engine.tdigestMin('lat:api'), 1);
      assert.equal(engine.tdigestMax('lat:api'), 1000);
      const [p50, p99] = engine.tdigestQuantile('lat:api', [0.5, 0.99]);
      assert.ok(Math.abs(p50! - 500.5) < 5);
      assert.ok(Math.abs(p99! - 990.5) < 3);

      const cdfOut = engine.tdigestCdf('lat:api', [500.5]);
      assert.ok(Math.abs(cdfOut[0]! - 0.5) < 0.02);

      const ranks = engine.tdigestRank('lat:api', [1, 1000]);
      assert.equal(ranks[0], 0);
      assert.equal(ranks[1], 999);
      const revRanks = engine.tdigestRevRank('lat:api', [1, 1000]);
      assert.equal(revRanks[0], 999);
      assert.equal(revRanks[1], 0);
      assert.deepEqual(engine.tdigestByRank('lat:api', [0, 999]), [1, 1000]);
      assert.ok(Math.abs(engine.tdigestTrimmedMean('lat:api', 0.1, 0.9) - 500.5) < 2);

      const info = engine.tdigestInfo('lat:api');
      assert.equal(info.compression, 100);
      assert.equal(info.observations, 1000);

      // Merge two keys into a destination key with OVERRIDE
      engine.tdigestCreate('lat:b', 200);
      engine.tdigestAdd('lat:b', [1001, 1002, 1003]);
      engine.tdigestMerge('lat:merged', ['lat:api', 'lat:b']);
      assert.equal(engine.tdigestInfo('lat:merged').compression, 200);
      assert.equal(engine.tdigestInfo('lat:merged').observations, 1003);
      assert.equal(engine.tdigestMax('lat:merged'), 1003);

      engine.tdigestMerge('lat:merged', ['lat:b'], { compression: 50, override: true });
      assert.equal(engine.tdigestInfo('lat:merged').compression, 50);
      assert.equal(engine.tdigestInfo('lat:merged').observations, 3);

      engine.tdigestReset('lat:api');
      assert.equal(engine.tdigestInfo('lat:api').observations, 0);
      assert.equal(Number.isNaN(engine.tdigestMin('lat:api')), true);

      assert.equal(engine.del('lat:api', 'lat:b', 'lat:merged'), 3);
      assert.equal(engine.stats().memoryEstimateBytes, 0);
    } finally {
      engine.close();
    }
  });

  it('enforces WRONGTYPE, missing key errors, TTL expiration, and OOM rollback', async () => {
    const engine = new StorageEngine();
    try {
      assert.throws(() => engine.tdigestAdd('missing', [1]), /key does not exist/);
      assert.throws(() => engine.tdigestQuantile('missing', [0.5]), /key does not exist/);
      assert.throws(() => engine.tdigestMin('missing'), /key does not exist/);
      assert.throws(() => engine.tdigestInfo('missing'), /key does not exist/);

      engine.set('str', 'val');
      assert.throws(() => engine.tdigestAdd('str', [1]), WrongTypeError);
      assert.throws(() => engine.tdigestQuantile('str', [0.5]), WrongTypeError);
      assert.throws(() => engine.tdigestCdf('str', [1]), WrongTypeError);
      assert.throws(() => engine.tdigestMin('str'), WrongTypeError);
      assert.throws(() => engine.tdigestMax('str'), WrongTypeError);
      assert.throws(() => engine.tdigestRank('str', [1]), WrongTypeError);
      assert.throws(() => engine.tdigestByRank('str', [0]), WrongTypeError);
      assert.throws(() => engine.tdigestTrimmedMean('str', 0.1, 0.9), WrongTypeError);
      assert.throws(() => engine.tdigestReset('str'), WrongTypeError);
      assert.throws(() => engine.tdigestInfo('str'), WrongTypeError);
      assert.throws(() => engine.tdigestMerge('str', ['missing']), /key does not exist/);

      engine.tdigestCreate('ttl_td', 100);
      engine.tdigestAdd('ttl_td', [10, 20, 30]);
      assert.equal(engine.pexpire('ttl_td', 30), true);
      await new Promise((r) => setTimeout(r, 60));
      assert.equal(engine.type('ttl_td'), 'none');
      assert.throws(() => engine.tdigestMin('ttl_td'), /key does not exist/);
    } finally {
      engine.close();
    }

    const tiny = new StorageEngine({ maxmemory: 100, maxmemoryPolicy: 'noeviction' });
    try {
      assert.throws(() => tiny.tdigestCreate('oom_td', 100), OOMError);
      assert.equal(tiny.stats().memoryEstimateBytes, 0);
    } finally {
      tiny.close();
    }
  });
});

describe('TDigest RDB, DUMP/RESTORE & AOF Persistence Suite', () => {
  const makeTmp = (prefix: string, ext: string) =>
    path.join(os.tmpdir(), `resp_kv_td_${prefix}_${Date.now()}_${process.pid}_${Math.random().toString(36).slice(2, 8)}.${ext}`);
  const cleanup = (p: string) => {
    if (fs.existsSync(p)) {
      try { fs.unlinkSync(p); } catch {}
    }
  };

  it('persists and reloads TDigest across RDB v11 snapshots with TTL and corrupt payload rejection', () => {
    const rdbFile = makeTmp('snapshot', 'rdb');
    const src = new StorageEngine();
    const dst = new StorageEngine();

    try {
      const futureExp = Date.now() + 180_000;
      src.tdigestCreate('rdb:lat', 150);
      const batch: number[] = [];
      for (let i = 1; i <= 800; i++) batch.push(i * 1.25);
      src.tdigestAdd('rdb:lat', batch);
      src.pexpireat('rdb:lat', futureExp);

      RDBEncoder.save(rdbFile, src);
      assert.equal(RDBDecoder.load(rdbFile, dst), true);

      assert.equal(dst.type('rdb:lat'), 'TDigest--');
      assert.equal(dst.objectEncoding('rdb:lat'), 'tdigest');
      assert.equal(dst.pexpiretime('rdb:lat'), futureExp);
      assert.deepEqual(dst.tdigestInfo('rdb:lat'), src.tdigestInfo('rdb:lat'));
      assert.deepEqual(dst.tdigestQuantile('rdb:lat', [0, 0.5, 0.99, 1]), src.tdigestQuantile('rdb:lat', [0, 0.5, 0.99, 1]));

      // Corrupt RDB buffer fails with CorruptRDBError
      const rdbBuf = RDBEncoder.encode(src);
      const tampered = Buffer.from(rdbBuf);
      tampered[tampered.length - 10]! ^= 0xff;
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

  it('supports DUMP and RESTORE with TTL, REPLACE, ABSTTL, BUSYKEY, and checksum protection', () => {
    const engine = new StorageEngine();
    try {
      engine.tdigestCreate('dump_src', 100);
      engine.tdigestAdd('dump_src', [5, 10, 15, 20, 25, 100]);

      const payload = engine.dump('dump_src');
      assert.ok(payload && payload.length > 11);

      engine.restore('dump_clone', 30_000, payload);
      assert.equal(engine.type('dump_clone'), 'TDigest--');
      assert.equal(engine.tdigestMin('dump_clone'), 5);
      assert.equal(engine.tdigestMax('dump_clone'), 100);
      assert.ok(engine.pttl('dump_clone') > 1000 && engine.pttl('dump_clone') <= 30_000);

      assert.throws(() => engine.restore('dump_clone', 0, payload), /BUSYKEY/);

      const absFuture = Date.now() + 90_000;
      engine.restore('dump_clone', absFuture, payload, { replace: true, absttl: true });
      assert.equal(engine.pexpiretime('dump_clone'), absFuture);

      const badPayload = Buffer.from(payload);
      badPayload[3]! ^= 0x55;
      assert.throws(() => engine.restore('dump_clone', 0, badPayload, { replace: true }), CorruptRDBError);
    } finally {
      engine.close();
    }
  });

  it('recovers TDigest commands via AOF replay and compacts via BGREWRITEAOF', async () => {
    const aofPath = makeTmp('appendonly', 'aof');
    const e1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });

    try {
      e1.tdigestCreate('aof:s1', 100);
      for (let i = 1; i <= 400; i++) {
        e1.tdigestAdd('aof:s1', [i]);
      }
      e1.tdigestCreate('aof:s2', 100);
      e1.tdigestAdd('aof:s2', [401, 402, 403]);
      e1.tdigestMerge('aof:merged', ['aof:s1', 'aof:s2'], { compression: 120 });

      e1.tdigestCreate('aof:reset_test', 100);
      e1.tdigestAdd('aof:reset_test', [10, 20]);
      e1.tdigestReset('aof:reset_test');
      e1.tdigestAdd('aof:reset_test', [99]);
    } finally {
      e1.close();
    }

    // 1. Replay raw command log before rewrite
    const eReplay = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    let bloatedSize = 0;
    let compactedSize = 0;

    try {
      assert.equal(eReplay.tdigestInfo('aof:merged').observations, 403);
      assert.equal(eReplay.tdigestInfo('aof:merged').compression, 120);
      assert.equal(eReplay.tdigestMax('aof:merged'), 403);
      assert.equal(eReplay.tdigestInfo('aof:reset_test').observations, 1);
      assert.equal(eReplay.tdigestMin('aof:reset_test'), 99);

      bloatedSize = fs.statSync(aofPath).size;
      await eReplay.getAOF()!.rewrite(eReplay);
      compactedSize = fs.statSync(aofPath).size;
      assert.ok(compactedSize < bloatedSize, `Expected ${compactedSize} < ${bloatedSize}`);
    } finally {
      eReplay.close();
    }

    // 2. Recover from compacted RESTORE-based AOF snapshot
    const eCompacted = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'no',
    });

    try {
      assert.equal(eCompacted.type('aof:merged'), 'TDigest--');
      assert.equal(eCompacted.tdigestInfo('aof:merged').observations, 403);
      assert.equal(eCompacted.tdigestMax('aof:merged'), 403);
      assert.ok(Math.abs(eCompacted.tdigestQuantile('aof:merged', [0.99])[0]! - 399) < 3);
      assert.equal(eCompacted.tdigestMin('aof:reset_test'), 99);
    } finally {
      eCompacted.close();
      cleanup(aofPath);
    }
  });
});

describe('Server TCP TDigest Integration Suite', () => {
  it('executes full suite of TDIGEST.* commands, introspection, DUMP/RESTORE, and OCC transactions over live TCP socket', async () => {
    const port = 16450;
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
      // 1. TDIGEST.CREATE & empty state semantics
      assert.equal((await c1.send(['TDIGEST.CREATE', 'rt:lat', 'COMPRESSION', '100'])).value, 'OK');
      const dupErr = await c1.send(['TDIGEST.CREATE', 'rt:lat']);
      assert.equal(dupErr.type, 'error');
      assert.match(dupErr.value, /key already exists/);

      const badComp = await c1.send(['TDIGEST.CREATE', 'rt:bad', 'COMPRESSION', '0']);
      assert.equal(badComp.type, 'error');

      assert.equal((await c1.send(['TDIGEST.MIN', 'rt:lat'])).value.toString('utf8'), 'nan');
      assert.equal((await c1.send(['TDIGEST.MAX', 'rt:lat'])).value.toString('utf8'), 'nan');
      const emptyRank = await c1.send(['TDIGEST.RANK', 'rt:lat', '10']);
      assert.deepEqual(emptyRank.value.map((v: any) => v.value), [-2]);

      // 2. TDIGEST.ADD & validation
      assert.equal((await c1.send(['TDIGEST.ADD', 'rt:lat', '10', '20', '30', '40', '50'])).value, 'OK');
      const badFloat = await c1.send(['TDIGEST.ADD', 'rt:lat', 'not-a-float']);
      assert.equal(badFloat.type, 'error');

      // 3. MIN, MAX, QUANTILE, CDF, RANK, REVRANK, BYRANK, BYREVRANK, TRIMMED_MEAN
      assert.equal((await c1.send(['TDIGEST.MIN', 'rt:lat'])).value.toString('utf8'), '10');
      assert.equal((await c1.send(['TDIGEST.MAX', 'rt:lat'])).value.toString('utf8'), '50');

      const qRes = await c1.send(['TDIGEST.QUANTILE', 'rt:lat', '0', '0.5', '1']);
      assert.deepEqual(
        qRes.value.map((v: any) => Number(v.value.toString('utf8'))),
        [10, 30, 50]
      );

      const badQ = await c1.send(['TDIGEST.QUANTILE', 'rt:lat', '1.5']);
      assert.equal(badQ.type, 'error');

      const cdfRes = await c1.send(['TDIGEST.CDF', 'rt:lat', '5', '30', '60']);
      assert.deepEqual(
        cdfRes.value.map((v: any) => Number(v.value.toString('utf8'))),
        [0, 0.5, 1]
      );

      const rankRes = await c1.send(['TDIGEST.RANK', 'rt:lat', '5', '10', '30', '50', '60']);
      assert.deepEqual(rankRes.value.map((v: any) => v.value), [-1, 0, 2, 4, 5]);

      const revRankRes = await c1.send(['TDIGEST.REVRANK', 'rt:lat', '10', '50', '60']);
      assert.deepEqual(revRankRes.value.map((v: any) => v.value), [4, 0, -1]);

      const byRankRes = await c1.send(['TDIGEST.BYRANK', 'rt:lat', '0', '2', '4', '5']);
      assert.deepEqual(
        byRankRes.value.map((v: any) => v.value.toString('utf8')),
        ['10', '30', '50', 'inf']
      );

      const byRevRankRes = await c1.send(['TDIGEST.BYREVRANK', 'rt:lat', '0', '4', '5']);
      assert.deepEqual(
        byRevRankRes.value.map((v: any) => v.value.toString('utf8')),
        ['50', '10', '-inf']
      );

      const badRank = await c1.send(['TDIGEST.BYRANK', 'rt:lat', '-1']);
      assert.equal(badRank.type, 'error');

      const tmean = await c1.send(['TDIGEST.TRIMMED_MEAN', 'rt:lat', '0.2', '0.8']);
      assert.equal(Number(tmean.value.toString('utf8')), 30);

      // 4. TDIGEST.INFO & Introspection
      const infoRes = await c1.send(['TDIGEST.INFO', 'rt:lat']);
      const infoFlat = infoRes.value.map((v: any) =>
        Buffer.isBuffer(v.value) ? v.value.toString('utf8') : v.value
      );
      assert.equal(infoFlat[0], 'Compression');
      assert.equal(infoFlat[1], 100);
      assert.equal(infoFlat[12], 'Observations');
      assert.equal(infoFlat[13], 5);

      assert.equal((await c1.send(['TYPE', 'rt:lat'])).value, 'TDigest--');
      assert.equal((await c1.send(['OBJECT', 'ENCODING', 'rt:lat'])).value.toString('utf8'), 'tdigest');
      const memRes = await c1.send(['MEMORY', 'USAGE', 'rt:lat']);
      assert.equal(memRes.type, 'integer');
      assert.ok(memRes.value > 0);

      // 5. TDIGEST.MERGE & OVERRIDE
      assert.equal((await c1.send(['TDIGEST.CREATE', 'rt:lat2', 'COMPRESSION', '200'])).value, 'OK');
      assert.equal((await c1.send(['TDIGEST.ADD', 'rt:lat2', '60', '70', '80'])).value, 'OK');
      assert.equal(
        (await c1.send(['TDIGEST.MERGE', 'rt:combined', '2', 'rt:lat', 'rt:lat2'])).value,
        'OK'
      );
      assert.equal((await c1.send(['TDIGEST.MAX', 'rt:combined'])).value.toString('utf8'), '80');
      assert.equal(
        (await c1.send(['TDIGEST.MERGE', 'rt:combined', '1', 'rt:lat2', 'COMPRESSION', '50', 'OVERRIDE'])).value,
        'OK'
      );
      const combInfo = await c1.send(['TDIGEST.INFO', 'rt:combined']);
      assert.equal(combInfo.value[1].value, 50);
      assert.equal(combInfo.value[13].value, 3);

      // 6. DUMP & RESTORE over TCP
      const dumped = await c1.send(['DUMP', 'rt:lat']);
      assert.equal(dumped.type, 'bulk_string');
      assert.equal((await c1.send(['RESTORE', 'rt:lat:copy', '0', dumped.value])).value, 'OK');
      assert.equal((await c1.send(['TDIGEST.MAX', 'rt:lat:copy'])).value.toString('utf8'), '50');

      // 7. WATCH + MULTI/EXEC OCC abort on concurrent TDIGEST.ADD
      assert.equal((await c1.send(['WATCH', 'rt:lat'])).value, 'OK');
      assert.equal((await c1.send(['MULTI'])).value, 'OK');
      assert.equal((await c1.send(['TDIGEST.ADD', 'rt:lat', '999'])).value, 'QUEUED');

      await c2.send(['TDIGEST.ADD', 'rt:lat', '120']);
      const execAborted = await c1.send(['EXEC']);
      assert.equal(execAborted.type, 'null'); // *-1\r\n on OCC conflict
      assert.equal((await c1.send(['TDIGEST.MAX', 'rt:lat'])).value.toString('utf8'), '120');

      // 8. TDIGEST.RESET & WRONGTYPE enforcement
      assert.equal((await c1.send(['TDIGEST.RESET', 'rt:lat'])).value, 'OK');
      assert.equal((await c1.send(['TDIGEST.MIN', 'rt:lat'])).value.toString('utf8'), 'nan');

      await c1.send(['SET', 'plain:key', 'hello']);
      const wrongTypeRes = await c1.send(['TDIGEST.ADD', 'plain:key', '1']);
      assert.equal(wrongTypeRes.type, 'error');
      assert.match(wrongTypeRes.value, /^WRONGTYPE/);
    } finally {
      c1.socket.destroy();
      c2.socket.destroy();
      await server.stop();
    }
  });
});
