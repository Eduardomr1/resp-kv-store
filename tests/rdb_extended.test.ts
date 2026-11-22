import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Buffer } from 'node:buffer';
import { RedisStream } from '../src/storage/stream.ts';
import { BloomFilter } from '../src/storage/bloom.ts';
import { CountMinSketch } from '../src/storage/cms.ts';
import { CuckooFilter } from '../src/storage/cuckoo.ts';
import { TopK } from '../src/storage/topk.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import {
  RDBEncoder,
  RDBDecoder,
  encodeString,
  crc64,
} from '../src/storage/rdb.ts';
import {
  RDB_MAGIC,
  OPCODE_SELECTDB,
  OPCODE_EXPIRETIME_MS,
  OPCODE_EOF,
  TYPE_STREAM,
  TYPE_MODULE_2,
  CorruptRDBError,
} from '../src/storage/rdb_types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';

function makeTempFile(prefix: string, ext: string): string {
  return path.join(
    os.tmpdir(),
    `resp_kv_${prefix}_${Date.now()}_${process.pid}_${Math.random().toString(36).slice(2, 8)}.${ext}`
  );
}

function safeUnlink(filePath: string): void {
  if (fs.existsSync(filePath)) {
    try {
      fs.unlinkSync(filePath);
    } catch {}
  }
}

function buildRdbFrame(bodyChunks: Buffer[]): Buffer {
  const body = Buffer.concat([
    Buffer.from(RDB_MAGIC, 'ascii'),
    Buffer.from([OPCODE_SELECTDB, 0x00]),
    ...bodyChunks,
    Buffer.from([OPCODE_EOF]),
  ]);
  const check = Buffer.allocUnsafe(8);
  check.writeBigUInt64LE(crc64(body), 0);
  return Buffer.concat([body, check]);
}

describe('Extended Binary Codecs (Stream & Probabilistic Structures)', () => {
  it('RedisStream roundtrips binary fields and preserves lastId even when trimmed to 0 entries', () => {
    const stream = new RedisStream();
    const binaryPayload = Buffer.from([0x00, 0x0d, 0x0a, 0xfe, 0xff, 0x42]);
    stream.add('1700000000100-0', [
      ['sensor', Buffer.from('thermostat-α', 'utf8')],
      ['raw', binaryPayload],
    ]);
    stream.add('1700000000100-5', [['status', Buffer.from('ok')]]);

    const encoded = stream.toBinary();
    const restored = RedisStream.fromBinary(encoded);

    assert.equal(restored.len(), 2);
    assert.equal(restored.getLastIdString(), '1700000000100-5');
    const entries = restored.range('-', '+');
    assert.equal(entries[0]!.id, '1700000000100-0');
    assert.equal(entries[0]!.fields[0]![0], 'sensor');
    assert.equal(entries[0]!.fields[0]![1].toString('utf8'), 'thermostat-α');
    assert.deepEqual(entries[0]!.fields[1]![1], binaryPayload);

    // Trimmed stream (0 entries, non-zero lastId) must retain monotonicity floor
    const trimmed = new RedisStream();
    trimmed.add('2000-7', [['a', Buffer.from('1')]], 0);
    assert.equal(trimmed.len(), 0);
    const restoredTrimmed = RedisStream.fromBinary(trimmed.toBinary());
    assert.equal(restoredTrimmed.len(), 0);
    assert.equal(restoredTrimmed.getLastIdString(), '2000-7');
    assert.throws(() => restoredTrimmed.add('2000-5', [['b', Buffer.from('2')]]), /equal or smaller/);
    assert.equal(restoredTrimmed.add('2000-*', [['b', Buffer.from('2')]]), '2000-8');

    // Corruption rejection
    assert.throws(() => RedisStream.fromBinary(Buffer.alloc(10)), /too short/);
    const badVersion = Buffer.from(encoded);
    badVersion[0] = 99;
    assert.throws(() => RedisStream.fromBinary(badVersion), /Unsupported stream binary version/);
    assert.throws(() => RedisStream.fromBinary(Buffer.concat([encoded, Buffer.from([0x01])])), /trailing/);
    assert.throws(() => RedisStream.fromBinary(encoded.subarray(0, encoded.length - 3)), /EOF|truncated/);
  });

  it('BloomFilter roundtrips exact bitset, parameters, and item count', () => {
    const bf = new BloomFilter(500, 0.005, 2);
    for (let i = 0; i < 150; i++) {
      bf.add(`user:${i}`);
    }

    const bin = bf.toBinary();
    const restored = BloomFilter.fromBinary(bin);

    assert.equal(restored.capacity, bf.capacity);
    assert.equal(restored.errorRate, bf.errorRate);
    assert.equal(restored.expansion, bf.expansion);
    assert.equal(restored.bitSize, bf.bitSize);
    assert.equal(restored.numHashes, bf.numHashes);
    assert.equal(restored.count, bf.count);
    assert.equal(restored.byteSize, bf.byteSize);

    for (let i = 0; i < 150; i++) {
      assert.equal(restored.exists(`user:${i}`), true);
    }
    assert.equal(restored.exists('definitely_absent_key_xyz'), false);

    // Corruption checks
    assert.throws(() => BloomFilter.fromBinary(Buffer.alloc(12)), /too short/);
    const badVer = Buffer.from(bin);
    badVer[0] = 2;
    assert.throws(() => BloomFilter.fromBinary(badVer), /Unsupported BloomFilter binary version/);
    const tamperedBitSize = Buffer.from(bin);
    tamperedBitSize.writeUInt32LE(bf.bitSize + 64, 21);
    assert.throws(() => BloomFilter.fromBinary(tamperedBitSize), /mismatch/);
    // Crafted huge capacity with small buffer must fail BEFORE allocation
    const craftedCap = Buffer.from(bin);
    craftedCap.writeUInt32LE(2_000_000_000, 1);
    assert.throws(() => BloomFilter.fromBinary(craftedCap), /mismatch/);
    assert.throws(() => BloomFilter.fromBinary(Buffer.concat([bin, Buffer.from([0])])), /mismatch/);
  });

  it('CountMinSketch roundtrips exact 2D counter table and total count', () => {
    const cms = new CountMinSketch(64, 5);
    cms.incrBy('GET /api/v1/orders', 42);
    cms.incrBy('POST /api/v1/login', 17);
    cms.incrBy('DELETE /api/v1/session', 3);

    const bin = cms.toBinary();
    const restored = CountMinSketch.fromBinary(bin);

    assert.deepEqual(restored.info, cms.info);
    assert.equal(restored.byteSize, cms.byteSize);
    assert.deepEqual(
      restored.queryMultiple(['GET /api/v1/orders', 'POST /api/v1/login', 'DELETE /api/v1/session', 'missing']),
      cms.queryMultiple(['GET /api/v1/orders', 'POST /api/v1/login', 'DELETE /api/v1/session', 'missing'])
    );

    // Crafted oversized header must fail bounds check BEFORE allocating memory
    const crafted = Buffer.alloc(21);
    crafted[0] = 1;
    crafted.writeUInt32LE(1_000_000, 1);
    crafted.writeUInt32LE(1_000_000, 5);
    assert.throws(() => CountMinSketch.fromBinary(crafted), /size mismatch/);
    assert.throws(() => CountMinSketch.fromBinary(bin.subarray(0, bin.length - 4)), /size mismatch/);
  });

  it('CuckooFilter roundtrips exact buckets, duplicates, and delete counters', () => {
    const cf = new CuckooFilter(256, 4, 500, 1);
    for (let i = 0; i < 80; i++) {
      cf.add(`ip:10.0.0.${i}`);
    }
    cf.add('ip:10.0.0.5'); // duplicate fingerprint
    assert.equal(cf.delete('ip:10.0.0.10'), true);
    assert.equal(cf.delete('ip:10.0.0.20'), true);

    const bin = cf.toBinary();
    const restored = CuckooFilter.fromBinary(bin);

    assert.deepEqual(restored.info(), cf.info());
    assert.equal(restored.count, cf.count);
    assert.equal(restored.exists('ip:10.0.0.5'), true);
    assert.equal(restored.countOccurrences('ip:10.0.0.5'), cf.countOccurrences('ip:10.0.0.5'));
    assert.equal(restored.exists('ip:10.0.0.10'), false);
    assert.equal(restored.delete('ip:10.0.0.5'), true);
    assert.equal(restored.exists('ip:10.0.0.5'), true); // second copy still present

    // Invariant corruption checks
    const badCounters = Buffer.from(bin);
    badCounters.writeUInt32LE(999, 29); // corrupt currentCount
    assert.throws(() => CuckooFilter.fromBinary(badCounters), /inconsistent item counters/);

    const nonPow2 = Buffer.from(bin);
    nonPow2.writeUInt32LE(12, 17);
    assert.throws(() => CuckooFilter.fromBinary(nonPow2), /power of 2/);

    // Crafted huge capacity with small buffer must fail BEFORE allocation
    const craftedCap = Buffer.from(bin);
    craftedCap.writeUInt32LE(2_000_000_000, 1);
    assert.throws(() => CuckooFilter.fromBinary(craftedCap), /derived bucket count mismatch/);
  });

  it('TopK roundtrips HeavyKeeper matrix, Min-Heap order, and O(1) index', () => {
    const topk = new TopK(3, 64, 5, 0.9);
    topk.incrBy([
      { item: 'alpha', increment: 120 },
      { item: 'beta', increment: 80 },
      { item: 'gamma', increment: 45 },
      { item: 'tail_noise', increment: 5 },
    ]);

    const bin = topk.toBinary();
    const restored = TopK.fromBinary(bin);

    assert.deepEqual(restored.info(), topk.info());
    assert.deepEqual(restored.list(true), topk.list(true));
    assert.deepEqual(restored.query(['alpha', 'beta', 'gamma', 'tail_noise']), [true, true, true, false]);
    assert.deepEqual(restored.count(['alpha', 'beta', 'gamma', 'tail_noise']), topk.count(['alpha', 'beta', 'gamma', 'tail_noise']));

    // Post-restore eviction continues to obey Min-Heap invariants
    const evicted = restored.incrBy([{ item: 'delta', increment: 95 }]);
    assert.deepEqual(evicted, ['gamma']);
    assert.deepEqual(restored.list(false), ['alpha', 'delta', 'beta']);

    // Corruption checks
    const badHeapLen = Buffer.from(bin);
    badHeapLen.writeUInt32LE(99, 21); // heapLen > k
    assert.throws(() => TopK.fromBinary(badHeapLen), /exceeds k/);
    assert.throws(() => TopK.fromBinary(Buffer.concat([bin, Buffer.from([0xaa])])), /trailing/);
  });
});

describe('Extended RDB v11 Snapshot Persistence (TYPE_STREAM & TYPE_MODULE_2)', () => {
  it('encodes and decodes all 10 storage data types together with exact TTLs and post-load operations', () => {
    const src = new StorageEngine();
    const dst = new StorageEngine();

    try {
      const futureExp = Date.now() + 300_000;

      // 1-5: Core Redis types
      src.set('k:str', Buffer.from([0x00, 0x01, 0x0d, 0x0a, 0xff]), { pxat: futureExp });
      src.hset('k:hash', 'f1', 'v1');
      src.rpush('k:list', 'a', 'b');
      src.sadd('k:set', 's1', 's2');
      src.zadd('k:zset', 42.5, 'zm1');

      // 6: Stream with TTL
      const sId1 = src.xadd('k:stream', '1710000001000-0', [
        ['event', Buffer.from('checkout')],
        ['bin', Buffer.from([0xde, 0xad, 0x00, 0xbe, 0xef])],
      ]);
      const sId2 = src.xadd('k:stream', '1710000001000-1', [['event', Buffer.from('paid')]]);
      src.pexpireat('k:stream', futureExp);

      // 7: Bloom Filter with TTL
      src.bfReserve('k:bloom', 0.01, 200);
      src.bfAdd('k:bloom', 'seen_tx_1');
      src.bfAdd('k:bloom', 'seen_tx_2');
      src.pexpireat('k:bloom', futureExp);

      // 8: Count-Min Sketch with TTL
      src.cmsInitByDim('k:cms', 128, 4);
      src.cmsIncrBy('k:cms', [
        { item: 'route:/checkout', increment: 55 },
        { item: 'route:/health', increment: 120 },
      ]);
      src.pexpireat('k:cms', futureExp);

      // 9: Cuckoo Filter with TTL
      src.cfReserve('k:cuckoo', 200, 4, 500, 1);
      src.cfAdd('k:cuckoo', 'block_ip_1');
      src.cfAdd('k:cuckoo', 'block_ip_2');
      src.cfDel('k:cuckoo', 'block_ip_2');
      src.pexpireat('k:cuckoo', futureExp);

      // 10: Top-K with TTL
      src.topkReserve('k:topk', 2, 32, 5, 0.9);
      src.topkIncrBy('k:topk', [
        { item: 'hot_key', increment: 90 },
        { item: 'warm_key', increment: 40 },
        { item: 'cold_key', increment: 3 },
      ]);
      src.pexpireat('k:topk', futureExp);

      const rdbBuf = RDBEncoder.encode(src);
      RDBDecoder.decode(rdbBuf, dst);

      assert.equal(dst.dbsize(), 10);

      // Core types
      assert.deepEqual(dst.get('k:str'), Buffer.from([0x00, 0x01, 0x0d, 0x0a, 0xff]));
      assert.equal(dst.hget('k:hash', 'f1')?.toString('utf8'), 'v1');
      assert.deepEqual(dst.lrange('k:list', 0, -1).map((b) => b.toString('utf8')), ['a', 'b']);
      assert.equal(dst.sismember('k:set', 's2'), true);
      assert.equal(dst.zscore('k:zset', 'zm1'), 42.5);

      // Stream
      assert.equal(dst.type('k:stream'), 'stream');
      assert.equal(dst.objectEncoding('k:stream'), 'stream');
      assert.equal(dst.pexpiretime('k:stream'), futureExp);
      assert.equal(dst.xlen('k:stream'), 2);
      const sEntries = dst.xrange('k:stream', '-', '+');
      assert.equal(sEntries[0]!.id, sId1);
      assert.equal(sEntries[1]!.id, sId2);
      assert.deepEqual(sEntries[0]!.fields[1]![1], Buffer.from([0xde, 0xad, 0x00, 0xbe, 0xef]));
      // Can continue appending monotonically after load
      assert.equal(dst.xadd('k:stream', '1710000001000-*', [['event', Buffer.from('shipped')]]), '1710000001000-2');

      // Bloom
      assert.equal(dst.type('k:bloom'), 'MBbloom--');
      assert.equal(dst.objectEncoding('k:bloom'), 'bloomfilter');
      assert.equal(dst.pexpiretime('k:bloom'), futureExp);
      assert.equal(dst.bfExists('k:bloom', 'seen_tx_1'), true);
      assert.equal(dst.bfExists('k:bloom', 'seen_tx_2'), true);
      assert.equal(dst.bfExists('k:bloom', 'unseen_tx'), false);
      assert.deepEqual(dst.bfInfo('k:bloom'), src.bfInfo('k:bloom'));

      // CMS
      assert.equal(dst.type('k:cms'), 'CMSketch-');
      assert.equal(dst.objectEncoding('k:cms'), 'count-min-sketch');
      assert.equal(dst.pexpiretime('k:cms'), futureExp);
      assert.deepEqual(dst.cmsQuery('k:cms', ['route:/checkout', 'route:/health']), [55, 120]);
      assert.deepEqual(dst.cmsInfo('k:cms'), src.cmsInfo('k:cms'));

      // Cuckoo
      assert.equal(dst.type('k:cuckoo'), 'Cuckoo---');
      assert.equal(dst.objectEncoding('k:cuckoo'), 'cuckoofilter');
      assert.equal(dst.pexpiretime('k:cuckoo'), futureExp);
      assert.equal(dst.cfExists('k:cuckoo', 'block_ip_1'), true);
      assert.equal(dst.cfExists('k:cuckoo', 'block_ip_2'), false);
      assert.deepEqual(dst.cfInfo('k:cuckoo'), src.cfInfo('k:cuckoo'));

      // TopK
      assert.equal(dst.type('k:topk'), 'TopK-');
      assert.equal(dst.objectEncoding('k:topk'), 'topk');
      assert.equal(dst.pexpiretime('k:topk'), futureExp);
      assert.deepEqual(dst.topkList('k:topk', true), [
        { item: 'hot_key', count: 90 },
        { item: 'warm_key', count: 40 },
      ]);
      assert.deepEqual(dst.topkInfo('k:topk'), src.topkInfo('k:topk'));
      assert.ok((dst.memoryUsage('k:topk') ?? 0) > 0);
    } finally {
      src.close();
      dst.close();
    }
  });

  it('discards keys that expire between RDB encode and decode', async () => {
    const src = new StorageEngine();
    const dst = new StorageEngine();
    try {
      src.bfReserve('ephemeral_bf', 0.01, 100);
      src.bfAdd('ephemeral_bf', 'item1');
      src.pexpire('ephemeral_bf', 35);
      src.bfReserve('durable_bf', 0.01, 100);
      src.bfAdd('durable_bf', 'item2');

      // Encode while ephemeral_bf is still alive
      const rdbBuf = RDBEncoder.encode(src);

      // Wait until ephemeral_bf expires before decoding
      await new Promise((r) => setTimeout(r, 60));

      RDBDecoder.decode(rdbBuf, dst);
      assert.equal(dst.dbsize(), 1);
      assert.equal(dst.type('ephemeral_bf'), 'none');
      assert.equal(dst.bfExists('durable_bf', 'item2'), true);
    } finally {
      src.close();
      dst.close();
    }
  });

  it('rejects corrupt TYPE_STREAM, unknown TYPE_MODULE_2 tag, corrupt module payload, and dangling expire opcodes', () => {
    const dst = new StorageEngine();
    try {
      // 1. Dangling OPCODE_EXPIRETIME_MS before OPCODE_EOF
      const expBuf = Buffer.allocUnsafe(8);
      expBuf.writeBigUInt64LE(BigInt(Date.now() + 60_000), 0);
      const danglingExpire = buildRdbFrame([Buffer.from([OPCODE_EXPIRETIME_MS]), expBuf]);
      assert.throws(() => RDBDecoder.decode(danglingExpire, dst), (err: any) => {
        return err instanceof CorruptRDBError && err.message.includes('Dangling expiration');
      });

      // 2. Unknown TYPE_MODULE_2 tag with valid CRC64
      const unknownMod = buildRdbFrame([
        Buffer.from([TYPE_MODULE_2]),
        encodeString('bad_mod_key'),
        encodeString('UnknownMod'),
        encodeString(Buffer.from([1, 2, 3, 4])),
      ]);
      assert.throws(() => RDBDecoder.decode(unknownMod, dst), (err: any) => {
        return err instanceof CorruptRDBError && err.message.includes('Unknown RDB module type tag');
      });

      // 3. Valid module tag ('TopK-') with corrupt inner binary payload
      const corruptTopK = buildRdbFrame([
        Buffer.from([TYPE_MODULE_2]),
        encodeString('bad_topk'),
        encodeString('TopK-'),
        encodeString(Buffer.from([0x01, 0x00, 0x00])),
      ]);
      assert.throws(() => RDBDecoder.decode(corruptTopK, dst), (err: any) => {
        return err instanceof CorruptRDBError && err.message.includes("Corrupt RDB module 'TopK-'");
      });

      // 4. Corrupt TYPE_STREAM payload with valid CRC64
      const corruptStream = buildRdbFrame([
        Buffer.from([TYPE_STREAM]),
        encodeString('bad_stream'),
        encodeString(Buffer.from([0x99, 0x00, 0x00])),
      ]);
      assert.throws(() => RDBDecoder.decode(corruptStream, dst), (err: any) => {
        return err instanceof CorruptRDBError && err.message.includes('Corrupt RDB stream payload');
      });
    } finally {
      dst.close();
    }
  });

  it('persists and reloads extended RDB files via atomic save() and async bgsave()', async () => {
    const syncFile = makeTempFile('rdb_ext_sync', 'rdb');
    const bgFile = makeTempFile('rdb_ext_bg', 'rdb');
    const src = new StorageEngine();
    const dst1 = new StorageEngine();
    const dst2 = new StorageEngine();

    try {
      src.xadd('audit', '100-1', [['actor', Buffer.from('ops')]]);
      src.cmsInitByProb('metrics', 0.01, 0.99);
      src.cmsIncrBy('metrics', [{ item: 'p99_spike', increment: 14 }]);
      src.topkReserve('leaders', 2, 16, 5, 0.9);
      src.topkIncrBy('leaders', [{ item: 'node-a', increment: 300 }]);

      RDBEncoder.save(syncFile, src);
      assert.equal(RDBDecoder.load(syncFile, dst1), true);
      assert.equal(dst1.xlen('audit'), 1);
      assert.deepEqual(dst1.cmsQuery('metrics', ['p99_spike']), [14]);
      assert.deepEqual(dst1.topkList('leaders', true), [{ item: 'node-a', count: 300 }]);

      await RDBEncoder.bgsave(bgFile, src);
      assert.equal(RDBDecoder.load(bgFile, dst2), true);
      assert.equal(dst2.xlen('audit'), 1);
      assert.deepEqual(dst2.cmsQuery('metrics', ['p99_spike']), [14]);
      assert.deepEqual(dst2.topkList('leaders', true), [{ item: 'node-a', count: 300 }]);
    } finally {
      src.close();
      dst1.close();
      dst2.close();
      safeUnlink(syncFile);
      safeUnlink(bgFile);
    }
  });
});

describe('StorageEngine DUMP/RESTORE & Probabilistic AOF Compaction', () => {
  it('supports DUMP and RESTORE across all types with BUSYKEY, REPLACE, relative TTL, ABSTTL, and checksum checks', async () => {
    const engine = new StorageEngine();
    try {
      assert.equal(engine.dump('missing_key'), null);

      engine.bfReserve('src_bf', 0.01, 200);
      engine.bfAdd('src_bf', 'token-abc');
      engine.xadd('src_stream', '500-1', [['msg', Buffer.from('hello\r\n\0world')]]);

      const bfDump = engine.dump('src_bf');
      const streamDump = engine.dump('src_stream');
      assert.ok(bfDump && bfDump.length >= 11);
      assert.ok(streamDump && streamDump.length >= 11);

      // Restore to new keys
      engine.restore('dst_bf', 0, bfDump);
      assert.equal(engine.bfExists('dst_bf', 'token-abc'), true);
      assert.equal(engine.ttl('dst_bf'), -1);

      // BUSYKEY without REPLACE
      assert.throws(() => engine.restore('dst_bf', 0, bfDump), /BUSYKEY Target key name already exists/);

      // REPLACE with different type + relative TTL
      engine.restore('dst_bf', 5000, streamDump, { replace: true });
      assert.equal(engine.type('dst_bf'), 'stream');
      assert.ok(engine.pttl('dst_bf') > 0 && engine.pttl('dst_bf') <= 5000);
      const entries = engine.xrange('dst_bf', '-', '+');
      assert.deepEqual(entries[0]!.fields[0]![1], Buffer.from('hello\r\n\0world'));

      // ABSTTL future and past
      const absFuture = Date.now() + 120_000;
      engine.restore('abs_key', absFuture, bfDump, { absttl: true });
      assert.equal(engine.pexpiretime('abs_key'), absFuture);

      engine.restore('abs_key', Date.now() - 1000, bfDump, { replace: true, absttl: true });
      assert.equal(engine.exists('abs_key'), 0);

      // Corrupt checksum / tampered version / trailing byte must reject without modifying existing key
      const tampered = Buffer.from(bfDump);
      tampered[2]! ^= 0xff;
      assert.throws(() => engine.restore('dst_bf', 0, tampered, { replace: true }), CorruptRDBError);
      assert.equal(engine.type('dst_bf'), 'stream'); // untouched on error

      // Negative TTL rejected
      assert.throws(() => engine.restore('bad_ttl', -5, bfDump), /Invalid TTL value/);
    } finally {
      engine.close();
    }
  });

  it('rolls back memory accounting cleanly if RESTORE hits maxmemory noeviction OOM', () => {
    const engine = new StorageEngine({
      maxmemory: 256,
      maxmemoryPolicy: 'noeviction',
    });
    const helper = new StorageEngine();
    try {
      helper.set('big', Buffer.alloc(1024, 0x41));
      const bigPayload = helper.dump('big')!;

      engine.set('small', 'ok');
      const memBefore = engine.stats().memoryEstimateBytes;

      assert.throws(() => engine.restore('small', 0, bigPayload, { replace: true }), OOMError);
      assert.equal(engine.get('small')?.toString('utf8'), 'ok');
      assert.equal(engine.stats().memoryEstimateBytes, memBefore);
    } finally {
      engine.close();
      helper.close();
    }
  });

  it('compacts and recovers Bloom, CMS, Cuckoo, TopK, Stream, and RESTOREd keys via AOF rewrite', async () => {
    const aofPath = makeTempFile('aof_prob_compact', 'aof');
    const engine1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });

    try {
      engine1.bfReserve('aof_bf', 0.01, 200);
      engine1.bfAdd('aof_bf', 'fingerprint_1');
      engine1.cmsInitByDim('aof_cms', 64, 4);
      engine1.cmsIncrBy('aof_cms', [{ item: 'click', increment: 77 }]);
      engine1.cfReserve('aof_cf', 128, 4);
      engine1.cfAdd('aof_cf', 'session_x');
      engine1.cfAdd('aof_cf', 'session_y');
      engine1.cfDel('aof_cf', 'session_y');
      engine1.topkReserve('aof_topk', 2, 16, 5, 0.9);
      engine1.topkIncrBy('aof_topk', [{ item: 'video_1', increment: 40 }]);
      engine1.xadd('aof_stream', '900-1', [['k', Buffer.from('v')]]);

      // Also verify direct RESTORE AOF logging (with TTL)
      const dumpedStream = engine1.dump('aof_stream')!;
      engine1.restore('restored_stream', 60_000, dumpedStream);

      // Rewrite AOF to compact all structures including Bloom/CMS/Cuckoo
      await engine1.getAOF()!.rewrite(engine1);
    } finally {
      engine1.close();
    }

    const engine2 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'no',
    });

    try {
      assert.equal(engine2.type('aof_bf'), 'MBbloom--');
      assert.equal(engine2.bfExists('aof_bf', 'fingerprint_1'), true);
      assert.equal(engine2.bfExists('aof_bf', 'missing'), false);

      assert.equal(engine2.type('aof_cms'), 'CMSketch-');
      assert.deepEqual(engine2.cmsQuery('aof_cms', ['click']), [77]);

      assert.equal(engine2.type('aof_cf'), 'Cuckoo---');
      assert.equal(engine2.cfExists('aof_cf', 'session_x'), true);
      assert.equal(engine2.cfExists('aof_cf', 'session_y'), false);

      assert.equal(engine2.type('aof_topk'), 'TopK-');
      assert.deepEqual(engine2.topkList('aof_topk', true), [{ item: 'video_1', count: 40 }]);

      assert.equal(engine2.type('restored_stream'), 'stream');
      assert.equal(engine2.xlen('restored_stream'), 1);
      assert.ok(engine2.pttl('restored_stream') > 1000);
    } finally {
      engine2.close();
      safeUnlink(aofPath);
    }
  });
});

describe('Server TCP Integration: DUMP, RESTORE, SAVE/BGSAVE, WATCH & Replication', () => {
  const createRespClient = async (port: number) => {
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
    const send = async (args: (string | Buffer)[]) => {
      const target = responses.length + 1;
      socket.write(RESPSerializer.encodeArray(args));
      while (responses.length < target) {
        await new Promise((r) => setTimeout(r, 5));
      }
      return responses[target - 1];
    };
    return { socket, send };
  };

  it('executes DUMP, RESTORE, WATCH OCC abort, and SAVE/BGSAVE with extended types over live TCP socket', async () => {
    const port = 16440;
    const rdbFile = makeTempFile('tcp_rdb_ext', 'rdb');
    const server = new TCPServer({ port, host: '127.0.0.1', rdbFilePath: rdbFile });
    await server.start();

    const c1 = await createRespClient(port);
    const c2 = await createRespClient(port);

    try {
      // Populate all extended structures via RESP commands
      assert.equal((await c1.send(['BF.RESERVE', 'tcp:bf', '0.01', '100'])).value, 'OK');
      assert.equal((await c1.send(['BF.ADD', 'tcp:bf', 'alice'])).value, 1);

      assert.equal((await c1.send(['CMS.INITBYDIM', 'tcp:cms', '64', '5'])).value, 'OK');
      await c1.send(['CMS.INCRBY', 'tcp:cms', 'evt_a', '19']);

      assert.equal((await c1.send(['CF.RESERVE', 'tcp:cf', '128', 'BUCKETSIZE', '4'])).value, 'OK');
      assert.equal((await c1.send(['CF.ADD', 'tcp:cf', 'banned_1'])).value, 1);

      assert.equal((await c1.send(['TOPK.RESERVE', 'tcp:topk', '2', '32', '5', '0.9'])).value, 'OK');
      await c1.send(['TOPK.INCRBY', 'tcp:topk', 'hero', '100', 'sidekick', '50']);

      await c1.send(['XADD', 'tcp:stream', '1000-1', 'payload', Buffer.from([0x00, 0x0d, 0x0a, 0x7f])]);

      // DUMP missing key -> null bulk
      const dumpMissing = await c1.send(['DUMP', 'tcp:missing']);
      assert.equal(dumpMissing.type, 'null');

      // DUMP probabilistic & stream keys -> binary bulk payloads
      const dumpTopk = await c1.send(['DUMP', 'tcp:topk']);
      assert.equal(dumpTopk.type, 'bulk_string');
      assert.ok(Buffer.isBuffer(dumpTopk.value));

      const dumpStream = await c1.send(['DUMP', 'tcp:stream']);
      assert.equal(dumpStream.type, 'bulk_string');

      // RESTORE TopK under a new key with relative TTL
      const restoreRes = await c1.send(['RESTORE', 'tcp:topk:clone', '60000', dumpTopk.value]);
      assert.equal(restoreRes.type, 'simple_string');
      assert.equal(restoreRes.value, 'OK');

      const cloneList = await c1.send(['TOPK.LIST', 'tcp:topk:clone', 'WITHCOUNT']);
      assert.deepEqual(
        cloneList.value.map((v: any) => (v.type === 'bulk_string' ? v.value.toString('utf8') : v.value)),
        ['hero', 100, 'sidekick', 50]
      );
      const cloneTtl = await c1.send(['PTTL', 'tcp:topk:clone']);
      assert.ok(cloneTtl.value > 1000 && cloneTtl.value <= 60000);

      // RESTORE without REPLACE -> -BUSYKEY error
      const busyRes = await c1.send(['RESTORE', 'tcp:topk:clone', '0', dumpStream.value]);
      assert.equal(busyRes.type, 'error');
      assert.match(busyRes.value, /^BUSYKEY/);

      // WATCH + concurrent RESTORE REPLACE must abort MULTI/EXEC transaction
      assert.equal((await c1.send(['WATCH', 'tcp:topk:clone'])).value, 'OK');
      assert.equal((await c1.send(['MULTI'])).value, 'OK');
      assert.equal((await c1.send(['SET', 'tx_guard', 'should_not_commit'])).value, 'QUEUED');

      // Client 2 mutates watched key via RESTORE REPLACE
      const replaceRes = await c2.send(['RESTORE', 'tcp:topk:clone', '0', dumpStream.value, 'REPLACE']);
      assert.equal(replaceRes.value, 'OK');

      const execRes = await c1.send(['EXEC']);
      assert.equal(execRes.type, 'null'); // Aborted transaction (*-1\r\n)
      assert.equal((await c1.send(['GET', 'tx_guard'])).type, 'null');
      assert.equal((await c1.send(['TYPE', 'tcp:topk:clone'])).value, 'stream');

      // Corrupt payload over TCP returns ERR without throwing server error
      const corruptPayload = Buffer.from(dumpTopk.value);
      corruptPayload[corruptPayload.length - 1]! ^= 0xff;
      const errRes = await c1.send(['RESTORE', 'tcp:corrupt', '0', corruptPayload]);
      assert.equal(errRes.type, 'error');
      assert.match(errRes.value, /DUMP payload version or checksum are wrong/);

      // Live SAVE -> reload into fresh StorageEngine
      const saveRes = await c1.send(['SAVE']);
      assert.equal(saveRes.value, 'OK');
      assert.ok(fs.existsSync(rdbFile));

      const reloaded = new StorageEngine();
      try {
        assert.equal(RDBDecoder.load(rdbFile, reloaded), true);
        assert.equal(reloaded.bfExists('tcp:bf', 'alice'), true);
        assert.deepEqual(reloaded.cmsQuery('tcp:cms', ['evt_a']), [19]);
        assert.equal(reloaded.cfExists('tcp:cf', 'banned_1'), true);
        assert.deepEqual(reloaded.topkList('tcp:topk', true), [
          { item: 'hero', count: 100 },
          { item: 'sidekick', count: 50 },
        ]);
        const sOut = reloaded.xrange('tcp:stream', '-', '+');
        assert.equal(sOut.length, 1);
        assert.deepEqual(sOut[0]!.fields[0]![1], Buffer.from([0x00, 0x0d, 0x0a, 0x7f]));
      } finally {
        reloaded.close();
      }
    } finally {
      c1.socket.destroy();
      c2.socket.destroy();
      await server.stop();
      safeUnlink(rdbFile);
    }
  });

  it('propagates RESTORE commands from master to connected replica over TCP', async () => {
    const masterPort = 16441;
    const replicaPort = 16442;
    const master = new TCPServer({ port: masterPort, host: '127.0.0.1' });
    const replica = new TCPServer({ port: replicaPort, host: '127.0.0.1' });

    await master.start();
    await replica.start();

    const masterClient = await createRespClient(masterPort);
    const replicaClient = await createRespClient(replicaPort);

    try {
      await replica.getReplication().replicateFrom('127.0.0.1', masterPort);

      // Build a Top-K on master, DUMP it, and RESTORE under replicated key
      await masterClient.send(['TOPK.RESERVE', 'orig_tk', '2', '16', '5', '0.9']);
      await masterClient.send(['TOPK.INCRBY', 'orig_tk', 'replicated_item', '75']);
      const dumped = await masterClient.send(['DUMP', 'orig_tk']);
      assert.equal(dumped.type, 'bulk_string');

      const res = await masterClient.send(['RESTORE', 'replica_tk', '0', dumped.value, 'REPLACE']);
      assert.equal(res.value, 'OK');

      // Wait briefly for async replication stream propagation
      for (let attempt = 0; attempt < 40; attempt++) {
        const typeRes = await replicaClient.send(['TYPE', 'replica_tk']);
        if (typeRes.value === 'TopK-') break;
        await new Promise((r) => setTimeout(r, 15));
      }

      assert.equal((await replicaClient.send(['TYPE', 'replica_tk'])).value, 'TopK-');
      const repList = await replicaClient.send(['TOPK.LIST', 'replica_tk', 'WITHCOUNT']);
      assert.deepEqual(
        repList.value.map((v: any) => (v.type === 'bulk_string' ? v.value.toString('utf8') : v.value)),
        ['replicated_item', 75]
      );
    } finally {
      masterClient.socket.destroy();
      replicaClient.socket.destroy();
      await replica.stop();
      await master.stop();
    }
  });
});
