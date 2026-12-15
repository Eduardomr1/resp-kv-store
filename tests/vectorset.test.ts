import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Buffer } from 'node:buffer';
import {
  VectorSetData,
  compileVectorFilter,
  cosineSimilarity,
  dotProduct,
  l2Distance,
  encodeVectorFP32Blob,
  parseVectorFP32Blob,
} from '../src/storage/vectorset.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { RDBEncoder, RDBDecoder } from '../src/storage/rdb.ts';
import { CorruptRDBError } from '../src/storage/rdb_types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import { PubSubHub } from '../src/pubsub/hub.ts';
import { KeyspaceNotifier } from '../src/pubsub/keyspace.ts';

describe('VectorSetData Unit Suite', () => {
  it('computes COSINE, L2, and DOT similarity metrics with deterministic ranking and ELE lookup', () => {
    assert.ok(Math.abs(cosineSimilarity([1, 0, 0], [1, 0, 0]) - 1) < 1e-9);
    assert.ok(Math.abs(cosineSimilarity([1, 0, 0], [0, 1, 0])) < 1e-9);
    assert.ok(Math.abs(cosineSimilarity([1, 0, 0], [-1, 0, 0]) + 1) < 1e-9);
    assert.equal(cosineSimilarity([0, 0, 0], [1, 2, 3]), 0);
    assert.equal(dotProduct([2, 3, -1], [4, -1, 5]), 0);
    assert.equal(l2Distance([1, 2, 2], [4, 6, 2]), 5);
    assert.throws(() => cosineSimilarity([1, 2], [1, 2, 3]), /dimension mismatch/);

    // COSINE metric
    const cosSet = new VectorSetData({ metric: 'COSINE' });
    assert.equal(cosSet.add('north', [0, 1, 0]), true);
    assert.equal(cosSet.add('northeast', [1, 1, 0]), true);
    assert.equal(cosSet.add('east', [1, 0, 0]), true);
    assert.equal(cosSet.add('south', [0, -1, 0]), true);
    assert.equal(cosSet.add('zero', [0, 0, 0]), true);

    const cosRes = cosSet.sim([0, 2, 0], { count: 5 });
    assert.deepEqual(
      cosRes.map((r) => r.element),
      ['north', 'northeast', 'east', 'zero', 'south']
    );
    assert.ok(Math.abs(cosRes[0]!.score - 1) < 1e-6);
    assert.ok(Math.abs(cosRes[1]!.score - Math.SQRT1_2) < 1e-6);
    assert.equal(cosRes[3]!.score, 0);
    assert.ok(Math.abs(cosRes[4]!.score + 1) < 1e-6);

    // Deterministic tie-breaking by element name when scores are equal
    const tieSet = new VectorSetData({ metric: 'COSINE' });
    tieSet.add('z_item', [1, 0]);
    tieSet.add('a_item', [2, 0]);
    assert.deepEqual(
      tieSet.sim([1, 0]).map((r) => r.element),
      ['a_item', 'z_item']
    );

    // ELE lookup & missing element error
    const eleRes = cosSet.sim('northeast', { count: 2 });
    assert.equal(eleRes[0]!.element, 'northeast');
    assert.ok(Math.abs(eleRes[0]!.score - 1) < 1e-6);
    assert.throws(() => cosSet.sim('unknown'), /not found/);

    // L2 metric: score = 1 / (1 + euclidean_distance)
    const l2Set = new VectorSetData({ metric: 'L2' });
    l2Set.add('origin', [0, 0]);
    l2Set.add('near', [3, 4]);
    l2Set.add('far', [6, 8]);
    const l2Res = l2Set.sim([0, 0], { count: 3 });
    assert.deepEqual(
      l2Res.map((r) => r.element),
      ['origin', 'near', 'far']
    );
    assert.equal(l2Res[0]!.score, 1);
    assert.ok(Math.abs(l2Res[1]!.score - 1 / 6) < 1e-6);
    assert.ok(Math.abs(l2Res[2]!.score - 1 / 11) < 1e-6);
    assert.deepEqual(
      l2Set.sim([0, 0], { epsilon: 5.1 }).map((r) => r.element),
      ['origin', 'near']
    );

    // DOT metric
    const dotSet = new VectorSetData({ metric: 'DOT' });
    dotSet.add('high', [5, 5]);
    dotSet.add('mid', [2, 1]);
    dotSet.add('neg', [-3, 1]);
    const dotRes = dotSet.sim([1, 2]);
    assert.deepEqual(
      dotRes.map((r) => r.element),
      ['high', 'mid', 'neg']
    );
    assert.equal(dotRes[0]!.score, 15);
    assert.equal(dotRes[1]!.score, 4);
    assert.equal(dotRes[2]!.score, -1);
  });

  it('supports NOQUANT, Q8, BIN quantization and deterministic REDUCE dimensionality projection', () => {
    const rawVec = [0.9, -0.45, 0.25, -0.8, 0.0, 0.6, -0.1, 0.35];

    // NOQUANT (Float32)
    const nq = new VectorSetData({ quantization: 'NOQUANT' });
    nq.add('v1', rawVec);
    const nqEmb = nq.emb('v1')!;
    for (let i = 0; i < rawVec.length; i++) {
      assert.ok(Math.abs(nqEmb[i]! - rawVec[i]!) < 1e-6);
    }
    const nqRaw = nq.embRaw('v1')!;
    assert.equal(nqRaw.quantization, 'NOQUANT');
    assert.equal(nqRaw.data.length, rawVec.length * 4);

    // Q8 (Int8 symmetric quantization)
    const q8 = new VectorSetData({ quantization: 'Q8' });
    q8.add('v1', rawVec);
    assert.ok(q8.byteSize < nq.byteSize);
    q8.add('zeros', [0, 0, 0, 0, 0, 0, 0, 0]);
    const q8Emb = q8.emb('v1')!;
    assert.ok(cosineSimilarity(rawVec, q8Emb) > 0.9995);
    assert.deepEqual(q8.emb('zeros'), [0, 0, 0, 0, 0, 0, 0, 0]);
    const q8Raw = q8.embRaw('v1')!;
    assert.equal(q8Raw.quantization, 'Q8');
    assert.equal(q8Raw.data.length, rawVec.length);
    assert.ok((q8Raw.scale ?? 0) > 0);

    // BIN (1-bit packed quantization)
    const bin = new VectorSetData({ quantization: 'BIN' });
    bin.add('pos_first', [0.8, 0.7, -0.9, -0.5, 0.4, 0.6, -0.2, 0.1]);
    bin.add('neg_all', [-0.8, -0.7, -0.9, -0.5, -0.4, -0.6, -0.2, -0.1]);
    assert.deepEqual(bin.emb('pos_first'), [1, 1, -1, -1, 1, 1, -1, 1]);
    assert.deepEqual(bin.emb('neg_all'), [-1, -1, -1, -1, -1, -1, -1, -1]);
    const binRaw = bin.embRaw('pos_first')!;
    assert.equal(binRaw.quantization, 'BIN');
    assert.equal(binRaw.data.length, 1); // ceil(8 / 8)
    assert.equal(bin.sim([0.9, 0.8, -0.7, -0.6, 0.5, 0.4, -0.3, 0.2])[0]!.element, 'pos_first');

    // REDUCE projection
    const reduced = new VectorSetData({ reduceDim: 3, metric: 'COSINE' });
    reduced.add('a', [1, 0, 0, 0, 1, 0, 0, 0]);
    reduced.add('b', [1, 0.05, 0, 0, 0.95, 0, 0, 0]);
    reduced.add('c', [0, 0, 1, 1, 0, 0, -1, -1]);
    assert.equal(reduced.dim(), 3);
    assert.equal(reduced.inputDim(), 8);
    assert.equal(reduced.reduceDim, 3);
    const rMatches = reduced.sim([1, 0, 0, 0, 1, 0, 0, 0]);
    assert.equal(rMatches[0]!.element, 'a');
    assert.equal(rMatches[1]!.element, 'b');
    assert.throws(() => reduced.add('bad', [1, 2, 3]), /dimension mismatch/);
    assert.throws(() => reduced.sim([1, 2, 3]), /dimension mismatch/);
  });

  it('enforces dimensionality, finiteness, FP32 blob, and configuration invariants', () => {
    const vs = new VectorSetData({ metric: 'COSINE', quantization: 'NOQUANT' });
    assert.throws(() => vs.add('empty', []), /at least 1 dimension/);
    assert.throws(() => vs.add('nan', [1, NaN]), /non-finite/);
    assert.throws(() => vs.add('inf', [1, Infinity]), /non-finite/);
    assert.throws(() => vs.add('bad_reduce', [1, 2], { reduceDim: 2 }), /smaller than input vector/);
    assert.throws(() => vs.add('bad_quant', [1, 2], { quantization: 'Q8' }), /cannot be changed/);
    assert.throws(() => vs.add('bad_metric', [1, 2], { metric: 'L2' }), /cannot be changed/);

    // Reset clean set since failed adds must not initialize dimensions
    const vsClean = new VectorSetData({ metric: 'COSINE', quantization: 'NOQUANT' });
    assert.equal(vsClean.add('x', [1, 2, 3]), true);
    assert.equal(vsClean.add('x', [4, 5, 6]), false); // update returns false
    assert.throws(() => vsClean.add('y', [1, 2, 3], { reduceDim: 2 }), /cannot be changed/);
    assert.throws(() => vsClean.add('y', [1, 2]), /dimension mismatch/);
    assert.throws(() => vsClean.sim([1, 2]), /dimension mismatch/);
    assert.throws(() => vsClean.sim([1, 2, 3], { count: 0 }), /COUNT/);
    assert.throws(() => vsClean.sim([1, 2, 3], { epsilon: -0.1 }), /EPSILON/);

    const blob = encodeVectorFP32Blob([1.5, -2.25, 3.75]);
    const decoded = parseVectorFP32Blob(blob);
    assert.equal(decoded.length, 3);
    assert.ok(Math.abs(decoded[0]! - 1.5) < 1e-6);
    assert.ok(Math.abs(decoded[1]! + 2.25) < 1e-6);
    assert.throws(() => parseVectorFP32Blob(Buffer.from([1, 2, 3])), /multiple of 4/);

    assert.equal(vsClean.rem('missing'), false);
    assert.equal(vsClean.rem('x'), true);
    assert.equal(vsClean.card(), 0);
  });

  it('evaluates JSON attributes and structured FILTER predicates safely', () => {
    const vs = new VectorSetData({ metric: 'COSINE' });
    vs.add('book1', [1, 0, 0], {
      setAttr: JSON.stringify({
        category: 'books',
        price: 18.5,
        in_stock: true,
        tags: ['systems', 'db'],
        meta: { rating: 4.8 },
        offset: -2,
      }),
    });
    vs.add('book2', [0.95, 0.1, 0], {
      setAttr: JSON.stringify({
        category: 'books',
        price: 45,
        in_stock: false,
        tags: ['ml'],
        meta: { rating: 4.1 },
        deleted: true,
      }),
    });
    vs.add('gadget1', [0.98, 0.05, 0], {
      setAttr: JSON.stringify({
        category: 'electronics',
        price: 22,
        in_stock: true,
        tags: ['hardware'],
        meta: { rating: 4.9 },
      }),
    });
    vs.add('plain', [0.99, 0.02, 0]);

    assert.throws(() => vs.add('bad_attr', [1, 0, 0], { setAttr: '{bad' }), /Invalid JSON/);
    assert.equal(vs.has('bad_attr'), false);

    // Updating vector without SETATTR preserves existing attributes
    assert.equal(vs.add('book1', [0.99, 0.01, 0]), false);
    assert.ok(vs.getAttr('book1') !== null);

    // VSETATTR updates & clears with empty string
    assert.equal(vs.setAttr('missing', '{"a":1}'), false);
    assert.equal(vs.setAttr('plain', '{"category":"misc","price":5}'), true);
    assert.equal(vs.setAttr('plain', ''), true);
    assert.equal(vs.getAttr('plain'), null);

    // FILTER predicates
    const f1 = vs.sim([1, 0, 0], {
      filter: '.category == "books" and .price < 25 and .in_stock == true',
      withScores: true,
      withAttribs: true,
    });
    assert.deepEqual(
      f1.map((m) => m.element),
      ['book1']
    );
    assert.ok(f1[0]!.attributes !== null);

    const f2 = vs.sim([1, 0, 0], {
      filter: '(.category in ["books", "electronics"]) && .meta.rating >= 4.8 && .deleted != true',
    });
    assert.deepEqual(
      f2.map((m) => m.element),
      ['book1', 'gadget1']
    );

    const f3 = vs.sim([1, 0, 0], {
      filter: '"systems" in .tags or .tags.0 == "ml"',
    });
    assert.deepEqual(
      f3.map((m) => m.element),
      ['book1', 'book2']
    );

    const f4 = vs.sim([1, 0, 0], {
      filter: '.offset >= -5 && !(.category not in ["books"])',
    });
    assert.deepEqual(
      f4.map((m) => m.element),
      ['book1']
    );

    const fNull = vs.sim([1, 0, 0], {
      filter: '.category == null',
    });
    assert.deepEqual(
      fNull.map((m) => m.element),
      ['plain']
    );

    // Prototype safety & syntax errors
    const protoPred = compileVectorFilter('.__proto__ == null && .constructor == null');
    assert.equal(protoPred({ safe: 1 }), true);
    assert.throws(() => compileVectorFilter(''), /empty/);
    assert.throws(() => compileVectorFilter('(.a == 1'), /closing '\)'/);
    assert.throws(() => compileVectorFilter('.a == "unterminated'), /unterminated/);
    assert.throws(() => compileVectorFilter('.a == 1 2'), /trailing token/);
  });

  it('roundtrips VSET binary codec across NOQUANT/Q8/BIN/REDUCE and rejects corrupt payloads', () => {
    for (const opts of [
      { metric: 'COSINE' as const, quantization: 'NOQUANT' as const },
      { metric: 'L2' as const, quantization: 'Q8' as const },
      { metric: 'DOT' as const, quantization: 'BIN' as const },
      { metric: 'COSINE' as const, quantization: 'NOQUANT' as const, reduceDim: 3 },
    ]) {
      const src = new VectorSetData(opts);
      src.add('café-🚀', [0.8, -0.4, 0.2, 0.6, -0.1, 0.5], {
        setAttr: JSON.stringify({ lang: 'es', score: 9.5 }),
      });
      src.add('plain', [-0.3, 0.9, 0.1, -0.7, 0.4, -0.2]);

      const bin = src.toBinary();
      const restored = VectorSetData.fromBinary(bin);

      assert.equal(restored.metric, src.metric);
      assert.equal(restored.quantization, src.quantization);
      assert.equal(restored.dim(), src.dim());
      assert.equal(restored.inputDim(), src.inputDim());
      assert.equal(restored.reduceDim, src.reduceDim);
      assert.equal(restored.card(), 2);
      assert.equal(restored.byteSize, src.byteSize);
      assert.deepEqual(restored.emb('café-🚀'), src.emb('café-🚀'));
      assert.equal(restored.getAttr('café-🚀'), src.getAttr('café-🚀'));
      assert.equal(restored.getAttr('plain'), null);
      assert.deepEqual(restored.info(), src.info());
    }

    const valid = new VectorSetData({ metric: 'COSINE', quantization: 'Q8' });
    valid.add('a', [1, 2, 3], { setAttr: '{"k":1}' });
    const raw = valid.toBinary();

    assert.throws(() => VectorSetData.fromBinary(Buffer.alloc(10)), /too short/);
    const badMagic = Buffer.from(raw);
    badMagic[0] = 0x58;
    assert.throws(() => VectorSetData.fromBinary(badMagic), /bad magic/);

    const badVer = Buffer.from(raw);
    badVer[4] = 9;
    assert.throws(() => VectorSetData.fromBinary(badVer), /Unsupported VectorSet binary version/);

    const badFlags = Buffer.from(raw);
    badFlags[5] = 1;
    assert.throws(() => VectorSetData.fromBinary(badFlags), /unsupported flags/);

    const badCount = Buffer.from(raw);
    badCount.writeUInt32LE(9999, 20);
    assert.throws(() => VectorSetData.fromBinary(badCount), /exceeds remaining buffer/);

    assert.throws(
      () => VectorSetData.fromBinary(Buffer.concat([raw, Buffer.from([0x00])])),
      /trailing bytes/
    );
    assert.throws(
      () => VectorSetData.fromBinary(raw.subarray(0, raw.length - 3)),
      /truncated/
    );
  });
});

describe('StorageEngine VectorSet Lifecycle Suite', () => {
  it('manages vadd/vsim/vcard/vrem/vdim/vemb/vgetattr/vsetattr/vinfo, OBJECT ENCODING, MEMORY USAGE, TTL, and keyspace events', async () => {
    const pubsub = new PubSubHub();
    const events: Array<{ ch: string; msg: string }> = [];
    const sink = {
      send(buf: Buffer) {
        const str = buf.toString('utf8');
        const lines = str.split('\r\n');
        if (lines[0] === '*3' && lines[2] === 'message') {
          events.push({ ch: lines[4]!, msg: lines[6]! });
        }
      },
    };
    pubsub.subscribe(sink, '__keyspace@0__:vec:items');
    const notifier = new KeyspaceNotifier(pubsub, 'KEAm');
    const engine = new StorageEngine({ activeExpireIntervalMs: 500, keyspaceNotifier: notifier });

    try {
      // Missing key semantics
      assert.equal(engine.vcard('vec:missing'), 0);
      assert.equal(engine.vemb('vec:missing', 'a'), null);
      assert.equal(engine.vgetattr('vec:missing', 'a'), null);
      assert.equal(engine.vinfo('vec:missing'), null);
      assert.deepEqual(engine.vsim('vec:missing', [1, 0]), []);
      assert.equal(engine.vrem('vec:missing', 'a'), false);
      assert.equal(engine.vsetattr('vec:missing', 'a', '{"k":1}'), false);
      assert.throws(() => engine.vdim('vec:missing'), /does not exist/);

      // Create & populate
      assert.equal(
        engine.vadd('vec:items', [1, 0, 0], 'item1', {
          metric: 'COSINE',
          quantization: 'NOQUANT',
          setAttr: '{"group":"alpha"}',
        }),
        true
      );
      assert.equal(engine.vadd('vec:items', [0, 1, 0], 'item2'), true);
      assert.equal(engine.type('vec:items'), 'vectorset');
      assert.equal(engine.objectEncoding('vec:items'), 'vectorset');
      assert.equal(engine.vcard('vec:items'), 2);
      assert.equal(engine.vdim('vec:items'), 3);

      const memBeforeAttr = engine.memoryUsage('vec:items')!;
      assert.ok(memBeforeAttr > 0);
      assert.equal(engine.stats().memoryEstimateBytes, memBeforeAttr);

      // Update attributes & inspect growth
      assert.equal(engine.vsetattr('vec:items', 'item2', '{"group":"beta","note":"extra-data"}'), true);
      const memAfterAttr = engine.memoryUsage('vec:items')!;
      assert.ok(memAfterAttr > memBeforeAttr);
      assert.equal(engine.stats().memoryEstimateBytes, memAfterAttr);
      assert.equal(engine.vgetattr('vec:items', 'item2'), '{"group":"beta","note":"extra-data"}');

      const info = engine.vinfo('vec:items')!;
      assert.equal(info.quantType, 'noquant');
      assert.equal(info.metric, 'cosine');
      assert.equal(info.vectorDim, 3);
      assert.equal(info.size, 2);
      assert.equal(info.attributesCount, 2);

      // VREM removes single element then deletes empty key
      assert.equal(engine.vrem('vec:items', 'item1'), true);
      assert.equal(engine.vcard('vec:items'), 1);
      assert.equal(engine.vrem('vec:items', 'item2'), true);
      assert.equal(engine.type('vec:items'), 'none');
      assert.equal(engine.stats().memoryEstimateBytes, 0);

      assert.deepEqual(
        events.map((e) => e.msg),
        ['vadd', 'vadd', 'vsetattr', 'vrem', 'vrem', 'del']
      );

      // WRONGTYPE checks
      engine.set('str:key', 'hello');
      assert.throws(() => engine.vadd('str:key', [1, 2], 'a'), WrongTypeError);
      assert.throws(() => engine.vsim('str:key', [1, 2]), WrongTypeError);
      assert.throws(() => engine.vcard('str:key'), WrongTypeError);
      assert.throws(() => engine.vrem('str:key', 'a'), WrongTypeError);
      assert.throws(() => engine.vdim('str:key'), WrongTypeError);
      assert.throws(() => engine.vemb('str:key', 'a'), WrongTypeError);
      assert.throws(() => engine.vgetattr('str:key', 'a'), WrongTypeError);
      assert.throws(() => engine.vsetattr('str:key', 'a', '{}'), WrongTypeError);
      assert.throws(() => engine.vinfo('str:key'), WrongTypeError);

      // TTL expiration reclaims memory
      engine.vadd('vec:ttl', [1, 2, 3], 't1');
      assert.equal(engine.pexpire('vec:ttl', 35), true);
      await new Promise((r) => setTimeout(r, 65));
      assert.equal(engine.type('vec:ttl'), 'none');
      assert.equal(engine.vcard('vec:ttl'), 0);

      engine.flushall();
      assert.equal(engine.stats().memoryEstimateBytes, 0);
    } finally {
      engine.close();
    }
  });

  it('rolls back vector, attributes, and memoryEstimateBytes atomically on OOMError', () => {
    const tiny = new StorageEngine({ maxmemory: 350, maxmemoryPolicy: 'noeviction' });
    try {
      const bigVec = new Array<number>(128).fill(1);
      assert.throws(() => tiny.vadd('oom:new', bigVec, 'big'), OOMError);
      assert.equal(tiny.type('oom:new'), 'none');
      assert.equal(tiny.stats().memoryEstimateBytes, 0);

      assert.equal(tiny.vadd('oom:fit', [1, 0], 'small', { setAttr: '{"ok":true}' }), true);
      const memBefore = tiny.stats().memoryEstimateBytes;
      assert.throws(
        () => tiny.vsetattr('oom:fit', 'small', JSON.stringify({ pad: 'x'.repeat(400) })),
        OOMError
      );
      assert.equal(tiny.stats().memoryEstimateBytes, memBefore);
      assert.equal(tiny.vgetattr('oom:fit', 'small'), '{"ok":true}');

      assert.throws(
        () => tiny.vadd('oom:fit', [0, 1], 'another', { setAttr: JSON.stringify({ pad: 'y'.repeat(400) }) }),
        OOMError
      );
      assert.equal(tiny.stats().memoryEstimateBytes, memBefore);
      assert.equal(tiny.vcard('oom:fit'), 1);
    } finally {
      tiny.close();
    }
  });
});

describe('VectorSet RDB, DUMP/RESTORE & AOF Persistence Suite', () => {
  const makeTmp = (prefix: string, ext: string) =>
    path.join(
      os.tmpdir(),
      `resp_kv_vec_${prefix}_${Date.now()}_${process.pid}_${Math.random().toString(36).slice(2, 8)}.${ext}`
    );
  const cleanup = (p: string) => {
    if (fs.existsSync(p)) {
      try {
        fs.unlinkSync(p);
      } catch {}
    }
  };

  it('persists and reloads vectorsets across RDB v11 snapshots with TTL and corruption checks', () => {
    const rdbFile = makeTmp('snapshot', 'rdb');
    const src = new StorageEngine();
    const dst = new StorageEngine();

    try {
      const futureExp = Date.now() + 180_000;
      src.vadd('rdb:cos', [1, 0, 0], 'doc1', {
        metric: 'COSINE',
        quantization: 'NOQUANT',
        setAttr: JSON.stringify({ topic: 'systems', rank: 1 }),
      });
      src.vadd('rdb:cos', [0.8, 0.6, 0], 'doc2', {
        setAttr: JSON.stringify({ topic: 'ai', rank: 2 }),
      });
      src.pexpireat('rdb:cos', futureExp);

      src.vadd('rdb:q8', [3, 4], 'pt1', { metric: 'L2', quantization: 'Q8' });
      src.vadd('rdb:bin', [1, -1, 1, -1], 'b1', { metric: 'DOT', quantization: 'BIN' });
      src.vadd('rdb:red', [1, 0, 1, 0, 1, 0], 'r1', { reduceDim: 3 });

      RDBEncoder.save(rdbFile, src);
      assert.equal(RDBDecoder.load(rdbFile, dst), true);

      assert.equal(dst.type('rdb:cos'), 'vectorset');
      assert.equal(dst.objectEncoding('rdb:cos'), 'vectorset');
      assert.equal(dst.pexpiretime('rdb:cos'), futureExp);
      assert.equal(dst.vcard('rdb:cos'), 2);
      assert.equal(dst.vdim('rdb:cos'), 3);
      assert.equal(dst.vgetattr('rdb:cos', 'doc1'), '{"topic":"systems","rank":1}');
      assert.deepEqual(
        dst.vsim('rdb:cos', [1, 0, 0], { filter: '.topic == "ai"' }).map((m) => m.element),
        ['doc2']
      );

      assert.equal(dst.vinfo('rdb:q8')!.quantType, 'q8');
      assert.equal(dst.vinfo('rdb:q8')!.metric, 'l2');
      assert.equal(dst.vinfo('rdb:bin')!.quantType, 'bin');
      assert.equal(dst.vinfo('rdb:bin')!.metric, 'dot');
      assert.equal(dst.vinfo('rdb:red')!.reduceDim, 3);
      assert.equal(dst.vinfo('rdb:red')!.inputDim, 6);
      assert.equal(dst.vsim('rdb:red', [1, 0, 1, 0, 1, 0])[0]!.element, 'r1');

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

  it('supports DUMP and RESTORE with REPLACE, ABSTTL, BUSYKEY, and checksum rejection', () => {
    const engine = new StorageEngine();
    try {
      engine.vadd('dump:vec', [0.5, 0.5, 0.707], 'alpha', {
        metric: 'COSINE',
        quantization: 'Q8',
        setAttr: '{"tag":"v1"}',
      });
      const payload = engine.dump('dump:vec');
      assert.ok(payload && payload.length > 11);

      engine.restore('dump:clone', 30_000, payload);
      assert.equal(engine.type('dump:clone'), 'vectorset');
      assert.equal(engine.objectEncoding('dump:clone'), 'vectorset');
      assert.equal(engine.vgetattr('dump:clone', 'alpha'), '{"tag":"v1"}');
      assert.ok(engine.pttl('dump:clone') > 1000 && engine.pttl('dump:clone') <= 30_000);

      assert.throws(() => engine.restore('dump:clone', 0, payload), /BUSYKEY/);

      engine.vadd('dump:v2', [1, 0], 'beta', { metric: 'L2' });
      const v2Payload = engine.dump('dump:v2')!;
      const absFuture = Date.now() + 90_000;
      engine.restore('dump:clone', absFuture, v2Payload, { replace: true, absttl: true });
      assert.equal(engine.pexpiretime('dump:clone'), absFuture);
      assert.equal(engine.vdim('dump:clone'), 2);
      assert.equal(engine.vinfo('dump:clone')!.metric, 'l2');

      const badPayload = Buffer.from(payload);
      badPayload[4]! ^= 0x55;
      assert.throws(
        () => engine.restore('dump:clone', 0, badPayload, { replace: true }),
        CorruptRDBError
      );
    } finally {
      engine.close();
    }
  });

  it('recovers VADD/VREM/VSETATTR commands via AOF replay and compacts cleanly via BGREWRITEAOF', async () => {
    const aofPath = makeTmp('appendonly', 'aof');
    const e1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });

    try {
      e1.vadd('aof:cos', [1, 0, 0], 'keep1', { metric: 'COSINE', quantization: 'NOQUANT' });
      for (let i = 0; i < 15; i++) {
        e1.vadd('aof:cos', [0.5, i * 0.01, 0], 'keep1');
        e1.vsetattr('aof:cos', 'keep1', JSON.stringify({ step: i }));
      }
      e1.vadd('aof:cos', [0, 1, 0], 'drop1', { setAttr: '{"tmp":true}' });
      e1.vrem('aof:cos', 'drop1');

      e1.vadd('aof:q8', [2, -4, 6], 'qitem', { metric: 'L2', quantization: 'Q8' });
      e1.vadd('aof:bin', [1, -1, 1, 1], 'bitem', { metric: 'DOT', quantization: 'BIN' });
      e1.vadd('aof:red', [1, 0, 1, 0, 0, 1], 'ritem', { reduceDim: 2 });
      e1.executeRecoveredCommand([
        Buffer.from('VADD'),
        Buffer.from('aof:fp32'),
        Buffer.from('FP32'),
        encodeVectorFP32Blob([0.25, -0.5, 0.75]),
        Buffer.from('f1'),
        Buffer.from('SETATTR'),
        Buffer.from('{"src":"fp32"}'),
      ]);

      e1.vadd('aof:gone', [1, 2], 'only');
      e1.vrem('aof:gone', 'only');
    } finally {
      e1.close();
    }

    const eReplay = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    let bloatedSize = 0;
    let compactedSize = 0;

    try {
      assert.equal(eReplay.type('aof:gone'), 'none');
      assert.equal(eReplay.vcard('aof:cos'), 1);
      assert.equal(eReplay.vgetattr('aof:cos', 'keep1'), '{"step":14}');
      assert.equal(eReplay.vinfo('aof:q8')!.quantType, 'q8');
      assert.equal(eReplay.vinfo('aof:bin')!.quantType, 'bin');
      assert.equal(eReplay.vinfo('aof:red')!.reduceDim, 2);

      bloatedSize = fs.statSync(aofPath).size;
      await eReplay.getAOF()!.rewrite(eReplay);
      compactedSize = fs.statSync(aofPath).size;
      assert.ok(compactedSize < bloatedSize, `Expected ${compactedSize} < ${bloatedSize}`);
    } finally {
      eReplay.close();
    }

    const eCompacted = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'no',
    });

    try {
      assert.equal(eCompacted.type('aof:cos'), 'vectorset');
      assert.equal(eCompacted.vcard('aof:cos'), 1);
      assert.equal(eCompacted.vgetattr('aof:cos', 'keep1'), '{"step":14}');
      assert.ok(Math.abs(eCompacted.vemb('aof:cos', 'keep1')![1]! - 0.14) < 1e-6);
      assert.equal(eCompacted.vinfo('aof:q8')!.quantType, 'q8');
      assert.equal(eCompacted.vinfo('aof:bin')!.quantType, 'bin');
      assert.deepEqual(eCompacted.vemb('aof:bin', 'bitem'), [1, -1, 1, 1]);
      assert.equal(eCompacted.vinfo('aof:red')!.reduceDim, 2);
      assert.equal(eCompacted.vinfo('aof:red')!.inputDim, 6);
      assert.equal(eCompacted.vgetattr('aof:fp32', 'f1'), '{"src":"fp32"}');
      assert.ok(Math.abs(eCompacted.vemb('aof:fp32', 'f1')![0]! - 0.25) < 1e-6);
    } finally {
      eCompacted.close();
      cleanup(aofPath);
    }
  });
});

describe('Server TCP VectorSet Integration Suite', () => {
  it('executes full suite of V* commands, introspection, DUMP/RESTORE, and OCC transactions over live TCP socket', async () => {
    const port = 16490;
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
      // 1. VADD (VALUES, FP32, CAS, EF, M, SETATTR, METRIC, NOQUANT/Q8/BIN, REDUCE)
      assert.equal(
        (
          await c1.send([
            'VADD',
            'vec:catalog',
            'VALUES',
            '3',
            '1',
            '0',
            '0',
            'item:1',
            'CAS',
            'NOQUANT',
            'EF',
            '64',
            'M',
            '16',
            'METRIC',
            'COSINE',
            'SETATTR',
            '{"category":"books","price":15,"tags":["sys"]}',
          ])
        ).value,
        1
      );
      assert.equal(
        (
          await c1.send([
            'VADD',
            'vec:catalog',
            'FP32',
            encodeVectorFP32Blob([0.9, 0.4, 0]),
            'item:2',
            'SETATTR',
            '{"category":"books","price":40,"tags":["ml"]}',
          ])
        ).value,
        1
      );
      assert.equal(
        (
          await c1.send([
            'VADD',
            'vec:catalog',
            'VALUES',
            '3',
            '0',
            '1',
            '0',
            'item:3',
            'SETATTR',
            '{"category":"games","price":20}',
          ])
        ).value,
        1
      );
      // Updating existing element returns 0
      assert.equal(
        (await c1.send(['VADD', 'vec:catalog', 'VALUES', '3', '1', '0', '0', 'item:1'])).value,
        0
      );

      // 2. VCARD, VDIM, VEMB (default + RAW), VGETATTR, VSETATTR
      assert.equal((await c1.send(['VCARD', 'vec:catalog'])).value, 3);
      assert.equal((await c1.send(['VDIM', 'vec:catalog'])).value, 3);

      const emb = await c1.send(['VEMB', 'vec:catalog', 'item:1']);
      assert.equal(emb.type, 'array');
      assert.deepEqual(
        emb.value.map((x: any) => x.value.toString('utf8')),
        ['1', '0', '0']
      );

      const embRaw = await c1.send(['VEMB', 'vec:catalog', 'item:1', 'RAW']);
      assert.equal(embRaw.type, 'array');
      assert.equal(embRaw.value[0].value.toString('utf8'), 'noquant');
      assert.equal(embRaw.value[1].value.length, 12);
      assert.equal(embRaw.value[2].value.toString('utf8'), '1');

      assert.equal((await c1.send(['VEMB', 'vec:catalog', 'missing'])).type, 'null');
      assert.equal(
        (await c1.send(['VGETATTR', 'vec:catalog', 'item:1'])).value.toString('utf8'),
        '{"category":"books","price":15,"tags":["sys"]}'
      );
      assert.equal(
        (await c1.send(['VSETATTR', 'vec:catalog', 'item:3', '{"category":"games","price":12}'])).value,
        1
      );
      assert.equal((await c1.send(['VSETATTR', 'vec:catalog', 'missing', '{}'])).value, 0);

      // 3. VSIM (VALUES, FP32, ELE, WITHSCORES, WITHATTRIBS, COUNT, EPSILON, FILTER, TRUTH, NOTHREAD)
      const simBasic = await c1.send(['VSIM', 'vec:catalog', 'VALUES', '3', '1', '0', '0', 'COUNT', '2']);
      assert.deepEqual(
        simBasic.value.map((x: any) => x.value.toString('utf8')),
        ['item:1', 'item:2']
      );

      const simFiltered = await c1.send([
        'VSIM',
        'vec:catalog',
        'FP32',
        encodeVectorFP32Blob([0.95, 0.3, 0]),
        'WITHSCORES',
        'WITHATTRIBS',
        'FILTER',
        '.category == "books" and .price < 25',
        'FILTER-EF',
        '10',
        'TRUTH',
        'NOTHREAD',
      ]);
      assert.equal(simFiltered.value.length, 3);
      assert.equal(simFiltered.value[0].value.toString('utf8'), 'item:1');
      assert.ok(Number(simFiltered.value[1].value.toString('utf8')) > 0.9);
      assert.equal(
        simFiltered.value[2].value.toString('utf8'),
        '{"category":"books","price":15,"tags":["sys"]}'
      );

      const simEle = await c1.send([
        'VSIM',
        'vec:catalog',
        'ELE',
        'item:3',
        'WITHSCORES',
        'EPSILON',
        '0.01',
      ]);
      assert.deepEqual(
        simEle.value.map((x: any) => x.value.toString('utf8')),
        ['item:3', '1']
      );

      // 4. VINFO & Redis Introspection (TYPE, OBJECT ENCODING, MEMORY USAGE) & DUMP/RESTORE
      const vinfo = await c1.send(['VINFO', 'vec:catalog']);
      assert.equal(vinfo.type, 'array');
      const infoMap: Record<string, string | number> = {};
      for (let i = 0; i < vinfo.value.length; i += 2) {
        const k = vinfo.value[i].value.toString('utf8');
        const vNode = vinfo.value[i + 1];
        infoMap[k] = vNode.type === 'integer' ? vNode.value : vNode.value.toString('utf8');
      }
      assert.equal(infoMap['quant-type'], 'noquant');
      assert.equal(infoMap['vector-dim'], 3);
      assert.equal(infoMap['size'], 3);
      assert.equal(infoMap['metric'], 'cosine');
      assert.equal(infoMap['attributes-count'], 3);
      assert.ok((infoMap['memory-usage'] as number) > 0);
      assert.equal((await c1.send(['VINFO', 'vec:missing'])).type, 'null');

      assert.equal((await c1.send(['TYPE', 'vec:catalog'])).value, 'vectorset');
      assert.equal(
        (await c1.send(['OBJECT', 'ENCODING', 'vec:catalog'])).value.toString('utf8'),
        'vectorset'
      );
      const rMem = await c1.send(['MEMORY', 'USAGE', 'vec:catalog']);
      assert.equal(rMem.type, 'integer');
      assert.ok(rMem.value > 0);

      const rDump = await c1.send(['DUMP', 'vec:catalog']);
      assert.equal(rDump.type, 'bulk_string');
      assert.equal((await c1.send(['RESTORE', 'vec:catalog:copy', '0', rDump.value])).value, 'OK');
      assert.equal((await c1.send(['VCARD', 'vec:catalog:copy'])).value, 3);

      // 5. Q8 / BIN / REDUCE via TCP
      assert.equal(
        (await c1.send(['VADD', 'vec:q8', 'VALUES', '3', '1', '2', '3', 'q1', 'Q8', 'METRIC', 'L2'])).value,
        1
      );
      const q8Raw = await c1.send(['VEMB', 'vec:q8', 'q1', 'RAW']);
      assert.equal(q8Raw.value.length, 4);
      assert.equal(q8Raw.value[0].value.toString('utf8'), 'q8');
      assert.equal(q8Raw.value[1].value.length, 3);
      assert.equal(
        (await c1.send(['VADD', 'vec:bin', 'VALUES', '4', '1', '-1', '1', '-1', 'b1', 'BIN', 'METRIC', 'DOT'])).value,
        1
      );
      const binRaw = await c1.send(['VEMB', 'vec:bin', 'b1', 'RAW']);
      assert.equal(binRaw.value[0].value.toString('utf8'), 'bin');
      assert.equal(binRaw.value[1].value.length, 1);
      assert.equal(
        (await c1.send(['VADD', 'vec:red', 'REDUCE', '2', 'VALUES', '4', '1', '0', '1', '0', 'r1'])).value,
        1
      );
      assert.equal((await c1.send(['VDIM', 'vec:red'])).value, 2);

      // 6. WATCH + MULTI/EXEC OCC abort on concurrent VADD / VSETATTR / VREM
      assert.equal((await c1.send(['WATCH', 'vec:catalog'])).value, 'OK');
      assert.equal((await c1.send(['MULTI'])).value, 'OK');
      assert.equal((await c1.send(['VREM', 'vec:catalog', 'item:2'])).value, 'QUEUED');

      await c2.send(['VSETATTR', 'vec:catalog', 'item:2', '{"category":"books","price":99}']);
      const aborted = await c1.send(['EXEC']);
      assert.equal(aborted.type, 'null');
      assert.equal((await c1.send(['VCARD', 'vec:catalog'])).value, 3);

      // 7. VREM emptying & WRONGTYPE / error handling
      assert.equal((await c1.send(['VREM', 'vec:q8', 'q1'])).value, 1);
      assert.equal((await c1.send(['VREM', 'vec:q8', 'q1'])).value, 0);
      assert.equal((await c1.send(['TYPE', 'vec:q8'])).value, 'none');

      await c1.send(['SET', 'plain:str', 'abc']);
      const wrongRes = await c1.send(['VCARD', 'plain:str']);
      assert.equal(wrongRes.type, 'error');
      assert.match(wrongRes.value, /^WRONGTYPE/);

      const badFilter = await c1.send(['VSIM', 'vec:catalog', 'VALUES', '3', '1', '0', '0', 'FILTER', '(']);
      assert.equal(badFilter.type, 'error');
    } finally {
      c1.socket.destroy();
      c2.socket.destroy();
      await server.stop();
    }
  });
});
