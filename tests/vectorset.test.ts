import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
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
