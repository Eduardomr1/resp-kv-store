import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { Buffer } from 'node:buffer';
import { JsonDocument, normalizeJsonPath, parseJsonPath } from '../src/storage/json.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';

describe('JsonDocument Unit Suite', () => {
  it('normalizes root and dot/bracket JSONPaths, resolves negative indices, slices, unions, and recursive descent', () => {
    assert.equal(normalizeJsonPath(undefined), '$');
    assert.equal(normalizeJsonPath(''), '$');
    assert.equal(normalizeJsonPath('.'), '$');
    assert.equal(normalizeJsonPath('.user.tags[0]'), '$.user.tags[0]');
    assert.equal(normalizeJsonPath('items[-1]'), '$.items[-1]');
    assert.equal(normalizeJsonPath('[0].price'), '$[0].price');

    assert.throws(() => parseJsonPath('$.user.'), /invalid JSONPath/);
    assert.throws(() => parseJsonPath('$.items['), /invalid JSONPath/);
    assert.throws(() => parseJsonPath('$.items[]'), /invalid JSONPath/);
    assert.throws(() => parseJsonPath('$.items[::0]'), /invalid JSONPath/);
    assert.throws(() => parseJsonPath('$...price'), /invalid JSONPath/);
    assert.throws(() => JsonDocument.fromJSON('{bad json'), /invalid JSON/);

    const doc = JsonDocument.fromJSON(
      JSON.stringify({
        user: {
          name: 'Ada',
          tags: ['systems', 'ts', 'resp'],
          'dot.key': 'quoted-ok',
        },
        items: [
          { sku: 'A1', price: 10 },
          { sku: 'B2', price: 25.5 },
          { sku: 'C3', price: 40 },
        ],
        shipping: { price: 5 },
      })
    );

    assert.deepEqual(doc.get('$'), [doc.getRoot()]);
    assert.deepEqual(doc.get('.'), [doc.getRoot()]);
    assert.deepEqual(doc.get('$.user.tags[0]'), ['systems']);
    assert.deepEqual(doc.get("$.user['dot.key']"), ['quoted-ok']);
    assert.deepEqual(doc.get('$.items[-1]'), [{ sku: 'C3', price: 40 }]);
    assert.deepEqual(doc.get('$.items[0:2].sku'), ['A1', 'B2']);
    assert.deepEqual(doc.get('$.items[0,2].price'), [10, 40]);
    assert.deepEqual(doc.get('$..price'), [10, 25.5, 40, 5]);
    assert.deepEqual(doc.get('$.missing.path'), []);

    // Prototype pollution safety
    const protoDoc = JsonDocument.fromJSON('{"__proto__":{"polluted":true},"safe":1}');
    assert.equal(({} as any).polluted, undefined);
    assert.deepEqual(protoDoc.get('$.safe'), [1]);
    assert.deepEqual(protoDoc.get("$['__proto__'].polluted"), [true]);
  });

  it('performs set (NX/XX), del, clear, type, and pretty formatting safely', () => {
    const doc = new JsonDocument({
      flag: true,
      count: 42,
      ratio: 3.5,
      name: 'KV',
      empty: null,
      list: [10, 20, 30, 40],
      meta: { a: 1, b: 2 },
    });

    assert.deepEqual(doc.type('$'), ['object']);
    assert.deepEqual(doc.type('$.count'), ['integer']);
    assert.deepEqual(doc.type('$.ratio'), ['number']);
    assert.deepEqual(doc.type('$.flag'), ['boolean']);
    assert.deepEqual(doc.type('$.name'), ['string']);
    assert.deepEqual(doc.type('$.empty'), ['null']);
    assert.deepEqual(doc.type('$.list'), ['array']);

    // NX / XX semantics
    assert.equal(doc.set('$.count', 99, { nx: true }), false);
    assert.equal(doc.set('$.created', 'yes', { xx: true }), false);
    assert.equal(doc.set('$.created', 'yes', { nx: true }), true);
    assert.equal(doc.set('$.count', 99, { xx: true }), true);
    assert.deepEqual(doc.get('$.created'), ['yes']);
    assert.deepEqual(doc.get('$.count'), [99]);

    // Array negative index update & multi-index delete (descending order avoids index shift bugs)
    assert.equal(doc.set('$.list[-1]', 400), true);
    assert.deepEqual(doc.get('$.list'), [[10, 20, 30, 400]]);
    assert.equal(doc.del('$.list[0,2]'), 2);
    assert.deepEqual(doc.get('$.list'), [[20, 400]]);

    // Clear resets containers and non-zero numbers idempotently
    assert.equal(doc.clear('$.list'), 1);
    assert.equal(doc.clear('$.list'), 0);
    assert.equal(doc.clear('$.meta'), 1);
    assert.equal(doc.clear('$.count'), 1);
    assert.equal(doc.clear('$.count'), 0);
    assert.deepEqual(doc.get('$.list'), [[]]);
    assert.deepEqual(doc.get('$.meta'), [{}]);
    assert.deepEqual(doc.get('$.count'), [0]);

    // Multi-path and formatted output
    const multi = JSON.parse(doc.formatGetMulti(['$.name', '$.count']));
    assert.deepEqual(multi, { '$.name': ['KV'], '$.count': [0] });
    const pretty = doc.formatGetSingle('$.name', { indent: '  ', newline: '\n', space: ' ' });
    assert.equal(pretty, '[\n  "KV"\n]');
  });

  it('supports numeric arithmetic, boolean toggle, string ops, array ops, object ops, and atomic overflow checks', () => {
    const doc = new JsonDocument({
      prices: [10, 20, 'free'],
      nested: { price: 5 },
      active: true,
      note: 'redis',
      tags: ['a', { k: 1 }, null],
      profile: { role: 'admin', level: 3 },
    });

    // Numeric incr/mult across mixed targets & atomic overflow rejection
    assert.deepEqual(doc.numIncrBy('$.prices[*]', 2.5), [12.5, 22.5, null]);
    assert.deepEqual(doc.numMultBy('$.nested.price', 3), [15]);
    assert.throws(() => doc.numMultBy('$..*', Number.MAX_VALUE), /finite number/);
    assert.deepEqual(doc.get('$.nested.price'), [15]); // rolled back / untouched on overflow

    // Toggle
    assert.deepEqual(doc.toggle('$.active'), [false]);
    assert.deepEqual(doc.toggle('$.note'), [null]);

    // String append / len
    assert.deepEqual(doc.strAppend('$.note', '-json'), [10]);
    assert.deepEqual(doc.strLen('$.note'), [10]);
    assert.deepEqual(doc.strLen('$.active'), [null]);

    // Array ops: append, index, insert, len, pop (including popping JSON null!), trim
    assert.deepEqual(doc.arrAppend('$.tags', 'b', 'c'), [5]);
    assert.deepEqual(doc.arrIndex('$.tags', { k: 1 }), [1]);
    assert.deepEqual(doc.arrIndex('$.tags', 'b', 0, 3), [-1]); // stop=3 is exclusive
    assert.deepEqual(doc.arrIndex('$.tags', 'b', 0, 0), [3]);
    assert.deepEqual(doc.arrInsert('$.tags', 1, 'inserted'), [6]);
    assert.deepEqual(doc.arrLen('$.tags'), [6]);
    assert.throws(() => doc.arrInsert('$.tags', 99, 'bad'), /index out of range/);

    // Popping JSON null returns null (not undefined), popping empty array returns undefined
    assert.deepEqual(doc.arrPop('$.tags', 3), [null]);
    assert.deepEqual(doc.arrPop('$.tags', -1), ['c']);
    assert.deepEqual(doc.arrTrim('$.tags', 0, 1), [2]);
    assert.deepEqual(doc.get('$.tags'), [['a', 'inserted']]);

    const emptyArrDoc = new JsonDocument({ arr: [] });
    assert.deepEqual(emptyArrDoc.arrPop('$.arr'), [undefined]);

    // Object keys / len
    assert.deepEqual(doc.objKeys('$.profile'), [['role', 'level']]);
    assert.deepEqual(doc.objLen('$.profile'), [2]);
    assert.deepEqual(doc.objKeys('$.tags'), [null]);
  });

  it('roundtrips compact binary UTF-8 serialization and rejects corrupt payloads', () => {
    const original = new JsonDocument({
      unicode: 'café-🚀-αβγ',
      nested: [{ ok: true, n: -42.5, nil: null }],
    });
    const encoded = original.toBinary();
    const decoded = JsonDocument.fromBinary(encoded);
    assert.deepEqual(decoded.getRoot(), original.getRoot());
    assert.equal(decoded.byteSize, original.byteSize);

    assert.throws(() => JsonDocument.fromBinary(Buffer.alloc(4)), /too short/);
    const badMagic = Buffer.from(encoded);
    badMagic[0] = 0x58;
    assert.throws(() => JsonDocument.fromBinary(badMagic), /bad magic/);

    const badVersion = Buffer.from(encoded);
    badVersion[4] = 9;
    assert.throws(() => JsonDocument.fromBinary(badVersion), /Unsupported JsonDocument/);

    const badFlags = Buffer.from(encoded);
    badFlags[5] = 1;
    assert.throws(() => JsonDocument.fromBinary(badFlags), /unsupported flags/);

    assert.throws(
      () => JsonDocument.fromBinary(Buffer.concat([encoded, Buffer.from([0x00])])),
      /length mismatch/
    );
    assert.throws(
      () => JsonDocument.fromBinary(encoded.subarray(0, encoded.length - 2)),
      /length mismatch/
    );
  });
});

describe('StorageEngine RedisJSON Lifecycle Suite', () => {
  it('manages JSON lifecycle, OBJECT ENCODING, MEMORY USAGE, TTL, and WRONGTYPE semantics', async () => {
    const engine = new StorageEngine({ activeExpireIntervalMs: 500 });
    try {
      // Non-root create fails on missing key
      assert.throws(() => engine.jsonSet('user:1', '$.name', '"Ada"'), /created at the root/);
      assert.equal(engine.jsonSet('user:1', '$', '{"name":"Ada"}', { xx: true }), false);

      assert.equal(
        engine.jsonSet(
          'user:1',
          '$',
          '{"name":"Ada","active":true,"score":10,"tags":["sys"],"items":[{"price":12},{"price":8}]}'
        ),
        true
      );
      assert.equal(engine.type('user:1'), 'ReJSON-RL');
      assert.equal(engine.objectEncoding('user:1'), 'rejson-rl');

      const initialMem = engine.memoryUsage('user:1')!;
      assert.ok(initialMem > 0);
      assert.equal(engine.stats().memoryEstimateBytes, initialMem);

      // Mutations grow & shrink memoryEstimateBytes accurately
      assert.deepEqual(engine.jsonArrAppend('user:1', '$.tags', '"net"', '"storage"'), [3]);
      assert.deepEqual(engine.jsonStrAppend('user:1', '$.name', ' Lovelace'), [12]);
      assert.deepEqual(engine.jsonNumIncrBy('user:1', '$..price', 2.5), [14.5, 10.5]);
      assert.deepEqual(engine.jsonNumMultBy('user:1', '$.score', 3), [30]);
      assert.deepEqual(engine.jsonToggle('user:1', '$.active'), [false]);
      assert.deepEqual(engine.jsonArrIndex('user:1', '$.tags', '"net"'), [1]);
      assert.deepEqual(engine.jsonArrInsert('user:1', '$.tags', 1, '"kv"'), [4]);
      assert.deepEqual(engine.jsonArrLen('user:1', '$.tags'), [4]);
      assert.deepEqual(engine.jsonObjKeys('user:1', '$'), [
        ['name', 'active', 'score', 'tags', 'items'],
      ]);
      assert.deepEqual(engine.jsonObjLen('user:1', '$'), [5]);

      const grownMem = engine.memoryUsage('user:1')!;
      assert.ok(grownMem > initialMem);
      assert.equal(engine.stats().memoryEstimateBytes, grownMem);

      assert.deepEqual(engine.jsonArrPop('user:1', '$.tags', -1), ['storage']);
      assert.deepEqual(engine.jsonArrTrim('user:1', '$.tags', 0, 1), [2]);
      assert.equal(engine.jsonClear('user:1', '$.items'), 1);
      assert.equal(engine.jsonDel('user:1', '$.tags'), 1);

      const shrunkMem = engine.memoryUsage('user:1')!;
      assert.ok(shrunkMem < grownMem);
      assert.equal(engine.stats().memoryEstimateBytes, shrunkMem);

      // MGET across existing and missing keys
      assert.deepEqual(engine.jsonMGet(['user:1', 'missing:key'], '$.name'), [
        '["Ada Lovelace"]',
        null,
      ]);

      // WRONGTYPE checks
      engine.set('plain:str', 'hello');
      assert.throws(() => engine.jsonGet('plain:str'), WrongTypeError);
      assert.throws(() => engine.jsonSet('plain:str', '$', '1'), WrongTypeError);
      assert.throws(() => engine.jsonMGet(['user:1', 'plain:str'], '$'), WrongTypeError);
      assert.throws(() => engine.jsonDel('plain:str'), WrongTypeError);
      assert.throws(() => engine.jsonNumIncrBy('plain:str', '$', 1), WrongTypeError);

      // TTL expiration reclaims memory
      assert.equal(engine.pexpire('user:1', 35), true);
      await new Promise((r) => setTimeout(r, 65));
      assert.equal(engine.jsonGet('user:1'), null);
      assert.equal(engine.type('user:1'), 'none');
      assert.equal(engine.jsonDel('user:1'), 0);

      engine.flushall();
      assert.equal(engine.stats().memoryEstimateBytes, 0);
    } finally {
      engine.close();
    }
  });

  it('rolls back memory and document state atomically when hitting maxmemory OOMError', () => {
    const tiny = new StorageEngine({ maxmemory: 350, maxmemoryPolicy: 'noeviction' });
    try {
      assert.throws(
        () => tiny.jsonSet('oom:new', '$', JSON.stringify({ huge: 'x'.repeat(500) })),
        OOMError
      );
      assert.equal(tiny.type('oom:new'), 'none');
      assert.equal(tiny.stats().memoryEstimateBytes, 0);

      assert.equal(tiny.jsonSet('oom:fit', '$', '{"text":"hi"}'), true);
      const memBefore = tiny.stats().memoryEstimateBytes;
      assert.throws(
        () => tiny.jsonStrAppend('oom:fit', '$.text', 'z'.repeat(400)),
        OOMError
      );
      assert.equal(tiny.stats().memoryEstimateBytes, memBefore);
      assert.equal(tiny.jsonGet('oom:fit', ['$.text']), '["hi"]');
    } finally {
      tiny.close();
    }
  });
});
