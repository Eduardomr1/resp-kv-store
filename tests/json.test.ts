import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { Buffer } from 'node:buffer';
import { JsonDocument, normalizeJsonPath, parseJsonPath } from '../src/storage/json.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { RDBEncoder, RDBDecoder } from '../src/storage/rdb.ts';
import { CorruptRDBError } from '../src/storage/rdb_types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';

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

describe('RedisJSON RDB, DUMP/RESTORE & AOF Persistence Suite', () => {
  const makeTmp = (prefix: string, ext: string) =>
    path.join(
      os.tmpdir(),
      `resp_kv_json_${prefix}_${Date.now()}_${process.pid}_${Math.random().toString(36).slice(2, 8)}.${ext}`
    );
  const cleanup = (p: string) => {
    if (fs.existsSync(p)) {
      try {
        fs.unlinkSync(p);
      } catch {}
    }
  };

  it('persists and reloads ReJSON-RL documents across RDB v11 snapshots with TTL and corruption checks', () => {
    const rdbFile = makeTmp('snapshot', 'rdb');
    const src = new StorageEngine();
    const dst = new StorageEngine();

    try {
      const futureExp = Date.now() + 240_000;
      src.jsonSet(
        'rdb:doc:1',
        '$',
        JSON.stringify({
          user: { name: 'Grace', tags: ['compiler', 'cobol'] },
          items: [{ price: 15 }, { price: 30 }],
          verified: true,
        })
      );
      src.pexpireat('rdb:doc:1', futureExp);

      RDBEncoder.save(rdbFile, src);
      assert.equal(RDBDecoder.load(rdbFile, dst), true);

      assert.equal(dst.type('rdb:doc:1'), 'ReJSON-RL');
      assert.equal(dst.objectEncoding('rdb:doc:1'), 'rejson-rl');
      assert.equal(dst.pexpiretime('rdb:doc:1'), futureExp);
      assert.equal(dst.jsonGet('rdb:doc:1'), src.jsonGet('rdb:doc:1'));
      assert.equal(dst.jsonGet('rdb:doc:1', ['$..price']), '[15,30]');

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
      engine.jsonSet('dump:doc', '$', '{"a":1,"nested":{"ok":true,"arr":[10,20]}}');
      const payload = engine.dump('dump:doc');
      assert.ok(payload && payload.length > 11);

      engine.restore('dump:clone', 30_000, payload);
      assert.equal(engine.type('dump:clone'), 'ReJSON-RL');
      assert.equal(engine.objectEncoding('dump:clone'), 'rejson-rl');
      assert.equal(engine.jsonGet('dump:clone', ['$.nested.arr[-1]']), '[20]');
      assert.ok(engine.pttl('dump:clone') > 1000 && engine.pttl('dump:clone') <= 30_000);

      assert.throws(() => engine.restore('dump:clone', 0, payload), /BUSYKEY/);

      engine.jsonSet('dump:v2', '$', '{"version":2}');
      const v2Payload = engine.dump('dump:v2')!;
      const absFuture = Date.now() + 90_000;
      engine.restore('dump:clone', absFuture, v2Payload, { replace: true, absttl: true });
      assert.equal(engine.pexpiretime('dump:clone'), absFuture);
      assert.equal(engine.jsonGet('dump:clone'), '{"version":2}');

      const badPayload = Buffer.from(payload);
      badPayload[4]! ^= 0x55;
      assert.throws(() => engine.restore('dump:clone', 0, badPayload, { replace: true }), CorruptRDBError);
    } finally {
      engine.close();
    }
  });

  it('recovers JSON.* commands via AOF replay and compacts cleanly via BGREWRITEAOF', async () => {
    const aofPath = makeTmp('appendonly', 'aof');
    const e1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });

    try {
      e1.jsonSet(
        'aof:doc',
        '$',
        '{"title":"Log","count":0,"active":false,"tags":[],"items":[1,2,3,4,5]}'
      );
      for (let i = 0; i < 20; i++) {
        e1.jsonNumIncrBy('aof:doc', '$.count', 2);
        e1.jsonArrAppend('aof:doc', '$.tags', `"t${i}"`);
      }
      e1.jsonStrAppend('aof:doc', '$.title', 's');
      e1.jsonToggle('aof:doc', '$.active');
      e1.jsonArrPop('aof:doc', '$.tags', 0);
      e1.jsonArrTrim('aof:doc', '$.items', 1, 3);
      e1.jsonSet('aof:temp', '$', '{"drop":true}');
      e1.jsonDel('aof:temp', '$');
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
      assert.equal(eReplay.type('aof:temp'), 'none');
      assert.equal(eReplay.jsonGet('aof:doc', ['$.count']), '[40]');
      assert.equal(eReplay.jsonGet('aof:doc', ['$.title']), '["Logs"]');
      assert.equal(eReplay.jsonGet('aof:doc', ['$.active']), '[true]');
      assert.deepEqual(eReplay.jsonArrLen('aof:doc', '$.tags'), [19]);
      assert.equal(eReplay.jsonGet('aof:doc', ['$.items']), '[[2,3,4]]');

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
      assert.equal(eCompacted.type('aof:doc'), 'ReJSON-RL');
      assert.equal(eCompacted.jsonGet('aof:doc', ['$.count']), '[40]');
      assert.equal(eCompacted.jsonGet('aof:doc', ['$.title']), '["Logs"]');
      assert.equal(eCompacted.jsonGet('aof:doc', ['$.active']), '[true]');
      assert.deepEqual(eCompacted.jsonArrLen('aof:doc', '$.tags'), [19]);
      assert.equal(eCompacted.jsonGet('aof:doc', ['$.items']), '[[2,3,4]]');
    } finally {
      eCompacted.close();
      cleanup(aofPath);
    }
  });
});

describe('Server TCP RedisJSON Integration Suite', () => {
  it('executes full suite of JSON.* commands, introspection, DUMP/RESTORE, and OCC transactions over live TCP socket', async () => {
    const port = 16470;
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
      // 1. JSON.SET (root, NX/XX, nested, errors)
      const docPayload = JSON.stringify({
        user: { name: 'Ada', tags: ['dev', 'ops'], active: true },
        items: [{ sku: 'A', price: 10 }, { sku: 'B', price: 25 }],
        counter: 1,
      });
      assert.equal((await c1.send(['JSON.SET', 'doc:1', '$', docPayload])).value, 'OK');
      assert.equal((await c1.send(['JSON.SET', 'doc:1', '$', '{}', 'NX'])).type, 'null');
      assert.equal((await c1.send(['JSON.SET', 'doc:1', '$.extra', '"ok"', 'NX'])).value, 'OK');
      assert.equal((await c1.send(['JSON.SET', 'doc:1', '$.absent', '"no"', 'XX'])).type, 'null');

      const badRoot = await c1.send(['JSON.SET', 'doc:missing', '$.a', '1']);
      assert.equal(badRoot.type, 'error');
      assert.match(badRoot.value, /root/);

      // 2. JSON.GET (no path, $, JSONPath, multi-path, INDENT/NEWLINE/SPACE) & JSON.MGET
      const rRootGet = await c1.send(['JSON.GET', 'doc:1']);
      assert.equal(JSON.parse(rRootGet.value.toString('utf8')).user.name, 'Ada');

      const rTagGet = await c1.send(['JSON.GET', 'doc:1', '$.user.tags[0]']);
      assert.equal(rTagGet.value.toString('utf8'), '["dev"]');

      const rLastPrice = await c1.send(['JSON.GET', 'doc:1', '$.items[-1].price']);
      assert.equal(rLastPrice.value.toString('utf8'), '[25]');

      const rDeepPrices = await c1.send(['JSON.GET', 'doc:1', '$..price']);
      assert.equal(rDeepPrices.value.toString('utf8'), '[10,25]');

      const rMultiPath = await c1.send([
        'JSON.GET',
        'doc:1',
        'INDENT',
        '  ',
        'NEWLINE',
        '\n',
        'SPACE',
        ' ',
        '$.user.name',
        '$.counter',
      ]);
      const multiParsed = JSON.parse(rMultiPath.value.toString('utf8'));
      assert.deepEqual(multiParsed, { '$.user.name': ['Ada'], '$.counter': [1] });
      assert.ok(rMultiPath.value.toString('utf8').includes('\n  '));

      assert.equal((await c1.send(['JSON.SET', 'doc:2', '$', '{"user":{"name":"Linus"}}'])).value, 'OK');
      const rMGet = await c1.send(['JSON.MGET', 'doc:1', 'doc:2', 'doc:missing', '$.user.name']);
      assert.equal(rMGet.type, 'array');
      assert.equal(rMGet.value[0].value.toString('utf8'), '["Ada"]');
      assert.equal(rMGet.value[1].value.toString('utf8'), '["Linus"]');
      assert.equal(rMGet.value[2].type, 'null');

      // 3. JSON.TYPE
      const rType = await c1.send(['JSON.TYPE', 'doc:1', '$.counter']);
      assert.deepEqual(rType.value.map((v: any) => v.value.toString('utf8')), ['integer']);

      // 4. JSON.NUMINCRBY, JSON.NUMMULTBY, JSON.TOGGLE
      const rIncr = await c1.send(['JSON.NUMINCRBY', 'doc:1', '$..price', '5']);
      assert.equal(rIncr.value.toString('utf8'), '[15,30]');
      const rMult = await c1.send(['JSON.NUMMULTBY', 'doc:1', '$.counter', '10']);
      assert.equal(rMult.value.toString('utf8'), '[10]');

      const rToggle = await c1.send(['JSON.TOGGLE', 'doc:1', '$.user.active']);
      assert.deepEqual(rToggle.value.map((v: any) => v.value), [0]);

      // 5. JSON.STRAPPEND & JSON.STRLEN
      const rStrApp = await c1.send(['JSON.STRAPPEND', 'doc:1', '$.user.name', '" Lovelace"']);
      assert.deepEqual(rStrApp.value.map((v: any) => v.value), [12]);
      const rStrLen = await c1.send(['JSON.STRLEN', 'doc:1', '$.user.name']);
      assert.deepEqual(rStrLen.value.map((v: any) => v.value), [12]);

      // 6. JSON.ARRAPPEND, JSON.ARRINSERT, JSON.ARRLEN, JSON.ARRINDEX, JSON.ARRPOP, JSON.ARRTRIM
      const rArrApp = await c1.send(['JSON.ARRAPPEND', 'doc:1', '$.user.tags', '"c"', '"rust"']);
      assert.deepEqual(rArrApp.value.map((v: any) => v.value), [4]);
      const rArrIns = await c1.send(['JSON.ARRINSERT', 'doc:1', '$.user.tags', '1', '"ts"']);
      assert.deepEqual(rArrIns.value.map((v: any) => v.value), [5]);
      const rArrLen = await c1.send(['JSON.ARRLEN', 'doc:1', '$.user.tags']);
      assert.deepEqual(rArrLen.value.map((v: any) => v.value), [5]);
      const rArrIdx = await c1.send(['JSON.ARRINDEX', 'doc:1', '$.user.tags', '"ops"']);
      assert.deepEqual(rArrIdx.value.map((v: any) => v.value), [2]);
      const rArrPop = await c1.send(['JSON.ARRPOP', 'doc:1', '$.user.tags', '-1']);
      assert.deepEqual(rArrPop.value.map((v: any) => v.value.toString('utf8')), ['"rust"']);
      const rArrTrim = await c1.send(['JSON.ARRTRIM', 'doc:1', '$.user.tags', '0', '1']);
      assert.deepEqual(rArrTrim.value.map((v: any) => v.value), [2]);

      // 7. JSON.OBJKEYS, JSON.OBJLEN, JSON.CLEAR, JSON.DEL
      const rObjKeys = await c1.send(['JSON.OBJKEYS', 'doc:1', '$.user']);
      assert.deepEqual(
        rObjKeys.value[0].value.map((v: any) => v.value.toString('utf8')),
        ['name', 'tags', 'active']
      );
      const rObjLen = await c1.send(['JSON.OBJLEN', 'doc:1', '$.user']);
      assert.deepEqual(rObjLen.value.map((v: any) => v.value), [3]);

      assert.equal((await c1.send(['JSON.CLEAR', 'doc:1', '$.user.tags'])).value, 1);
      assert.equal((await c1.send(['JSON.GET', 'doc:1', '$.user.tags'])).value.toString('utf8'), '[[]]');
      assert.equal((await c1.send(['JSON.DEL', 'doc:1', '$.extra'])).value, 1);

      // 8. Introspection & DUMP / RESTORE
      assert.equal((await c1.send(['TYPE', 'doc:1'])).value, 'ReJSON-RL');
      assert.equal((await c1.send(['OBJECT', 'ENCODING', 'doc:1'])).value.toString('utf8'), 'rejson-rl');
      const rMem = await c1.send(['MEMORY', 'USAGE', 'doc:1']);
      assert.equal(rMem.type, 'integer');
      assert.ok(rMem.value > 0);

      const rDump = await c1.send(['DUMP', 'doc:1']);
      assert.equal(rDump.type, 'bulk_string');
      assert.equal((await c1.send(['RESTORE', 'doc:1:copy', '0', rDump.value])).value, 'OK');
      assert.equal((await c1.send(['JSON.GET', 'doc:1:copy', '$.user.name'])).value.toString('utf8'), '["Ada Lovelace"]');

      // 9. WATCH + MULTI/EXEC OCC abort on concurrent JSON mutation
      assert.equal((await c1.send(['WATCH', 'doc:1'])).value, 'OK');
      assert.equal((await c1.send(['MULTI'])).value, 'OK');
      assert.equal((await c1.send(['JSON.NUMINCRBY', 'doc:1', '$.counter', '5'])).value, 'QUEUED');

      await c2.send(['JSON.NUMINCRBY', 'doc:1', '$.counter', '100']);
      const rExecAborted = await c1.send(['EXEC']);
      assert.equal(rExecAborted.type, 'null'); // *-1\r\n on OCC conflict
      assert.equal((await c1.send(['JSON.GET', 'doc:1', '$.counter'])).value.toString('utf8'), '[110]');

      // 10. Full key JSON.DEL & WRONGTYPE enforcement
      assert.equal((await c1.send(['JSON.DEL', 'doc:2'])).value, 1);
      assert.equal((await c1.send(['JSON.GET', 'doc:2'])).type, 'null');

      await c1.send(['SET', 'plain:key', 'raw-string']);
      const rWrong = await c1.send(['JSON.GET', 'plain:key']);
      assert.equal(rWrong.type, 'error');
      assert.match(rWrong.value, /^WRONGTYPE/);
    } finally {
      c1.socket.destroy();
      c2.socket.destroy();
      await server.stop();
    }
  });
});
