import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { StorageEngine } from '../src/storage/engine.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { AclManager, extractCommandResources } from '../src/security/acl.ts';

function createExecHelper(sock: net.Socket) {
  const parser = new RESPParser();
  const queue: Array<(val: any) => void> = [];

  sock.on('data', (chunk) => {
    parser.feed(chunk);
    for (const msg of parser.parse()) {
      const resolve = queue.shift();
      if (resolve) resolve(msg);
    }
  });

  return (parts: (string | Buffer)[]): Promise<any> =>
    new Promise((resolve) => {
      queue.push(resolve);
      sock.write(RESPSerializer.encodeArray(parts));
    });
}

describe('Sorted Set Extensions (ZLEXCOUNT, ZRANGEBYLEX, ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZUNIONSTORE, ZINTERSTORE)', () => {
  test('StorageEngine lex queries, range-deletes, and set-algebra stores with WEIGHTS and AGGREGATE', () => {
    const engine = new StorageEngine();
    try {
      for (const m of ['alpha', 'bravo', 'charlie', 'delta', 'echo']) {
        engine.zadd('lex', 0, m);
      }

      assert.equal(engine.zlexcount('lex', '-', '+'), 5);
      assert.equal(engine.zlexcount('lex', '[bravo', '[delta'), 3);
      assert.equal(engine.zlexcount('lex', '(bravo', '(delta'), 1);
      assert.deepEqual(engine.zrangebylex('lex', '[bravo', '[echo', 1, 2), ['charlie', 'delta']);
      assert.deepEqual(engine.zrangebylex('missing', '-', '+'), []);

      for (const [s, m] of [[10, 'a'], [20, 'b'], [30, 'c'], [40, 'd'], [50, 'e']] as const) {
        engine.zadd('scores', s, m);
      }
      assert.equal(engine.zremrangebyrank('scores', 0, 1), 2);
      assert.deepEqual(engine.zrange('scores', 0, -1), ['c', 'd', 'e']);
      assert.equal(engine.zremrangebyscore('scores', '(30', '50'), 2);
      assert.deepEqual(engine.zrange('scores', 0, -1), ['c']);
      assert.equal(engine.zremrangebyrank('scores', 0, -1), 1);
      assert.equal(engine.exists('scores'), 0);

      engine.zadd('z1', 1, 'a');
      engine.zadd('z1', 2, 'b');
      engine.zadd('z1', 3, 'c');
      engine.zadd('z2', 10, 'b');
      engine.zadd('z2', 20, 'c');
      engine.zadd('z2', 30, 'd');
      engine.sadd('s1', 'c', 'd');

      assert.equal(
        engine.zunionstore('zu', ['z1', 'z2', 's1'], { weights: [2, 3, 5], aggregate: 'SUM' }),
        4
      );
      assert.equal(engine.zscore('zu', 'a'), 2);
      assert.equal(engine.zscore('zu', 'b'), 34);
      assert.equal(engine.zscore('zu', 'c'), 71);
      assert.equal(engine.zscore('zu', 'd'), 95);

      assert.equal(
        engine.zinterstore('zi_min', ['z1', 'z2'], { weights: [10, 1], aggregate: 'MIN' }),
        2
      );
      assert.equal(engine.zscore('zi_min', 'b'), 10);
      assert.equal(engine.zscore('zi_min', 'c'), 20);

      assert.equal(
        engine.zinterstore('zi_max', ['z1', 'z2'], { weights: [10, 1], aggregate: 'MAX' }),
        2
      );
      assert.equal(engine.zscore('zi_max', 'b'), 20);
      assert.equal(engine.zscore('zi_max', 'c'), 30);

      engine.set('strkey', 'hello');
      assert.throws(() => engine.zlexcount('strkey', '-', '+'), WrongTypeError);
      assert.throws(() => engine.zunionstore('dest', ['z1', 'strkey']), WrongTypeError);
    } finally {
      engine.close();
    }
  });

  test('AOF replay recovers ZREMRANGEBYRANK, ZREMRANGEBYSCORE, ZUNIONSTORE, and ZINTERSTORE', () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'resp-zset-aof-'));
    const aofPath = path.join(tmpDir, 'appendonly.aof');
    const engine1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    try {
      engine1.zadd('a', 1, 'x');
      engine1.zadd('a', 2, 'y');
      engine1.zadd('a', 3, 'z');
      engine1.zadd('a', 4, 'w');
      engine1.zadd('b', 10, 'y');
      engine1.zadd('b', 20, 'z');
      engine1.zremrangebyrank('a', 0, 0);
      engine1.zremrangebyscore('a', '4', '4');
      engine1.zunionstore('u', ['a', 'b'], { weights: [2, 1], aggregate: 'MAX' });
      engine1.zinterstore('i', ['a', 'b'], { weights: [1, 1], aggregate: 'SUM' });
    } finally {
      engine1.close();
    }

    const engine2 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    try {
      assert.deepEqual(engine2.zrange('a', 0, -1), ['y', 'z']);
      assert.equal(engine2.zscore('u', 'y'), 10);
      assert.equal(engine2.zscore('u', 'z'), 20);
      assert.equal(engine2.zscore('i', 'y'), 12);
      assert.equal(engine2.zscore('i', 'z'), 23);
    } finally {
      engine2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test('ACL resource extraction and live TCP integration for ZSet extensions', async () => {
    const unionRes = extractCommandResources('ZUNIONSTORE', ['ZUNIONSTORE', 'dest', '2', 'k1', 'k2', 'WEIGHTS', '1', '2']);
    assert.deepEqual(unionRes.keys, [
      { key: 'dest', mode: 'write' },
      { key: 'k1', mode: 'read' },
      { key: 'k2', mode: 'read' },
    ]);

    const acl = new AclManager();
    acl.setUser('reader', 'on', '>pw', '~*', '-@all', '+@sortedset', '-@write');
    const denied = acl.checkPermission('reader', 'ZUNIONSTORE', undefined, unionRes.keys);
    assert.equal(denied.allowed, false);

    const server = new TCPServer({ port: 16561 });
    await server.start();
    const sock = net.createConnection({ port: 16561, host: '127.0.0.1' });
    await new Promise<void>((res) => sock.once('connect', res));
    const exec = createExecHelper(sock);

    try {
      await exec(['ZADD', 'zl', '0', 'a', '0', 'b', '0', 'c', '0', 'd']);
      const lc = await exec(['ZLEXCOUNT', 'zl', '[b', '[d']);
      assert.equal(lc.value, 3);

      const lr = await exec(['ZRANGEBYLEX', 'zl', '[a', '[d', 'LIMIT', '1', '2']);
      assert.deepEqual(lr.value.map((x: any) => x.value.toString('utf8')), ['b', 'c']);

      await exec(['ZADD', 'zs1', '1', 'm1', '2', 'm2', '3', 'm3']);
      await exec(['ZADD', 'zs2', '5', 'm2', '6', 'm3']);
      const iu = await exec(['ZINTERSTORE', 'zout', '2', 'zs1', 'zs2', 'WEIGHTS', '2', '3', 'AGGREGATE', 'SUM']);
      assert.equal(iu.value, 2);

      const s2 = await exec(['ZSCORE', 'zout', 'm2']);
      assert.equal(s2.value.toString('utf8'), '19');

      const rr = await exec(['ZREMRANGEBYRANK', 'zs1', '0', '0']);
      assert.equal(rr.value, 1);

      const rs = await exec(['ZREMRANGEBYSCORE', 'zs1', '3', '+inf']);
      assert.equal(rs.value, 1);
    } finally {
      sock.destroy();
      await server.stop();
    }
  });
});
