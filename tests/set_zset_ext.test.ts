import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { StorageEngine } from '../src/storage/engine.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { AclManager } from '../src/security/acl.ts';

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

describe('Set & Sorted Set Extensions (SINTERCARD, ZMSCORE, ZINTERCARD, ZRANDMEMBER)', () => {
  describe('StorageEngine Unit Suite', () => {
    test('SINTERCARD computes intersection cardinality with LIMIT, missing keys, and WrongTypeError', () => {
      const engine = new StorageEngine();
      try {
        engine.sadd('s1', 'a', 'b', 'c', 'd');
        engine.sadd('s2', 'b', 'c', 'd', 'e');
        engine.sadd('s3', 'c', 'd', 'e', 'f');
        engine.set('str', 'not-a-set');

        assert.equal(engine.sintercard(['s1', 's2']), 3);
        assert.equal(engine.sintercard(['s1', 's2', 's3']), 2);
        assert.equal(engine.sintercard(['s1', 's2'], 2), 2);
        assert.equal(engine.sintercard(['s1', 's2'], 0), 3);
        assert.equal(engine.sintercard(['s1', 'missing']), 0);
        assert.throws(() => engine.sintercard(['s1', 'str']), WrongTypeError);
      } finally {
        engine.close();
      }
    });

    test('ZMSCORE returns ordered scores or null for missing members/keys and checks WrongTypeError', () => {
      const engine = new StorageEngine();
      try {
        engine.zadd('lb', 10, 'alice');
        engine.zadd('lb', 25.5, 'bob');
        engine.set('str', 'nope');

        assert.deepEqual(engine.zmscore('lb', ['alice', 'charlie', 'bob']), ['10', null, '25.5']);
        assert.deepEqual(engine.zmscore('missing', ['alice', 'bob']), [null, null]);
        assert.throws(() => engine.zmscore('str', ['alice']), WrongTypeError);
      } finally {
        engine.close();
      }
    });

    test('ZINTERCARD intersects sorted sets and sets with LIMIT and WrongTypeError', () => {
      const engine = new StorageEngine();
      try {
        engine.zadd('z1', 1, 'a');
        engine.zadd('z1', 2, 'b');
        engine.zadd('z1', 3, 'c');
        engine.zadd('z1', 4, 'd');

        engine.zadd('z2', 10, 'b');
        engine.zadd('z2', 20, 'c');
        engine.zadd('z2', 30, 'd');

        engine.sadd('s1', 'c', 'd', 'e');
        engine.set('str', 'bad');

        assert.equal(engine.zintercard(['z1', 'z2']), 3);
        assert.equal(engine.zintercard(['z1', 'z2'], 2), 2);
        assert.equal(engine.zintercard(['z1', 'z2', 's1']), 2);
        assert.equal(engine.zintercard(['z1', 'missing']), 0);
        assert.throws(() => engine.zintercard(['z1', 'str']), WrongTypeError);
      } finally {
        engine.close();
      }
    });

    test('ZRANDMEMBER handles single, positive distinct, negative repeated, zero, and WITHSCORES', () => {
      const engine = new StorageEngine();
      try {
        assert.equal(engine.zrandmember('missing'), null);
        assert.deepEqual(engine.zrandmember('missing', 2), []);

        engine.zadd('pool', 10, 'x');
        engine.zadd('pool', 20, 'y');
        engine.zadd('pool', 30, 'z');

        const single = engine.zrandmember('pool');
        assert.ok(single === 'x' || single === 'y' || single === 'z');

        assert.deepEqual(engine.zrandmember('pool', 0), []);

        const distinct = engine.zrandmember('pool', 5) as string[];
        assert.equal(distinct.length, 3);
        assert.equal(new Set(distinct).size, 3);

        const withScores = engine.zrandmember('pool', 2, true) as string[];
        assert.equal(withScores.length, 4);
        const expectedScores: Record<string, string> = { x: '10', y: '20', z: '30' };
        assert.equal(withScores[1], expectedScores[withScores[0]]);
        assert.equal(withScores[3], expectedScores[withScores[2]]);

        const repeated = engine.zrandmember('pool', -6, true) as string[];
        assert.equal(repeated.length, 12);
        for (let i = 0; i < repeated.length; i += 2) {
          assert.equal(repeated[i + 1], expectedScores[repeated[i]]);
        }
      } finally {
        engine.close();
      }
    });
  });

  describe('Server TCP Integration & ACL Suite', () => {
    test('executes SINTERCARD, ZMSCORE, ZINTERCARD, ZRANDMEMBER, error cases, and ACLs over TCP', async () => {
      const PORT = 16525;
      const acl = new AclManager();
      const server = new TCPServer({ port: PORT, host: '127.0.0.1', acl });
      await server.start();
      const sock = net.createConnection({ port: PORT, host: '127.0.0.1' });
      await new Promise((r) => sock.once('connect', r));
      const exec = createExecHelper(sock);

      try {
        await exec(['SADD', 'set:a', 'm1', 'm2', 'm3', 'm4']);
        await exec(['SADD', 'set:b', 'm2', 'm3', 'm4', 'm5']);

        assert.deepEqual(await exec(['SINTERCARD', '2', 'set:a', 'set:b']), { type: 'integer', value: 3 });
        assert.deepEqual(await exec(['SINTERCARD', '2', 'set:a', 'set:b', 'LIMIT', '2']), { type: 'integer', value: 2 });

        const negLimitErr = await exec(['SINTERCARD', '2', 'set:a', 'set:b', 'LIMIT', '-1']);
        assert.equal(negLimitErr.type, 'error');
        assert.match(negLimitErr.value, /LIMIT can't be negative/);

        await exec(['ZADD', 'z:a', '1.5', 'm2', '2.5', 'm3', '3.5', 'm4']);
        await exec(['ZADD', 'z:b', '10', 'm3', '20', 'm4', '30', 'm5']);

        const zmscoreRes = await exec(['ZMSCORE', 'z:a', 'm2', 'missing', 'm4']);
        assert.equal(zmscoreRes.type, 'array');
        assert.deepEqual(
          zmscoreRes.value.map((item: any) => (item.value == null ? null : item.value.toString('utf8'))),
          ['1.5', null, '3.5'],
        );

        assert.deepEqual(await exec(['ZINTERCARD', '2', 'z:a', 'z:b']), { type: 'integer', value: 2 });
        assert.deepEqual(await exec(['ZINTERCARD', '2', 'z:a', 'z:b', 'LIMIT', '1']), { type: 'integer', value: 1 });

        const singleRand = await exec(['ZRANDMEMBER', 'z:a']);
        assert.equal(singleRand.type, 'bulk_string');
        assert.ok(['m2', 'm3', 'm4'].includes(singleRand.value.toString('utf8')));

        const randWithScores = await exec(['ZRANDMEMBER', 'z:a', '2', 'WITHSCORES']);
        assert.equal(randWithScores.type, 'array');
        assert.equal(randWithScores.value.length, 4);

        const badFlag = await exec(['ZRANDMEMBER', 'z:a', '2', 'BADFLAG']);
        assert.equal(badFlag.type, 'error');
        assert.match(badFlag.value, /syntax error/);

        // ACL enforcement: +@read +@set ~* allows SINTERCARD but denies ZINTERCARD when -@sortedset
        await exec(['ACL', 'SETUSER', 'reader', 'on', '>pw', '~*', '+@read', '+@set', '-@sortedset']);
        await exec(['AUTH', 'reader', 'pw']);
        assert.deepEqual(await exec(['SINTERCARD', '2', 'set:a', 'set:b']), { type: 'integer', value: 3 });
        const denied = await exec(['ZINTERCARD', '2', 'z:a', 'z:b']);
        assert.equal(denied.type, 'error');
        assert.match(denied.value, /NOPERM/);
      } finally {
        sock.destroy();
        await server.stop();
      }
    });
  });
});
