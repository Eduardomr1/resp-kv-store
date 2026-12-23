import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import fs from 'node:fs';
import path from 'node:path';
import os from 'node:os';
import { StorageEngine } from '../src/storage/engine.ts';
import { TCPServer } from '../src/server.ts';
import { PubSubHub } from '../src/pubsub/hub.ts';
import { KeyspaceNotifier } from '../src/pubsub/keyspace.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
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

describe('List Extensions (LPOS, LINSERT, LPUSHX, RPUSHX, LREM)', () => {
  describe('StorageEngine Unit Suite', () => {
    test('LPOS supports RANK, COUNT, MAXLEN, binary elements, missing keys, and validation', () => {
      const engine = new StorageEngine();
      try {
        // Missing key: null without COUNT, [] with COUNT
        assert.equal(engine.lpos('missing', 'b'), null);
        assert.deepEqual(engine.lpos('missing', 'b', { count: 2 }), []);

        engine.rpush('seq', 'a', 'b', 'c', 'b', 'd', 'b');
        assert.equal(engine.lpos('seq', 'b'), 1);
        assert.equal(engine.lpos('seq', 'b', { rank: 2 }), 3);
        assert.equal(engine.lpos('seq', 'b', { rank: 3 }), 5);
        assert.equal(engine.lpos('seq', 'b', { rank: 4 }), null);

        // Negative RANK scans right-to-left while returning 0-based head indices
        assert.equal(engine.lpos('seq', 'b', { rank: -1 }), 5);
        assert.equal(engine.lpos('seq', 'b', { rank: -2 }), 3);
        assert.deepEqual(engine.lpos('seq', 'b', { rank: -1, count: 2 }), [5, 3]);
        assert.deepEqual(engine.lpos('seq', 'b', { rank: -2, count: 0 }), [3, 1]);

        // COUNT 0 returns all matches; MAXLEN bounds comparisons
        assert.deepEqual(engine.lpos('seq', 'b', { count: 0 }), [1, 3, 5]);
        assert.deepEqual(engine.lpos('seq', 'b', { count: 2, maxlen: 3 }), [1]);
        assert.equal(engine.lpos('seq', 'b', { rank: 2, maxlen: 3 }), null);
        assert.equal(engine.lpos('seq', 'b', { rank: -1, maxlen: 1 }), 5);
        assert.deepEqual(engine.lpos('seq', 'z', { count: 0 }), []);

        // Binary-safe matching
        const binElem = Buffer.from([0x00, 0x0d, 0x0a, 0xff]);
        engine.rpush('binlist', 'x', binElem, 'y');
        assert.equal(engine.lpos('binlist', binElem), 1);

        // Validation & WRONGTYPE
        assert.throws(() => engine.lpos('seq', 'b', { rank: 0 }), /RANK can't be zero/);
        assert.throws(() => engine.lpos('seq', 'b', { count: -1 }), /COUNT can't be negative/);
        assert.throws(() => engine.lpos('seq', 'b', { maxlen: -1 }), /MAXLEN can't be negative/);

        engine.set('notlist', 'hello');
        assert.throws(() => engine.lpos('notlist', 'h'), WrongTypeError);
      } finally {
        engine.close();
      }
    });

    test('LINSERT, LPUSHX, RPUSHX, and LREM enforce semantics, memory accounting, OOM rollback, and WRONGTYPE', async () => {
      const engine = new StorageEngine();
      try {
        // Missing key behavior: never creates keys
        assert.equal(engine.lpushx('absent', 'x'), 0);
        assert.equal(engine.rpushx('absent', 'x'), 0);
        assert.equal(engine.linsert('absent', 'BEFORE', 'p', 'x'), 0);
        assert.equal(engine.lrem('absent', 0, 'x'), 0);
        assert.equal(engine.exists('absent'), 0);

        // Expired key also treated as absent
        engine.rpush('exp_list', 'a');
        engine.pexpire('exp_list', 20);
        await new Promise((r) => setTimeout(r, 40));
        assert.equal(engine.rpushx('exp_list', 'b'), 0);
        assert.equal(engine.exists('exp_list'), 0);

        // LPUSHX / RPUSHX on existing list
        engine.rpush('q', 'mid');
        assert.equal(engine.lpushx('q', 'left1', 'left2'), 3);
        assert.equal(engine.rpushx('q', 'right1', 'right2'), 5);
        assert.deepEqual(
          engine.lrange('q', 0, -1).map((b) => b.toString()),
          ['left2', 'left1', 'mid', 'right1', 'right2']
        );

        // LINSERT BEFORE / AFTER / missing pivot
        assert.equal(engine.linsert('q', 'BEFORE', 'mid', 'before_mid'), 6);
        assert.equal(engine.linsert('q', 'AFTER', 'mid', 'after_mid'), 7);
        assert.equal(engine.linsert('q', 'BEFORE', 'missing_pivot', 'nope'), -1);
        assert.deepEqual(
          engine.lrange('q', 0, -1).map((b) => b.toString()),
          ['left2', 'left1', 'before_mid', 'mid', 'after_mid', 'right1', 'right2']
        );

        // LREM: positive count (head->tail), negative count (tail->head), zero (all), auto-delete when empty
        engine.rpush('dup', 'x', 'a', 'x', 'b', 'x', 'c', 'x');
        assert.equal(engine.lrem('dup', 1, 'x'), 1);
        assert.deepEqual(
          engine.lrange('dup', 0, -1).map((b) => b.toString()),
          ['a', 'x', 'b', 'x', 'c', 'x']
        );
        assert.equal(engine.lrem('dup', -2, 'x'), 2);
        assert.deepEqual(
          engine.lrange('dup', 0, -1).map((b) => b.toString()),
          ['a', 'x', 'b', 'c']
        );
        assert.equal(engine.lrem('dup', 0, 'x'), 1);
        assert.equal(engine.lrem('dup', 0, 'not_present'), 0);

        engine.rpush('tiny', 'only', 'only');
        assert.equal(engine.lrem('tiny', 0, 'only'), 2);
        assert.equal(engine.exists('tiny'), 0);

        // WRONGTYPE checks
        engine.set('str', 'val');
        assert.throws(() => engine.lpushx('str', 'a'), WrongTypeError);
        assert.throws(() => engine.rpushx('str', 'a'), WrongTypeError);
        assert.throws(() => engine.linsert('str', 'BEFORE', 'v', 'a'), WrongTypeError);
        assert.throws(() => engine.lrem('str', 1, 'v'), WrongTypeError);
      } finally {
        engine.close();
      }

      // Atomic OOM rollback on LINSERT, LPUSHX, RPUSHX
      const tight = new StorageEngine({ maxmemory: 150, maxmemoryPolicy: 'noeviction' });
      try {
        tight.rpush('oomlist', 'seed');
        const memBefore = tight.stats().memoryEstimateBytes;
        const huge = 'X'.repeat(300);

        assert.throws(() => tight.linsert('oomlist', 'BEFORE', 'seed', huge), OOMError);
        assert.throws(() => tight.lpushx('oomlist', huge), OOMError);
        assert.throws(() => tight.rpushx('oomlist', huge), OOMError);

        assert.deepEqual(
          tight.lrange('oomlist', 0, -1).map((b) => b.toString()),
          ['seed']
        );
        assert.equal(tight.stats().memoryEstimateBytes, memBefore);
      } finally {
        tight.close();
      }
    });
  });

  describe('AOF Persistence & Keyspace Events Suite', () => {
    test('logs and replays LINSERT, LPUSHX, RPUSHX, and LREM via AOF and emits keyspace events', async () => {
      const tmpAof = path.join(os.tmpdir(), `resp_kv_list_ext_new_${Date.now()}_${process.pid}.aof`);
      const pubsub = new PubSubHub();
      const notifier = new KeyspaceNotifier(pubsub, 'KElg');
      const events: Array<{ channel: string; payload: string }> = [];

      const origPublish = pubsub.publish.bind(pubsub);
      pubsub.publish = ((channel: string, msg: string | Buffer) => {
        events.push({ channel, payload: Buffer.isBuffer(msg) ? msg.toString('utf8') : msg });
        return origPublish(channel, msg);
      }) as typeof pubsub.publish;

      const engine = new StorageEngine({
        aofEnabled: true,
        aofFilePath: tmpAof,
        aofFsyncPolicy: 'always',
        keyspaceNotifier: notifier,
      });

      try {
        engine.rpush('jobs', 'j1', 'j2');
        engine.lpushx('jobs', 'j0');
        engine.rpushx('jobs', 'j3', 'j2');
        engine.linsert('jobs', 'BEFORE', 'j2', 'j1.5');
        engine.linsert('jobs', 'AFTER', 'j3', 'j4');
        engine.lrem('jobs', -1, 'j2');

        // Also test exhaustion emitting both lrem and del
        engine.rpush('ephemeral', 'only');
        engine.lrem('ephemeral', 1, 'only');

        // Verify keyspace events
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:jobs' && e.payload === 'lpush'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:jobs' && e.payload === 'rpush'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:jobs' && e.payload === 'linsert'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:jobs' && e.payload === 'lrem'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:ephemeral' && e.payload === 'lrem'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:ephemeral' && e.payload === 'del'));

        const expected = ['j0', 'j1', 'j1.5', 'j2', 'j3', 'j4'];
        assert.deepEqual(
          engine.lrange('jobs', 0, -1).map((b) => b.toString()),
          expected
        );
        engine.close();

        // Replay AOF into fresh engine
        const recovered = new StorageEngine({
          aofEnabled: true,
          aofFilePath: tmpAof,
          aofFsyncPolicy: 'no',
        });
        try {
          assert.deepEqual(
            recovered.lrange('jobs', 0, -1).map((b) => b.toString()),
            expected
          );
          assert.equal(recovered.exists('ephemeral'), 0);

          // Compact via BGREWRITEAOF and verify
          await recovered.getAOF()!.rewrite(recovered);
          recovered.close();

          const afterCompact = new StorageEngine({
            aofEnabled: true,
            aofFilePath: tmpAof,
            aofFsyncPolicy: 'no',
          });
          try {
            assert.deepEqual(
              afterCompact.lrange('jobs', 0, -1).map((b) => b.toString()),
              expected
            );
          } finally {
            afterCompact.close();
          }
        } finally {
          recovered.close();
        }
      } finally {
        engine.close();
        if (fs.existsSync(tmpAof)) fs.unlinkSync(tmpAof);
      }
    });
  });

  describe('TCP Server Integration Suite (WATCH & ACL)', () => {
    test('dispatches LPOS, LINSERT, LPUSHX, RPUSHX, LREM with WATCH OCC and ACL enforcement', async () => {
      const PORT = 16525;
      const acl = new AclManager();
      acl.setUser('list_reader', 'on', '>readpass', '-@all', '+@read', '~list:*');
      const server = new TCPServer({ port: PORT, host: '127.0.0.1', acl });
      await server.start();

      const c1 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const c2 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const reader = net.createConnection({ port: PORT, host: '127.0.0.1' });
      await Promise.all([
        new Promise((r) => c1.once('connect', r)),
        new Promise((r) => c2.once('connect', r)),
        new Promise((r) => reader.once('connect', r)),
      ]);

      const exec1 = createExecHelper(c1);
      const exec2 = createExecHelper(c2);
      const execReader = createExecHelper(reader);

      try {
        // LPUSHX / RPUSHX on absent key -> 0
        let res = await exec1(['LPUSHX', 'list:main', 'nope']);
        assert.equal(res.value, 0);
        res = await exec1(['RPUSHX', 'list:main', 'nope']);
        assert.equal(res.value, 0);

        await exec1(['RPUSH', 'list:main', 'a', 'b', 'c', 'b', 'd', 'b']);

        // LPUSHX / RPUSHX on existing list
        res = await exec1(['LPUSHX', 'list:main', 'z']);
        assert.equal(res.value, 7);
        res = await exec1(['RPUSHX', 'list:main', 'b']);
        assert.equal(res.value, 8);

        // LPOS with RANK, COUNT, MAXLEN and error cases
        res = await exec1(['LPOS', 'list:main', 'b']);
        assert.equal(res.value, 2);
        res = await exec1(['LPOS', 'list:main', 'b', 'RANK', '2', 'COUNT', '2']);
        assert.deepEqual(
          res.value.map((x: any) => x.value),
          [4, 6]
        );
        res = await exec1(['LPOS', 'list:main', 'b', 'RANK', '-1', 'COUNT', '2', 'MAXLEN', '3']);
        assert.deepEqual(
          res.value.map((x: any) => x.value),
          [7, 6]
        );
        res = await exec1(['LPOS', 'list:main', 'missing']);
        assert.equal(res.type, 'null');
        res = await exec1(['LPOS', 'list:main', 'b', 'RANK', '0']);
        assert.equal(res.type, 'error');
        res = await exec1(['LPOS', 'list:main', 'b', 'COUNT', '-2']);
        assert.equal(res.type, 'error');

        // LINSERT BEFORE / AFTER / missing pivot / invalid syntax
        res = await exec1(['LINSERT', 'list:main', 'BEFORE', 'c', 'b_pre']);
        assert.equal(res.value, 9);
        res = await exec1(['LINSERT', 'list:main', 'AFTER', 'c', 'c_post']);
        assert.equal(res.value, 10);
        res = await exec1(['LINSERT', 'list:main', 'BEFORE', 'no_such', 'x']);
        assert.equal(res.value, -1);
        res = await exec1(['LINSERT', 'list:main', 'MIDDLE', 'c', 'x']);
        assert.equal(res.type, 'error');

        // LREM positive, negative, zero
        res = await exec1(['LREM', 'list:main', '-2', 'b']);
        assert.equal(res.value, 2);

        // WATCH isolation: no-op LINSERT (-1) and no-op LREM (0) must NOT abort WATCH
        await exec1(['WATCH', 'list:main']);
        res = await exec2(['LINSERT', 'list:main', 'BEFORE', 'missing_pivot', 'x']);
        assert.equal(res.value, -1);
        res = await exec2(['LREM', 'list:main', '1', 'nonexistent']);
        assert.equal(res.value, 0);
        await exec1(['MULTI']);
        await exec1(['RPUSHX', 'list:main', 'committed']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'array');
        assert.equal(res.value.length, 1);

        // WATCH abort: real LINSERT mutation DOES abort WATCH
        await exec1(['WATCH', 'list:main']);
        res = await exec2(['LINSERT', 'list:main', 'AFTER', 'committed', 'boom']);
        assert.ok(res.value > 0);
        await exec1(['MULTI']);
        await exec1(['LPUSHX', 'list:main', 'should_abort']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');

        // ACL: read-only user can run LPOS but is denied LINSERT / LREM / LPUSHX / RPUSHX
        res = await execReader(['AUTH', 'list_reader', 'readpass']);
        assert.equal(res.value, 'OK');
        res = await execReader(['LPOS', 'list:main', 'committed']);
        assert.equal(res.type, 'integer');
        res = await execReader(['LINSERT', 'list:main', 'BEFORE', 'committed', 'denied']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
        res = await execReader(['LREM', 'list:main', '1', 'committed']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
        res = await execReader(['LPUSHX', 'list:main', 'denied']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
      } finally {
        c1.destroy();
        c2.destroy();
        reader.destroy();
        await server.stop();
      }
    });
  });
});
