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

describe('Key-Management Commands (RENAME, RENAMENX, COPY, UNLINK, TOUCH, RANDOMKEY) & TIME', () => {
  describe('StorageEngine Unit Suite', () => {
    test('RENAME and RENAMENX preserve TTL, handle overwrites, TSDB labels, and missing keys', async () => {
      const engine = new StorageEngine();
      try {
        engine.set('src', 'alpha', { px: 60000 });
        engine.set('dst', 'old');

        // RENAME onto itself is a no-op
        engine.rename('src', 'src');
        assert.equal(engine.get('src')?.toString(), 'alpha');

        // RENAMENX fails when destination exists or equals source
        assert.equal(engine.renamenx('src', 'dst'), false);
        assert.equal(engine.renamenx('src', 'src'), false);
        assert.equal(engine.get('dst')?.toString(), 'old');

        // RENAMENX succeeds when destination is absent and preserves TTL
        assert.equal(engine.renamenx('src', 'moved'), true);
        assert.equal(engine.exists('src'), 0);
        assert.equal(engine.get('moved')?.toString(), 'alpha');
        assert.ok(engine.pttl('moved') > 50000);

        // RENAME overwrites existing destination and clears stale destination expiry
        engine.set('temp_dst', 'will_be_replaced', { px: 60000 });
        engine.set('persistent_src', 'permanent');
        engine.rename('persistent_src', 'temp_dst');
        assert.equal(engine.get('temp_dst')?.toString(), 'permanent');
        assert.equal(engine.pttl('temp_dst'), -1);

        // RENAME re-indexes RedisTimeSeries secondary label index
        engine.tsCreate('ts:old', { labels: { env: 'prod', metric: 'cpu' } });
        engine.tsAdd('ts:old', 1000, 42.5);
        engine.rename('ts:old', 'ts:new');
        assert.deepEqual(engine.tsQueryIndex(['env=prod']), ['ts:new']);
        assert.deepEqual(engine.tsGet('ts:new'), { timestamp: 1000, value: 42.5 });

        // Missing or expired source throws ERR no such key
        assert.throws(() => engine.rename('does_not_exist', 'x'), /no such key/);
        assert.throws(() => engine.renamenx('does_not_exist', 'x'), /no such key/);

        engine.set('expiring', 'bye', { px: 20 });
        await new Promise((r) => setTimeout(r, 40));
        assert.throws(() => engine.rename('expiring', 'x'), /no such key/);

        // RENAMENX succeeds when destination is expired
        engine.set('exp_dst', 'stale', { px: 20 });
        engine.set('fresh_src', 'fresh');
        await new Promise((r) => setTimeout(r, 40));
        assert.equal(engine.renamenx('fresh_src', 'exp_dst'), true);
        assert.equal(engine.get('exp_dst')?.toString(), 'fresh');
      } finally {
        engine.close();
      }
    });

    test('COPY deep-clones polymorphic types, preserves TTL, clears stale dest TTL, and rolls back on OOM', () => {
      const engine = new StorageEngine();
      try {
        // Missing source returns false
        assert.equal(engine.copy('missing', 'dst'), false);

        // Polymorphic list deep-copy independence + TTL preservation
        engine.rpush('list:src', 'one', 'two');
        engine.pexpire('list:src', 60000);
        assert.equal(engine.copy('list:src', 'list:dst'), true);
        assert.ok(engine.pttl('list:dst') > 50000);

        engine.rpush('list:dst', 'three');
        assert.deepEqual(
          engine.lrange('list:src', 0, -1).map((b) => b.toString()),
          ['one', 'two']
        );
        assert.deepEqual(
          engine.lrange('list:dst', 0, -1).map((b) => b.toString()),
          ['one', 'two', 'three']
        );

        // Existing destination blocked unless REPLACE is true
        engine.set('plain', 'value');
        assert.equal(engine.copy('plain', 'list:dst', false), false);
        assert.equal(engine.type('list:dst'), 'list');

        // REPLACE overwrites destination and clears stale TTL when source is persistent
        assert.equal(engine.copy('plain', 'list:dst', true), true);
        assert.equal(engine.type('list:dst'), 'string');
        assert.equal(engine.get('list:dst')?.toString(), 'value');
        assert.equal(engine.pttl('list:dst'), -1);

        // COPY on TimeSeries indexes destination labels independently
        engine.tsCreate('ts:orig', { labels: { svc: 'api' } });
        engine.tsAdd('ts:orig', 2000, 99);
        assert.equal(engine.copy('ts:orig', 'ts:clone'), true);
        assert.deepEqual(engine.tsQueryIndex(['svc=api']), ['ts:clone', 'ts:orig']);

        // COPY same key is a no-op returning true
        assert.equal(engine.copy('plain', 'plain'), true);
      } finally {
        engine.close();
      }

      // OOM rollback preserves existing destination untouched during COPY REPLACE
      const constrained = new StorageEngine({ maxmemory: 320, maxmemoryPolicy: 'noeviction' });
      try {
        constrained.set('big', 'A'.repeat(120));
        constrained.set('small', 'B'.repeat(20));
        const memBefore = constrained.stats().memoryEstimateBytes;

        assert.throws(() => constrained.copy('big', 'small', true), OOMError);
        assert.equal(constrained.get('small')?.toString(), 'B'.repeat(20));
        assert.equal(constrained.stats().memoryEstimateBytes, memBefore);
      } finally {
        constrained.close();
      }
    });

    test('UNLINK, TOUCH, and RANDOMKEY handle active, missing, and expired keys', async () => {
      const engine = new StorageEngine();
      try {
        assert.equal(engine.randomkey(), null);

        engine.set('k1', 'v1', { px: 60000 });
        engine.set('k2', 'v2');
        engine.set('exp', 'soon', { px: 20 });
        await new Promise((r) => setTimeout(r, 40));

        // TOUCH updates LRU/LFU without modifying TTL and ignores missing/expired keys
        const entry1 = engine.getEntry('k1')!;
        const ttlBefore = engine.pttl('k1');
        entry1.lastAccessTime = 1;
        assert.equal(engine.touch('k1', 'k2', 'exp', 'missing', 'k1'), 3);
        assert.ok((entry1.lastAccessTime ?? 0) > 1);
        assert.ok(engine.pttl('k1') <= ttlBefore && engine.pttl('k1') > 40000);

        // RANDOMKEY only returns live keys
        for (let i = 0; i < 10; i++) {
          const picked = engine.randomkey();
          assert.ok(picked === 'k1' || picked === 'k2');
        }

        // UNLINK removes existing keys and reclaims memory
        const memBeforeUnlink = engine.stats().memoryEstimateBytes;
        assert.equal(engine.unlink('k1', 'missing', 'k1'), 1);
        assert.equal(engine.exists('k1'), 0);
        assert.ok(engine.stats().memoryEstimateBytes < memBeforeUnlink);
        assert.equal(engine.randomkey(), 'k2');

        assert.equal(engine.unlink('k2'), 1);
        assert.equal(engine.randomkey(), null);
      } finally {
        engine.close();
      }
    });
  });

  describe('AOF Persistence & Keyspace Notification Suite', () => {
    test('replays RENAME, RENAMENX, COPY, and UNLINK from AOF and emits keyspace events', async () => {
      const tmpAof = path.join(os.tmpdir(), `resp_kv_keymgmt_${Date.now()}_${process.pid}.aof`);
      const pubsub = new PubSubHub();
      const notifier = new KeyspaceNotifier(pubsub, 'KEg');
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
        engine.set('a', 'hello', { px: 60000 });
        engine.rename('a', 'b');
        engine.copy('b', 'c');
        engine.set('d', 'drop_me');
        engine.unlink('d');

        // Verify keyspace & keyevent notifications
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:a' && e.payload === 'rename_from'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:b' && e.payload === 'rename_to'));
        assert.ok(events.some((e) => e.channel === '__keyevent@0__:rename_from' && e.payload === 'a'));
        assert.ok(events.some((e) => e.channel === '__keyevent@0__:rename_to' && e.payload === 'b'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:c' && e.payload === 'copy_to'));
        assert.ok(events.some((e) => e.channel === '__keyevent@0__:copy_to' && e.payload === 'c'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:d' && e.payload === 'unlink'));
        assert.ok(events.some((e) => e.channel === '__keyevent@0__:unlink' && e.payload === 'd'));

        // Also append direct RENAMENX and stale-source RENAME to verify resilient AOF replay
        engine.getAOF()!.append(['SET', 'x', 'val_x']);
        engine.getAOF()!.append(['RENAMENX', 'x', 'y']);
        engine.getAOF()!.append(['RENAME', 'already_expired_key', 'ghost']);
        engine.close();

        const recovered = new StorageEngine({
          aofEnabled: true,
          aofFilePath: tmpAof,
          aofFsyncPolicy: 'no',
        });
        try {
          assert.equal(recovered.exists('a'), 0);
          assert.equal(recovered.get('b')?.toString(), 'hello');
          assert.ok(recovered.pttl('b') > 40000);
          assert.equal(recovered.get('c')?.toString(), 'hello');
          assert.ok(recovered.pttl('c') > 40000);
          assert.equal(recovered.exists('d'), 0);
          assert.equal(recovered.exists('x'), 0);
          assert.equal(recovered.get('y')?.toString(), 'val_x');
          assert.equal(recovered.exists('ghost'), 0);

          // Compact via BGREWRITEAOF and re-verify after second recovery
          await recovered.getAOF()!.rewrite(recovered);
          recovered.close();

          const compacted = new StorageEngine({
            aofEnabled: true,
            aofFilePath: tmpAof,
            aofFsyncPolicy: 'no',
          });
          try {
            assert.equal(compacted.get('b')?.toString(), 'hello');
            assert.equal(compacted.get('c')?.toString(), 'hello');
            assert.equal(compacted.get('y')?.toString(), 'val_x');
          } finally {
            compacted.close();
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

  describe('TCP Server Integration Suite (WATCH, ACL & TIME)', () => {
    test('executes RENAME, RENAMENX, COPY, UNLINK, TOUCH, RANDOMKEY, TIME and WATCH OCC over live TCP', async () => {
      const PORT = 16520;
      const server = new TCPServer({ port: PORT, host: '127.0.0.1' });
      await server.start();

      const c1 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const c2 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      await Promise.all([
        new Promise((r) => c1.once('connect', r)),
        new Promise((r) => c2.once('connect', r)),
      ]);

      const exec1 = createExecHelper(c1);
      const exec2 = createExecHelper(c2);

      try {
        // TIME returns [unixSecondsStr, microSecondsStr] and is non-decreasing
        const beforeSec = Math.floor(Date.now() / 1000) - 1;
        const t1 = await exec1(['TIME']);
        const t2 = await exec1(['TIME']);
        const afterSec = Math.floor(Date.now() / 1000) + 1;

        assert.equal(t1.type, 'array');
        assert.equal(t1.value.length, 2);
        const sec1 = Number(t1.value[0].value.toString('utf8'));
        const us1 = Number(t1.value[1].value.toString('utf8'));
        const sec2 = Number(t2.value[0].value.toString('utf8'));
        const us2 = Number(t2.value[1].value.toString('utf8'));
        assert.ok(sec1 >= beforeSec && sec1 <= afterSec);
        assert.ok(Number.isInteger(us1) && us1 >= 0 && us1 < 1_000_000);
        assert.ok(BigInt(sec2) * 1_000_000n + BigInt(us2) >= BigInt(sec1) * 1_000_000n + BigInt(us1));

        let res = await exec1(['TIME', 'extra']);
        assert.equal(res.type, 'error');

        // RANDOMKEY on empty DB -> null bulk
        res = await exec1(['RANDOMKEY']);
        assert.equal(res.type, 'null');

        // Basic RENAME, RENAMENX, COPY, TOUCH, UNLINK
        await exec1(['SET', 'k:a', 'hello', 'EX', '120']);
        res = await exec1(['TOUCH', 'k:a', 'k:missing']);
        assert.equal(res.value, 1);

        res = await exec1(['RANDOMKEY']);
        assert.equal(res.value.toString(), 'k:a');

        res = await exec1(['COPY', 'k:a', 'k:b']);
        assert.equal(res.value, 1);
        res = await exec1(['COPY', 'k:a', 'k:b']);
        assert.equal(res.value, 0);
        res = await exec1(['COPY', 'k:a', 'k:b', 'DB', '0', 'REPLACE']);
        assert.equal(res.value, 1);
        res = await exec1(['COPY', 'k:a', 'k:b', 'DB', '2']);
        assert.equal(res.type, 'error');

        res = await exec1(['RENAMENX', 'k:a', 'k:b']);
        assert.equal(res.value, 0);
        res = await exec1(['RENAMENX', 'k:a', 'k:c']);
        assert.equal(res.value, 1);
        res = await exec1(['GET', 'k:c']);
        assert.equal(res.value.toString(), 'hello');
        res = await exec1(['TTL', 'k:c']);
        assert.ok(res.value > 100);

        res = await exec1(['RENAME', 'k:c', 'k:d']);
        assert.equal(res.value, 'OK');
        res = await exec1(['RENAME', 'k:missing', 'k:z']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /no such key/);

        // WATCH isolation: COPY src -> dst only aborts watcher on dst, NOT src
        await exec1(['WATCH', 'k:d']);
        res = await exec2(['COPY', 'k:d', 'k:copy_target']);
        assert.equal(res.value, 1);
        await exec1(['MULTI']);
        await exec1(['SET', 'k:d', 'updated_safely']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'array');
        assert.equal(res.value.length, 1);

        // WATCH abort when COPY writes to watched destination
        await exec1(['WATCH', 'k:copy_target']);
        res = await exec2(['COPY', 'k:d', 'k:copy_target', 'REPLACE']);
        assert.equal(res.value, 1);
        await exec1(['MULTI']);
        await exec1(['SET', 'k:copy_target', 'should_abort']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');

        // WATCH abort on RENAME source AND destination
        await exec1(['WATCH', 'k:d']);
        res = await exec2(['RENAME', 'k:d', 'k:d_renamed']);
        assert.equal(res.value, 'OK');
        await exec1(['MULTI']);
        await exec1(['SET', 'k:d', 'should_abort']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');

        // WATCH: UNLINK existing missing aborts watcher on existing, does NOT abort watcher on missing
        await exec1(['WATCH', 'k:never_existed']);
        res = await exec2(['UNLINK', 'k:d_renamed', 'k:never_existed']);
        assert.equal(res.value, 1);
        await exec1(['MULTI']);
        await exec1(['SET', 'k:never_existed', 'committed']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'array');
        assert.equal(res.value.length, 1);

        await exec1(['WATCH', 'k:never_existed']);
        res = await exec2(['UNLINK', 'k:never_existed']);
        assert.equal(res.value, 1);
        await exec1(['MULTI']);
        await exec1(['SET', 'k:never_existed', 'aborted']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');
      } finally {
        c1.destroy();
        c2.destroy();
        await server.stop();
      }
    });

    test('enforces ACL categories and key access modes for key-management commands and TIME', async () => {
      const PORT = 16521;
      const acl = new AclManager();
      acl.setUser('copier', 'on', '>pass', '-@all', '+copy', '+touch', '+randomkey', '+time', '%R~src:*', '%W~dst:*');
      acl.setUser('renamer', 'on', '>rpass', '-@all', '+@keyspace', '~app:*');

      const server = new TCPServer({ port: PORT, host: '127.0.0.1', acl });
      await server.start();

      const admin = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const copier = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const renamer = net.createConnection({ port: PORT, host: '127.0.0.1' });
      await Promise.all([
        new Promise((r) => admin.once('connect', r)),
        new Promise((r) => copier.once('connect', r)),
        new Promise((r) => renamer.once('connect', r)),
      ]);

      const execAdmin = createExecHelper(admin);
      const execCopier = createExecHelper(copier);
      const execRenamer = createExecHelper(renamer);

      try {
        await execAdmin(['SET', 'src:1', 'payload']);
        await execAdmin(['SET', 'app:1', 'data']);

        let res = await execCopier(['AUTH', 'copier', 'pass']);
        assert.equal(res.value, 'OK');

        // COPY respects %R~src:* (source) and %W~dst:* (dest)
        res = await execCopier(['COPY', 'src:1', 'dst:1']);
        assert.equal(res.value, 1);

        // Reversed COPY denied by %R~/%W~
        res = await execCopier(['COPY', 'dst:1', 'src:2']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);

        // TOUCH, RANDOMKEY, TIME allowed for copier
        res = await execCopier(['TOUCH', 'src:1']);
        assert.equal(res.value, 1);
        res = await execCopier(['RANDOMKEY']);
        assert.equal(res.type, 'bulk_string');
        res = await execCopier(['TIME']);
        assert.equal(res.type, 'array');
        assert.equal(res.value.length, 2);

        // UNLINK denied for copier
        res = await execCopier(['UNLINK', 'dst:1']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);

        // Renamer has +@keyspace on ~app:*
        res = await execRenamer(['AUTH', 'renamer', 'rpass']);
        assert.equal(res.value, 'OK');
        res = await execRenamer(['RENAME', 'app:1', 'app:2']);
        assert.equal(res.value, 'OK');
        res = await execRenamer(['UNLINK', 'app:2']);
        assert.equal(res.value, 1);
        res = await execRenamer(['RENAME', 'src:1', 'app:3']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
      } finally {
        admin.destroy();
        copier.destroy();
        renamer.destroy();
        await server.stop();
      }
    });
  });
});
