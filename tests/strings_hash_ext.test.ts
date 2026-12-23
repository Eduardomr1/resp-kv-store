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

describe('String & Hash Extensions (SETNX, SETEX, PSETEX, GETRANGE, SETRANGE, INCRBYFLOAT, HINCRBYFLOAT)', () => {
  describe('StorageEngine Unit Suite', () => {
    test('SETNX, SETEX, and PSETEX handle NX semantics, TTLs, expiration, and validation', async () => {
      const engine = new StorageEngine();
      try {
        // SETNX creates when missing, fails when present
        assert.equal(engine.setnx('lock', 'owner1'), true);
        assert.equal(engine.setnx('lock', 'owner2'), false);
        assert.equal(engine.get('lock')?.toString(), 'owner1');

        // SETEX sets key with second TTL
        engine.setex('session', 60, 'token_abc');
        assert.equal(engine.get('session')?.toString(), 'token_abc');
        const ttlSec = engine.ttl('session');
        assert.ok(ttlSec > 50 && ttlSec <= 60);

        // PSETEX sets key with millisecond TTL and expires accurately
        engine.psetex('ephemeral', 35, 'flash');
        assert.equal(engine.get('ephemeral')?.toString(), 'flash');
        assert.ok(engine.pttl('ephemeral') > 0);

        await new Promise((r) => setTimeout(r, 55));
        assert.equal(engine.get('ephemeral'), null);

        // SETNX succeeds once key has expired
        assert.equal(engine.setnx('ephemeral', 'reclaimed'), true);
        assert.equal(engine.get('ephemeral')?.toString(), 'reclaimed');

        // Invalid TTL rejections
        assert.throws(() => engine.setex('bad', 0, 'v'), /invalid expire time/);
        assert.throws(() => engine.setex('bad', -5, 'v'), /invalid expire time/);
        assert.throws(() => engine.setex('bad', 1.5, 'v'), /invalid expire time/);
        assert.throws(() => engine.psetex('bad', 0, 'v'), /invalid expire time/);
        assert.throws(() => engine.psetex('bad', -10, 'v'), /invalid expire time/);
      } finally {
        engine.close();
      }
    });

    test('GETRANGE and SETRANGE perform binary Buffer slicing, zero-padding, TTL preservation, and edge clamping', () => {
      const engine = new StorageEngine();
      try {
        // Missing key returns empty buffer
        assert.deepEqual(engine.getrange('missing', 0, 10), Buffer.alloc(0));

        engine.set('greeting', 'Hello World', { px: 60000 });
        assert.equal(engine.getrange('greeting', 0, 4).toString(), 'Hello');
        assert.equal(engine.getrange('greeting', -5, -1).toString(), 'World');
        assert.equal(engine.getrange('greeting', 0, -1).toString(), 'Hello World');
        assert.equal(engine.getrange('greeting', 0, 100).toString(), 'Hello World');
        assert.equal(engine.getrange('greeting', 0, -100).toString(), 'H');
        assert.equal(engine.getrange('greeting', -100, -200).toString(), '');
        assert.equal(engine.getrange('greeting', 5, 2).toString(), '');

        // Byte-level slicing over multi-byte UTF-8 and raw binary buffers
        const raw = Buffer.from([0xde, 0xad, 0x00, 0xbe, 0xef]);
        engine.set('bin', raw);
        assert.deepEqual(engine.getrange('bin', 1, 3), Buffer.from([0xad, 0x00, 0xbe]));

        // SETRANGE empty value on missing/existing key is a strict no-op
        assert.equal(engine.setrange('no_create', 10, ''), 0);
        assert.equal(engine.exists('no_create'), 0);
        assert.equal(engine.setrange('greeting', 50, ''), 11);
        assert.equal(engine.get('greeting')?.toString(), 'Hello World');

        // SETRANGE in-place overwrite preserves TTL
        assert.equal(engine.setrange('greeting', 6, 'Redis'), 11);
        assert.equal(engine.get('greeting')?.toString(), 'Hello Redis');
        assert.ok(engine.pttl('greeting') > 50000);

        // SETRANGE zero-padding on new key and beyond current length
        assert.equal(engine.setrange('padded', 4, 'OK'), 6);
        assert.deepEqual(engine.get('padded'), Buffer.from([0, 0, 0, 0, 0x4f, 0x4b]));
        assert.equal(engine.setrange('padded', 8, '!'), 9);
        assert.deepEqual(engine.get('padded'), Buffer.from([0, 0, 0, 0, 0x4f, 0x4b, 0, 0, 0x21]));

        // Validation & WRONGTYPE
        assert.throws(() => engine.setrange('padded', -1, 'x'), /offset is out of range/);
        engine.rpush('listkey', 'a');
        assert.throws(() => engine.getrange('listkey', 0, 1), WrongTypeError);
        assert.throws(() => engine.setrange('listkey', 0, 'x'), WrongTypeError);
      } finally {
        engine.close();
      }
    });

    test('INCRBYFLOAT and HINCRBYFLOAT handle finite float precision, TTL preservation, and errors', () => {
      const engine = new StorageEngine();
      try {
        // String INCRBYFLOAT
        assert.equal(engine.incrbyfloat('balance', '0.1'), '0.1');
        assert.equal(engine.incrbyfloat('balance', '0.2'), '0.3');
        assert.equal(engine.incrbyfloat('balance', '-0.3'), '0');

        engine.set('sci', '5.0e3', { px: 60000 });
        assert.equal(engine.incrbyfloat('sci', '2.0e2'), '5200');
        assert.ok(engine.pttl('sci') > 50000);

        // Strict finite float validation & overflow checks
        assert.throws(() => engine.incrbyfloat('balance', 'NaN'), /not a valid float/);
        assert.throws(() => engine.incrbyfloat('balance', 'Infinity'), /not a valid float/);
        assert.throws(() => engine.incrbyfloat('balance', '-inf'), /not a valid float/);
        assert.throws(() => engine.incrbyfloat('balance', ' 1.5'), /not a valid float/);
        assert.throws(() => engine.incrbyfloat('balance', '0x10'), /not a valid float/);
        assert.throws(() => engine.incrbyfloat('balance', 'abc'), /not a valid float/);

        engine.set('nonnum', 'hello');
        assert.throws(() => engine.incrbyfloat('nonnum', '1.5'), /not a valid float/);

        engine.set('huge', '1e308');
        assert.throws(() => engine.incrbyfloat('huge', '1e308'), /NaN or Infinity/);

        // Hash HINCRBYFLOAT
        assert.equal(engine.hincrbyfloat('metrics', 'latency', '10.50'), '10.5');
        assert.equal(engine.hincrbyfloat('metrics', 'latency', '0.1'), '10.6');
        engine.pexpire('metrics', 60000);
        assert.equal(engine.hincrbyfloat('metrics', 'latency', '-10.6'), '0');
        assert.ok(engine.pttl('metrics') > 50000);

        engine.hset('metrics', 'sci', '5.0e3');
        assert.equal(engine.hincrbyfloat('metrics', 'sci', '2.0e2'), '5200');

        engine.hset('metrics', 'label', 'not-a-float');
        assert.throws(() => engine.hincrbyfloat('metrics', 'label', '1.0'), /hash value is not a float/);
        assert.throws(() => engine.hincrbyfloat('metrics', 'latency', 'Infinity'), /not a valid float/);

        engine.hset('metrics', 'max', '1e308');
        assert.throws(() => engine.hincrbyfloat('metrics', 'max', '1e308'), /NaN or Infinity/);

        // WRONGTYPE checks
        engine.rpush('a_list', '1');
        assert.throws(() => engine.incrbyfloat('a_list', '1.0'), WrongTypeError);
        assert.throws(() => engine.hincrbyfloat('a_list', 'f', '1.0'), WrongTypeError);
      } finally {
        engine.close();
      }
    });
  });

  describe('AOF Persistence & Keyspace Events Suite', () => {
    test('persists, replays, compacts, and emits keyspace events for string & hash extensions', async () => {
      const tmpAof = path.join(os.tmpdir(), `resp_kv_strhash_ext_${Date.now()}_${process.pid}.aof`);
      const pubsub = new PubSubHub();
      const notifier = new KeyspaceNotifier(pubsub, 'KE$hg');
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
        engine.setnx('s:nx', 'first');
        engine.setex('s:ex', 120, 'with_ttl');
        engine.psetex('s:px', 120000, 'with_pttl');
        engine.setrange('s:pad', 3, 'XYZ');
        engine.incrbyfloat('s:flt', '1.25');
        engine.hincrbyfloat('h:flt', 'score', '3.75');

        // Verify keyspace events
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:s:nx' && e.payload === 'set'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:s:ex' && e.payload === 'expire'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:s:px' && e.payload === 'expire'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:s:pad' && e.payload === 'setrange'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:s:flt' && e.payload === 'incrbyfloat'));
        assert.ok(events.some((e) => e.channel === '__keyspace@0__:h:flt' && e.payload === 'hincrbyfloat'));

        // Also append raw commands directly into AOF to verify direct replay handlers
        const aof = engine.getAOF()!;
        aof.append(['SETNX', 'raw:nx', 'raw_val']);
        aof.append(['SETEX', 'raw:ex', '120', 'raw_ex']);
        aof.append(['PSETEX', 'raw:px', '120000', 'raw_px']);
        aof.append(['SETRANGE', 'raw:rng', '2', 'AB']);
        aof.append(['INCRBYFLOAT', 'raw:flt', '2.5']);
        aof.append(['HINCRBYFLOAT', 'raw:hflt', 'f1', '4.5']);
        engine.close();

        const recovered = new StorageEngine({
          aofEnabled: true,
          aofFilePath: tmpAof,
          aofFsyncPolicy: 'no',
        });
        try {
          assert.equal(recovered.get('s:nx')?.toString(), 'first');
          assert.equal(recovered.get('s:ex')?.toString(), 'with_ttl');
          assert.ok(recovered.ttl('s:ex') > 100);
          assert.equal(recovered.get('s:px')?.toString(), 'with_pttl');
          assert.ok(recovered.pttl('s:px') > 100000);
          assert.deepEqual(recovered.get('s:pad'), Buffer.from([0, 0, 0, 0x58, 0x59, 0x5a]));
          assert.equal(recovered.get('s:flt')?.toString(), '1.25');
          assert.equal(recovered.hget('h:flt', 'score')?.toString(), '3.75');

          assert.equal(recovered.get('raw:nx')?.toString(), 'raw_val');
          assert.equal(recovered.get('raw:ex')?.toString(), 'raw_ex');
          assert.ok(recovered.ttl('raw:ex') > 100);
          assert.equal(recovered.get('raw:px')?.toString(), 'raw_px');
          assert.deepEqual(recovered.get('raw:rng'), Buffer.from([0, 0, 0x41, 0x42]));
          assert.equal(recovered.get('raw:flt')?.toString(), '2.5');
          assert.equal(recovered.hget('raw:hflt', 'f1')?.toString(), '4.5');

          // Compact via BGREWRITEAOF and verify binary preservation
          await recovered.getAOF()!.rewrite(recovered);
          recovered.close();

          const compacted = new StorageEngine({
            aofEnabled: true,
            aofFilePath: tmpAof,
            aofFsyncPolicy: 'no',
          });
          try {
            assert.deepEqual(compacted.get('s:pad'), Buffer.from([0, 0, 0, 0x58, 0x59, 0x5a]));
            assert.equal(compacted.hget('h:flt', 'score')?.toString(), '3.75');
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

  describe('TCP Server Integration Suite (WATCH & ACL)', () => {
    test('dispatches SETNX, SETEX, PSETEX, GETRANGE, SETRANGE, INCRBYFLOAT, HINCRBYFLOAT over live TCP', async () => {
      const PORT = 16530;
      const acl = new AclManager();
      acl.setUser('ro', 'on', '>ropass', '-@all', '+@read', '~str:*');
      acl.setUser('wo', 'on', '>wopass', '-@all', '+setnx', '+setrange', '+incrbyfloat', '+hincrbyfloat', '%W~str:*', '%W~h:*');

      const server = new TCPServer({ port: PORT, host: '127.0.0.1', acl });
      await server.start();

      const c1 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const c2 = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const ro = net.createConnection({ port: PORT, host: '127.0.0.1' });
      const wo = net.createConnection({ port: PORT, host: '127.0.0.1' });
      await Promise.all([
        new Promise((r) => c1.once('connect', r)),
        new Promise((r) => c2.once('connect', r)),
        new Promise((r) => ro.once('connect', r)),
        new Promise((r) => wo.once('connect', r)),
      ]);

      const exec1 = createExecHelper(c1);
      const exec2 = createExecHelper(c2);
      const execRo = createExecHelper(ro);
      const execWo = createExecHelper(wo);

      try {
        // SETNX / SETEX / PSETEX
        let res = await exec1(['SETNX', 'str:k1', 'alpha']);
        assert.equal(res.value, 1);
        res = await exec1(['SETNX', 'str:k1', 'beta']);
        assert.equal(res.value, 0);

        res = await exec1(['SETEX', 'str:ex', '90', 'hello world']);
        assert.equal(res.value, 'OK');
        res = await exec1(['TTL', 'str:ex']);
        assert.ok(res.value > 70 && res.value <= 90);
        res = await exec1(['SETEX', 'str:ex', '0', 'bad']);
        assert.equal(res.type, 'error');

        res = await exec1(['PSETEX', 'str:px', '90000', 'hi']);
        assert.equal(res.value, 'OK');
        res = await exec1(['PTTL', 'str:px']);
        assert.ok(res.value > 70000);
        res = await exec1(['PSETEX', 'str:px', '-1', 'bad']);
        assert.equal(res.type, 'error');

        // GETRANGE & SETRANGE
        res = await exec1(['GETRANGE', 'str:ex', '0', '4']);
        assert.equal(res.value.toString(), 'hello');
        res = await exec1(['GETRANGE', 'str:ex', '-5', '-1']);
        assert.equal(res.value.toString(), 'world');

        res = await exec1(['SETRANGE', 'str:ex', '6', 'REDIS']);
        assert.equal(res.value, 11);
        res = await exec1(['GET', 'str:ex']);
        assert.equal(res.value.toString(), 'hello REDIS');
        res = await exec1(['SETRANGE', 'str:ex', '-2', 'bad']);
        assert.equal(res.type, 'error');

        // INCRBYFLOAT & HINCRBYFLOAT return bulk strings
        res = await exec1(['INCRBYFLOAT', 'str:num', '0.1']);
        assert.equal(res.type, 'bulk_string');
        assert.equal(res.value.toString(), '0.1');
        res = await exec1(['INCRBYFLOAT', 'str:num', '0.2']);
        assert.equal(res.value.toString(), '0.3');
        res = await exec1(['INCRBYFLOAT', 'str:num', 'NaN']);
        assert.equal(res.type, 'error');

        res = await exec1(['HINCRBYFLOAT', 'h:stats', 'avg', '12.5']);
        assert.equal(res.type, 'bulk_string');
        assert.equal(res.value.toString(), '12.5');
        res = await exec1(['HINCRBYFLOAT', 'h:stats', 'avg', '-2.25']);
        assert.equal(res.value.toString(), '10.25');
        res = await exec1(['HINCRBYFLOAT', 'h:stats', 'avg', 'inf']);
        assert.equal(res.type, 'error');

        // WATCH isolation: failed SETNX and empty SETRANGE do NOT abort WATCH
        await exec1(['WATCH', 'str:k1']);
        res = await exec2(['SETNX', 'str:k1', 'ignored']);
        assert.equal(res.value, 0);
        res = await exec2(['SETRANGE', 'str:k1', '10', '']);
        assert.equal(res.value, 5);
        await exec1(['MULTI']);
        await exec1(['SET', 'str:k1', 'committed']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'array');
        assert.equal(res.value.length, 1);

        // WATCH abort on INCRBYFLOAT and HINCRBYFLOAT
        await exec1(['WATCH', 'str:num']);
        res = await exec2(['INCRBYFLOAT', 'str:num', '1.5']);
        assert.equal(res.value.toString(), '1.8');
        await exec1(['MULTI']);
        await exec1(['SET', 'str:num', 'aborted']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');

        await exec1(['WATCH', 'h:stats']);
        res = await exec2(['HINCRBYFLOAT', 'h:stats', 'avg', '0.5']);
        assert.equal(res.value.toString(), '10.75');
        await exec1(['MULTI']);
        await exec1(['HSET', 'h:stats', 'avg', '0']);
        res = await exec1(['EXEC']);
        assert.equal(res.type, 'null');

        // ACL enforcement: ro can GETRANGE, denied writes; wo (%W~) allowed SETNX/SETRANGE, denied readwrite INCRBYFLOAT/HINCRBYFLOAT
        res = await execRo(['AUTH', 'ro', 'ropass']);
        assert.equal(res.value, 'OK');
        res = await execRo(['GETRANGE', 'str:ex', '0', '4']);
        assert.equal(res.value.toString(), 'hello');
        res = await execRo(['SETRANGE', 'str:ex', '0', 'X']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);

        res = await execWo(['AUTH', 'wo', 'wopass']);
        assert.equal(res.value, 'OK');
        res = await execWo(['SETNX', 'str:wo_new', 'ok']);
        assert.equal(res.value, 1);
        res = await execWo(['SETRANGE', 'str:wo_new', '2', '!']);
        assert.equal(res.value, 3);
        res = await execWo(['INCRBYFLOAT', 'str:num', '1']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
        res = await execWo(['HINCRBYFLOAT', 'h:stats', 'avg', '1']);
        assert.equal(res.type, 'error');
        assert.match(res.value, /NOPERM/);
      } finally {
        c1.destroy();
        c2.destroy();
        ro.destroy();
        wo.destroy();
        await server.stop();
      }
    });
  });
});
