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

describe('Stream Extensions (XDEL, XTRIM MAXLEN/MINID, XINFO STREAM)', () => {
  test('StorageEngine XDEL, XTRIM MAXLEN/MINID, and XINFO STREAM lifecycle & error checks', () => {
    const engine = new StorageEngine();
    try {
      engine.xadd('events', '100-0', [['k', Buffer.from('v1')]]);
      engine.xadd('events', '200-0', [['k', Buffer.from('v2')]]);
      engine.xadd('events', '300-0', [['k', Buffer.from('v3')]]);
      engine.xadd('events', '400-0', [['k', Buffer.from('v4')]]);
      engine.xadd('events', '500-0', [['k', Buffer.from('v5')]]);

      assert.equal(engine.xdel('events', '200-0', '999-0'), 1);
      assert.equal(engine.xlen('events'), 4);

      assert.equal(engine.xtrim('events', 'MINID', '300-0', true), 1);
      assert.equal(engine.xlen('events'), 3);

      assert.equal(engine.xtrim('events', 'MAXLEN', 2, true), 1);
      assert.equal(engine.xlen('events'), 2);

      const info = engine.xinfoStream('events');
      assert.equal(info.length, 2);
      assert.equal(info['last-generated-id'], '500-0');
      assert.equal(info['entries-added'], 5);
      assert.equal(info['first-entry']?.id, '400-0');
      assert.equal(info['last-entry']?.id, '500-0');

      assert.throws(() => engine.xinfoStream('nonexistent'), /no such key/);
      engine.set('notastream', 'val');
      assert.throws(() => engine.xdel('notastream', '1-0'), WrongTypeError);
      assert.throws(() => engine.xtrim('notastream', 'MAXLEN', 1), WrongTypeError);
      assert.throws(() => engine.xinfoStream('notastream'), WrongTypeError);
    } finally {
      engine.close();
    }
  });

  test('AOF replay recovers XDEL and XTRIM MAXLEN/MINID accurately', () => {
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'resp-stream-aof-'));
    const aofPath = path.join(tmpDir, 'appendonly.aof');
    const engine1 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    try {
      engine1.xadd('s', '10-0', [['a', Buffer.from('1')]]);
      engine1.xadd('s', '20-0', [['a', Buffer.from('2')]]);
      engine1.xadd('s', '30-0', [['a', Buffer.from('3')]]);
      engine1.xadd('s', '40-0', [['a', Buffer.from('4')]]);
      engine1.xdel('s', '20-0');
      engine1.xtrim('s', 'MINID', '30-0', true);
    } finally {
      engine1.close();
    }

    const engine2 = new StorageEngine({
      aofEnabled: true,
      aofFilePath: aofPath,
      aofFsyncPolicy: 'always',
    });
    try {
      assert.equal(engine2.xlen('s'), 2);
      const info = engine2.xinfoStream('s');
      assert.equal(info['first-entry']?.id, '30-0');
      assert.equal(info['last-entry']?.id, '40-0');
    } finally {
      engine2.close();
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test('ACL permissions and live TCP integration for XDEL, XTRIM, and XINFO STREAM', async () => {
    const xinfoRes = extractCommandResources('XINFO', ['XINFO', 'STREAM', 'mystream']);
    assert.equal(xinfoRes.subcommand, 'STREAM');
    assert.deepEqual(xinfoRes.keys, [{ key: 'mystream', mode: 'read' }]);

    const acl = new AclManager();
    acl.setUser('stream_ro', 'on', '>pw', '~*', '-@all', '+@stream', '-@write');
    assert.equal(acl.checkPermission('stream_ro', 'XINFO', 'STREAM', xinfoRes.keys).allowed, true);
    assert.equal(acl.checkPermission('stream_ro', 'XDEL', undefined, [{ key: 'mystream', mode: 'write' }]).allowed, false);

    const server = new TCPServer({ port: 16562 });
    await server.start();
    const sock = net.createConnection({ port: 16562, host: '127.0.0.1' });
    await new Promise<void>((res) => sock.once('connect', res));
    const exec = createExecHelper(sock);

    try {
      await exec(['XADD', 'st', '100-0', 'msg', 'one']);
      await exec(['XADD', 'st', '200-0', 'msg', 'two']);
      await exec(['XADD', 'st', '300-0', 'msg', 'three']);
      await exec(['XADD', 'st', '400-0', 'msg', 'four']);

      const delRes = await exec(['XDEL', 'st', '200-0']);
      assert.equal(delRes.value, 1);

      const trimRes = await exec(['XTRIM', 'st', 'MAXLEN', '=', '2']);
      assert.equal(trimRes.value, 1);

      const infoRes = await exec(['XINFO', 'STREAM', 'st']);
      assert.equal(infoRes.type, 'array');
      const map = new Map<string, any>();
      for (let i = 0; i < infoRes.value.length; i += 2) {
        map.set(infoRes.value[i].value.toString('utf8'), infoRes.value[i + 1]);
      }
      assert.equal(map.get('length').value, 2);
      assert.equal(map.get('last-generated-id').value.toString('utf8'), '400-0');
      assert.equal(map.get('entries-added').value, 4);
      assert.equal(map.get('first-entry').value[0].value.toString('utf8'), '300-0');
      assert.equal(map.get('last-entry').value[0].value.toString('utf8'), '400-0');
    } finally {
      sock.destroy();
      await server.stop();
    }
  });
});
