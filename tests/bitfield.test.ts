import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import net from 'node:net';
import { BitmapHelper, type BitfieldOp } from '../src/storage/bitmap.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { WrongTypeError } from '../src/storage/types.ts';
import { OOMError } from '../src/eviction/types.ts';
import { RDBEncoder, RDBDecoder } from '../src/storage/rdb.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';

describe('BITFIELD & BITFIELD_RO Suite', () => {
  describe('BitmapHelper.bitfield Unit Tests', () => {
    test('parses valid encodings and offsets and rejects invalid ones', () => {
      assert.deepStrictEqual(BitmapHelper.parseBitfieldEncoding('i8'), { signed: true, bits: 8 });
      assert.deepStrictEqual(BitmapHelper.parseBitfieldEncoding('u63'), { signed: false, bits: 63 });
      assert.deepStrictEqual(BitmapHelper.parseBitfieldEncoding('i64'), { signed: true, bits: 64 });

      assert.throws(() => BitmapHelper.parseBitfieldEncoding('u64'), /Invalid bitfield type/);
      assert.throws(() => BitmapHelper.parseBitfieldEncoding('i65'), /Invalid bitfield type/);
      assert.throws(() => BitmapHelper.parseBitfieldEncoding('i0'), /Invalid bitfield type/);
      assert.throws(() => BitmapHelper.parseBitfieldEncoding('f16'), /Invalid bitfield type/);

      assert.strictEqual(BitmapHelper.parseBitfieldOffset('0', 8), 0);
      assert.strictEqual(BitmapHelper.parseBitfieldOffset('#3', 8), 24);
      assert.throws(() => BitmapHelper.parseBitfieldOffset('-1', 8), /not an integer or out of range/);
      assert.throws(() => BitmapHelper.parseBitfieldOffset('#-2', 8), /not an integer or out of range/);
    });

    test('supports SET, GET, INCRBY with big-endian layout and unaligned offsets', () => {
      const source = Buffer.alloc(0);
      const ops: BitfieldOp[] = [
        { type: 'SET', encoding: { signed: false, bits: 4 }, offset: 0, value: 0b1010n },
        { type: 'SET', encoding: { signed: false, bits: 4 }, offset: 4, value: 0b0101n },
        { type: 'GET', encoding: { signed: false, bits: 8 }, offset: 0 },
        { type: 'INCRBY', encoding: { signed: true, bits: 5 }, offset: 2, increment: 3n },
        { type: 'GET', encoding: { signed: true, bits: 5 }, offset: 2 },
      ];

      const res = BitmapHelper.bitfield(source, ops);
      assert.strictEqual(res.mutated, true);
      assert.strictEqual(source.length, 0); // Original buffer untouched
      // First 2 nibbles: 1010 0101 = 0xA5 (165).
      // Bits 2..6 of 0xA5 are 10010 (signed 5-bit = -14); -14 + 3 = -11 (10101).
      assert.deepStrictEqual(res.results, [0, 0, 0xa5, -11, -11]);
      assert.strictEqual(BitmapHelper.getBit(res.buffer, 0), 1);
      assert.strictEqual(BitmapHelper.getBit(res.buffer, 2), 1);
      assert.strictEqual(BitmapHelper.getBit(res.buffer, 3), 0);
      assert.strictEqual(BitmapHelper.getBit(res.buffer, 4), 1);
    });

    test('handles OVERFLOW WRAP, SAT, and FAIL modes mid-command', () => {
      const ops: BitfieldOp[] = [
        // Default WRAP on u4: 15 + 2 = 17 -> 1
        { type: 'SET', encoding: { signed: false, bits: 4 }, offset: 0, value: 15n },
        { type: 'INCRBY', encoding: { signed: false, bits: 4 }, offset: 0, increment: 2n },
        // Switch to SAT on i4 (range -8..7): 6 + 5 -> 7, -6 - 5 -> -8
        { type: 'OVERFLOW', mode: 'SAT' },
        { type: 'SET', encoding: { signed: true, bits: 4 }, offset: 4, value: 6n },
        { type: 'INCRBY', encoding: { signed: true, bits: 4 }, offset: 4, increment: 5n },
        { type: 'SET', encoding: { signed: true, bits: 4 }, offset: 4, value: -100n },
        // Switch to FAIL on u4: out-of-range returns null without mutation
        { type: 'OVERFLOW', mode: 'FAIL' },
        { type: 'SET', encoding: { signed: false, bits: 4 }, offset: 8, value: 16n },
        { type: 'INCRBY', encoding: { signed: false, bits: 4 }, offset: 0, increment: 20n },
        { type: 'GET', encoding: { signed: false, bits: 4 }, offset: 0 },
      ];

      const res = BitmapHelper.bitfield(Buffer.alloc(0), ops);
      assert.strictEqual(res.mutated, true);
      assert.deepStrictEqual(res.results, [0, 1, 0, 7, 7, null, null, 1]);
      // Offset 8 failed, so buffer only expanded to 1 byte (offsets 0..7)
      assert.strictEqual(res.buffer.length, 1);
    });

    test('supports full 64-bit signed (i64) and 63-bit unsigned (u63) BigInt values', () => {
      const maxI64 = 9223372036854775807n;
      const minI64 = -9223372036854775808n;
      const maxU63 = (1n << 63n) - 1n;

      const res = BitmapHelper.bitfield(Buffer.alloc(0), [
        { type: 'SET', encoding: { signed: true, bits: 64 }, offset: 0, value: maxI64 },
        { type: 'INCRBY', encoding: { signed: true, bits: 64 }, offset: 0, increment: 1n },
        { type: 'GET', encoding: { signed: true, bits: 64 }, offset: 0 },
        { type: 'SET', encoding: { signed: false, bits: 63 }, offset: 64, value: maxU63 },
        { type: 'GET', encoding: { signed: false, bits: 63 }, offset: 64 },
      ]);

      assert.strictEqual(res.results[0], 0);
      assert.strictEqual(res.results[1], minI64);
      assert.strictEqual(res.results[2], minI64);
      assert.strictEqual(res.results[3], 0);
      assert.strictEqual(res.results[4], maxU63);
    });
  });

  describe('StorageEngine & Persistence BITFIELD Tests', () => {
    test('preserves TTL, avoids creating key on read-only/FAIL, and enforces WrongType & OOM', () => {
      const engine = new StorageEngine();

      // Read-only GET on missing key should not create it
      const ro = engine.bitfieldDetailed('missing', [
        { type: 'GET', encoding: { signed: false, bits: 8 }, offset: 0 },
      ]);
      assert.strictEqual(ro.mutated, false);
      assert.deepStrictEqual(ro.results, [0]);
      assert.strictEqual(engine.exists('missing'), 0);

      // All-FAIL should not create key
      const failOnly = engine.bitfieldDetailed('missing', [
        { type: 'OVERFLOW', mode: 'FAIL' },
        { type: 'SET', encoding: { signed: false, bits: 4 }, offset: 0, value: 99n },
      ]);
      assert.strictEqual(failOnly.mutated, false);
      assert.deepStrictEqual(failOnly.results, [null]);
      assert.strictEqual(engine.exists('missing'), 0);

      // Existing key preserves TTL on BITFIELD mutation
      engine.set('bf_ttl', Buffer.from([0x01]), { px: 5000 });
      const mutated = engine.bitfieldDetailed('bf_ttl', [
        { type: 'INCRBY', encoding: { signed: false, bits: 8 }, offset: 0, increment: 4n },
      ]);
      assert.strictEqual(mutated.mutated, true);
      assert.deepStrictEqual(mutated.results, [5]);
      const pttl = engine.pttl('bf_ttl');
      assert.ok(pttl > 0 && pttl <= 5000);

      // WrongTypeError on non-string key
      engine.lpush('list_key', 'item');
      assert.throws(
        () => engine.bitfield('list_key', [{ type: 'GET', encoding: { signed: false, bits: 8 }, offset: 0 }]),
        WrongTypeError
      );

      // OOM rollback under noeviction
      const oomEngine = new StorageEngine({ maxmemory: 128, evictionPolicy: 'noeviction' });
      assert.throws(
        () =>
          oomEngine.bitfield('huge_bf', [
            { type: 'SET', encoding: { signed: false, bits: 8 }, offset: 8192, value: 1n },
          ]),
        OOMError
      );
      assert.strictEqual(oomEngine.exists('huge_bf'), 0);
    });

    test('persists BITFIELD mutations across AOF replay, BGREWRITEAOF, RDB, and DUMP/RESTORE', async () => {
      const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'resp-bf-'));
      const aofPath = path.join(tmpDir, 'appendonly.aof');
      const rdbPath = path.join(tmpDir, 'dump.rdb');

      try {
        // 1. AOF + BGREWRITEAOF
        const engine1 = new StorageEngine({
          aofEnabled: true,
          aofFilePath: aofPath,
          aofFsyncPolicy: 'always',
        });
        engine1.bitfield('counters', [
          { type: 'SET', encoding: { signed: false, bits: 16 }, offset: 0, value: 1000n },
          { type: 'INCRBY', encoding: { signed: true, bits: 8 }, offset: 16, increment: -5n },
        ]);
        await engine1.getAOF()!.rewrite(engine1);

        // DUMP / RESTORE roundtrip
        const dumped = engine1.dump('counters');
        assert.ok(dumped !== null);
        engine1.restore('counters_copy', 0, dumped);
        assert.deepStrictEqual(
          engine1.bitfield('counters_copy', [
            { type: 'GET', encoding: { signed: false, bits: 16 }, offset: 0 },
            { type: 'GET', encoding: { signed: true, bits: 8 }, offset: 16 },
          ]),
          [1000, -5]
        );

        // RDB save & reload
        RDBEncoder.save(rdbPath, engine1);
        engine1.close();

        const engine2 = new StorageEngine({
          aofEnabled: true,
          aofFilePath: aofPath,
          aofFsyncPolicy: 'always',
        });
        assert.deepStrictEqual(
          engine2.bitfield('counters', [
            { type: 'GET', encoding: { signed: false, bits: 16 }, offset: 0 },
            { type: 'GET', encoding: { signed: true, bits: 8 }, offset: 16 },
          ]),
          [1000, -5]
        );
        engine2.close();

        const engine3 = new StorageEngine();
        assert.strictEqual(RDBDecoder.load(rdbPath, engine3), true);
        assert.deepStrictEqual(
          engine3.bitfield('counters_copy', [
            { type: 'GET', encoding: { signed: false, bits: 16 }, offset: 0 },
            { type: 'GET', encoding: { signed: true, bits: 8 }, offset: 16 },
          ]),
          [1000, -5]
        );
        engine3.close();
      } finally {
        fs.rmSync(tmpDir, { recursive: true, force: true });
      }
    });
  });

  describe('Server TCP BITFIELD & BITFIELD_RO Integration', () => {
    test('executes BITFIELD, BITFIELD_RO, OCC WATCH, and error handling over TCP', async () => {
      const server = new TCPServer({ port: 16495 });
      await server.start();

      const createClient = () => {
        const socket = net.createConnection({ port: 16495, host: '127.0.0.1' });
        const parser = new RESPParser();
        const responses: any[] = [];
        socket.on('data', (chunk) => {
          parser.feed(chunk);
          responses.push(...parser.parse());
        });
        const sendAndWait = async (cmds: string[]): Promise<any> => {
          const target = responses.length + 1;
          let payload = `*${cmds.length}\r\n`;
          for (const c of cmds) {
            payload += `$${Buffer.byteLength(c)}\r\n${c}\r\n`;
          }
          socket.write(payload);
          while (responses.length < target) {
            await new Promise((r) => setTimeout(r, 5));
          }
          return responses[target - 1];
        };
        return { socket, sendAndWait };
      };

      const c1 = createClient();
      const c2 = createClient();

      try {
        // Empty BITFIELD returns empty array and does not create key
        const emptyRes = await c1.sendAndWait(['BITFIELD', 'bf_tcp']);
        assert.strictEqual(emptyRes.type, 'array');
        assert.deepStrictEqual(emptyRes.value, []);

        // Combined SET, INCRBY, OVERFLOW, #offset
        const bfRes = await c1.sendAndWait([
          'BITFIELD',
          'bf_tcp',
          'SET', 'u8', '#0', '200',
          'OVERFLOW', 'SAT',
          'INCRBY', 'u8', '#0', '100',
          'OVERFLOW', 'FAIL',
          'INCRBY', 'u8', '#0', '1',
          'GET', 'u8', '#0',
        ]);
        assert.strictEqual(bfRes.type, 'array');
        assert.strictEqual(bfRes.value[0].value, 0);
        assert.strictEqual(bfRes.value[1].value, 255);
        assert.strictEqual(bfRes.value[2].type, 'null');
        assert.strictEqual(bfRes.value[3].value, 255);

        // BITFIELD_RO reads cleanly and rejects mutating subcommands
        const roRes = await c1.sendAndWait(['BITFIELD_RO', 'bf_tcp', 'GET', 'u8', '#0']);
        assert.strictEqual(roRes.type, 'array');
        assert.strictEqual(roRes.value[0].value, 255);

        const roErr = await c1.sendAndWait(['BITFIELD_RO', 'bf_tcp', 'SET', 'u8', '#0', '1']);
        assert.strictEqual(roErr.type, 'error');
        assert.match(roErr.value, /BITFIELD_RO only supports the GET subcommand/);

        // Invalid encoding (u64) and syntax errors
        const u64Err = await c1.sendAndWait(['BITFIELD', 'bf_tcp', 'GET', 'u64', '0']);
        assert.strictEqual(u64Err.type, 'error');
        assert.match(u64Err.value, /Invalid bitfield type/);

        // OCC WATCH: read-only BITFIELD does not abort WATCH; mutating BITFIELD aborts WATCH
        assert.strictEqual((await c1.sendAndWait(['WATCH', 'bf_tcp'])).value, 'OK');
        await c2.sendAndWait(['BITFIELD', 'bf_tcp', 'GET', 'u8', '#0']);
        assert.strictEqual((await c1.sendAndWait(['MULTI'])).value, 'OK');
        await c1.sendAndWait(['BITFIELD', 'bf_tcp', 'GET', 'u8', '#0']);
        const execOk = await c1.sendAndWait(['EXEC']);
        assert.strictEqual(execOk.type, 'array');
        assert.strictEqual(execOk.value[0].value[0].value, 255);

        assert.strictEqual((await c1.sendAndWait(['WATCH', 'bf_tcp'])).value, 'OK');
        await c2.sendAndWait(['BITFIELD', 'bf_tcp', 'SET', 'u8', '#0', '42']);
        assert.strictEqual((await c1.sendAndWait(['MULTI'])).value, 'OK');
        await c1.sendAndWait(['BITFIELD', 'bf_tcp', 'GET', 'u8', '#0']);
        const execAborted = await c1.sendAndWait(['EXEC']);
        assert.strictEqual(execAborted.type, 'null');
      } finally {
        c1.socket.end();
        c2.socket.end();
        await server.stop();
      }
    });
  });
});
