import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { PubSubHub } from '../src/pubsub/hub.ts';
import {
  KeyspaceNotifier,
  KeyspaceFlagBits,
  KEYSPACE_ALL_MASK,
  parseKeyspaceFlags,
  serializeKeyspaceFlags,
  normalizeKeyspaceFlags,
  decodeKeyspaceFlags,
  formatKeyspaceChannel,
  formatKeyeventChannel,
} from '../src/pubsub/keyspace.ts';
import type { Subscriber } from '../src/pubsub/types.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import type { RESPValue } from '../src/resp/types.ts';
import { StorageEngine } from '../src/storage/engine.ts';
import { OOMError } from '../src/eviction/types.ts';
import { TCPServer } from '../src/server.ts';

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

class MockSubscriber implements Subscriber {
  public id: string;
  public frames: Buffer[] = [];

  constructor(id: string) {
    this.id = id;
  }

  public write(data: Buffer): boolean {
    this.frames.push(data);
    return true;
  }

  public decodeMessages(): Array<{ kind: string; pattern?: string; channel: string; message: string }> {
    const parser = new RESPParser();
    for (const frame of this.frames) {
      parser.feed(frame);
    }
    return parser.parse().map((item) => {
      assert.equal(item.type, 'array');
      const arr = item.value as any[];
      const kind = arr[0].value.toString('utf8');
      if (kind === 'pmessage') {
        return {
          kind,
          pattern: arr[1].value.toString('utf8'),
          channel: arr[2].value.toString('utf8'),
          message: arr[3].value.toString('utf8'),
        };
      }
      return {
        kind,
        channel: arr[1].value.toString('utf8'),
        message: arr[2].value.toString('utf8'),
      };
    });
  }

  public clear(): void {
    this.frames = [];
  }
}

describe('Keyspace Notifications Flag Parser & KeyspaceNotifier Unit Suite', () => {
  test('parses individual flags, empty config, and rejects invalid characters', () => {
    assert.equal(parseKeyspaceFlags(''), 0);
    assert.equal(parseKeyspaceFlags('K'), KeyspaceFlagBits.KEYSPACE);
    assert.equal(parseKeyspaceFlags('E'), KeyspaceFlagBits.KEYEVENT);
    assert.equal(parseKeyspaceFlags('g'), KeyspaceFlagBits.GENERIC);
    assert.equal(parseKeyspaceFlags('$'), KeyspaceFlagBits.STRING);
    assert.equal(parseKeyspaceFlags('l'), KeyspaceFlagBits.LIST);
    assert.equal(parseKeyspaceFlags('s'), KeyspaceFlagBits.SET);
    assert.equal(parseKeyspaceFlags('h'), KeyspaceFlagBits.HASH);
    assert.equal(parseKeyspaceFlags('z'), KeyspaceFlagBits.ZSET);
    assert.equal(parseKeyspaceFlags('x'), KeyspaceFlagBits.EXPIRED);
    assert.equal(parseKeyspaceFlags('e'), KeyspaceFlagBits.EVICTED);
    assert.equal(parseKeyspaceFlags('m'), KeyspaceFlagBits.MISSED);

    for (const bad of ['k', 'a', 'Z', ' ', 'KE!', 'toString', 'Q']) {
      assert.throws(() => parseKeyspaceFlags(bad), /Invalid argument/);
    }
  });

  test('expands A alias without m/K/E and serializes flags canonically', () => {
    const aliasMask = parseKeyspaceFlags('A');
    assert.equal(aliasMask, KEYSPACE_ALL_MASK);
    assert.equal((aliasMask & KeyspaceFlagBits.KEYSPACE) !== 0, false);
    assert.equal((aliasMask & KeyspaceFlagBits.KEYEVENT) !== 0, false);
    assert.equal((aliasMask & KeyspaceFlagBits.MISSED) !== 0, false);

    assert.equal(serializeKeyspaceFlags(0), '');
    assert.equal(normalizeKeyspaceFlags('g$lshzxe'), 'A');
    assert.equal(normalizeKeyspaceFlags('KEg$lshzxe'), 'KEA');
    assert.equal(normalizeKeyspaceFlags('EK'), 'KE');
    assert.equal(normalizeKeyspaceFlags('mAKE'), 'KEAm');
    assert.equal(normalizeKeyspaceFlags('KK$$ggz'), 'Kg$z');
    assert.equal(normalizeKeyspaceFlags('g$lshzx'), 'g$lshzx');

    const decoded = decodeKeyspaceFlags('KEAm');
    assert.deepEqual(decoded, {
      keyspace: true,
      keyevent: true,
      generic: true,
      string: true,
      list: true,
      set: true,
      hash: true,
      zset: true,
      expired: true,
      evicted: true,
      missed: true,
    });

    const decodedEmpty = decodeKeyspaceFlags('');
    assert.deepEqual(decodedEmpty, {
      keyspace: false,
      keyevent: false,
      generic: false,
      string: false,
      list: false,
      set: false,
      hash: false,
      zset: false,
      expired: false,
      evicted: false,
      missed: false,
    });
  });

  test('formats __keyspace@0__ and __keyevent@0__ channels accurately', () => {
    assert.equal(formatKeyspaceChannel('user:42'), '__keyspace@0__:user:42');
    assert.equal(formatKeyeventChannel('expired'), '__keyevent@0__:expired');
    assert.equal(formatKeyspaceChannel('session', 3), '__keyspace@3__:session');
    assert.equal(formatKeyeventChannel('evicted', 3), '__keyevent@3__:evicted');
  });

  test('enforces channel mode (K/E) and category filtering when routing to PubSubHub', () => {
    const hub = new PubSubHub();
    const ksSub = new MockSubscriber('ks-sub');
    const keSub = new MockSubscriber('ke-sub');
    const patSub = new MockSubscriber('pat-sub');

    hub.subscribe(ksSub, '__keyspace@0__:alpha');
    hub.subscribe(keSub, '__keyevent@0__:set', '__keyevent@0__:missed');
    hub.psubscribe(patSub, '__key*__:*');

    const notifier = new KeyspaceNotifier(hub);
    assert.equal(notifier.getConfig(), '');
    assert.equal(notifier.isEnabled(), false);
    assert.equal(notifier.notify('string', 'set', 'alpha'), 0);

    // Channel mode without event flags does not emit
    notifier.setConfig('KE');
    assert.equal(notifier.isEnabled(), false);
    assert.equal(notifier.notify('string', 'set', 'alpha'), 0);

    // Event flags without K or E do not emit
    notifier.setConfig('A');
    assert.equal(notifier.isEnabled(), false);
    assert.equal(notifier.notify('string', 'set', 'alpha'), 0);
    assert.equal(patSub.frames.length, 0);

    // K only: publishes solely to __keyspace@0__:<key>
    notifier.setConfig('K$');
    assert.equal(notifier.isEnabled(), true);
    assert.equal(notifier.shouldNotify('string'), true);
    assert.equal(notifier.shouldNotify('hash'), false);
    assert.equal(notifier.notify('hash', 'hset', 'alpha'), 0);
    assert.equal(notifier.notify('string', 'set', 'alpha'), 2); // ksSub + patSub

    assert.deepEqual(ksSub.decodeMessages(), [
      { kind: 'message', channel: '__keyspace@0__:alpha', message: 'set' },
    ]);
    assert.deepEqual(keSub.decodeMessages(), []);
    assert.deepEqual(patSub.decodeMessages(), [
      {
        kind: 'pmessage',
        pattern: '__key*__:*',
        channel: '__keyspace@0__:alpha',
        message: 'set',
      },
    ]);

    ksSub.clear();
    keSub.clear();
    patSub.clear();

    // E only: publishes solely to __keyevent@0__:<event>
    notifier.setConfig('E$');
    assert.equal(notifier.notify('string', 'set', 'alpha'), 2); // keSub + patSub
    assert.deepEqual(ksSub.decodeMessages(), []);
    assert.deepEqual(keSub.decodeMessages(), [
      { kind: 'message', channel: '__keyevent@0__:set', message: 'alpha' },
    ]);

    ksSub.clear();
    keSub.clear();
    patSub.clear();

    // KEA includes module/expired/evicted, excludes missed unless m is added
    notifier.setConfig('KEA');
    assert.equal(notifier.getConfig(), 'KEA');
    assert.equal(notifier.shouldNotify('module'), true);
    assert.equal(notifier.shouldNotify('expired'), true);
    assert.equal(notifier.shouldNotify('evicted'), true);
    assert.equal(notifier.shouldNotify('missed'), false);
    assert.equal(notifier.notify('missed', 'missed', 'alpha'), 0);

    // Adding m enables missed notifications while preserving KEA normalization
    assert.equal(notifier.setConfig('mAKE'), 'KEAm');
    assert.equal(notifier.shouldNotify('missed'), true);
    assert.equal(notifier.notify('missed', 'missed', 'alpha'), 4); // ksSub + keSub + 2x patSub
    assert.deepEqual(ksSub.decodeMessages(), [
      { kind: 'message', channel: '__keyspace@0__:alpha', message: 'missed' },
    ]);
    assert.deepEqual(keSub.decodeMessages(), [
      { kind: 'message', channel: '__keyevent@0__:missed', message: 'alpha' },
    ]);

    // Clearing config disables notifications immediately
    assert.equal(notifier.setConfig(''), '');
    assert.equal(notifier.isEnabled(), false);
    assert.equal(notifier.notify('string', 'set', 'alpha'), 0);
  });
});

describe('StorageEngine Keyspace Notifications Suite', () => {
  test('emits notifications for string, generic, collection, stream, and JSON operations', () => {
    const hub = new PubSubHub();
    const ksAll = new MockSubscriber('ks-all');
    const keAll = new MockSubscriber('ke-all');
    hub.psubscribe(ksAll, '__keyspace@0__:*');
    hub.psubscribe(keAll, '__keyevent@0__:*');

    const notifier = new KeyspaceNotifier(hub, 'KEA');
    const engine = new StorageEngine({ keyspaceNotifier: notifier });

    try {
      // String & generic ops
      assert.equal(engine.set('str', 'hello'), true);
      assert.equal(engine.set('str', 'ignored', { nx: true }), false); // No event on failed NX
      assert.equal(engine.set('str', 'world', { ex: 30 }), true); // set + expire
      assert.equal(engine.incr('counter'), 1);
      assert.equal(engine.append('str', '!'), 6);
      assert.equal(engine.persist('str'), true);
      assert.equal(engine.del('str', 'nonexistent'), 1);

      // Hash ops (emptying deletes key -> hdel + del)
      assert.equal(engine.hset('h1', 'f1', 'v1'), 1);
      assert.equal(engine.hincrby('h1', 'n', 5), 5);
      assert.equal(engine.hdel('h1', 'f1', 'n'), 2);

      // List ops
      assert.equal(engine.lpush('l1', 'a'), 1);
      assert.equal(engine.rpush('l1', 'b'), 2);
      engine.lset('l1', 0, 'x');
      assert.equal(engine.lpop('l1')?.toString(), 'x');
      assert.equal(engine.rpop('l1')?.toString(), 'b');

      // Set ops
      assert.equal(engine.sadd('s1', 'm1', 'm2'), 2);
      assert.ok(engine.spop('s1') !== null);
      const remaining = engine.smembers('s1');
      assert.equal(engine.srem('s1', ...remaining), 1);

      // ZSet ops
      assert.equal(engine.zadd('z1', 10, 'alice'), 1);
      assert.equal(engine.zincrby('z1', 5, 'alice'), 15);
      assert.equal(engine.zpopmin('z1').length, 1);

      // Stream & JSON ops
      engine.xadd('st1', '*', [['field', Buffer.from('val')]]);
      assert.equal(engine.jsonSet('doc1', '$', '{"count":1,"tags":["a"]}'), true);
      assert.deepEqual(engine.jsonNumIncrBy('doc1', '$.count', 2), [3]);
      assert.deepEqual(engine.jsonArrAppend('doc1', '$.tags', '"b"'), [2]);
      assert.equal(engine.jsonDel('doc1', '$.tags'), 1);
      assert.equal(engine.jsonDel('doc1', '$'), 1);

      const ksEvents = ksAll.decodeMessages().map((m) => ({
        key: m.channel.replace('__keyspace@0__:', ''),
        event: m.message,
      }));
      const keEvents = keAll.decodeMessages().map((m) => ({
        event: m.channel.replace('__keyevent@0__:', ''),
        key: m.message,
      }));

      const expectedPairs: Array<[string, string]> = [
        ['str', 'set'],
        ['str', 'set'],
        ['str', 'expire'],
        ['counter', 'incrby'],
        ['str', 'append'],
        ['str', 'persist'],
        ['str', 'del'],
        ['h1', 'hset'],
        ['h1', 'hincrby'],
        ['h1', 'hdel'],
        ['h1', 'del'],
        ['l1', 'lpush'],
        ['l1', 'rpush'],
        ['l1', 'lset'],
        ['l1', 'lpop'],
        ['l1', 'rpop'],
        ['l1', 'del'],
        ['s1', 'sadd'],
        ['s1', 'spop'],
        ['s1', 'srem'],
        ['s1', 'del'],
        ['z1', 'zadd'],
        ['z1', 'zincrby'],
        ['z1', 'zpopmin'],
        ['z1', 'del'],
        ['st1', 'xadd'],
        ['doc1', 'json.set'],
        ['doc1', 'json.numincrby'],
        ['doc1', 'json.arrappend'],
        ['doc1', 'json.del'],
        ['doc1', 'json.del'],
      ];

      assert.deepEqual(
        ksEvents,
        expectedPairs.map(([key, event]) => ({ key, event }))
      );
      assert.deepEqual(
        keEvents,
        expectedPairs.map(([key, event]) => ({ event, key }))
      );
    } finally {
      engine.close();
    }
  });

  test('supports category isolation, key-miss (m), and skips AOF recovery replay', () => {
    const hub = new PubSubHub();
    const patSub = new MockSubscriber('pat-sub');
    hub.psubscribe(patSub, '__key*__:*');

    const notifier = new KeyspaceNotifier(hub, 'KE$');
    const engine = new StorageEngine({ keyspaceNotifier: notifier });

    try {
      engine.set('k1', 'v1');
      engine.hset('h1', 'f', 'v'); // filtered out under KE$
      engine.del('k1'); // filtered out under KE$
      assert.equal(engine.get('missing'), null); // filtered out without m

      assert.deepEqual(
        patSub.decodeMessages().map((m) => [m.channel, m.message]),
        [
          ['__keyspace@0__:k1', 'set'],
          ['__keyevent@0__:set', 'k1'],
        ]
      );

      patSub.clear();
      notifier.setConfig('KEm');
      assert.equal(engine.get('h1_missing'), null);
      assert.equal(engine.hget('h1', 'missing_field'), null); // key h1 exists -> not a key miss

      assert.deepEqual(
        patSub.decodeMessages().map((m) => [m.channel, m.message]),
        [
          ['__keyspace@0__:h1_missing', 'missed'],
          ['__keyevent@0__:missed', 'h1_missing'],
        ]
      );
    } finally {
      engine.close();
    }

    // Verify AOF replay on startup does not emit spurious notifications
    const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'resp-ks-aof-'));
    const aofPath = path.join(tmpDir, 'test.aof');
    try {
      const writer = new StorageEngine({ aofEnabled: true, aofFilePath: aofPath, aofFsyncPolicy: 'always' });
      writer.set('persisted', 'yes');
      writer.close();

      patSub.clear();
      notifier.setConfig('KEA');
      const recovered = new StorageEngine({
        aofEnabled: true,
        aofFilePath: aofPath,
        aofFsyncPolicy: 'no',
        keyspaceNotifier: notifier,
      });
      try {
        assert.equal(recovered.get('persisted')?.toString(), 'yes');
        assert.equal(patSub.frames.length, 0);
      } finally {
        recovered.close();
      }
    } finally {
      fs.rmSync(tmpDir, { recursive: true, force: true });
    }
  });

  test('emits expired notifications on lazy (passive) and active TTL expiration', async () => {
    const hub = new PubSubHub();
    const ksSub = new MockSubscriber('ks-exp');
    const keSub = new MockSubscriber('ke-exp');
    hub.psubscribe(ksSub, '__keyspace@0__:*');
    hub.subscribe(keSub, '__keyevent@0__:expired');

    const notifier = new KeyspaceNotifier(hub, 'KEx');
    const engine = new StorageEngine({
      activeExpireIntervalMs: 60000,
      activeExpireSampleSize: 20,
      keyspaceNotifier: notifier,
    });

    try {
      // 1. Passive (lazy) expiration on access
      engine.set('lazy_key', 'val', { px: 35 });
      assert.equal(ksSub.frames.length, 0); // 'set' is filtered out under KEx

      await sleep(60);
      assert.equal(engine.get('lazy_key'), null);

      assert.deepEqual(ksSub.decodeMessages(), [
        {
          kind: 'pmessage',
          pattern: '__keyspace@0__:*',
          channel: '__keyspace@0__:lazy_key',
          message: 'expired',
        },
      ]);
      assert.deepEqual(keSub.decodeMessages(), [
        {
          kind: 'message',
          channel: '__keyevent@0__:expired',
          message: 'lazy_key',
        },
      ]);

      ksSub.clear();
      keSub.clear();

      // 2. Active probabilistic expiration sweep
      engine.set('active_key', 'val', { px: 30 });
      await sleep(60);
      engine.activeExpireCycle();

      assert.deepEqual(ksSub.decodeMessages(), [
        {
          kind: 'pmessage',
          pattern: '__keyspace@0__:*',
          channel: '__keyspace@0__:active_key',
          message: 'expired',
        },
      ]);
      assert.deepEqual(keSub.decodeMessages(), [
        {
          kind: 'message',
          channel: '__keyevent@0__:expired',
          message: 'active_key',
        },
      ]);
    } finally {
      engine.close();
    }
  });

  test('emits evicted notifications on maxmemory eviction and suppresses events on OOM rollback', async () => {
    const hub = new PubSubHub();
    const ksSub = new MockSubscriber('ks-evict');
    const keSub = new MockSubscriber('ke-evict');
    hub.psubscribe(ksSub, '__keyspace@0__:*');
    hub.subscribe(keSub, '__keyevent@0__:evicted');

    const notifier = new KeyspaceNotifier(hub, 'KEe');
    const engine = new StorageEngine({
      maxmemory: 150,
      maxmemoryPolicy: 'allkeys-lru',
      evictionSampleSize: 10,
      keyspaceNotifier: notifier,
    });

    try {
      engine.set('k1', 'val1'); // ~70 bytes
      await sleep(15);
      engine.set('k2', 'val2'); // ~70 bytes (total ~140 <= 150)
      await sleep(15);
      assert.equal(engine.get('k1')?.toString(), 'val1'); // k2 becomes LRU
      await sleep(15);

      engine.set('k3', 'val3'); // triggers eviction of k2

      assert.equal(engine.get('k2'), null);
      assert.deepEqual(ksSub.decodeMessages(), [
        {
          kind: 'pmessage',
          pattern: '__keyspace@0__:*',
          channel: '__keyspace@0__:k2',
          message: 'evicted',
        },
      ]);
      assert.deepEqual(keSub.decodeMessages(), [
        {
          kind: 'message',
          channel: '__keyevent@0__:evicted',
          message: 'k2',
        },
      ]);

      // Verify OOM under noeviction does not emit 'set' or 'evicted'
      ksSub.clear();
      keSub.clear();
      notifier.setConfig('KEA');
      engine.getMemoryGovernor().setPolicy('noeviction');
      assert.throws(() => engine.set('k4', 'val4'), OOMError);
      assert.equal(ksSub.frames.length, 0);
      assert.equal(keSub.frames.length, 0);
    } finally {
      engine.close();
    }
  });
});

class LiveRespClient {
  public readonly socket: net.Socket;
  private readonly parser = new RESPParser();
  private readonly queue: RESPValue[] = [];
  private readonly waiters: Array<(val: RESPValue) => void> = [];

  private constructor(socket: net.Socket) {
    this.socket = socket;
    socket.on('data', (chunk) => {
      this.parser.feed(chunk);
      for (const frame of this.parser.parse()) {
        const waiter = this.waiters.shift();
        if (waiter) {
          waiter(frame);
        } else {
          this.queue.push(frame);
        }
      }
    });
  }

  public static async connect(port: number, host: string = '127.0.0.1'): Promise<LiveRespClient> {
    const socket = net.createConnection({ port, host });
    await new Promise<void>((resolve, reject) => {
      socket.once('connect', () => resolve());
      socket.once('error', reject);
    });
    return new LiveRespClient(socket);
  }

  public nextFrame(timeoutMs: number = 3000): Promise<RESPValue> {
    if (this.queue.length > 0) {
      return Promise.resolve(this.queue.shift()!);
    }
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.waiters.indexOf(onFrame);
        if (idx !== -1) this.waiters.splice(idx, 1);
        reject(new Error(`Timed out waiting for RESP frame after ${timeoutMs}ms`));
      }, timeoutMs);
      const onFrame = (val: RESPValue) => {
        clearTimeout(timer);
        resolve(val);
      };
      this.waiters.push(onFrame);
    });
  }

  public async command(...args: (string | Buffer)[]): Promise<RESPValue> {
    this.socket.write(RESPSerializer.encodeArray(args));
    return this.nextFrame();
  }

  public async readNFrames(count: number, timeoutMs: number = 3000): Promise<RESPValue[]> {
    const frames: RESPValue[] = [];
    for (let i = 0; i < count; i++) {
      frames.push(await this.nextFrame(timeoutMs));
    }
    return frames;
  }

  public pendingCount(): number {
    return this.queue.length;
  }

  public close(): void {
    this.socket.destroy();
  }
}

function decodePMessage(frame: RESPValue): { kind: string; pattern: string; channel: string; message: string } {
  assert.equal(frame.type, 'array');
  const arr = frame.value as any[];
  assert.equal(arr.length, 4);
  return {
    kind: arr[0].value.toString('utf8'),
    pattern: arr[1].value.toString('utf8'),
    channel: arr[2].value.toString('utf8'),
    message: arr[3].value.toString('utf8'),
  };
}

function decodeArrayStrings(frame: RESPValue): string[] {
  assert.equal(frame.type, 'array');
  return (frame.value as any[]).map((el) => el.value.toString('utf8'));
}

describe('TCPServer Keyspace Notifications & CONFIG Integration Suite', () => {
  test('supports CONFIG GET/SET notify-keyspace-events and live PSUBSCRIBE end-to-end delivery', async () => {
    const PORT = 16480;
    const server = new TCPServer({ port: PORT, host: '127.0.0.1' });
    await server.start();

    const cmdClient = await LiveRespClient.connect(PORT);
    const ksSub = await LiveRespClient.connect(PORT);
    const keSub = await LiveRespClient.connect(PORT);

    try {
      // 1. Default config is disabled (''), supports glob patterns and error validation
      assert.deepEqual(decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', 'notify-keyspace-events')), [
        'notify-keyspace-events',
        '',
      ]);
      assert.deepEqual(decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', 'notify-*')), [
        'notify-keyspace-events',
        '',
      ]);
      const allCfg = decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', '*'));
      assert.deepEqual(allCfg, [
        'maxmemory',
        '0',
        'maxmemory-policy',
        'noeviction',
        'notify-keyspace-events',
        '',
      ]);

      const badFlagRes = await cmdClient.command('CONFIG', 'SET', 'notify-keyspace-events', 'invalid');
      assert.equal(badFlagRes.type, 'error');

      const badParamRes = await cmdClient.command('CONFIG', 'SET', 'unknown-param', '123');
      assert.equal(badParamRes.type, 'error');

      const badArityRes = await cmdClient.command('CONFIG', 'GET');
      assert.equal(badArityRes.type, 'error');

      // 2. Subscribe to __keyspace@0__:* and __keyevent@0__:*
      const ksAck = await ksSub.command('PSUBSCRIBE', '__keyspace@0__:*');
      assert.equal(ksAck.type, 'array');
      assert.equal((ksAck.value[0] as any).value.toString('utf8'), 'psubscribe');
      assert.equal((ksAck.value[1] as any).value.toString('utf8'), '__keyspace@0__:*');
      assert.equal((ksAck.value[2] as any).value, 1);

      const keAck = await keSub.command('PSUBSCRIBE', '__keyevent@0__:*');
      assert.equal(keAck.type, 'array');
      assert.equal((keAck.value[0] as any).value.toString('utf8'), 'psubscribe');

      // While disabled, mutations emit nothing
      const setSilent = await cmdClient.command('SET', 'silent', 'v0');
      assert.equal(setSilent.type, 'simple_string');
      await sleep(25);
      assert.equal(ksSub.pendingCount(), 0);
      assert.equal(keSub.pendingCount(), 0);

      // 3. Enable KEA (via canonicalizable alias mAKE -> KEAm)
      const cfgOk = await cmdClient.command('CONFIG', 'SET', 'notify-keyspace-events', 'mAKE');
      assert.equal(cfgOk.type, 'simple_string');
      assert.equal(cfgOk.value, 'OK');
      assert.deepEqual(decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', 'notify-keyspace-events')), [
        'notify-keyspace-events',
        'KEAm',
      ]);

      // 4. Live mutations: SET with EX, HSET, LPUSH, JSON.SET, JSON.NUMINCRBY, DEL
      await cmdClient.command('SET', 'order:1', 'pending', 'EX', '30');
      await cmdClient.command('HSET', 'cart:1', 'itemA', '2');
      await cmdClient.command('LPUSH', 'queue:1', 'job1');
      await cmdClient.command('JSON.SET', 'profile:1', '$', '{"score":10}');
      await cmdClient.command('JSON.NUMINCRBY', 'profile:1', '$.score', '5');
      await cmdClient.command('DEL', 'cart:1');

      const expected = [
        ['__keyspace@0__:order:1', 'set', '__keyevent@0__:set', 'order:1'],
        ['__keyspace@0__:order:1', 'expire', '__keyevent@0__:expire', 'order:1'],
        ['__keyspace@0__:cart:1', 'hset', '__keyevent@0__:hset', 'cart:1'],
        ['__keyspace@0__:queue:1', 'lpush', '__keyevent@0__:lpush', 'queue:1'],
        ['__keyspace@0__:profile:1', 'json.set', '__keyevent@0__:json.set', 'profile:1'],
        ['__keyspace@0__:profile:1', 'json.numincrby', '__keyevent@0__:json.numincrby', 'profile:1'],
        ['__keyspace@0__:cart:1', 'del', '__keyevent@0__:del', 'cart:1'],
      ];

      const ksFrames = (await ksSub.readNFrames(expected.length)).map(decodePMessage);
      const keFrames = (await keSub.readNFrames(expected.length)).map(decodePMessage);

      for (let i = 0; i < expected.length; i++) {
        assert.equal(ksFrames[i]!.kind, 'pmessage');
        assert.equal(ksFrames[i]!.pattern, '__keyspace@0__:*');
        assert.equal(ksFrames[i]!.channel, expected[i]![0]);
        assert.equal(ksFrames[i]!.message, expected[i]![1]);

        assert.equal(keFrames[i]!.kind, 'pmessage');
        assert.equal(keFrames[i]!.pattern, '__keyevent@0__:*');
        assert.equal(keFrames[i]!.channel, expected[i]![2]);
        assert.equal(keFrames[i]!.message, expected[i]![3]);
      }

      // 5. Wait past TTL -> expired notification (plus missed on GET with KEAm)
      await cmdClient.command('PEXPIRE', 'order:1', '50');
      assert.equal(decodePMessage(await ksSub.nextFrame()).message, 'expire');
      assert.equal(decodePMessage(await keSub.nextFrame()).channel, '__keyevent@0__:expire');

      await sleep(80);
      const expiredGet = await cmdClient.command('GET', 'order:1');
      assert.equal(expiredGet.type, 'null');

      const expKs = decodePMessage(await ksSub.nextFrame());
      assert.equal(expKs.channel, '__keyspace@0__:order:1');
      assert.equal(expKs.message, 'expired');

      const expKe = decodePMessage(await keSub.nextFrame());
      assert.equal(expKe.channel, '__keyevent@0__:expired');
      assert.equal(expKe.message, 'order:1');

      const missKs = decodePMessage(await ksSub.nextFrame());
      assert.equal(missKs.channel, '__keyspace@0__:order:1');
      assert.equal(missKs.message, 'missed');

      const missKe = decodePMessage(await keSub.nextFrame());
      assert.equal(missKe.channel, '__keyevent@0__:missed');
      assert.equal(missKe.message, 'order:1');

      // 6. Eviction notification via multi-param CONFIG SET over live TCP
      await cmdClient.command('DEL', 'silent', 'queue:1', 'profile:1');
      await ksSub.readNFrames(3);
      await keSub.readNFrames(3);

      const multiCfg = await cmdClient.command(
        'CONFIG',
        'SET',
        'maxmemory',
        '150',
        'maxmemory-policy',
        'allkeys-lru',
        'notify-keyspace-events',
        'KEe'
      );
      assert.equal(multiCfg.type, 'simple_string');

      await cmdClient.command('SET', 'ev:a', '1234');
      await sleep(15);
      await cmdClient.command('SET', 'ev:b', '1234');
      await sleep(15);
      await cmdClient.command('GET', 'ev:a');
      await sleep(15);
      await cmdClient.command('SET', 'ev:c', '1234');

      const evictKs = decodePMessage(await ksSub.nextFrame());
      assert.equal(evictKs.channel, '__keyspace@0__:ev:b');
      assert.equal(evictKs.message, 'evicted');

      const evictKe = decodePMessage(await keSub.nextFrame());
      assert.equal(evictKe.channel, '__keyevent@0__:evicted');
      assert.equal(evictKe.message, 'ev:b');

      // 7. Disable notifications dynamically
      await cmdClient.command('CONFIG', 'SET', 'notify-keyspace-events', '');
      assert.deepEqual(decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', 'notify-keyspace-events')), [
        'notify-keyspace-events',
        '',
      ]);
      await cmdClient.command('SET', 'after:off', 'val');
      await sleep(25);
      assert.equal(ksSub.pendingCount(), 0);
      assert.equal(keSub.pendingCount(), 0);
    } finally {
      cmdClient.close();
      ksSub.close();
      keSub.close();
      await server.stop();
    }
  });

  test('initializes notify-keyspace-events from ServerOptions without runtime CONFIG SET', async () => {
    const PORT = 16481;
    const server = new TCPServer({
      port: PORT,
      host: '127.0.0.1',
      notifyKeyspaceEvents: 'K$',
    });
    await server.start();

    const cmdClient = await LiveRespClient.connect(PORT);
    const subClient = await LiveRespClient.connect(PORT);

    try {
      assert.deepEqual(decodeArrayStrings(await cmdClient.command('CONFIG', 'GET', 'notify-keyspace-events')), [
        'notify-keyspace-events',
        'K$',
      ]);

      await subClient.command('PSUBSCRIBE', '__keyspace@0__:boot:*');
      await cmdClient.command('SET', 'boot:1', 'ready');
      await cmdClient.command('HSET', 'boot:hash', 'f', 'v'); // filtered out under K$

      const msg = decodePMessage(await subClient.nextFrame());
      assert.equal(msg.channel, '__keyspace@0__:boot:1');
      assert.equal(msg.message, 'set');
      await sleep(20);
      assert.equal(subClient.pendingCount(), 0);
    } finally {
      cmdClient.close();
      subClient.close();
      await server.stop();
    }
  });
});
