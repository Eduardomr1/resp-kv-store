import { describe, test } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import { PubSubHub } from '../src/pubsub/hub.ts';
import type { Subscriber } from '../src/pubsub/types.ts';
import { TCPServer } from '../src/server.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import type { RESPValue } from '../src/resp/types.ts';
import { AclManager, extractCommandResources } from '../src/security/acl.ts';

class MockSubscriber implements Subscriber {
  public id: string;
  public messages: Buffer[] = [];
  public failOnWrite: boolean = false;

  constructor(id: string) {
    this.id = id;
  }

  public write(data: Buffer): boolean {
    if (this.failOnWrite) {
      throw new Error(`Write failed for ${this.id}`);
    }
    this.messages.push(data);
    return true;
  }

  public clear(): void {
    this.messages = [];
  }
}

interface RespTestClient {
  socket: net.Socket;
  send: (parts: (string | Buffer)[]) => Promise<RESPValue>;
  sendExpectFrames: (parts: (string | Buffer)[], count: number) => Promise<RESPValue[]>;
  nextFrame: (timeoutMs?: number) => Promise<RESPValue>;
  hasPendingFrame: () => boolean;
  close: () => Promise<void>;
}

async function connectRespClient(port: number): Promise<RespTestClient> {
  const socket = net.createConnection({ port, host: '127.0.0.1' });
  await new Promise<void>((resolve, reject) => {
    socket.once('connect', resolve);
    socket.once('error', reject);
  });

  const parser = new RESPParser();
  const buffered: RESPValue[] = [];
  const waiters: Array<(val: RESPValue) => void> = [];

  socket.on('data', (chunk) => {
    parser.feed(chunk);
    for (const msg of parser.parse()) {
      const waiter = waiters.shift();
      if (waiter) {
        waiter(msg);
      } else {
        buffered.push(msg);
      }
    }
  });

  const nextFrame = (timeoutMs: number = 2000): Promise<RESPValue> => {
    if (buffered.length > 0) {
      return Promise.resolve(buffered.shift()!);
    }
    return new Promise<RESPValue>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = waiters.indexOf(onFrame);
        if (idx !== -1) waiters.splice(idx, 1);
        reject(new Error(`Timed out waiting for RESP frame after ${timeoutMs}ms`));
      }, timeoutMs);
      const onFrame = (val: RESPValue) => {
        clearTimeout(timer);
        resolve(val);
      };
      waiters.push(onFrame);
    });
  };

  const send = (parts: (string | Buffer)[]): Promise<RESPValue> => {
    socket.write(RESPSerializer.encodeArray(parts));
    return nextFrame();
  };

  const sendExpectFrames = async (parts: (string | Buffer)[], count: number): Promise<RESPValue[]> => {
    socket.write(RESPSerializer.encodeArray(parts));
    const frames: RESPValue[] = [];
    for (let i = 0; i < count; i++) {
      frames.push(await nextFrame());
    }
    return frames;
  };

  const close = (): Promise<void> =>
    new Promise<void>((resolve) => {
      if (socket.destroyed) {
        resolve();
        return;
      }
      socket.once('close', () => resolve());
      socket.destroy();
    });

  return {
    socket,
    send,
    sendExpectFrames,
    nextFrame,
    hasPendingFrame: () => buffered.length > 0,
    close,
  };
}

function respToString(val: RESPValue): string {
  if (val.type === 'bulk_string') return val.value.toString('utf8');
  if (val.type === 'simple_string' || val.type === 'error') return val.value;
  if (val.type === 'integer') return val.value.toString();
  return '';
}

function parseSingleFrame(buf: Buffer): RESPValue {
  const parser = new RESPParser();
  parser.feed(buf);
  const frames = parser.parse();
  assert.equal(frames.length, 1);
  return frames[0];
}

async function waitUntil(predicate: () => Promise<boolean>, timeoutMs: number = 2000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 15));
  }
  throw new Error(`Condition not met within ${timeoutMs}ms`);
}

describe('PubSubHub Unit Tests: Introspection & Redis 7 Sharded Pub/Sub', () => {
  test('getActiveChannels, getNumSub, and getNumPat introspect classic channels and patterns accurately', () => {
    const hub = new PubSubHub();
    const s1 = new MockSubscriber('s1');
    const s2 = new MockSubscriber('s2');
    const shardOnly = new MockSubscriber('shard-only');

    assert.deepEqual(hub.getActiveChannels(), []);
    assert.deepEqual(hub.getNumSub(['missing']), [['missing', 0]]);
    assert.equal(hub.getNumPat(), 0);

    hub.subscribe(s1, 'news:tech', 'news:sports', 'alerts:1');
    hub.subscribe(s2, 'news:tech', 'alerts:2');
    hub.psubscribe(s1, 'news:*', 'alerts:?');
    hub.psubscribe(s2, 'news:*');
    hub.ssubscribe(shardOnly, 'news:tech', 'shard:only');

    // Classic introspection excludes patterns and sharded-only channels
    const allClassic = hub.getActiveChannels().sort();
    assert.deepEqual(allClassic, ['alerts:1', 'alerts:2', 'news:sports', 'news:tech']);

    const newsChannels = hub.getActiveChannels('news:*').sort();
    assert.deepEqual(newsChannels, ['news:sports', 'news:tech']);

    const alertChannels = hub.getActiveChannels('alerts:?').sort();
    assert.deepEqual(alertChannels, ['alerts:1', 'alerts:2']);

    assert.deepEqual(hub.getActiveChannels('shard:*'), []);

    // getNumSub preserves order, duplicates, returns 0 for missing or shard-only channels
    assert.deepEqual(hub.getNumSub(['news:tech', 'nonexistent', 'shard:only', 'news:sports', 'news:tech']), [
      ['news:tech', 2],
      ['nonexistent', 0],
      ['shard:only', 0],
      ['news:sports', 1],
      ['news:tech', 2],
    ]);

    // getNumPat totals pattern subscriptions across all clients (s1 has 2, s2 has 1)
    assert.equal(hub.getNumPat(), 3);

    // Unsubscribing updates introspection immediately
    hub.unsubscribe(s1, 'news:sports');
    assert.deepEqual(hub.getActiveChannels('news:*'), ['news:tech']);
    assert.deepEqual(hub.getNumSub(['news:sports']), [['news:sports', 0]]);

    hub.punsubscribe(s2, 'news:*');
    assert.equal(hub.getNumPat(), 2);
  });

  test('ssubscribe, spublish, sunsubscribe, sunsubscribeAll, and isolation from classic Pub/Sub', () => {
    const hub = new PubSubHub();
    const sh1 = new MockSubscriber('sh1');
    const sh2 = new MockSubscriber('sh2');
    const classic = new MockSubscriber('classic');
    const patternSub = new MockSubscriber('pattern');

    // Subscribe classic and pattern clients to overlapping names
    hub.subscribe(classic, 'orders:eu');
    hub.psubscribe(patternSub, 'orders:*');

    // SSUBSCRIBE single and multiple channels (with duplicate idempotency check)
    const acks1 = hub.ssubscribe(sh1, 'orders:eu', 'orders:us');
    assert.equal(acks1.length, 2);
    assert.equal(acks1[0].toString(), '*3\r\n$10\r\nssubscribe\r\n$9\r\norders:eu\r\n:1\r\n');
    assert.equal(acks1[1].toString(), '*3\r\n$10\r\nssubscribe\r\n$9\r\norders:us\r\n:2\r\n');

    // Duplicate ssubscribe keeps total count at 2
    const dupAck = hub.ssubscribe(sh1, 'orders:eu');
    assert.equal(dupAck[0].toString(), '*3\r\n$10\r\nssubscribe\r\n$9\r\norders:eu\r\n:2\r\n');

    hub.ssubscribe(sh2, 'orders:eu', 'metrics:eu');

    const state1 = hub.getSubscriberState(sh1);
    assert.equal(state1.shardChannelCount, 2);
    assert.equal(state1.channelCount, 0);
    assert.equal(state1.patternCount, 0);
    assert.equal(state1.totalSubscriptions, 2);
    assert.equal(state1.isPubSubMode, true);
    assert.deepEqual(hub.getSubscriberShardChannels(sh1).sort(), ['orders:eu', 'orders:us']);

    // SPUBLISH delivers smessage strictly to shard subscribers (NOT classic/pattern)
    const delivered = hub.spublish('orders:eu', 'order-42');
    assert.equal(delivered, 2);
    assert.equal(classic.messages.length, 0);
    assert.equal(patternSub.messages.length, 0);
    assert.equal(sh1.messages.length, 1);
    assert.equal(sh2.messages.length, 1);

    const expectedSmsg = '*3\r\n$8\r\nsmessage\r\n$9\r\norders:eu\r\n$8\r\norder-42\r\n';
    assert.equal(sh1.messages[0].toString(), expectedSmsg);
    assert.equal(sh2.messages[0].toString(), expectedSmsg);

    // Binary payload safety on SPUBLISH
    sh1.clear();
    const binPayload = Buffer.from([0x00, 0x0d, 0x0a, 0xff, 0x42]);
    assert.equal(hub.spublish('orders:us', binPayload), 1);
    const parsedBin = parseSingleFrame(sh1.messages[0]);
    assert.equal(parsedBin.type, 'array');
    assert.equal(respToString(parsedBin.value[0]), 'smessage');
    assert.equal(respToString(parsedBin.value[1]), 'orders:us');
    assert.equal(parsedBin.value[2].type, 'bulk_string');
    assert.deepEqual(parsedBin.value[2].value, binPayload);

    // Classic PUBLISH does NOT deliver to shard subscribers
    sh1.clear();
    sh2.clear();
    const classicCount = hub.publish('orders:eu', 'classic-msg');
    assert.equal(classicCount, 2); // classic + patternSub
    assert.equal(sh1.messages.length, 0);
    assert.equal(sh2.messages.length, 0);
    assert.equal(classic.messages.length, 1);
    assert.equal(patternSub.messages.length, 1);

    // Resilient delivery when one shard subscriber throws on write
    const flaky = new MockSubscriber('flaky');
    flaky.failOnWrite = true;
    hub.ssubscribe(flaky, 'orders:eu');
    sh1.clear();
    assert.equal(hub.spublish('orders:eu', 'resilient'), 3);
    assert.equal(sh1.messages.length, 1);
    hub.removeSubscriber(flaky);

    // Shard introspection helpers
    assert.deepEqual(hub.getShardChannels().sort(), ['metrics:eu', 'orders:eu', 'orders:us']);
    assert.deepEqual(hub.getShardChannels('*:eu').sort(), ['metrics:eu', 'orders:eu']);
    assert.deepEqual(hub.getShardNumSub(['orders:eu', 'orders:us', 'missing', 'orders:eu']), [
      ['orders:eu', 2],
      ['orders:us', 1],
      ['missing', 0],
      ['orders:eu', 2],
    ]);

    // SUNSUBSCRIBE single & unknown channel
    const unsub1 = hub.sunsubscribe(sh1, 'orders:us', 'not-subscribed');
    assert.equal(unsub1.length, 2);
    assert.equal(unsub1[0].toString(), '*3\r\n$12\r\nsunsubscribe\r\n$9\r\norders:us\r\n:1\r\n');
    assert.equal(unsub1[1].toString(), '*3\r\n$12\r\nsunsubscribe\r\n$14\r\nnot-subscribed\r\n:1\r\n');
    assert.equal(hub.shardChannels.has('orders:us'), false);

    // Mixed subscription: classic + shard count accurately reflected in totalCount
    hub.subscribe(sh1, 'classic:extra');
    assert.equal(hub.getActiveSubscriptionCount(sh1), 2);
    const unsubAllSh1 = hub.sunsubscribeAll(sh1);
    assert.equal(unsubAllSh1.length, 1);
    assert.equal(unsubAllSh1[0].toString(), '*3\r\n$12\r\nsunsubscribe\r\n$9\r\norders:eu\r\n:1\r\n');
    assert.equal(hub.isPubSubMode(sh1), true);
    assert.equal(hub.getShardChannelCount(sh1), 0);

    // Calling sunsubscribeAll when 0 shard subs emits null channel with remaining totalCount
    const emptySunsub = hub.sunsubscribeAll(sh1);
    assert.equal(emptySunsub.length, 1);
    assert.equal(emptySunsub[0].toString(), '*3\r\n$12\r\nsunsubscribe\r\n$-1\r\n:1\r\n');

    // removeSubscriber cleans up shard channels and removes empty map entries
    hub.removeSubscriber(sh2);
    assert.equal(hub.isPubSubMode(sh2), false);
    assert.deepEqual(hub.getShardChannels(), []);
    assert.equal(hub.shardChannels.size, 0);
    assert.equal(hub.spublish('orders:eu', 'nobody'), 0);
  });

  test('ACL resource extraction and category/subcommand/channel rules for PUBSUB and Sharded Pub/Sub', () => {
    const pubsubCh = extractCommandResources('PUBSUB', ['PUBSUB', 'CHANNELS', 'news:*']);
    assert.equal(pubsubCh.subcommand, 'CHANNELS');
    assert.deepEqual(pubsubCh.keys, []);
    assert.deepEqual(pubsubCh.channels, []);

    const ssubRes = extractCommandResources('SSUBSCRIBE', ['SSUBSCRIBE', 'shard:1', 'shard:2']);
    assert.deepEqual(ssubRes.channels, [
      { channel: 'shard:1', isPattern: false },
      { channel: 'shard:2', isPattern: false },
    ]);

    const spubRes = extractCommandResources('SPUBLISH', ['SPUBLISH', 'shard:1', 'payload']);
    assert.deepEqual(spubRes.channels, [{ channel: 'shard:1', isPattern: false }]);

    const acl = new AclManager();
    const pubsubCmds = acl.getCategoryCommands('pubsub') ?? [];
    for (const cmd of [
      'pubsub',
      'pubsub|channels',
      'pubsub|numsub',
      'pubsub|numpat',
      'pubsub|shardchannels',
      'pubsub|shardnumsub',
      'pubsub|help',
      'ssubscribe',
      'sunsubscribe',
      'spublish',
    ]) {
      assert.equal(pubsubCmds.includes(cmd), true, `Expected '${cmd}' in @pubsub category`);
    }

    acl.setUser('shard_scoped', 'on', 'nopass', '-@all', '+@pubsub', '-pubsub|numpat', '&shard:ok:*');
    assert.equal(acl.checkPermission('shard_scoped', 'PUBSUB', 'CHANNELS').allowed, true);
    assert.equal(acl.checkPermission('shard_scoped', 'PUBSUB', 'SHARDCHANNELS').allowed, true);
    assert.equal(acl.checkPermission('shard_scoped', 'PUBSUB', 'NUMPAT').allowed, false);
    assert.equal(
      acl.checkPermission('shard_scoped', 'SSUBSCRIBE', undefined, [], [{ channel: 'shard:ok:a' }]).allowed,
      true
    );
    assert.equal(
      acl.checkPermission('shard_scoped', 'SSUBSCRIBE', undefined, [], [{ channel: 'shard:bad:a' }]).allowed,
      false
    );
    assert.equal(
      acl.checkPermission('shard_scoped', 'SPUBLISH', undefined, [], [{ channel: 'shard:ok:b' }]).allowed,
      true
    );
    assert.equal(
      acl.checkPermission('shard_scoped', 'SPUBLISH', undefined, [], [{ channel: 'shard:bad:b' }]).allowed,
      false
    );
  });
});

describe('Live TCP Integration: PUBSUB Introspection, Sharded Pub/Sub & ACL Enforcement', () => {
  test('PUBSUB CHANNELS, NUMSUB, NUMPAT, SHARDCHANNELS, SHARDNUMSUB, and HELP over live TCP', async () => {
    const port = 16570;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const ctrl = await connectRespClient(port);
    const sub1 = await connectRespClient(port);
    const sub2 = await connectRespClient(port);
    const shard1 = await connectRespClient(port);
    const shard2 = await connectRespClient(port);

    try {
      // Initial empty introspection
      const initCh = await ctrl.send(['PUBSUB', 'CHANNELS']);
      assert.equal(initCh.type, 'array');
      assert.deepEqual(initCh.value, []);

      const initNumSubEmpty = await ctrl.send(['PUBSUB', 'NUMSUB']);
      assert.equal(initNumSubEmpty.type, 'array');
      assert.deepEqual(initNumSubEmpty.value, []);

      const initNumPat = await ctrl.send(['PUBSUB', 'NUMPAT']);
      assert.equal(initNumPat.type, 'integer');
      assert.equal(initNumPat.value, 0);

      const initShardCh = await ctrl.send(['PUBSUB', 'SHARDCHANNELS']);
      assert.equal(initShardCh.type, 'array');
      assert.deepEqual(initShardCh.value, []);

      const initShardNumEmpty = await ctrl.send(['PUBSUB', 'SHARDNUMSUB']);
      assert.equal(initShardNumEmpty.type, 'array');
      assert.deepEqual(initShardNumEmpty.value, []);

      // Subscribe clients across classic channels, patterns, and shard channels
      await sub1.sendExpectFrames(['SUBSCRIBE', 'news:world', 'news:tech'], 2);
      await sub2.sendExpectFrames(['SUBSCRIBE', 'news:tech', 'chat:lobby'], 2);
      await sub1.sendExpectFrames(['PSUBSCRIBE', 'events:*', 'logs:?'], 2);
      await sub2.sendExpectFrames(['PSUBSCRIBE', 'events:*'], 1);

      await shard1.sendExpectFrames(['SSUBSCRIBE', 'shard:eu:1', 'shard:us:1'], 2);
      await shard2.sendExpectFrames(['SSUBSCRIBE', 'shard:eu:1', 'news:tech'], 2);

      // PUBSUB CHANNELS (all + glob pattern)
      const allCh = await ctrl.send(['PUBSUB', 'CHANNELS']);
      assert.equal(allCh.type, 'array');
      assert.deepEqual(allCh.value.map(respToString).sort(), ['chat:lobby', 'news:tech', 'news:world']);

      const filteredCh = await ctrl.send(['PUBSUB', 'CHANNELS', 'news:*']);
      assert.equal(filteredCh.type, 'array');
      assert.deepEqual(filteredCh.value.map(respToString).sort(), ['news:tech', 'news:world']);

      // PUBSUB NUMSUB (active + non-existent + shard-only returning 0)
      const numSub = await ctrl.send(['PUBSUB', 'NUMSUB', 'news:tech', 'news:world', 'missing', 'shard:eu:1']);
      assert.equal(numSub.type, 'array');
      assert.equal(numSub.value.length, 8);
      assert.equal(respToString(numSub.value[0]), 'news:tech');
      assert.equal(numSub.value[1].type, 'integer');
      assert.equal(numSub.value[1].value, 2);
      assert.equal(respToString(numSub.value[2]), 'news:world');
      assert.equal(numSub.value[3].value, 1);
      assert.equal(respToString(numSub.value[4]), 'missing');
      assert.equal(numSub.value[5].value, 0);
      assert.equal(respToString(numSub.value[6]), 'shard:eu:1');
      assert.equal(numSub.value[7].value, 0);

      // PUBSUB NUMPAT
      const numPat = await ctrl.send(['PUBSUB', 'NUMPAT']);
      assert.equal(numPat.type, 'integer');
      assert.equal(numPat.value, 3);

      // PUBSUB SHARDCHANNELS (all + glob pattern)
      const allShardCh = await ctrl.send(['PUBSUB', 'SHARDCHANNELS']);
      assert.equal(allShardCh.type, 'array');
      assert.deepEqual(allShardCh.value.map(respToString).sort(), ['news:tech', 'shard:eu:1', 'shard:us:1']);

      const filteredShardCh = await ctrl.send(['PUBSUB', 'SHARDCHANNELS', 'shard:*']);
      assert.equal(filteredShardCh.type, 'array');
      assert.deepEqual(filteredShardCh.value.map(respToString).sort(), ['shard:eu:1', 'shard:us:1']);

      // PUBSUB SHARDNUMSUB (active + non-existent + classic-only returning 0)
      const shardNumSub = await ctrl.send([
        'PUBSUB',
        'SHARDNUMSUB',
        'shard:eu:1',
        'news:tech',
        'chat:lobby',
        'nonexistent',
      ]);
      assert.equal(shardNumSub.type, 'array');
      assert.equal(shardNumSub.value.length, 8);
      assert.equal(respToString(shardNumSub.value[0]), 'shard:eu:1');
      assert.equal(shardNumSub.value[1].type, 'integer');
      assert.equal(shardNumSub.value[1].value, 2);
      assert.equal(respToString(shardNumSub.value[2]), 'news:tech');
      assert.equal(shardNumSub.value[3].value, 1);
      assert.equal(respToString(shardNumSub.value[4]), 'chat:lobby');
      assert.equal(shardNumSub.value[5].value, 0);
      assert.equal(respToString(shardNumSub.value[6]), 'nonexistent');
      assert.equal(shardNumSub.value[7].value, 0);

      // PUBSUB HELP
      const help = await ctrl.send(['PUBSUB', 'HELP']);
      assert.equal(help.type, 'array');
      const helpText = help.value.map(respToString).join('\n');
      assert.match(helpText, /CHANNELS/);
      assert.match(helpText, /NUMSUB/);
      assert.match(helpText, /NUMPAT/);
      assert.match(helpText, /SHARDCHANNELS/);
      assert.match(helpText, /SHARDNUMSUB/);

      // Error handling on unknown subcommand & wrong arity
      const badSub = await ctrl.send(['PUBSUB', 'BOGUS']);
      assert.equal(badSub.type, 'error');
      assert.match(badSub.value, /unknown subcommand/i);

      const noSub = await ctrl.send(['PUBSUB']);
      assert.equal(noSub.type, 'error');
      assert.match(noSub.value, /wrong number of arguments/i);

      const badNumpat = await ctrl.send(['PUBSUB', 'NUMPAT', 'extra']);
      assert.equal(badNumpat.type, 'error');
      assert.match(badNumpat.value, /wrong number of arguments/i);

      const badShardCh = await ctrl.send(['PUBSUB', 'SHARDCHANNELS', 'a', 'b']);
      assert.equal(badShardCh.type, 'error');
      assert.match(badShardCh.value, /wrong number of arguments/i);
    } finally {
      await Promise.all([ctrl.close(), sub1.close(), sub2.close(), shard1.close(), shard2.close()]);
      await server.stop();
    }
  });

  test('SSUBSCRIBE, SPUBLISH isolation, SUNSUBSCRIBE, subscribed-mode PING/RESET, and socket disconnect cleanup', async () => {
    const port = 16571;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const pub = await connectRespClient(port);
    const shardSub = await connectRespClient(port);
    const shardSubDrop = await connectRespClient(port);
    const classicSub = await connectRespClient(port);
    const patSub = await connectRespClient(port);

    try {
      // Classic & pattern subscribers on the same channel name 'room:1'
      await classicSub.send(['SUBSCRIBE', 'room:1']);
      await patSub.send(['PSUBSCRIBE', 'room:*']);

      // Sharded subscriber subscribes to 'room:1' and 'room:2'
      const ssubFrames = await shardSub.sendExpectFrames(['SSUBSCRIBE', 'room:1', 'room:2'], 2);
      assert.equal(ssubFrames[0].type, 'array');
      assert.equal(respToString(ssubFrames[0].value[0]), 'ssubscribe');
      assert.equal(respToString(ssubFrames[0].value[1]), 'room:1');
      assert.equal(ssubFrames[0].value[2].type, 'integer');
      assert.equal(ssubFrames[0].value[2].value, 1);

      assert.equal(ssubFrames[1].type, 'array');
      assert.equal(respToString(ssubFrames[1].value[0]), 'ssubscribe');
      assert.equal(respToString(ssubFrames[1].value[1]), 'room:2');
      assert.equal(ssubFrames[1].value[2].value, 2);

      // Second shard subscriber joins 'room:1' (will disconnect abruptly later)
      await shardSubDrop.send(['SSUBSCRIBE', 'room:1']);

      // CLIENT LIST TYPE pubsub includes sharded subscribers with flags=P
      const pubsubClients = respToString(await pub.send(['CLIENT', 'LIST', 'TYPE', 'pubsub']));
      const pubsubLines = pubsubClients.trim().split('\n');
      assert.equal(pubsubLines.length, 4);
      assert.equal(pubsubLines.every((l) => l.includes('flags=P')), true);

      // SPUBLISH delivers smessage ONLY to shardSub and shardSubDrop
      const spubCount = await pub.send(['SPUBLISH', 'room:1', 'hello-shard']);
      assert.equal(spubCount.type, 'integer');
      assert.equal(spubCount.value, 2);

      const smsg1 = await shardSub.nextFrame();
      assert.equal(smsg1.type, 'array');
      assert.equal(respToString(smsg1.value[0]), 'smessage');
      assert.equal(respToString(smsg1.value[1]), 'room:1');
      assert.equal(respToString(smsg1.value[2]), 'hello-shard');

      const smsg2 = await shardSubDrop.nextFrame();
      assert.equal(smsg2.type, 'array');
      assert.equal(respToString(smsg2.value[0]), 'smessage');
      assert.equal(respToString(smsg2.value[2]), 'hello-shard');

      // Classic PUBLISH delivers to classicSub and patSub, NOT shardSub
      const pubCount = await pub.send(['PUBLISH', 'room:1', 'hello-classic']);
      assert.equal(pubCount.type, 'integer');
      assert.equal(pubCount.value, 2);

      const cmsg = await classicSub.nextFrame();
      assert.equal(cmsg.type, 'array');
      assert.equal(respToString(cmsg.value[0]), 'message');
      assert.equal(respToString(cmsg.value[2]), 'hello-classic');

      const pmsg = await patSub.nextFrame();
      assert.equal(pmsg.type, 'array');
      assert.equal(respToString(pmsg.value[0]), 'pmessage');
      assert.equal(respToString(pmsg.value[3]), 'hello-classic');

      // Verify subscribed-mode restrictions & allowed commands (PING, SSUBSCRIBE, SUNSUBSCRIBE, RESET)
      const blockedCmd = await shardSub.send(['GET', 'somekey']);
      assert.equal(blockedCmd.type, 'error');
      assert.match(blockedCmd.value, /allowed in this context/i);

      const pingNoArg = await shardSub.send(['PING']);
      assert.equal(pingNoArg.type, 'array');
      assert.equal(respToString(pingNoArg.value[0]), 'pong');
      assert.equal(respToString(pingNoArg.value[1]), '');

      const pingWithArg = await shardSub.send(['PING', 'keepalive']);
      assert.equal(pingWithArg.type, 'array');
      assert.equal(respToString(pingWithArg.value[0]), 'pong');
      assert.equal(respToString(pingWithArg.value[1]), 'keepalive');

      // Ensure shardSub did NOT receive classic PUBLISH earlier (all frames accounted for)
      assert.equal(shardSub.hasPendingFrame(), false);

      // SUNSUBSCRIBE single channel -> count drops 2 -> 1
      const sunsubOne = await shardSub.send(['SUNSUBSCRIBE', 'room:1']);
      assert.equal(sunsubOne.type, 'array');
      assert.equal(respToString(sunsubOne.value[0]), 'sunsubscribe');
      assert.equal(respToString(sunsubOne.value[1]), 'room:1');
      assert.equal(sunsubOne.value[2].value, 1);

      // SUNSUBSCRIBE without args -> unsubscribes remaining 'room:2' -> count drops to 0 -> exits Pub/Sub mode
      const sunsubAll = await shardSub.send(['SUNSUBSCRIBE']);
      assert.equal(sunsubAll.type, 'array');
      assert.equal(respToString(sunsubAll.value[0]), 'sunsubscribe');
      assert.equal(respToString(sunsubAll.value[1]), 'room:2');
      assert.equal(sunsubAll.value[2].value, 0);

      // Back in normal command mode
      assert.equal(respToString(await shardSub.send(['PING'])), 'PONG');

      // Re-enter sharded Pub/Sub mode and test RESET exits cleanly and removes subscriptions
      await shardSub.send(['SSUBSCRIBE', 'room:reset']);
      assert.equal(respToString(await shardSub.send(['RESET'])), 'RESET');
      assert.equal(respToString(await shardSub.send(['PING'])), 'PONG');
      const afterResetNum = await pub.send(['PUBSUB', 'SHARDNUMSUB', 'room:reset']);
      assert.equal(afterResetNum.type, 'array');
      assert.equal(afterResetNum.value[1].value, 0);

      // Abrupt socket disconnect cleans up shardSubDrop from 'room:1'
      const beforeDrop = await pub.send(['PUBSUB', 'SHARDNUMSUB', 'room:1']);
      assert.equal(beforeDrop.type, 'array');
      assert.equal(beforeDrop.value[1].value, 1);

      await shardSubDrop.close();

      await waitUntil(async () => {
        const res = await pub.send(['PUBSUB', 'SHARDNUMSUB', 'room:1']);
        return res.type === 'array' && res.value[1].type === 'integer' && res.value[1].value === 0;
      });

      const shardChannelsAfterDrop = await pub.send(['PUBSUB', 'SHARDCHANNELS']);
      assert.equal(shardChannelsAfterDrop.type, 'array');
      assert.deepEqual(shardChannelsAfterDrop.value, []);
      assert.equal((await pub.send(['SPUBLISH', 'room:1', 'after-drop'])).value, 0);
    } finally {
      await Promise.all([
        pub.close(),
        shardSub.close(),
        shardSubDrop.close(),
        classicSub.close(),
        patSub.close(),
      ]);
      await server.stop();
    }
  });

  test('enforces ACL @pubsub category, PUBSUB subcommands, and &<pattern> channel permissions over TCP', async () => {
    const port = 16572;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const admin = await connectRespClient(port);
    const tenantSub = await connectRespClient(port);
    const tenantPub = await connectRespClient(port);
    const observer = await connectRespClient(port);

    try {
      assert.equal(
        respToString(
          await admin.send([
            'ACL',
            'SETUSER',
            'tenant_shard',
            'on',
            '>tpass',
            '&shard:public:*',
            '-@all',
            '+@pubsub',
            '+ping',
          ])
        ),
        'OK'
      );
      assert.equal(
        respToString(
          await admin.send([
            'ACL',
            'SETUSER',
            'observer',
            'on',
            '>opass',
            '-@all',
            '+pubsub|channels',
            '+pubsub|shardchannels',
          ])
        ),
        'OK'
      );

      assert.equal(respToString(await tenantSub.send(['AUTH', 'tenant_shard', 'tpass'])), 'OK');
      assert.equal(respToString(await tenantPub.send(['AUTH', 'tenant_shard', 'tpass'])), 'OK');
      assert.equal(respToString(await observer.send(['AUTH', 'observer', 'opass'])), 'OK');

      // Denied sharded channel outside &shard:public:*
      const deniedSsub = await tenantSub.send(['SSUBSCRIBE', 'shard:private:1']);
      assert.equal(deniedSsub.type, 'error');
      assert.match(deniedSsub.value, /^NOPERM .*channel 'shard:private:1' in 'ssubscribe'$/);

      const deniedSpub = await tenantPub.send(['SPUBLISH', 'shard:private:1', 'secret']);
      assert.equal(deniedSpub.type, 'error');
      assert.match(deniedSpub.value, /^NOPERM .*channel 'shard:private:1' in 'spublish'$/);

      // Allowed sharded channel inside &shard:public:*
      const okSsub = await tenantSub.send(['SSUBSCRIBE', 'shard:public:updates']);
      assert.equal(okSsub.type, 'array');
      assert.equal(respToString(okSsub.value[0]), 'ssubscribe');
      assert.equal(respToString(okSsub.value[1]), 'shard:public:updates');
      assert.equal(okSsub.value[2].value, 1);

      const okSpub = await tenantPub.send(['SPUBLISH', 'shard:public:updates', 'acl-ok']);
      assert.equal(okSpub.type, 'integer');
      assert.equal(okSpub.value, 1);

      const received = await tenantSub.nextFrame();
      assert.equal(received.type, 'array');
      assert.equal(respToString(received.value[0]), 'smessage');
      assert.equal(respToString(received.value[1]), 'shard:public:updates');
      assert.equal(respToString(received.value[2]), 'acl-ok');

      // Observer can run PUBSUB CHANNELS and PUBSUB SHARDCHANNELS, but not NUMSUB/SHARDNUMSUB/SSUBSCRIBE/SPUBLISH
      const obsShardCh = await observer.send(['PUBSUB', 'SHARDCHANNELS']);
      assert.equal(obsShardCh.type, 'array');
      assert.deepEqual(obsShardCh.value.map(respToString), ['shard:public:updates']);

      const obsDeniedNumsub = await observer.send(['PUBSUB', 'NUMSUB', 'shard:public:updates']);
      assert.equal(obsDeniedNumsub.type, 'error');
      assert.match(obsDeniedNumsub.value, /^NOPERM .*'pubsub\|numsub' command$/);

      const obsDeniedShardNum = await observer.send(['PUBSUB', 'SHARDNUMSUB', 'shard:public:updates']);
      assert.equal(obsDeniedShardNum.type, 'error');
      assert.match(obsDeniedShardNum.value, /^NOPERM .*'pubsub\|shardnumsub' command$/);

      const obsDeniedSsub = await observer.send(['SSUBSCRIBE', 'shard:public:updates']);
      assert.equal(obsDeniedSsub.type, 'error');
      assert.match(obsDeniedSsub.value, /^NOPERM .*'ssubscribe' command$/);

      // Unsubscribe cleans up cleanly
      const unsubRes = await tenantSub.send(['SUNSUBSCRIBE', 'shard:public:updates']);
      assert.equal(unsubRes.type, 'array');
      assert.equal(respToString(unsubRes.value[0]), 'sunsubscribe');
      assert.equal(unsubRes.value[2].value, 0);
    } finally {
      await Promise.all([admin.close(), tenantSub.close(), tenantPub.close(), observer.close()]);
      await server.stop();
    }
  });
});
