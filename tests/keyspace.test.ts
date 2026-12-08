import { test, describe } from 'node:test';
import assert from 'node:assert/strict';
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
