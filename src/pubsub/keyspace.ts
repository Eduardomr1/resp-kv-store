/**
 * Redis Keyspace Event Notifications (`notify-keyspace-events`)
 * Routes `__keyspace@<db>__:<key>` and `__keyevent@<db>__:<event>` notifications to PubSubHub.
 */

import type { PubSubHub } from './hub.ts';
import type { KeyspaceEventCategory, KeyspaceFlags } from './types.ts';

export type { KeyspaceEventCategory, KeyspaceFlags } from './types.ts';

/**
 * Bitmask constants for `notify-keyspace-events` configuration flags.
 */
export const KeyspaceFlagBits = {
  KEYSPACE: 1 << 0, // K
  KEYEVENT: 1 << 1, // E
  GENERIC: 1 << 2,  // g
  STRING: 1 << 3,   // $
  LIST: 1 << 4,     // l
  SET: 1 << 5,      // s
  HASH: 1 << 6,     // h
  ZSET: 1 << 7,     // z
  EXPIRED: 1 << 8,  // x
  EVICTED: 1 << 9,  // e
  MISSED: 1 << 10,  // m
} as const;

/**
 * All command-type flags (`g$lshz`), used to gate module/stream/JSON/TS mutations.
 */
export const KEYSPACE_COMMAND_MASK =
  KeyspaceFlagBits.GENERIC |
  KeyspaceFlagBits.STRING |
  KeyspaceFlagBits.LIST |
  KeyspaceFlagBits.SET |
  KeyspaceFlagBits.HASH |
  KeyspaceFlagBits.ZSET;

/**
 * `A` alias expansion (`g$lshzxe`). Excludes `K`, `E`, and `m` (key-miss) per Redis semantics.
 */
export const KEYSPACE_ALL_MASK =
  KEYSPACE_COMMAND_MASK |
  KeyspaceFlagBits.EXPIRED |
  KeyspaceFlagBits.EVICTED;

const FLAG_CHAR_TO_BIT: Record<string, number> = {
  K: KeyspaceFlagBits.KEYSPACE,
  E: KeyspaceFlagBits.KEYEVENT,
  g: KeyspaceFlagBits.GENERIC,
  $: KeyspaceFlagBits.STRING,
  l: KeyspaceFlagBits.LIST,
  s: KeyspaceFlagBits.SET,
  h: KeyspaceFlagBits.HASH,
  z: KeyspaceFlagBits.ZSET,
  x: KeyspaceFlagBits.EXPIRED,
  e: KeyspaceFlagBits.EVICTED,
  m: KeyspaceFlagBits.MISSED,
  A: KEYSPACE_ALL_MASK,
};

const CANONICAL_EVENT_FLAGS: ReadonlyArray<readonly [string, number]> = [
  ['g', KeyspaceFlagBits.GENERIC],
  ['$', KeyspaceFlagBits.STRING],
  ['l', KeyspaceFlagBits.LIST],
  ['s', KeyspaceFlagBits.SET],
  ['h', KeyspaceFlagBits.HASH],
  ['z', KeyspaceFlagBits.ZSET],
  ['x', KeyspaceFlagBits.EXPIRED],
  ['e', KeyspaceFlagBits.EVICTED],
];

const CATEGORY_TO_BIT: Record<Exclude<KeyspaceEventCategory, 'module'>, number> = {
  generic: KeyspaceFlagBits.GENERIC,
  string: KeyspaceFlagBits.STRING,
  list: KeyspaceFlagBits.LIST,
  set: KeyspaceFlagBits.SET,
  hash: KeyspaceFlagBits.HASH,
  zset: KeyspaceFlagBits.ZSET,
  expired: KeyspaceFlagBits.EXPIRED,
  evicted: KeyspaceFlagBits.EVICTED,
  missed: KeyspaceFlagBits.MISSED,
};

/**
 * Parses a `notify-keyspace-events` flag string into a bitmask.
 * Throws if any character is not in `{K, E, g, $, l, s, h, z, x, e, m, A}`.
 */
export function parseKeyspaceFlags(raw: string): number {
  let mask = 0;
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i]!;
    if (!Object.hasOwn(FLAG_CHAR_TO_BIT, ch)) {
      throw new Error(
        `ERR Invalid argument '${raw}' for CONFIG SET 'notify-keyspace-events': invalid flag '${ch}'`
      );
    }
    mask |= FLAG_CHAR_TO_BIT[ch]!;
  }
  return mask;
}

/**
 * Serializes a keyspace notification bitmask into canonical normalized string form.
 * Collapses `g$lshzxe` into `A` and orders flags canonically (`KE`, then `A` or individual flags, then `m`).
 */
export function serializeKeyspaceFlags(mask: number): string {
  let out = '';
  if ((mask & KeyspaceFlagBits.KEYSPACE) !== 0) out += 'K';
  if ((mask & KeyspaceFlagBits.KEYEVENT) !== 0) out += 'E';

  if ((mask & KEYSPACE_ALL_MASK) === KEYSPACE_ALL_MASK) {
    out += 'A';
  } else {
    for (const [ch, bit] of CANONICAL_EVENT_FLAGS) {
      if ((mask & bit) !== 0) {
        out += ch;
      }
    }
  }

  if ((mask & KeyspaceFlagBits.MISSED) !== 0) out += 'm';
  return out;
}

/**
 * Validates and normalizes a `notify-keyspace-events` string to canonical form.
 */
export function normalizeKeyspaceFlags(raw: string): string {
  return serializeKeyspaceFlags(parseKeyspaceFlags(raw));
}

/**
 * Decodes a flag string or bitmask into a structured `KeyspaceFlags` object.
 */
export function decodeKeyspaceFlags(maskOrRaw: number | string): KeyspaceFlags {
  const mask = typeof maskOrRaw === 'string' ? parseKeyspaceFlags(maskOrRaw) : maskOrRaw;
  return {
    keyspace: (mask & KeyspaceFlagBits.KEYSPACE) !== 0,
    keyevent: (mask & KeyspaceFlagBits.KEYEVENT) !== 0,
    generic: (mask & KeyspaceFlagBits.GENERIC) !== 0,
    string: (mask & KeyspaceFlagBits.STRING) !== 0,
    list: (mask & KeyspaceFlagBits.LIST) !== 0,
    set: (mask & KeyspaceFlagBits.SET) !== 0,
    hash: (mask & KeyspaceFlagBits.HASH) !== 0,
    zset: (mask & KeyspaceFlagBits.ZSET) !== 0,
    expired: (mask & KeyspaceFlagBits.EXPIRED) !== 0,
    evicted: (mask & KeyspaceFlagBits.EVICTED) !== 0,
    missed: (mask & KeyspaceFlagBits.MISSED) !== 0,
  };
}

/**
 * Formats the Redis keyspace channel name (`__keyspace@<db>__:<key>`).
 */
export function formatKeyspaceChannel(key: string, dbIndex: number = 0): string {
  return `__keyspace@${dbIndex}__:${key}`;
}

/**
 * Formats the Redis keyevent channel name (`__keyevent@<db>__:<event>`).
 */
export function formatKeyeventChannel(event: string, dbIndex: number = 0): string {
  return `__keyevent@${dbIndex}__:${event}`;
}

/**
 * Coordinates keyspace and keyevent notification filtering and routing to `PubSubHub`.
 */
export class KeyspaceNotifier {
  private readonly hub: PubSubHub;
  private readonly dbIndex: number;
  private mask: number = 0;
  private normalizedConfig: string = '';

  constructor(hub: PubSubHub, config: string = '', dbIndex: number = 0) {
    if (!Number.isInteger(dbIndex) || dbIndex < 0) {
      throw new Error(`ERR Invalid database index '${dbIndex}' for KeyspaceNotifier`);
    }
    this.hub = hub;
    this.dbIndex = dbIndex;
    this.setConfig(config);
  }

  /**
   * Returns the underlying `PubSubHub` instance.
   */
  public getPubSub(): PubSubHub {
    return this.hub;
  }

  /**
   * Returns the database index included in notification channel prefixes.
   */
  public getDbIndex(): number {
    return this.dbIndex;
  }

  /**
   * Returns the canonical normalized `notify-keyspace-events` flag string.
   */
  public getConfig(): string {
    return this.normalizedConfig;
  }

  /**
   * Returns the active bitmask of keyspace notification flags.
   */
  public getFlagsMask(): number {
    return this.mask;
  }

  /**
   * Returns a decoded snapshot of all keyspace notification flags.
   */
  public getFlags(): KeyspaceFlags {
    return decodeKeyspaceFlags(this.mask);
  }

  /**
   * Updates the active `notify-keyspace-events` flags and returns the normalized string.
   */
  public setConfig(config: string): string {
    const nextMask = parseKeyspaceFlags(config);
    this.mask = nextMask;
    this.normalizedConfig = serializeKeyspaceFlags(nextMask);
    return this.normalizedConfig;
  }

  /**
   * Returns true if at least one channel mode (`K` or `E`) and at least one event flag are enabled.
   */
  public isEnabled(): boolean {
    const hasChannel = (this.mask & (KeyspaceFlagBits.KEYSPACE | KeyspaceFlagBits.KEYEVENT)) !== 0;
    const hasEvent = (this.mask & ~(KeyspaceFlagBits.KEYSPACE | KeyspaceFlagBits.KEYEVENT)) !== 0;
    return hasChannel && hasEvent;
  }

  /**
   * Returns true if notifications for `category` should currently be emitted.
   */
  public shouldNotify(category: KeyspaceEventCategory): boolean {
    if ((this.mask & (KeyspaceFlagBits.KEYSPACE | KeyspaceFlagBits.KEYEVENT)) === 0) {
      return false;
    }
    if (category === 'module') {
      return (this.mask & KEYSPACE_COMMAND_MASK) === KEYSPACE_COMMAND_MASK;
    }
    return (this.mask & CATEGORY_TO_BIT[category]) !== 0;
  }

  /**
   * Routes a keyspace and/or keyevent notification to `PubSubHub` if permitted by active flags.
   * Returns total subscriber deliveries across both channel families.
   */
  public notify(category: KeyspaceEventCategory, event: string, key: string): number {
    if (!this.shouldNotify(category)) {
      return 0;
    }

    let deliveries = 0;
    if ((this.mask & KeyspaceFlagBits.KEYSPACE) !== 0) {
      deliveries += this.hub.publish(formatKeyspaceChannel(key, this.dbIndex), event);
    }
    if ((this.mask & KeyspaceFlagBits.KEYEVENT) !== 0) {
      deliveries += this.hub.publish(formatKeyeventChannel(event, this.dbIndex), key);
    }
    return deliveries;
  }
}
