import { Buffer } from 'node:buffer';
import {
  RDB_STREAM_BINARY_V1,
  RDB_STREAM_BINARY_V2,
  RDB_STREAM_BINARY_V3,
} from './rdb_types.ts';

/**
 * Redis Stream Data Structure Implementation
 * Supports monotonic millisecond-sequence ID generation, field-value entries,
 * consumer groups & PEL, range slicing (XRANGE, XREVRANGE), XREAD/XREADGROUP
 * streaming semantics, and deterministic binary snapshot serialization.
 */

const STREAM_BINARY_VERSION_V1 = RDB_STREAM_BINARY_V1;
const STREAM_BINARY_VERSION_V2 = RDB_STREAM_BINARY_V2;
const STREAM_BINARY_VERSION = RDB_STREAM_BINARY_V3;
const MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);
const STRICT_NONNEG_INT_REGEX = /^\d+$/;

export interface StreamId {
  ms: number;
  seq: number;
}

export interface StreamEntry {
  id: string; // e.g. "1710000000000-0"
  ms: number;
  seq: number;
  fields: [string, Buffer][];
}

export interface StreamInfo {
  length: number;
  'last-generated-id': string;
  'entries-added': number;
  'first-entry': StreamEntry | null;
  'last-entry': StreamEntry | null;
}

export interface StreamPendingEntry {
  id: string;
  ms: number;
  seq: number;
  consumer: string;
  deliveryTime: number;
  deliveryCount: number;
}

export interface StreamConsumer {
  name: string;
  seenTime: number;
  activeTime: number | null;
  pending: Map<string, StreamPendingEntry>;
}

export interface StreamConsumerGroup {
  name: string;
  lastDeliveredId: StreamId;
  entriesRead: number | null;
  pel: Map<string, StreamPendingEntry>;
  consumers: Map<string, StreamConsumer>;
}

export interface StreamGroupInfo {
  name: string;
  consumers: number;
  pending: number;
  'last-delivered-id': string;
  'entries-read': number | null;
  lag: number | null;
}

export interface StreamConsumerInfo {
  name: string;
  pending: number;
  idle: number;
  inactive: number;
}

export interface StreamPendingConsumerSummary {
  name: string;
  count: number;
}

export interface StreamPendingSummary {
  count: number;
  minId: string | null;
  maxId: string | null;
  consumers: StreamPendingConsumerSummary[];
}

export interface StreamPendingDetail {
  id: string;
  consumer: string;
  idleMs: number;
  deliveryCount: number;
}

export interface StreamPendingRangeOptions {
  minIdleTime?: number;
  start: string;
  end: string;
  count: number;
  consumer?: string;
  now?: number;
}

export interface StreamGroupReadEntry {
  id: string;
  ms: number;
  seq: number;
  fields: [string, Buffer][] | null;
}

export interface StreamReadGroupOptions {
  count?: number;
  noAck?: boolean;
  now?: number;
}

export interface StreamClaimOptions {
  idle?: number;
  time?: number;
  retryCount?: number;
  force?: boolean;
  justId?: boolean;
  now?: number;
}

export type StreamClaimResult =
  | { justId: true; ids: string[] }
  | { justId: false; entries: StreamEntry[] };

export interface StreamRangeBound {
  id: StreamId;
  exclusive: boolean;
}

export type StreamErrorCode = 'ERR' | 'BUSYGROUP' | 'NOGROUP';

export class StreamError extends Error {
  public readonly code: StreamErrorCode;

  constructor(message: string, code: StreamErrorCode = 'ERR') {
    super(message);
    this.name = 'StreamError';
    this.code = code;
  }

  public static busyGroup(): StreamError {
    return new StreamError('BUSYGROUP Consumer Group name already exists', 'BUSYGROUP');
  }

  public static noGroup(groupName: string, key?: string, context?: string): StreamError {
    if (context && key !== undefined) {
      return new StreamError(
        `NOGROUP No such key '${key}' or consumer group '${groupName}' in ${context}`,
        'NOGROUP'
      );
    }
    if (key !== undefined) {
      return new StreamError(
        `NOGROUP No such consumer group '${groupName}' for key name '${key}'`,
        'NOGROUP'
      );
    }
    return new StreamError(`NOGROUP No such consumer group '${groupName}'`, 'NOGROUP');
  }
}

export class RedisStream {
  private entries: StreamEntry[] = [];
  private lastId: StreamId = { ms: 0, seq: 0 };
  private entriesAdded: number = 0;
  private groups: Map<string, StreamConsumerGroup> = new Map();

  constructor() {}

  public static compareIds(a: StreamId, b: StreamId): number {
    if (a.ms !== b.ms) {
      return a.ms < b.ms ? -1 : 1;
    }
    if (a.seq !== b.seq) {
      return a.seq < b.seq ? -1 : 1;
    }
    return 0;
  }

  public static formatId(id: StreamId): string {
    return `${id.ms}-${id.seq}`;
  }

  public static parseId(idStr: string): StreamId {
    const parts = idStr.split('-');
    if (parts.length !== 2) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    const ms = Number(parts[0]);
    const seq = Number(parts[1]);
    if (isNaN(ms) || isNaN(seq) || ms < 0 || seq < 0 || !Number.isInteger(ms) || !Number.isInteger(seq)) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    return { ms, seq };
  }

  /**
   * Parses a stream entry ID for XDEL / XTRIM MINID.
   * Accepts both "<ms>-<seq>" and "<ms>" (defaulting seq to 0).
   */
  public static parseEntryId(idStr: string): StreamId {
    if (idStr.length === 0) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    const dashIdx = idStr.indexOf('-');
    if (dashIdx === -1) {
      if (!STRICT_NONNEG_INT_REGEX.test(idStr)) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      const ms = Number(idStr);
      if (!Number.isSafeInteger(ms) || ms < 0) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      return { ms, seq: 0 };
    }
    if (idStr.indexOf('-', dashIdx + 1) !== -1) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    const msPart = idStr.slice(0, dashIdx);
    const seqPart = idStr.slice(dashIdx + 1);
    if (!STRICT_NONNEG_INT_REGEX.test(msPart) || !STRICT_NONNEG_INT_REGEX.test(seqPart)) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    const ms = Number(msPart);
    const seq = Number(seqPart);
    if (!Number.isSafeInteger(ms) || !Number.isSafeInteger(seq) || ms < 0 || seq < 0) {
      throw new StreamError('ERR Invalid stream ID specified as stream command argument');
    }
    return { ms, seq };
  }

  /**
   * Parses a stream group ID for XGROUP CREATE / XGROUP SETID.
   * Accepts '$', '0', '<ms>', or '<ms>-<seq>'.
   */
  public static parseGroupId(idStr: string, lastId: StreamId): StreamId {
    if (idStr === '$') {
      return { ms: lastId.ms, seq: lastId.seq };
    }
    return RedisStream.parseEntryId(idStr);
  }

  /**
   * Validates that `val` is a finite safe non-negative integer.
   */
  public static assertNonNegativeInt(
    val: number,
    message: string = 'ERR value is not an integer or out of range'
  ): number {
    if (!Number.isSafeInteger(val) || val < 0) {
      throw new StreamError(message);
    }
    return val;
  }

  /**
   * Parses an inclusive or exclusive ('(' prefix) boundary ID for XRANGE / XPENDING.
   */
  public static parseRangeBound(boundary: string, isEnd: boolean): StreamRangeBound {
    if (boundary.startsWith('(')) {
      const inner = boundary.slice(1);
      if (inner === '-' || inner === '+' || inner.length === 0) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      if (!inner.includes('-')) {
        if (!STRICT_NONNEG_INT_REGEX.test(inner)) {
          throw new StreamError('ERR Invalid stream ID specified as stream command argument');
        }
        const ms = Number(inner);
        if (!Number.isSafeInteger(ms) || ms < 0) {
          throw new StreamError('ERR Invalid stream ID specified as stream command argument');
        }
        return { id: { ms, seq: isEnd ? Infinity : 0 }, exclusive: true };
      }
      return { id: RedisStream.parseEntryId(inner), exclusive: true };
    }
    if (boundary === '-') return { id: { ms: 0, seq: 0 }, exclusive: false };
    if (boundary === '+') return { id: { ms: Infinity, seq: Infinity }, exclusive: false };
    if (!boundary.includes('-')) {
      if (!STRICT_NONNEG_INT_REGEX.test(boundary)) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      const ms = Number(boundary);
      if (!Number.isSafeInteger(ms) || ms < 0) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      return { id: { ms, seq: isEnd ? Infinity : 0 }, exclusive: false };
    }
    return { id: RedisStream.parseId(boundary), exclusive: false };
  }

  public static estimateEntryBytes(entry: StreamEntry): number {
    let size = 32;
    for (const [k, v] of entry.fields) {
      size += Buffer.byteLength(k) + v.length + 16;
    }
    return size;
  }

  public getLastId(): StreamId {
    return { ...this.lastId };
  }

  public getLastIdString(): string {
    return RedisStream.formatId(this.lastId);
  }

  public getEntriesAdded(): number {
    return this.entriesAdded;
  }

  public len(): number {
    return this.entries.length;
  }

  public getEntries(): StreamEntry[] {
    return this.entries;
  }

  public hasGroups(): boolean {
    return this.groups.size > 0;
  }

  public getGroups(): Map<string, StreamConsumerGroup> {
    return this.groups;
  }

  public getGroup(groupName: string): StreamConsumerGroup | undefined {
    return this.groups.get(groupName);
  }

  public estimateGroupBytes(): number {
    let size = 0;
    for (const group of this.groups.values()) {
      size += Buffer.byteLength(group.name) + 64;
      for (const consumer of group.consumers.values()) {
        size += Buffer.byteLength(consumer.name) + 48;
      }
      for (const pe of group.pel.values()) {
        size += Buffer.byteLength(pe.consumer) + 64;
      }
    }
    return size;
  }

  protected requireGroup(groupName: string, key?: string, context?: string): StreamConsumerGroup {
    const group = this.groups.get(groupName);
    if (!group) {
      throw StreamError.noGroup(groupName, key, context);
    }
    return group;
  }

  protected getOrCreateConsumer(
    group: StreamConsumerGroup,
    consumerName: string,
    now: number
  ): { consumer: StreamConsumer; created: boolean } {
    const existing = group.consumers.get(consumerName);
    if (existing) {
      return { consumer: existing, created: false };
    }
    const consumer: StreamConsumer = {
      name: consumerName,
      seenTime: now,
      activeTime: null,
      pending: new Map(),
    };
    group.consumers.set(consumerName, consumer);
    return { consumer, created: true };
  }

  private findFirstIndexAfter(id: StreamId): number {
    let lo = 0;
    let hi = this.entries.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      const e = this.entries[mid]!;
      if (RedisStream.compareIds({ ms: e.ms, seq: e.seq }, id) <= 0) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  private findEntryById(targetId: StreamId): StreamEntry | null {
    let lo = 0;
    let hi = this.entries.length - 1;
    while (lo <= hi) {
      const mid = (lo + hi) >>> 1;
      const entry = this.entries[mid]!;
      const cmp = RedisStream.compareIds({ ms: entry.ms, seq: entry.seq }, targetId);
      if (cmp === 0) return entry;
      if (cmp < 0) lo = mid + 1;
      else hi = mid - 1;
    }
    return null;
  }

  private static isWithinRange(
    id: StreamId,
    start: StreamRangeBound,
    end: StreamRangeBound
  ): boolean {
    const cmpStart = RedisStream.compareIds(id, start.id);
    if (start.exclusive ? cmpStart <= 0 : cmpStart < 0) return false;
    const cmpEnd = RedisStream.compareIds(id, end.id);
    if (end.exclusive ? cmpEnd >= 0 : cmpEnd > 0) return false;
    return true;
  }

  private transferPelOwnership(
    group: StreamConsumerGroup,
    pe: StreamPendingEntry,
    targetConsumerName: string,
    now: number
  ): StreamConsumer {
    if (pe.consumer !== targetConsumerName) {
      group.consumers.get(pe.consumer)?.pending.delete(pe.id);
      pe.consumer = targetConsumerName;
    }
    const { consumer } = this.getOrCreateConsumer(group, targetConsumerName, now);
    consumer.pending.set(pe.id, pe);
    return consumer;
  }

  protected computeEntriesRead(id: StreamId, explicitEntriesRead?: number | null): number | null {
    if (explicitEntriesRead !== undefined) {
      if (explicitEntriesRead !== null) {
        RedisStream.assertNonNegativeInt(explicitEntriesRead);
      }
      return explicitEntriesRead;
    }
    if (id.ms === 0 && id.seq === 0) return 0;
    if (RedisStream.compareIds(id, this.lastId) >= 0) return this.entriesAdded;
    if (this.entriesAdded === this.entries.length) {
      return this.findFirstIndexAfter(id);
    }
    return null;
  }

  /**
   * Adds an entry to the stream with explicit or auto-generated ID ('*').
   */
  public add(
    idSpec: string,
    fields: [string, Buffer][],
    maxlen?: number
  ): string {
    let targetId: StreamId;

    if (idSpec === '*') {
      // Auto-generate ID: <now>-<seq>
      const now = Date.now();
      if (now > this.lastId.ms) {
        targetId = { ms: now, seq: 0 };
      } else {
        // Monotonic sequence increment within same ms
        targetId = { ms: this.lastId.ms, seq: this.lastId.seq + 1 };
      }
    } else if (idSpec.endsWith('-*')) {
      // Explicit ms, auto-generate sequence: <ms>-*
      const msPart = Number(idSpec.slice(0, -2));
      if (isNaN(msPart) || msPart < 0 || !Number.isInteger(msPart)) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      if (msPart < this.lastId.ms) {
        throw new StreamError('ERR The ID specified in XADD is equal or smaller than the target stream top item');
      } else if (msPart === this.lastId.ms) {
        targetId = { ms: msPart, seq: this.lastId.seq + 1 };
      } else {
        targetId = { ms: msPart, seq: 0 };
      }
    } else {
      targetId = RedisStream.parseId(idSpec);
      // Validates strict monotonicity: must be > (0, 0) and > lastId
      if (targetId.ms === 0 && targetId.seq === 0) {
        throw new StreamError('ERR The ID specified in XADD must be greater than 0-0');
      }
      if (
        (this.entries.length > 0 || this.lastId.ms > 0 || this.lastId.seq > 0) &&
        RedisStream.compareIds(targetId, this.lastId) <= 0
      ) {
        throw new StreamError('ERR The ID specified in XADD is equal or smaller than the target stream top item');
      }
    }

    const formattedId = RedisStream.formatId(targetId);
    const entry: StreamEntry = {
      id: formattedId,
      ms: targetId.ms,
      seq: targetId.seq,
      fields,
    };

    this.entries.push(entry);
    this.lastId = targetId;
    this.entriesAdded++;

    if (maxlen !== undefined && maxlen >= 0 && this.entries.length > maxlen) {
      this.trim(maxlen);
    }

    return formattedId;
  }

  /**
   * Trims stream entries to maxlen oldest elements discarded.
   */
  public trim(maxlen: number): number {
    if (this.entries.length <= maxlen) return 0;
    const toRemove = this.entries.length - maxlen;
    this.entries.splice(0, toRemove);
    return toRemove;
  }

  /**
   * Removes entries matching the specified stream IDs and returns the removed StreamEntry objects.
   * Validates all IDs before mutating. Preserves lastId and entriesAdded.
   */
  public removeIds(ids: string[]): StreamEntry[] {
    const targets = new Set<string>();
    for (const raw of ids) {
      const parsed = RedisStream.parseEntryId(raw);
      targets.add(RedisStream.formatId(parsed));
    }
    if (targets.size === 0 || this.entries.length === 0) return [];

    const kept: StreamEntry[] = [];
    const removed: StreamEntry[] = [];
    for (const entry of this.entries) {
      if (targets.has(entry.id)) {
        removed.push(entry);
      } else {
        kept.push(entry);
      }
    }
    if (removed.length > 0) {
      this.entries = kept;
    }
    return removed;
  }

  /**
   * XDEL helper returning the count of removed entries.
   */
  public del(...ids: string[]): number {
    return this.removeIds(ids).length;
  }

  /**
   * Validates and executes XTRIM MAXLEN or MINID, returning removed entries for memory accounting.
   * Both exact (=) and approximate (~) modes enforce the exact threshold without over-trimming.
   */
  public trimEntries(
    strategy: 'MAXLEN' | 'MINID',
    threshold: number | string,
    _exact: boolean = true
  ): StreamEntry[] {
    if (strategy === 'MAXLEN') {
      let maxlen: number;
      if (typeof threshold === 'number') {
        maxlen = threshold;
      } else {
        if (!/^[+-]?\d+$/.test(threshold)) {
          throw new StreamError('ERR value is not an integer or out of range');
        }
        maxlen = Number(threshold);
      }
      if (!Number.isSafeInteger(maxlen)) {
        throw new StreamError('ERR value is not an integer or out of range');
      }
      if (maxlen < 0) {
        throw new StreamError('ERR The MAXLEN argument must be >= 0.');
      }
      if (this.entries.length <= maxlen) return [];
      const toRemove = this.entries.length - maxlen;
      return this.entries.splice(0, toRemove);
    }

    if (strategy === 'MINID') {
      const minId = RedisStream.parseEntryId(String(threshold));
      let lo = 0;
      let hi = this.entries.length;
      while (lo < hi) {
        const mid = (lo + hi) >>> 1;
        const e = this.entries[mid]!;
        if (RedisStream.compareIds({ ms: e.ms, seq: e.seq }, minId) < 0) {
          lo = mid + 1;
        } else {
          hi = mid;
        }
      }
      if (lo === 0) return [];
      return this.entries.splice(0, lo);
    }

    throw new StreamError('ERR syntax error');
  }

  /**
   * XTRIM helper returning the count of trimmed entries.
   */
  public trimByStrategy(
    strategy: 'MAXLEN' | 'MINID',
    threshold: number | string,
    exact: boolean = true
  ): number {
    return this.trimEntries(strategy, threshold, exact).length;
  }

  /**
   * Returns Redis XINFO STREAM metadata for this stream.
   */
  public info(): StreamInfo {
    return {
      length: this.entries.length,
      'last-generated-id': this.getLastIdString(),
      'entries-added': this.entriesAdded,
      'first-entry': this.entries.length > 0 ? this.entries[0]! : null,
      'last-entry': this.entries.length > 0 ? this.entries[this.entries.length - 1]! : null,
    };
  }

  /**
   * Parses boundary ID string for range queries:
   * '-' -> { ms: 0, seq: 0 }
   * '+' -> { ms: Infinity, seq: Infinity }
   * '123' -> { ms: 123, seq: 0 } (start) or { ms: 123, seq: Infinity } (end)
   */
  private parseBoundaryId(boundary: string, isEnd: boolean): StreamId {
    if (boundary === '-') return { ms: 0, seq: 0 };
    if (boundary === '+') return { ms: Infinity, seq: Infinity };

    if (!boundary.includes('-')) {
      const ms = Number(boundary);
      if (isNaN(ms) || ms < 0) {
        throw new StreamError('ERR Invalid stream ID specified as stream command argument');
      }
      return { ms, seq: isEnd ? Infinity : 0 };
    }

    return RedisStream.parseId(boundary);
  }

  /**
   * XRANGE key start end [COUNT count]
   */
  public range(startStr: string, endStr: string, count?: number): StreamEntry[] {
    const startId = this.parseBoundaryId(startStr, false);
    const endId = this.parseBoundaryId(endStr, true);

    const result: StreamEntry[] = [];
    const limit = count !== undefined && count > 0 ? count : Infinity;

    for (const entry of this.entries) {
      const entryId = { ms: entry.ms, seq: entry.seq };
      if (RedisStream.compareIds(entryId, startId) < 0) {
        continue;
      }
      if (RedisStream.compareIds(entryId, endId) > 0) {
        break;
      }
      result.push(entry);
      if (result.length >= limit) {
        break;
      }
    }

    return result;
  }

  /**
   * XREVRANGE key end start [COUNT count]
   */
  public revrange(endStr: string, startStr: string, count?: number): StreamEntry[] {
    const endId = this.parseBoundaryId(endStr, true);
    const startId = this.parseBoundaryId(startStr, false);

    const result: StreamEntry[] = [];
    const limit = count !== undefined && count > 0 ? count : Infinity;

    for (let i = this.entries.length - 1; i >= 0; i--) {
      const entry = this.entries[i];
      const entryId = { ms: entry.ms, seq: entry.seq };
      if (RedisStream.compareIds(entryId, endId) > 0) {
        continue;
      }
      if (RedisStream.compareIds(entryId, startId) < 0) {
        break;
      }
      result.push(entry);
      if (result.length >= limit) {
        break;
      }
    }

    return result;
  }

  /**
   * Reads entries strictly greater than `lastIdStr`
   */
  public readAfter(lastIdStr: string, count?: number): StreamEntry[] {
    let boundary: StreamId;
    if (lastIdStr === '$') {
      boundary = this.lastId;
    } else {
      boundary = RedisStream.parseId(lastIdStr);
    }

    const result: StreamEntry[] = [];
    const limit = count !== undefined && count > 0 ? count : Infinity;

    for (const entry of this.entries) {
      const entryId = { ms: entry.ms, seq: entry.seq };
      if (RedisStream.compareIds(entryId, boundary) > 0) {
        result.push(entry);
        if (result.length >= limit) {
          break;
        }
      }
    }

    return result;
  }

  /**
   * XGROUP CREATE <key> <group> <id|$>
   */
  public createGroup(
    groupName: string,
    idSpec: string,
    entriesRead?: number | null
  ): StreamConsumerGroup {
    if (this.groups.has(groupName)) {
      throw StreamError.busyGroup();
    }
    const lastDeliveredId = RedisStream.parseGroupId(idSpec, this.lastId);
    const resolvedEntriesRead = this.computeEntriesRead(lastDeliveredId, entriesRead);
    const group: StreamConsumerGroup = {
      name: groupName,
      lastDeliveredId,
      entriesRead: resolvedEntriesRead,
      pel: new Map(),
      consumers: new Map(),
    };
    this.groups.set(groupName, group);
    return group;
  }

  /**
   * XGROUP DESTROY <key> <group>
   */
  public destroyGroup(groupName: string): number {
    return this.groups.delete(groupName) ? 1 : 0;
  }

  /**
   * XGROUP SETID <key> <group> <id|$>
   */
  public setGroupId(
    groupName: string,
    idSpec: string,
    entriesRead?: number | null,
    key?: string
  ): void {
    const group = this.requireGroup(groupName, key);
    const nextId = RedisStream.parseGroupId(idSpec, this.lastId);
    group.lastDeliveredId = nextId;
    group.entriesRead = this.computeEntriesRead(nextId, entriesRead);
  }

  /**
   * XGROUP CREATECONSUMER <key> <group> <consumer>
   */
  public createConsumer(
    groupName: string,
    consumerName: string,
    now: number = Date.now(),
    key?: string
  ): number {
    const group = this.requireGroup(groupName, key);
    const { created } = this.getOrCreateConsumer(group, consumerName, now);
    return created ? 1 : 0;
  }

  /**
   * XGROUP DELCONSUMER <key> <group> <consumer>
   */
  public delConsumer(groupName: string, consumerName: string, key?: string): number {
    const group = this.requireGroup(groupName, key);
    const consumer = group.consumers.get(consumerName);
    if (!consumer) {
      return 0;
    }
    const pendingCount = consumer.pending.size;
    for (const id of consumer.pending.keys()) {
      group.pel.delete(id);
    }
    consumer.pending.clear();
    group.consumers.delete(consumerName);
    return pendingCount;
  }

  /**
   * XREADGROUP GROUP <group> <consumer> [COUNT count] [NOACK] STREAMS <key> <id>
   * - id === '>': delivers unread entries (> group.lastDeliveredId), advances lastDeliveredId,
   *   and inserts into PEL unless NOACK is true.
   * - id !== '>': reads from the consumer's own PEL (> id) without incrementing deliveryCount.
   */
  public readGroup(
    groupName: string,
    consumerName: string,
    idSpec: string,
    options: StreamReadGroupOptions = {},
    key?: string
  ): StreamGroupReadEntry[] {
    const group = this.requireGroup(groupName, key, 'XREADGROUP');
    const now = options.now ?? Date.now();
    if (options.count !== undefined) {
      RedisStream.assertNonNegativeInt(options.count);
    }
    const limit = options.count !== undefined && options.count > 0 ? options.count : Infinity;

    if (idSpec === '>') {
      const { consumer } = this.getOrCreateConsumer(group, consumerName, now);
      consumer.seenTime = now;

      const startIdx = this.findFirstIndexAfter(group.lastDeliveredId);
      const result: StreamGroupReadEntry[] = [];
      for (let i = startIdx; i < this.entries.length && result.length < limit; i++) {
        const entry = this.entries[i]!;
        result.push({
          id: entry.id,
          ms: entry.ms,
          seq: entry.seq,
          fields: entry.fields,
        });
      }

      if (result.length > 0) {
        const last = result[result.length - 1]!;
        group.lastDeliveredId = { ms: last.ms, seq: last.seq };
        if (group.entriesRead !== null) {
          group.entriesRead += result.length;
        }
        consumer.activeTime = now;

        if (!options.noAck) {
          for (const item of result) {
            const pe: StreamPendingEntry = {
              id: item.id,
              ms: item.ms,
              seq: item.seq,
              consumer: consumerName,
              deliveryTime: now,
              deliveryCount: 1,
            };
            group.pel.set(item.id, pe);
            consumer.pending.set(item.id, pe);
          }
        }
      }

      return result;
    }

    const startAfter = RedisStream.parseEntryId(idSpec);
    const { consumer } = this.getOrCreateConsumer(group, consumerName, now);
    consumer.seenTime = now;

    const matching: StreamPendingEntry[] = [];
    for (const pe of consumer.pending.values()) {
      if (RedisStream.compareIds({ ms: pe.ms, seq: pe.seq }, startAfter) > 0) {
        matching.push(pe);
      }
    }
    matching.sort((a, b) => RedisStream.compareIds(a, b));

    const selected = limit === Infinity ? matching : matching.slice(0, limit);
    if (selected.length > 0) {
      consumer.activeTime = now;
    }

    return selected.map((pe) => {
      const entry = this.findEntryById({ ms: pe.ms, seq: pe.seq });
      return {
        id: pe.id,
        ms: pe.ms,
        seq: pe.seq,
        fields: entry ? entry.fields : null,
      };
    });
  }

  /**
   * XACK <key> <group> <id> [id ...]
   */
  public ackGroup(groupName: string, ids: string[]): number {
    const canonicalIds = ids.map((raw) => RedisStream.formatId(RedisStream.parseEntryId(raw)));
    const group = this.groups.get(groupName);
    if (!group) {
      return 0;
    }
    let acked = 0;
    for (const id of canonicalIds) {
      const pe = group.pel.get(id);
      if (pe) {
        group.pel.delete(id);
        group.consumers.get(pe.consumer)?.pending.delete(id);
        acked++;
      }
    }
    return acked;
  }

  /**
   * XPENDING <key> <group> (2-arg summary)
   */
  public pendingSummary(groupName: string, key?: string): StreamPendingSummary {
    const group = this.requireGroup(groupName, key, 'XPENDING');
    if (group.pel.size === 0) {
      return { count: 0, minId: null, maxId: null, consumers: [] };
    }

    let minEntry: StreamPendingEntry | null = null;
    let maxEntry: StreamPendingEntry | null = null;
    for (const pe of group.pel.values()) {
      if (!minEntry || RedisStream.compareIds(pe, minEntry) < 0) {
        minEntry = pe;
      }
      if (!maxEntry || RedisStream.compareIds(pe, maxEntry) > 0) {
        maxEntry = pe;
      }
    }

    const consumers: StreamPendingConsumerSummary[] = [];
    for (const consumer of group.consumers.values()) {
      if (consumer.pending.size > 0) {
        consumers.push({ name: consumer.name, count: consumer.pending.size });
      }
    }
    consumers.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));

    return {
      count: group.pel.size,
      minId: minEntry!.id,
      maxId: maxEntry!.id,
      consumers,
    };
  }

  /**
   * XPENDING <key> <group> [[IDLE min-idle-time] start end count [consumer]]
   */
  public pendingRange(
    groupName: string,
    options: StreamPendingRangeOptions,
    key?: string
  ): StreamPendingDetail[] {
    const group = this.requireGroup(groupName, key, 'XPENDING');
    const now = options.now ?? Date.now();
    if (!Number.isSafeInteger(options.count)) {
      throw new StreamError('ERR value is not an integer or out of range');
    }
    if (options.minIdleTime !== undefined) {
      RedisStream.assertNonNegativeInt(options.minIdleTime);
    }
    const startBound = RedisStream.parseRangeBound(options.start, false);
    const endBound = RedisStream.parseRangeBound(options.end, true);

    if (options.count <= 0) {
      return [];
    }

    const source =
      options.consumer !== undefined
        ? group.consumers.get(options.consumer)?.pending.values()
        : group.pel.values();
    if (!source) {
      return [];
    }

    const matched: StreamPendingDetail[] = [];
    for (const pe of source) {
      if (!RedisStream.isWithinRange({ ms: pe.ms, seq: pe.seq }, startBound, endBound)) {
        continue;
      }
      const idleMs = Math.max(0, now - pe.deliveryTime);
      if (options.minIdleTime !== undefined && idleMs < options.minIdleTime) {
        continue;
      }
      matched.push({
        id: pe.id,
        consumer: pe.consumer,
        idleMs,
        deliveryCount: pe.deliveryCount,
      });
    }

    matched.sort((a, b) =>
      RedisStream.compareIds(RedisStream.parseId(a.id), RedisStream.parseId(b.id))
    );
    return matched.slice(0, options.count);
  }

  /**
   * XCLAIM <key> <group> <consumer> <min-idle-time> <id...> [IDLE ms] [TIME ms] [RETRYCOUNT n] [FORCE] [JUSTID]
   */
  public claimGroup(
    groupName: string,
    consumerName: string,
    minIdleTime: number,
    ids: string[],
    options: StreamClaimOptions = {},
    key?: string
  ): StreamClaimResult {
    const group = this.requireGroup(groupName, key, 'XCLAIM');
    RedisStream.assertNonNegativeInt(minIdleTime, 'ERR Invalid min-idle-time argument for XCLAIM');
    if (options.idle !== undefined) {
      RedisStream.assertNonNegativeInt(options.idle, 'ERR Invalid IDLE option value for XCLAIM');
    }
    if (options.time !== undefined) {
      RedisStream.assertNonNegativeInt(options.time, 'ERR Invalid TIME option value for XCLAIM');
    }
    if (options.retryCount !== undefined) {
      RedisStream.assertNonNegativeInt(
        options.retryCount,
        'ERR Invalid RETRYCOUNT option value for XCLAIM'
      );
    }

    const parsedIds = ids.map((raw) => RedisStream.parseEntryId(raw));
    const now = options.now ?? Date.now();
    const targetDeliveryTime =
      options.time !== undefined
        ? options.time
        : options.idle !== undefined
          ? Math.max(0, now - options.idle)
          : now;

    const claimedIds: string[] = [];
    const claimedEntries: StreamEntry[] = [];
    const seen = new Set<string>();

    for (const targetId of parsedIds) {
      const idStr = RedisStream.formatId(targetId);
      if (seen.has(idStr)) continue;
      seen.add(idStr);

      const existingPel = group.pel.get(idStr);
      const streamEntry = this.findEntryById(targetId);

      if (existingPel !== undefined) {
        const idleMs = Math.max(0, now - existingPel.deliveryTime);
        if (idleMs < minIdleTime) {
          continue;
        }
        if (streamEntry === null) {
          group.pel.delete(idStr);
          group.consumers.get(existingPel.consumer)?.pending.delete(idStr);
          continue;
        }
        const targetConsumer = this.transferPelOwnership(group, existingPel, consumerName, now);
        existingPel.deliveryTime = targetDeliveryTime;
        if (options.retryCount !== undefined) {
          existingPel.deliveryCount = options.retryCount;
        } else if (!options.justId) {
          existingPel.deliveryCount += 1;
        }
        targetConsumer.seenTime = now;
        targetConsumer.activeTime = now;
        claimedIds.push(idStr);
        claimedEntries.push(streamEntry);
      } else if (options.force && streamEntry !== null) {
        const pe: StreamPendingEntry = {
          id: idStr,
          ms: targetId.ms,
          seq: targetId.seq,
          consumer: consumerName,
          deliveryTime: targetDeliveryTime,
          deliveryCount: options.retryCount !== undefined ? options.retryCount : 1,
        };
        group.pel.set(idStr, pe);
        const { consumer } = this.getOrCreateConsumer(group, consumerName, now);
        consumer.pending.set(idStr, pe);
        consumer.seenTime = now;
        consumer.activeTime = now;
        claimedIds.push(idStr);
        claimedEntries.push(streamEntry);
      }
    }

    return options.justId
      ? { justId: true, ids: claimedIds }
      : { justId: false, entries: claimedEntries };
  }

  /**
   * XINFO GROUPS <key>
   */
  public infoGroups(): StreamGroupInfo[] {
    const out: StreamGroupInfo[] = [];
    for (const group of this.groups.values()) {
      let lag: number | null;
      if (RedisStream.compareIds(group.lastDeliveredId, this.lastId) >= 0) {
        lag = 0;
      } else if (group.entriesRead !== null) {
        lag = Math.max(0, this.entriesAdded - group.entriesRead);
      } else if (this.entries.length === 0) {
        lag = 0;
      } else {
        const first = this.entries[0]!;
        if (RedisStream.compareIds(group.lastDeliveredId, { ms: first.ms, seq: first.seq }) >= 0) {
          lag = this.entries.length - this.findFirstIndexAfter(group.lastDeliveredId);
        } else {
          lag = null;
        }
      }

      out.push({
        name: group.name,
        consumers: group.consumers.size,
        pending: group.pel.size,
        'last-delivered-id': RedisStream.formatId(group.lastDeliveredId),
        'entries-read': group.entriesRead,
        lag,
      });
    }
    return out;
  }

  /**
   * XINFO CONSUMERS <key> <group>
   */
  public infoConsumers(
    groupName: string,
    now: number = Date.now(),
    key?: string
  ): StreamConsumerInfo[] {
    const group = this.requireGroup(groupName, key);
    const out: StreamConsumerInfo[] = [];
    for (const c of group.consumers.values()) {
      out.push({
        name: c.name,
        pending: c.pending.size,
        idle: Math.max(0, now - c.seenTime),
        inactive: c.activeTime !== null ? Math.max(0, now - c.activeTime) : -1,
      });
    }
    return out;
  }

  /**
   * Serializes the complete stream state (exact lastId, entriesAdded, binary entries,
   * and consumer groups with consumers and PEL) into a deterministic versioned binary Buffer.
   *
   * Layout (v3):
   * - version: uint8 (3)
   * - lastId.ms: uint64 LE
   * - lastId.seq: uint64 LE
   * - entriesAdded: uint64 LE
   * - entryCount: uint32 LE
   * - entries[entryCount]:
   *   - ms: uint64 LE
   *   - seq: uint64 LE
   *   - fieldCount: uint32 LE
   *   - fields[fieldCount]:
   *     - keyLen: uint32 LE + utf8 bytes
   *     - valLen: uint32 LE + raw bytes
   * - groupCount: uint32 LE
   * - groups[groupCount]:
   *   - nameLen: uint32 LE + utf8 bytes
   *   - lastDeliveredId.ms: uint64 LE
   *   - lastDeliveredId.seq: uint64 LE
   *   - entriesReadFlag: uint8 (0 = null, 1 = uint64 LE follows)
   *   - consumerCount: uint32 LE
   *   - consumers[consumerCount]:
   *     - nameLen: uint32 LE + utf8 bytes
   *     - seenTime: uint64 LE
   *     - activeTimeFlag: uint8 (0 = null, 1 = uint64 LE follows)
   *   - pelCount: uint32 LE
   *   - pel[pelCount]:
   *     - ms: uint64 LE
   *     - seq: uint64 LE
   *     - consumerNameLen: uint32 LE + utf8 bytes
   *     - deliveryTime: uint64 LE
   *     - deliveryCount: uint64 LE
   */
  public toBinary(): Buffer {
    const chunks: Buffer[] = [];
    const header = Buffer.allocUnsafe(29);
    header[0] = STREAM_BINARY_VERSION;
    header.writeBigUInt64LE(BigInt(this.lastId.ms), 1);
    header.writeBigUInt64LE(BigInt(this.lastId.seq), 9);
    header.writeBigUInt64LE(BigInt(this.entriesAdded), 17);
    header.writeUInt32LE(this.entries.length, 25);
    chunks.push(header);

    for (const entry of this.entries) {
      const entryHeader = Buffer.allocUnsafe(20);
      entryHeader.writeBigUInt64LE(BigInt(entry.ms), 0);
      entryHeader.writeBigUInt64LE(BigInt(entry.seq), 8);
      entryHeader.writeUInt32LE(entry.fields.length, 16);
      chunks.push(entryHeader);

      for (const [fieldKey, fieldVal] of entry.fields) {
        const keyBuf = Buffer.from(fieldKey, 'utf8');
        const keyLenBuf = Buffer.allocUnsafe(4);
        keyLenBuf.writeUInt32LE(keyBuf.length, 0);
        const valLenBuf = Buffer.allocUnsafe(4);
        valLenBuf.writeUInt32LE(fieldVal.length, 0);
        chunks.push(keyLenBuf, keyBuf, valLenBuf, fieldVal);
      }
    }

    const groupCountBuf = Buffer.allocUnsafe(4);
    groupCountBuf.writeUInt32LE(this.groups.size, 0);
    chunks.push(groupCountBuf);

    for (const group of this.groups.values()) {
      const gNameBuf = Buffer.from(group.name, 'utf8');
      const gHead = Buffer.allocUnsafe(4 + gNameBuf.length + 17 + (group.entriesRead !== null ? 8 : 0) + 4);
      let gPos = 0;
      gHead.writeUInt32LE(gNameBuf.length, gPos);
      gPos += 4;
      gNameBuf.copy(gHead, gPos);
      gPos += gNameBuf.length;
      gHead.writeBigUInt64LE(BigInt(group.lastDeliveredId.ms), gPos);
      gPos += 8;
      gHead.writeBigUInt64LE(BigInt(group.lastDeliveredId.seq), gPos);
      gPos += 8;
      if (group.entriesRead !== null) {
        gHead[gPos++] = 1;
        gHead.writeBigUInt64LE(BigInt(group.entriesRead), gPos);
        gPos += 8;
      } else {
        gHead[gPos++] = 0;
      }
      gHead.writeUInt32LE(group.consumers.size, gPos);
      chunks.push(gHead);

      for (const consumer of group.consumers.values()) {
        const cNameBuf = Buffer.from(consumer.name, 'utf8');
        const cBuf = Buffer.allocUnsafe(4 + cNameBuf.length + 9 + (consumer.activeTime !== null ? 8 : 0));
        let cPos = 0;
        cBuf.writeUInt32LE(cNameBuf.length, cPos);
        cPos += 4;
        cNameBuf.copy(cBuf, cPos);
        cPos += cNameBuf.length;
        cBuf.writeBigUInt64LE(BigInt(consumer.seenTime), cPos);
        cPos += 8;
        if (consumer.activeTime !== null) {
          cBuf[cPos++] = 1;
          cBuf.writeBigUInt64LE(BigInt(consumer.activeTime), cPos);
        } else {
          cBuf[cPos++] = 0;
        }
        chunks.push(cBuf);
      }

      const pelCountBuf = Buffer.allocUnsafe(4);
      pelCountBuf.writeUInt32LE(group.pel.size, 0);
      chunks.push(pelCountBuf);

      for (const pe of group.pel.values()) {
        const pOwnerBuf = Buffer.from(pe.consumer, 'utf8');
        const pBuf = Buffer.allocUnsafe(20 + pOwnerBuf.length + 16);
        let pPos = 0;
        pBuf.writeBigUInt64LE(BigInt(pe.ms), pPos);
        pPos += 8;
        pBuf.writeBigUInt64LE(BigInt(pe.seq), pPos);
        pPos += 8;
        pBuf.writeUInt32LE(pOwnerBuf.length, pPos);
        pPos += 4;
        pOwnerBuf.copy(pBuf, pPos);
        pPos += pOwnerBuf.length;
        pBuf.writeBigUInt64LE(BigInt(pe.deliveryTime), pPos);
        pPos += 8;
        pBuf.writeBigUInt64LE(BigInt(pe.deliveryCount), pPos);
        chunks.push(pBuf);
      }
    }

    return Buffer.concat(chunks);
  }

  /**
   * Reconstructs a RedisStream from its deterministic binary snapshot (supports v1, v2, and v3).
   * Enforces strict framing bounds, monotonicity invariants, and no trailing garbage.
   */
  public static fromBinary(buf: Buffer): RedisStream {
    if (!Buffer.isBuffer(buf) || buf.length < 21) {
      throw new StreamError('Invalid stream binary payload: buffer too short');
    }

    const version = buf[0];
    if (
      version !== STREAM_BINARY_VERSION_V1 &&
      version !== STREAM_BINARY_VERSION_V2 &&
      version !== STREAM_BINARY_VERSION
    ) {
      throw new StreamError(`Unsupported stream binary version: ${version}`);
    }

    const lastMsBig = buf.readBigUInt64LE(1);
    const lastSeqBig = buf.readBigUInt64LE(9);
    if (lastMsBig > MAX_SAFE_BIGINT || lastSeqBig > MAX_SAFE_BIGINT) {
      throw new StreamError('Invalid stream binary payload: lastId out of safe integer range');
    }

    const lastId: StreamId = { ms: Number(lastMsBig), seq: Number(lastSeqBig) };
    let entryCount: number;
    let entriesAdded: number;
    let offset: number;

    if (version >= STREAM_BINARY_VERSION_V2) {
      if (buf.length < 29) {
        throw new StreamError('Invalid stream binary payload: buffer too short');
      }
      const entriesAddedBig = buf.readBigUInt64LE(17);
      if (entriesAddedBig > MAX_SAFE_BIGINT) {
        throw new StreamError('Invalid stream binary payload: entriesAdded out of safe integer range');
      }
      entriesAdded = Number(entriesAddedBig);
      entryCount = buf.readUInt32LE(25);
      if (entriesAdded < entryCount) {
        throw new StreamError('Invalid stream binary payload: entriesAdded smaller than entryCount');
      }
      offset = 29;
    } else {
      entryCount = buf.readUInt32LE(17);
      entriesAdded = entryCount;
      offset = 21;
    }

    // Each entry requires at least 20 bytes (ms + seq + fieldCount)
    if (BigInt(buf.length - offset) < BigInt(entryCount) * 20n) {
      throw new StreamError('Invalid stream binary payload: truncated entry table');
    }

    const stream = new RedisStream();
    let prevId: StreamId | null = null;

    for (let i = 0; i < entryCount; i++) {
      if (offset + 20 > buf.length) {
        throw new StreamError('Invalid stream binary payload: unexpected EOF reading entry header');
      }
      const msBig = buf.readBigUInt64LE(offset);
      const seqBig = buf.readBigUInt64LE(offset + 8);
      const fieldCount = buf.readUInt32LE(offset + 16);
      offset += 20;

      if (msBig > MAX_SAFE_BIGINT || seqBig > MAX_SAFE_BIGINT) {
        throw new StreamError('Invalid stream binary payload: entry ID out of safe integer range');
      }

      const curId: StreamId = { ms: Number(msBig), seq: Number(seqBig) };
      if (curId.ms === 0 && curId.seq === 0) {
        throw new StreamError('Invalid stream binary payload: entry ID must be greater than 0-0');
      }
      if (prevId !== null && RedisStream.compareIds(curId, prevId) <= 0) {
        throw new StreamError('Invalid stream binary payload: entry IDs are not strictly monotonic');
      }
      if (RedisStream.compareIds(curId, lastId) > 0) {
        throw new StreamError('Invalid stream binary payload: entry ID exceeds stream lastId');
      }
      prevId = curId;

      if (BigInt(buf.length - offset) < BigInt(fieldCount) * 8n) {
        throw new StreamError('Invalid stream binary payload: truncated entry fields');
      }

      const fields: [string, Buffer][] = [];
      for (let f = 0; f < fieldCount; f++) {
        if (offset + 4 > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading field key length');
        }
        const keyLen = buf.readUInt32LE(offset);
        offset += 4;
        if (offset + keyLen > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading field key');
        }
        const fieldKey = buf.toString('utf8', offset, offset + keyLen);
        offset += keyLen;

        if (offset + 4 > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading field value length');
        }
        const valLen = buf.readUInt32LE(offset);
        offset += 4;
        if (offset + valLen > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading field value');
        }
        const fieldVal = Buffer.from(buf.subarray(offset, offset + valLen));
        offset += valLen;

        fields.push([fieldKey, fieldVal]);
      }

      stream.entries.push({
        id: RedisStream.formatId(curId),
        ms: curId.ms,
        seq: curId.seq,
        fields,
      });
    }

    if (version >= STREAM_BINARY_VERSION) {
      if (offset + 4 > buf.length) {
        throw new StreamError('Invalid stream binary payload: unexpected EOF reading consumer group count');
      }
      const groupCount = buf.readUInt32LE(offset);
      offset += 4;
      if (BigInt(buf.length - offset) < BigInt(groupCount) * 29n) {
        throw new StreamError('Invalid stream binary payload: truncated consumer group table');
      }

      const readSafeU64 = (label: string): number => {
        if (offset + 8 > buf.length) {
          throw new StreamError(`Invalid stream binary payload: unexpected EOF reading ${label}`);
        }
        const v = buf.readBigUInt64LE(offset);
        offset += 8;
        if (v > MAX_SAFE_BIGINT) {
          throw new StreamError(`Invalid stream binary payload: ${label} out of safe integer range`);
        }
        return Number(v);
      };

      const readLengthPrefixedUtf8 = (label: string): string => {
        if (offset + 4 > buf.length) {
          throw new StreamError(`Invalid stream binary payload: unexpected EOF reading ${label} length`);
        }
        const len = buf.readUInt32LE(offset);
        offset += 4;
        if (offset + len > buf.length) {
          throw new StreamError(`Invalid stream binary payload: unexpected EOF reading ${label}`);
        }
        const str = buf.toString('utf8', offset, offset + len);
        offset += len;
        return str;
      };

      for (let g = 0; g < groupCount; g++) {
        const groupName = readLengthPrefixedUtf8('group name');
        if (stream.groups.has(groupName)) {
          throw new StreamError(`Invalid stream binary payload: duplicate consumer group '${groupName}'`);
        }
        const lastDeliveredMs = readSafeU64('group lastDeliveredId.ms');
        const lastDeliveredSeq = readSafeU64('group lastDeliveredId.seq');
        if (offset + 1 > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading entriesRead flag');
        }
        const entriesReadFlag = buf[offset++];
        if (entriesReadFlag !== 0 && entriesReadFlag !== 1) {
          throw new StreamError('Invalid stream binary payload: invalid entriesRead flag');
        }
        const entriesRead = entriesReadFlag === 1 ? readSafeU64('group entriesRead') : null;

        if (offset + 4 > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading consumer count');
        }
        const consumerCount = buf.readUInt32LE(offset);
        offset += 4;
        if (BigInt(buf.length - offset) < BigInt(consumerCount) * 13n) {
          throw new StreamError('Invalid stream binary payload: truncated consumer table');
        }

        const consumers = new Map<string, StreamConsumer>();
        for (let c = 0; c < consumerCount; c++) {
          const consumerName = readLengthPrefixedUtf8('consumer name');
          if (consumers.has(consumerName)) {
            throw new StreamError(`Invalid stream binary payload: duplicate consumer '${consumerName}'`);
          }
          const seenTime = readSafeU64('consumer seenTime');
          if (offset + 1 > buf.length) {
            throw new StreamError('Invalid stream binary payload: unexpected EOF reading activeTime flag');
          }
          const activeFlag = buf[offset++];
          if (activeFlag !== 0 && activeFlag !== 1) {
            throw new StreamError('Invalid stream binary payload: invalid activeTime flag');
          }
          const activeTime = activeFlag === 1 ? readSafeU64('consumer activeTime') : null;
          consumers.set(consumerName, {
            name: consumerName,
            seenTime,
            activeTime,
            pending: new Map(),
          });
        }

        if (offset + 4 > buf.length) {
          throw new StreamError('Invalid stream binary payload: unexpected EOF reading PEL count');
        }
        const pelCount = buf.readUInt32LE(offset);
        offset += 4;
        if (BigInt(buf.length - offset) < BigInt(pelCount) * 36n) {
          throw new StreamError('Invalid stream binary payload: truncated PEL table');
        }

        const pel = new Map<string, StreamPendingEntry>();
        for (let p = 0; p < pelCount; p++) {
          const peMs = readSafeU64('PEL entry ms');
          const peSeq = readSafeU64('PEL entry seq');
          if (peMs === 0 && peSeq === 0) {
            throw new StreamError('Invalid stream binary payload: PEL entry ID must be greater than 0-0');
          }
          const peConsumer = readLengthPrefixedUtf8('PEL consumer');
          const deliveryTime = readSafeU64('PEL deliveryTime');
          const deliveryCount = readSafeU64('PEL deliveryCount');
          const owner = consumers.get(peConsumer);
          if (!owner) {
            throw new StreamError(
              `Invalid stream binary payload: PEL entry references unknown consumer '${peConsumer}'`
            );
          }
          const idStr = RedisStream.formatId({ ms: peMs, seq: peSeq });
          if (pel.has(idStr)) {
            throw new StreamError(`Invalid stream binary payload: duplicate PEL entry '${idStr}'`);
          }
          const pe: StreamPendingEntry = {
            id: idStr,
            ms: peMs,
            seq: peSeq,
            consumer: peConsumer,
            deliveryTime,
            deliveryCount,
          };
          pel.set(idStr, pe);
          owner.pending.set(idStr, pe);
        }

        stream.groups.set(groupName, {
          name: groupName,
          lastDeliveredId: { ms: lastDeliveredMs, seq: lastDeliveredSeq },
          entriesRead,
          pel,
          consumers,
        });
      }
    }

    if (offset !== buf.length) {
      throw new StreamError('Invalid stream binary payload: unexpected trailing bytes');
    }

    stream.lastId = lastId;
    stream.entriesAdded = entriesAdded;
    return stream;
  }
}
