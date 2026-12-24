import { SkipList, parseScoreBound, parseLexBound, type ScoreRangeOptions } from './skiplist.ts';
import {
  RedisStream,
  StreamError,
  type StreamEntry,
  type StreamInfo,
  type StreamGroupInfo,
  type StreamConsumerInfo,
  type StreamPendingSummary,
  type StreamPendingDetail,
  type StreamPendingRangeOptions,
  type StreamGroupReadEntry,
  type StreamReadGroupOptions,
  type StreamClaimOptions,
  type StreamClaimResult,
} from './stream.ts';
import { BitmapHelper, type BitfieldOp } from './bitmap.ts';
import { HyperLogLog } from './hll.ts';
import { AOFManager } from './aof.ts';
import {
  validateCoordinates,
  encodeGeohash52,
  decodeGeohash52,
  haversineDistanceMeters,
  toMeters,
  fromMeters,
  parseGeoUnit,
  computeGeohashSearchWindows,
  type GeoUnit,
  type GeoCoordinates,
} from './geo.ts';
import { BloomFilter } from './bloom.ts';
import { CountMinSketch, type CMSInfo } from './cms.ts';
import { CuckooFilter, type CuckooInfo } from './cuckoo.ts';
import { TopK, type TopKInfo, type TopKListEntry } from './topk.ts';
import { TDigest, type TDigestInfo } from './tdigest.ts';
import {
  TimeSeries,
  parseLabelFilter,
  parseDuplicatePolicy,
  type DuplicatePolicy,
  type LabelFilter,
  type TimeSeriesOptions,
  type TimeSeriesAddOptions,
  type TimeSeriesSample,
  type TimeSeriesRangeOptions,
  type TimeSeriesMRangeOptions,
  type TimeSeriesMRangeEntry,
  type TimeSeriesInfo,
} from './timeseries.ts';
import {
  JsonDocument,
  parseJsonValue,
  normalizeJsonPath,
  type JsonValue,
  type JsonTypeName,
  type JsonSetOptions,
  type JsonFormatOptions,
} from './json.ts';
import {
  VectorSetData,
  compileVectorFilter,
  parseVectorAttributes,
  parseVectorFP32Blob,
  parseVectorMetric,
  parseVectorQuantization,
  type VectorInput,
  type VectorAddEntryOptions,
  type VectorSimOptions,
  type VectorSimMatch,
  type VectorEmbRaw,
  type VectorSetInfo,
} from './vectorset.ts';
import { RDBEncoder, RDBDecoder } from './rdb.ts';
import {
  type StorageEntry,
  type StorageData,
  type ZSetData,
  type RedisDataType,
  type SetOptions,
  type GetExOptions,
  type RestoreOptions,
  type LPosOptions,
  type ZStoreAggregate,
  type ZStoreOptions,
  type StreamTrimStrategy,
  type EngineOptions,
  type StorageStats,
  WrongTypeError,
} from './types.ts';
import { MemoryGovernor } from '../eviction/governor.ts';
import { updateLFU, LFU_INIT_VAL } from '../eviction/lfu.ts';
import type { KeyspaceNotifier, KeyspaceEventCategory } from '../pubsub/keyspace.ts';

const MIN_INT64 = -9223372036854775808n;
const MAX_INT64 = 9223372036854775807n;
const STRICT_INT64_REGEX = /^[+-]?\d+$/;
const STRICT_FLOAT_REGEX = /^[+-]?(?:\d+\.?\d*|\.\d+)(?:[eE][+-]?\d+)?$/;
const MAX_REDIS_STRING_BYTES = 512 * 1024 * 1024;

export function parseSignedInt64(raw: string): bigint {
  if (!STRICT_INT64_REGEX.test(raw)) {
    throw new Error('ERR value is not an integer or out of range');
  }
  const val = BigInt(raw);
  if (val < MIN_INT64 || val > MAX_INT64) {
    throw new Error('ERR value is not an integer or out of range');
  }
  return val;
}

export function parseStrictFiniteFloat(
  raw: string,
  errorMessage: string = 'ERR value is not a valid float'
): number {
  if (!STRICT_FLOAT_REGEX.test(raw)) {
    throw new Error(errorMessage);
  }
  const val = Number(raw);
  if (!Number.isFinite(val)) {
    throw new Error(errorMessage);
  }
  return val;
}

export function formatRedisFloat(value: number): string {
  if (!Number.isFinite(value)) {
    throw new Error('ERR increment would produce NaN or Infinity');
  }
  if (value === 0) return '0';
  if (Number.isInteger(value) && Math.abs(value) <= Number.MAX_SAFE_INTEGER) {
    return value.toString();
  }
  const normalized = Number(value.toPrecision(15));
  return normalized === 0 ? '0' : normalized.toString();
}

/**
 * High-Performance Concurrent-friendly In-Memory Storage Engine.
 * Supports:
 * - Polymorphic data structures (String, Hash, List, Set, Sorted Set with SkipList)
 * - Dual-layer expiration strategy (Passive + Adaptive Active Probabilistic Sweeps)
 * - Dense array swap-and-pop index for O(1) random TTL sampling
 * - Optional transactional Append-Only File (AOF) persistence & online compaction
 */
export class StorageEngine {
  // Primary key-value storage: key -> StorageEntry
  private store: Map<string, StorageEntry> = new Map();

  // Secondary index for expiring keys: key -> expiresAt (epoch ms)
  private expires: Map<string, number> = new Map();

  // Dense array of expiring keys for O(1) uniform random sampling
  private expiringKeyList: string[] = [];
  private expiringKeyIndex: Map<string, number> = new Map();

  // Secondary label index for RedisTimeSeries (TSDB-TYPE)
  private tsLabelIndex: Map<string, Map<string, Set<string>>> = new Map();
  private tsKeyLabels: Map<string, Map<string, string>> = new Map();

  private options: Required<EngineOptions>;
  private activeTimer: NodeJS.Timeout | null = null;
  private aof: AOFManager | null = null;
  private isReplayingAOF: boolean = false;
  private memoryGovernor: MemoryGovernor;
  private keyspaceNotifier: KeyspaceNotifier | null = null;

  // Telemetry & metrics
  private statsCounters = {
    hits: 0,
    misses: 0,
    expiredPassive: 0,
    expiredActive: 0,
    activeCyclesCount: 0,
    memoryEstimateBytes: 0,
  };

  constructor(options: EngineOptions = {}) {
    this.options = {
      activeExpireIntervalMs: options.activeExpireIntervalMs ?? 100,
      activeExpireSampleSize: options.activeExpireSampleSize ?? 20,
      activeExpireMaxTimeBudgetMs: options.activeExpireMaxTimeBudgetMs ?? 5,
      activeExpireThresholdRatio: options.activeExpireThresholdRatio ?? 0.25,
      aofEnabled: options.aofEnabled ?? false,
      aofFilePath: options.aofFilePath ?? './appendonly.aof',
      aofFsyncPolicy: options.aofFsyncPolicy ?? 'everysec',
      maxmemory: options.maxmemory ?? 0,
      maxmemoryPolicy: options.maxmemoryPolicy ?? 'noeviction',
      evictionSampleSize: options.evictionSampleSize ?? 5,
      keyspaceNotifier: options.keyspaceNotifier ?? null,
    };

    this.keyspaceNotifier = this.options.keyspaceNotifier;

    this.memoryGovernor = new MemoryGovernor({
      maxmemory: this.options.maxmemory,
      policy: this.options.maxmemoryPolicy,
      sampleSize: this.options.evictionSampleSize,
      target: {
        getMemoryUsage: () => this.statsCounters.memoryEstimateBytes,
        getKeys: () => Array.from(this.store.keys()),
        getVolatileKeys: () => Array.from(this.expires.keys()),
        getEntry: (k) => this.store.get(k),
        delete: (k) => {
          const deleted = this.deleteInternal(k, false, false);
          if (deleted) {
            this.emitKeyspace('evicted', 'evicted', k);
          }
          return deleted;
        },
        sampleRandomKeys: (count, volatileOnly) => {
          const source = volatileOnly ? this.expiringKeyList : Array.from(this.store.keys());
          if (source.length === 0) return [];
          if (source.length <= count) return [...source];

          const result: string[] = [];
          const copy = [...source];
          for (let i = 0; i < count; i++) {
            const idx = Math.floor(Math.random() * copy.length);
            result.push(copy[idx]);
            copy[idx] = copy[copy.length - 1];
            copy.pop();
          }
          return result;
        },
      },
    });

    if (this.options.aofEnabled) {
      this.aof = new AOFManager(this.options.aofFilePath, this.options.aofFsyncPolicy);
      this.aof.open();
      // Replay existing AOF data before accepting traffic
      this.isReplayingAOF = true;
      try {
        this.aof.recover(this);
      } finally {
        this.isReplayingAOF = false;
      }
    }

    this.startActiveExpiration();
  }

  private startActiveExpiration(): void {
    if (this.activeTimer !== null) return;

    this.activeTimer = setInterval(() => {
      this.activeExpireCycle();
    }, this.options.activeExpireIntervalMs);

    this.activeTimer.unref();
  }

  public close(): void {
    if (this.activeTimer !== null) {
      clearInterval(this.activeTimer);
      this.activeTimer = null;
    }
    if (this.aof !== null) {
      this.aof.close();
      this.aof = null;
    }
  }

  public getAOF(): AOFManager | null {
    return this.aof;
  }

  public getMemoryGovernor(): MemoryGovernor {
    return this.memoryGovernor;
  }

  public setKeyspaceNotifier(notifier: KeyspaceNotifier | null): void {
    this.keyspaceNotifier = notifier;
  }

  public getKeyspaceNotifier(): KeyspaceNotifier | null {
    return this.keyspaceNotifier;
  }

  private emitKeyspace(category: KeyspaceEventCategory, event: string, key: string): void {
    if (this.isReplayingAOF || !this.keyspaceNotifier) return;
    this.keyspaceNotifier.notify(category, event, key);
  }

  public recordAccess(entry: StorageEntry): void {
    const now = Date.now();
    entry.lastAccessTime = now;
    if (entry.lfuCounter === undefined) entry.lfuCounter = LFU_INIT_VAL;
    if (entry.lfuDecayTime === undefined) entry.lfuDecayTime = now;
    updateLFU(entry as any, now);
  }

  private logAOF(commandArgs: (string | Buffer)[]): void {
    if (this.aof !== null && !this.isReplayingAOF) {
      this.aof.append(commandArgs);
    }
  }

  /**
   * Passive (Lazy) eviction check.
   */
  private isExpired(key: string, entry: StorageEntry): boolean {
    if (entry.expiresAt !== null && entry.expiresAt <= Date.now()) {
      this.deleteInternal(key, true /* isPassive */);
      this.emitKeyspace('expired', 'expired', key);
      return true;
    }
    return false;
  }

  /**
   * Removes key from storage and secondary expiration index.
   */
  private deleteInternal(key: string, isPassive: boolean, countAsExpiry: boolean = true): boolean {
    const entry = this.store.get(key);
    if (!entry) return false;

    this.reclaimMemoryEstimate(key, entry.data);
    if (entry.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(key);
    }
    this.store.delete(key);

    if (this.expires.has(key)) {
      this.expires.delete(key);
      this.removeFromExpiringList(key);
    }

    if (countAsExpiry) {
      if (isPassive) {
        this.statsCounters.expiredPassive++;
      } else {
        this.statsCounters.expiredActive++;
      }
    }

    return true;
  }

  private removeFromExpiringList(key: string): void {
    const index = this.expiringKeyIndex.get(key);
    if (index === undefined) return;

    const lastIdx = this.expiringKeyList.length - 1;
    const lastKey = this.expiringKeyList[lastIdx];

    if (index !== lastIdx) {
      this.expiringKeyList[index] = lastKey;
      this.expiringKeyIndex.set(lastKey, index);
    }

    this.expiringKeyList.pop();
    this.expiringKeyIndex.delete(key);
  }

  private addToExpiringList(key: string, expiresAt: number): void {
    this.expires.set(key, expiresAt);
    if (!this.expiringKeyIndex.has(key)) {
      this.expiringKeyList.push(key);
      this.expiringKeyIndex.set(key, this.expiringKeyList.length - 1);
    }
  }

  /**
   * Active Probabilistic Expiration Cycle (Redis adaptive algorithm).
   */
  public activeExpireCycle(): void {
    this.statsCounters.activeCyclesCount++;
    const totalExpiring = this.expiringKeyList.length;
    if (totalExpiring === 0) return;

    const startTime = performance.now();
    const now = Date.now();

    do {
      const currentCount = this.expiringKeyList.length;
      if (currentCount === 0) break;

      const sampleSize = Math.min(this.options.activeExpireSampleSize, currentCount);
      let expiredCount = 0;

      for (let i = 0; i < sampleSize; i++) {
        const randomIndex = Math.floor(Math.random() * this.expiringKeyList.length);
        const candidateKey = this.expiringKeyList[randomIndex];
        const candidateExp = this.expires.get(candidateKey);

        if (candidateExp !== undefined && candidateExp <= now) {
          this.deleteInternal(candidateKey, false);
          this.emitKeyspace('expired', 'expired', candidateKey);
          expiredCount++;
        }
      }

      const ratio = expiredCount / sampleSize;
      const elapsed = performance.now() - startTime;

      if (
        ratio < this.options.activeExpireThresholdRatio ||
        elapsed >= this.options.activeExpireMaxTimeBudgetMs
      ) {
        break;
      }
    } while (this.expiringKeyList.length > 0);
  }

  /**
   * TYPE key
   */
  public type(key: string): RedisDataType | 'none' {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 'none';
    }
    return entry.data.type;
  }

  // ==========================================
  // STRING OPERATIONS
  // ==========================================

  public set(key: string, value: Buffer | string, options: SetOptions = {}): boolean {
    return this.setInternal(key, value, options, 'set');
  }

  private setInternal(
    key: string,
    value: Buffer | string,
    options: SetOptions = {},
    eventName: string | null = 'set'
  ): boolean {
    const existing = this.store.get(key);
    const isExisted = existing !== undefined && !this.isExpired(key, existing);

    if (options.nx && isExisted) return false;
    if (options.xx && !isExisted) return false;

    const valBuffer = Buffer.isBuffer(value) ? value : Buffer.from(value, 'utf8');
    const now = Date.now();
    const hasExplicitExpire =
      options.ex !== undefined ||
      options.px !== undefined ||
      options.exat !== undefined ||
      options.pxat !== undefined;

    let expiresAt: number | null = null;
    if (options.keepttl && isExisted && existing) {
      expiresAt = existing.expiresAt;
    } else if (options.ex !== undefined) {
      expiresAt = now + Math.round(options.ex * 1000);
    } else if (options.px !== undefined) {
      expiresAt = now + Math.round(options.px);
    } else if (options.exat !== undefined) {
      expiresAt = Math.round(options.exat * 1000);
    } else if (options.pxat !== undefined) {
      expiresAt = Math.round(options.pxat);
    }

    if (expiresAt !== null && expiresAt <= now) {
      if (isExisted) this.deleteInternal(key, true);
      if (eventName) {
        this.emitKeyspace('string', eventName, key);
        this.emitKeyspace('expired', 'expired', key);
      }
      return true;
    }

    if (existing) {
      this.reclaimMemoryEstimate(key, existing.data);
    }

    const data: StorageData = { type: 'string', value: valBuffer };
    this.trackMemoryEstimate(key, data);

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(key, data);
      if (existing) {
        this.trackMemoryEstimate(key, existing.data);
      }
      throw err;
    }

    const entry: StorageEntry = {
      data,
      expiresAt,
      createdAt: isExisted && existing ? existing.createdAt : now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: isExisted && existing?.lfuCounter !== undefined ? existing.lfuCounter : LFU_INIT_VAL,
      lfuDecayTime: isExisted && existing?.lfuDecayTime !== undefined ? existing.lfuDecayTime : now,
    };

    this.store.set(key, entry);
    if (existing && existing.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(key);
    }

    if (expiresAt !== null) {
      this.addToExpiringList(key, expiresAt);
    } else if (this.expires.has(key)) {
      this.expires.delete(key);
      this.removeFromExpiringList(key);
    }

    // AOF logging
    const aofArgs: (string | Buffer)[] = ['SET', key, valBuffer];
    if (expiresAt !== null) {
      aofArgs.push('PXAT', expiresAt.toString());
    }
    this.logAOF(aofArgs);

    if (eventName) {
      this.emitKeyspace('string', eventName, key);
    }
    if (eventName === 'set' && hasExplicitExpire && expiresAt !== null) {
      this.emitKeyspace('generic', 'expire', key);
    }

    return true;
  }

  public get(key: string): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }

    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }

    this.statsCounters.hits++;
    this.recordAccess(entry);
    return entry.data.value;
  }

  public mget(keys: string[]): (Buffer | null)[] {
    return keys.map((key) => {
      try {
        return this.get(key);
      } catch (err) {
        if (err instanceof WrongTypeError) return null;
        throw err;
      }
    });
  }

  public mset(entries: Array<[string, Buffer | string]>): void {
    for (const [key, value] of entries) {
      this.set(key, value);
    }
  }

  public msetnx(entries: Array<[string, Buffer | string]>): boolean {
    for (const [key] of entries) {
      const existing = this.store.get(key);
      if (existing !== undefined && !this.isExpired(key, existing)) {
        return false;
      }
    }
    for (const [key, value] of entries) {
      this.set(key, value);
    }
    return true;
  }

  public incr(key: string): number | bigint {
    return this.incrby(key, 1n);
  }

  public decr(key: string): number | bigint {
    return this.incrby(key, -1n);
  }

  public incrby(key: string, increment: number | bigint | string): number | bigint {
    const delta =
      typeof increment === 'bigint'
        ? increment
        : parseSignedInt64(increment.toString());
    if (delta < MIN_INT64 || delta > MAX_INT64) {
      throw new Error('ERR value is not an integer or out of range');
    }

    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    let current = 0n;
    if (entry) {
      if (entry.data.type !== 'string') {
        throw new WrongTypeError();
      }
      current = parseSignedInt64(entry.data.value.toString('utf8'));
    }

    const next = current + delta;
    if (next < MIN_INT64 || next > MAX_INT64) {
      throw new Error('ERR increment or decrement would overflow');
    }

    this.setInternal(key, Buffer.from(next.toString(), 'ascii'), { keepttl: true }, 'incrby');
    const asNum = Number(next);
    return Number.isSafeInteger(asNum) ? asNum : next;
  }

  public decrby(key: string, decrement: number | bigint | string): number | bigint {
    const delta =
      typeof decrement === 'bigint'
        ? decrement
        : parseSignedInt64(decrement.toString());
    if (delta < MIN_INT64 || delta > MAX_INT64) {
      throw new Error('ERR value is not an integer or out of range');
    }
    if (delta === MIN_INT64) {
      // -MIN_INT64 overflows signed 64-bit integer
      throw new Error('ERR decrement would overflow');
    }
    return this.incrby(key, -delta);
  }

  public append(key: string, value: Buffer | string): number {
    const appendBuf = Buffer.isBuffer(value) ? value : Buffer.from(value, 'utf8');
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    if (!entry) {
      this.setInternal(key, appendBuf, {}, 'append');
      return appendBuf.length;
    }

    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }

    const combined = Buffer.concat([entry.data.value, appendBuf]);
    this.setInternal(key, combined, { keepttl: true }, 'append');
    return combined.length;
  }

  public strlen(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }
    this.recordAccess(entry);
    return entry.data.value.length;
  }

  public getdel(key: string): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }
    this.statsCounters.hits++;
    const val = entry.data.value;
    this.deleteInternal(key, true);
    this.logAOF(['DEL', key]);
    this.emitKeyspace('generic', 'del', key);
    return val;
  }

  public getex(key: string, options: GetExOptions = {}): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }

    this.statsCounters.hits++;
    this.recordAccess(entry);
    const val = entry.data.value;
    const now = Date.now();

    if (options.persist) {
      this.persist(key);
      return val;
    }

    let expiresAt: number | null = null;
    if (options.ex !== undefined) {
      expiresAt = now + Math.round(options.ex * 1000);
    } else if (options.px !== undefined) {
      expiresAt = now + Math.round(options.px);
    } else if (options.exat !== undefined) {
      expiresAt = Math.round(options.exat * 1000);
    } else if (options.pxat !== undefined) {
      expiresAt = Math.round(options.pxat);
    }

    if (expiresAt !== null) {
      if (expiresAt <= now) {
        this.deleteInternal(key, true);
        this.logAOF(['DEL', key]);
        this.emitKeyspace('generic', 'del', key);
      } else {
        entry.expiresAt = expiresAt;
        this.addToExpiringList(key, expiresAt);
        this.logAOF(['PEXPIREAT', key, expiresAt.toString()]);
        this.emitKeyspace('generic', 'expire', key);
      }
    }

    return val;
  }

  public setnx(key: string, value: Buffer | string): boolean {
    return this.setInternal(key, value, { nx: true }, 'set');
  }

  public setex(key: string, seconds: number, value: Buffer | string): void {
    if (!Number.isInteger(seconds) || seconds <= 0) {
      throw new Error("ERR invalid expire time in 'setex' command");
    }
    this.setInternal(key, value, { ex: seconds }, 'set');
  }

  public psetex(key: string, milliseconds: number, value: Buffer | string): void {
    if (!Number.isInteger(milliseconds) || milliseconds <= 0) {
      throw new Error("ERR invalid expire time in 'psetex' command");
    }
    this.setInternal(key, value, { px: milliseconds }, 'set');
  }

  public getrange(key: string, start: number, end: number): Buffer {
    if (!Number.isInteger(start) || !Number.isInteger(end)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return Buffer.alloc(0);
    }
    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }

    this.statsCounters.hits++;
    this.recordAccess(entry);

    const buf = entry.data.value;
    const len = buf.length;
    if (len === 0) return Buffer.alloc(0);
    if (start < 0 && end < 0 && start > end) {
      return Buffer.alloc(0);
    }

    let s = start < 0 ? len + start : start;
    let e = end < 0 ? len + end : end;
    if (s < 0) s = 0;
    if (e < 0) e = 0;
    if (e >= len) e = len - 1;
    if (s > e) return Buffer.alloc(0);

    return Buffer.from(buf.subarray(s, e + 1));
  }

  public setrange(key: string, offset: number, value: Buffer | string): number {
    if (!Number.isInteger(offset) || offset < 0) {
      throw new Error('ERR offset is out of range');
    }

    const valBuf = Buffer.isBuffer(value) ? value : Buffer.from(value, 'utf8');
    if (offset + valBuf.length > MAX_REDIS_STRING_BYTES) {
      throw new Error('ERR string exceeds maximum allowed size (proto-max-bulk-len)');
    }

    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    if (!entry) {
      if (valBuf.length === 0) {
        return 0;
      }
      const newBuf = Buffer.alloc(offset + valBuf.length);
      valBuf.copy(newBuf, offset);
      this.setInternal(key, newBuf, {}, 'setrange');
      return newBuf.length;
    }

    if (entry.data.type !== 'string') {
      throw new WrongTypeError();
    }

    if (valBuf.length === 0) {
      this.recordAccess(entry);
      return entry.data.value.length;
    }

    const existingBuf = entry.data.value;
    const newLen = Math.max(existingBuf.length, offset + valBuf.length);
    const newBuf = Buffer.alloc(newLen);
    existingBuf.copy(newBuf, 0);
    valBuf.copy(newBuf, offset);

    this.setInternal(key, newBuf, { keepttl: true }, 'setrange');
    return newBuf.length;
  }

  public incrbyfloat(key: string, increment: number | string): string {
    const delta =
      typeof increment === 'number'
        ? (() => {
            if (!Number.isFinite(increment)) {
              throw new Error('ERR value is not a valid float');
            }
            return increment;
          })()
        : parseStrictFiniteFloat(increment, 'ERR value is not a valid float');

    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    let current = 0;
    if (entry) {
      if (entry.data.type !== 'string') {
        throw new WrongTypeError();
      }
      current = parseStrictFiniteFloat(
        entry.data.value.toString('utf8'),
        'ERR value is not a valid float'
      );
    }

    const formatted = formatRedisFloat(current + delta);
    this.setInternal(key, Buffer.from(formatted, 'ascii'), { keepttl: true }, 'incrbyfloat');
    return formatted;
  }

  // ==========================================
  // BITMAP OPERATIONS
  // ==========================================

  public setbit(key: string, offset: number, value: 0 | 1): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    let buf: Buffer;
    if (!entry) {
      buf = Buffer.alloc(0);
    } else {
      if (entry.data.type !== 'string') throw new WrongTypeError();
      buf = entry.data.value;
    }

    const { buffer: newBuf, oldBit } = BitmapHelper.setBit(buf, offset, value);
    this.setInternal(key, newBuf, {}, 'setbit');
    return oldBit;
  }

  public getbit(key: string, offset: number): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'string') throw new WrongTypeError();
    this.recordAccess(entry);
    return BitmapHelper.getBit(entry.data.value, offset);
  }

  public bitcount(key: string, start?: number, end?: number): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'string') throw new WrongTypeError();
    this.recordAccess(entry);
    return BitmapHelper.bitCount(entry.data.value, start, end);
  }

  public bitpos(key: string, bit: 0 | 1, start?: number, end?: number): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return bit === 0 ? 0 : -1;
    }
    if (entry.data.type !== 'string') throw new WrongTypeError();
    this.recordAccess(entry);
    return BitmapHelper.bitPos(entry.data.value, bit, start, end);
  }

  public bitop(op: 'AND' | 'OR' | 'XOR' | 'NOT', destKey: string, ...srcKeys: string[]): number {
    const buffers: Buffer[] = [];
    for (const k of srcKeys) {
      const entry = this.store.get(k);
      if (!entry || this.isExpired(k, entry)) {
        buffers.push(Buffer.alloc(0));
      } else {
        if (entry.data.type !== 'string') throw new WrongTypeError();
        this.recordAccess(entry);
        buffers.push(entry.data.value);
      }
    }

    const result = BitmapHelper.bitOp(op, buffers);
    this.setInternal(destKey, result, {}, 'set');
    return result.length;
  }

  /**
   * Executes BITFIELD subcommands and returns both the result array and whether
   * the underlying key was mutated (used by server to gate replication/WATCH).
   */
  public bitfieldDetailed(
    key: string,
    ops: BitfieldOp[]
  ): { results: (number | bigint | null)[]; mutated: boolean } {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    let buf: Buffer;
    if (!entry) {
      buf = Buffer.alloc(0);
    } else {
      if (entry.data.type !== 'string') throw new WrongTypeError();
      buf = entry.data.value;
    }

    const { buffer: newBuf, results, mutated } = BitmapHelper.bitfield(buf, ops);
    if (mutated) {
      this.setInternal(key, newBuf, { keepttl: true }, 'bitfield');
    } else if (entry) {
      this.recordAccess(entry);
    } else if (ops.some((op) => op.type === 'GET')) {
      this.emitKeyspace('missed', 'missed', key);
    }

    return { results, mutated };
  }

  public bitfield(key: string, ops: BitfieldOp[]): (number | bigint | null)[] {
    return this.bitfieldDetailed(key, ops).results;
  }

  // ==========================================
  // HYPERLOGLOG OPERATIONS
  // ==========================================

  public pfadd(key: string, ...elements: (string | Buffer)[]): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    let hll: HyperLogLog;
    if (!entry) {
      hll = new HyperLogLog();
    } else {
      if (entry.data.type !== 'string') throw new WrongTypeError();
      hll = HyperLogLog.fromBuffer(entry.data.value);
    }

    let modified = false;
    for (const elem of elements) {
      if (hll.add(elem)) {
        modified = true;
      }
    }

    if (modified || !entry) {
      this.setInternal(key, hll.toBuffer(), {}, 'pfadd');
      return modified ? 1 : 0;
    }
    return 0;
  }

  public pfcount(...keys: string[]): number {
    if (keys.length === 0) return 0;

    if (keys.length === 1) {
      const entry = this.store.get(keys[0]);
      if (!entry || this.isExpired(keys[0], entry)) {
        this.emitKeyspace('missed', 'missed', keys[0]);
        return 0;
      }
      if (entry.data.type !== 'string') throw new WrongTypeError();
      this.recordAccess(entry);
      const hll = HyperLogLog.fromBuffer(entry.data.value);
      return hll.count();
    }

    // Merge in-memory
    const merged = new HyperLogLog();
    for (const k of keys) {
      const entry = this.store.get(k);
      if (!entry || this.isExpired(k, entry)) continue;
      if (entry.data.type !== 'string') throw new WrongTypeError();
      this.recordAccess(entry);
      const hll = HyperLogLog.fromBuffer(entry.data.value);
      merged.merge(hll);
    }
    return merged.count();
  }

  public pfmerge(destKey: string, ...srcKeys: string[]): boolean {
    const destEntry = this.store.get(destKey);
    let targetHll: HyperLogLog;
    if (destEntry && !this.isExpired(destKey, destEntry)) {
      if (destEntry.data.type !== 'string') throw new WrongTypeError();
      targetHll = HyperLogLog.fromBuffer(destEntry.data.value);
    } else {
      targetHll = new HyperLogLog();
    }

    for (const k of srcKeys) {
      const entry = this.store.get(k);
      if (!entry || this.isExpired(k, entry)) continue;
      if (entry.data.type !== 'string') throw new WrongTypeError();
      this.recordAccess(entry);
      const hll = HyperLogLog.fromBuffer(entry.data.value);
      targetHll.merge(hll);
    }

    this.setInternal(destKey, targetHll.toBuffer(), {}, 'pfmerge');
    return true;
  }

  // ==========================================
  // HASH OPERATIONS
  // ==========================================

  public hset(key: string, field: string, value: Buffer | string): number {
    return this.hsetInternal(key, field, value, 'hset');
  }

  private hsetInternal(
    key: string,
    field: string,
    value: Buffer | string,
    eventName: string = 'hset'
  ): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    const valBuffer = Buffer.isBuffer(value) ? value : Buffer.from(value, 'utf8');
    let isNewField = false;

    if (!entry) {
      const hashData: StorageData = {
        type: 'hash',
        value: new Map<string, Buffer>(),
      };
      entry = {
        data: hashData,
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      this.store.set(key, entry);
    } else if (entry.data.type !== 'hash') {
      throw new WrongTypeError();
    }

    const map = entry.data.value as Map<string, Buffer>;
    if (!map.has(field)) {
      isNewField = true;
    }

    map.set(field, valBuffer);
    entry.updatedAt = Date.now();
    this.statsCounters.memoryEstimateBytes += Buffer.byteLength(field) + valBuffer.length + 32;

    this.logAOF(['HSET', key, field, valBuffer]);
    this.emitKeyspace('hash', eventName, key);
    return isNewField ? 1 : 0;
  }

  public hget(key: string, field: string): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    const val = (entry.data.value as Map<string, Buffer>).get(field);
    if (!val) {
      this.statsCounters.misses++;
      return null;
    }

    this.statsCounters.hits++;
    return val;
  }

  public hmget(key: string, fields: string[]): (Buffer | null)[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return fields.map(() => null);
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    const map = entry.data.value as Map<string, Buffer>;
    return fields.map((f) => map.get(f) ?? null);
  }

  public hdel(key: string, ...fields: string[]): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    const map = entry.data.value as Map<string, Buffer>;
    let count = 0;
    for (const f of fields) {
      const existing = map.get(f);
      if (existing) {
        map.delete(f);
        count++;
        this.statsCounters.memoryEstimateBytes -= Buffer.byteLength(f) + existing.length + 32;
      }
    }

    if (count > 0) {
      this.logAOF(['HDEL', key, ...fields]);
      this.emitKeyspace('hash', 'hdel', key);
    }

    if (map.size === 0) {
      this.deleteInternal(key, true);
      if (count > 0) {
        this.emitKeyspace('generic', 'del', key);
      }
    }

    return count;
  }

  public hexists(key: string, field: string): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return false;
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();
    return (entry.data.value as Map<string, Buffer>).has(field);
  }

  public hgetall(key: string): [string, Buffer][] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    return Array.from((entry.data.value as Map<string, Buffer>).entries());
  }

  public hkeys(key: string): string[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    return Array.from((entry.data.value as Map<string, Buffer>).keys());
  }

  public hvals(key: string): Buffer[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();

    return Array.from((entry.data.value as Map<string, Buffer>).values());
  }

  public hlen(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();
    return (entry.data.value as Map<string, Buffer>).size;
  }

  public hsetnx(key: string, field: string, value: Buffer | string): boolean {
    const entry = this.store.get(key);
    if (entry && !this.isExpired(key, entry)) {
      if (entry.data.type !== 'hash') throw new WrongTypeError();
      if ((entry.data.value as Map<string, Buffer>).has(field)) {
        return false;
      }
    }
    this.hsetInternal(key, field, value, 'hset');
    return true;
  }

  public hincrby(key: string, field: string, increment: number | bigint | string): number | bigint {
    const delta =
      typeof increment === 'bigint'
        ? increment
        : parseSignedInt64(increment.toString());

    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    let current = 0n;
    if (entry) {
      if (entry.data.type !== 'hash') throw new WrongTypeError();
      const existingField = (entry.data.value as Map<string, Buffer>).get(field);
      if (existingField !== undefined) {
        try {
          current = parseSignedInt64(existingField.toString('utf8'));
        } catch {
          throw new Error('ERR hash value is not an integer');
        }
      }
    }

    const next = current + delta;
    if (next < MIN_INT64 || next > MAX_INT64) {
      throw new Error('ERR increment or decrement would overflow');
    }

    if (entry) {
      const prev = (entry.data.value as Map<string, Buffer>).get(field);
      if (prev) {
        this.statsCounters.memoryEstimateBytes = Math.max(
          0,
          this.statsCounters.memoryEstimateBytes - (Buffer.byteLength(field) + prev.length + 32)
        );
      }
    }

    this.hsetInternal(key, field, Buffer.from(next.toString(), 'ascii'), 'hincrby');
    const asNum = Number(next);
    return Number.isSafeInteger(asNum) ? asNum : next;
  }

  public hincrbyfloat(key: string, field: string, increment: number | string): string {
    const delta =
      typeof increment === 'number'
        ? (() => {
            if (!Number.isFinite(increment)) {
              throw new Error('ERR value is not a valid float');
            }
            return increment;
          })()
        : parseStrictFiniteFloat(increment, 'ERR value is not a valid float');

    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) {
      entry = undefined;
    }

    let current = 0;
    if (entry) {
      if (entry.data.type !== 'hash') throw new WrongTypeError();
      const existingField = (entry.data.value as Map<string, Buffer>).get(field);
      if (existingField !== undefined) {
        current = parseStrictFiniteFloat(
          existingField.toString('utf8'),
          'ERR hash value is not a float'
        );
      }
    }

    const formatted = formatRedisFloat(current + delta);

    if (entry) {
      const prev = (entry.data.value as Map<string, Buffer>).get(field);
      if (prev) {
        this.statsCounters.memoryEstimateBytes = Math.max(
          0,
          this.statsCounters.memoryEstimateBytes - (Buffer.byteLength(field) + prev.length + 32)
        );
      }
    }

    this.hsetInternal(key, field, Buffer.from(formatted, 'ascii'), 'hincrbyfloat');
    return formatted;
  }

  public hstrlen(key: string, field: string): number {
    const val = this.hget(key, field);
    return val ? val.length : 0;
  }

  public hrandfield(
    key: string,
    count?: number,
    withValues: boolean = false
  ): string | (string | Buffer)[] | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return count === undefined ? null : [];
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();
    this.recordAccess(entry);

    const entries = Array.from((entry.data.value as Map<string, Buffer>).entries());
    if (entries.length === 0) {
      return count === undefined ? null : [];
    }

    if (count === undefined) {
      const idx = Math.floor(Math.random() * entries.length);
      return entries[idx][0];
    }

    if (count === 0) {
      return [];
    }

    const result: (string | Buffer)[] = [];
    if (count > 0) {
      const pool = [...entries];
      const limit = Math.min(count, pool.length);
      for (let i = 0; i < limit; i++) {
        const randIdx = i + Math.floor(Math.random() * (pool.length - i));
        const tmp = pool[i];
        pool[i] = pool[randIdx];
        pool[randIdx] = tmp;
        result.push(pool[i][0]);
        if (withValues) {
          result.push(pool[i][1]);
        }
      }
    } else {
      const total = Math.abs(count);
      for (let i = 0; i < total; i++) {
        const randIdx = Math.floor(Math.random() * entries.length);
        result.push(entries[randIdx][0]);
        if (withValues) {
          result.push(entries[randIdx][1]);
        }
      }
    }

    return result;
  }

  // ==========================================
  // LIST OPERATIONS
  // ==========================================

  public lpush(key: string, ...values: (Buffer | string)[]): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    if (!entry) {
      entry = {
        data: { type: 'list', value: [] },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      this.store.set(key, entry);
    } else if (entry.data.type !== 'list') {
      throw new WrongTypeError();
    }

    const list = entry.data.value as Buffer[];
    for (const val of values) {
      const buf = Buffer.isBuffer(val) ? val : Buffer.from(val, 'utf8');
      list.unshift(buf);
      this.statsCounters.memoryEstimateBytes += buf.length + 16;
    }
    entry.updatedAt = Date.now();

    this.logAOF(['LPUSH', key, ...values.map((v) => (Buffer.isBuffer(v) ? v : Buffer.from(v)))]);
    if (values.length > 0) {
      this.emitKeyspace('list', 'lpush', key);
    }
    return list.length;
  }

  public rpush(key: string, ...values: (Buffer | string)[]): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    if (!entry) {
      entry = {
        data: { type: 'list', value: [] },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      this.store.set(key, entry);
    } else if (entry.data.type !== 'list') {
      throw new WrongTypeError();
    }

    const list = entry.data.value as Buffer[];
    for (const val of values) {
      const buf = Buffer.isBuffer(val) ? val : Buffer.from(val, 'utf8');
      list.push(buf);
      this.statsCounters.memoryEstimateBytes += buf.length + 16;
    }
    entry.updatedAt = Date.now();

    this.logAOF(['RPUSH', key, ...values.map((v) => (Buffer.isBuffer(v) ? v : Buffer.from(v)))]);
    if (values.length > 0) {
      this.emitKeyspace('list', 'rpush', key);
    }
    return list.length;
  }

  public lpop(key: string, count: number = 1): Buffer[] | Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    if (list.length === 0) return null;

    if (count === 1) {
      const popped = list.shift()!;
      this.statsCounters.memoryEstimateBytes -= popped.length + 16;
      const emptied = list.length === 0;
      if (emptied) this.deleteInternal(key, true);
      this.logAOF(['LPOP', key]);
      this.emitKeyspace('list', 'lpop', key);
      if (emptied) this.emitKeyspace('generic', 'del', key);
      return popped;
    }

    const poppedItems: Buffer[] = [];
    const numToPop = Math.min(count, list.length);
    for (let i = 0; i < numToPop; i++) {
      const item = list.shift()!;
      this.statsCounters.memoryEstimateBytes -= item.length + 16;
      poppedItems.push(item);
    }
    const emptied = list.length === 0;
    if (emptied) this.deleteInternal(key, true);
    this.logAOF(['LPOP', key, count.toString()]);
    if (poppedItems.length > 0) {
      this.emitKeyspace('list', 'lpop', key);
      if (emptied) this.emitKeyspace('generic', 'del', key);
    }
    return poppedItems;
  }

  public rpop(key: string, count: number = 1): Buffer[] | Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    if (list.length === 0) return null;

    if (count === 1) {
      const popped = list.pop()!;
      this.statsCounters.memoryEstimateBytes -= popped.length + 16;
      const emptied = list.length === 0;
      if (emptied) this.deleteInternal(key, true);
      this.logAOF(['RPOP', key]);
      this.emitKeyspace('list', 'rpop', key);
      if (emptied) this.emitKeyspace('generic', 'del', key);
      return popped;
    }

    const poppedItems: Buffer[] = [];
    const numToPop = Math.min(count, list.length);
    for (let i = 0; i < numToPop; i++) {
      const item = list.pop()!;
      this.statsCounters.memoryEstimateBytes -= item.length + 16;
      poppedItems.push(item);
    }
    const emptied = list.length === 0;
    if (emptied) this.deleteInternal(key, true);
    this.logAOF(['RPOP', key, count.toString()]);
    if (poppedItems.length > 0) {
      this.emitKeyspace('list', 'rpop', key);
      if (emptied) this.emitKeyspace('generic', 'del', key);
    }
    return poppedItems;
  }

  public lrange(key: string, start: number, stop: number): Buffer[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    const len = list.length;
    if (len === 0) return [];

    let startIdx = start < 0 ? len + start : start;
    let stopIdx = stop < 0 ? len + stop : stop;

    if (startIdx < 0) startIdx = 0;
    if (stopIdx >= len) stopIdx = len - 1;
    if (startIdx > stopIdx || startIdx >= len) return [];

    return list.slice(startIdx, stopIdx + 1);
  }

  public llen(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();
    return (entry.data.value as Buffer[]).length;
  }

  public lindex(key: string, index: number): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();
    this.recordAccess(entry);

    const list = entry.data.value as Buffer[];
    const resolved = index < 0 ? list.length + index : index;
    if (resolved < 0 || resolved >= list.length) return null;
    return list[resolved];
  }

  public lset(key: string, index: number, value: Buffer | string): void {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR no such key');
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    const resolved = index < 0 ? list.length + index : index;
    if (resolved < 0 || resolved >= list.length) {
      throw new Error('ERR index out of range');
    }

    const buf = Buffer.isBuffer(value) ? value : Buffer.from(value, 'utf8');
    const prev = list[resolved];
    this.statsCounters.memoryEstimateBytes += buf.length - prev.length;
    list[resolved] = buf;
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    this.logAOF(['LSET', key, resolved.toString(), buf]);
    this.emitKeyspace('list', 'lset', key);
  }

  public ltrim(key: string, start: number, stop: number): void {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return;
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    const len = list.length;
    if (len === 0) return;

    let startIdx = start < 0 ? len + start : start;
    let stopIdx = stop < 0 ? len + stop : stop;

    if (startIdx < 0) startIdx = 0;
    if (stopIdx >= len) stopIdx = len - 1;

    if (startIdx > stopIdx || startIdx >= len) {
      this.deleteInternal(key, true);
      this.logAOF(['DEL', key]);
      this.emitKeyspace('list', 'ltrim', key);
      this.emitKeyspace('generic', 'del', key);
      return;
    }

    const kept = list.slice(startIdx, stopIdx + 1);
    let reclaimed = 0;
    for (let i = 0; i < startIdx; i++) reclaimed += list[i].length + 16;
    for (let i = stopIdx + 1; i < len; i++) reclaimed += list[i].length + 16;

    this.statsCounters.memoryEstimateBytes = Math.max(
      0,
      this.statsCounters.memoryEstimateBytes - reclaimed
    );
    entry.data.value = kept;
    entry.updatedAt = Date.now();
    this.logAOF(['LTRIM', key, start.toString(), stop.toString()]);
    this.emitKeyspace('list', 'ltrim', key);
  }

  public lmove(
    source: string,
    destination: string,
    whereFrom: 'LEFT' | 'RIGHT',
    whereTo: 'LEFT' | 'RIGHT'
  ): Buffer | null {
    const srcEntry = this.store.get(source);
    if (!srcEntry || this.isExpired(source, srcEntry)) return null;
    if (srcEntry.data.type !== 'list') throw new WrongTypeError();

    if (source !== destination) {
      const dstEntry = this.store.get(destination);
      if (dstEntry && !this.isExpired(destination, dstEntry) && dstEntry.data.type !== 'list') {
        throw new WrongTypeError();
      }
    }

    const popped =
      whereFrom === 'LEFT' ? (this.lpop(source, 1) as Buffer | null) : (this.rpop(source, 1) as Buffer | null);
    if (popped === null) return null;

    if (whereTo === 'LEFT') {
      this.lpush(destination, popped);
    } else {
      this.rpush(destination, popped);
    }
    return popped;
  }

  public lpos(
    key: string,
    element: Buffer | string,
    options: LPosOptions = {}
  ): number | number[] | null {
    const rank = options.rank ?? 1;
    const count = options.count;
    const maxlen = options.maxlen ?? 0;

    if (!Number.isInteger(rank) || rank === 0) {
      throw new Error(
        "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list"
      );
    }
    if (count !== undefined && (!Number.isInteger(count) || count < 0)) {
      throw new Error("ERR COUNT can't be negative");
    }
    if (!Number.isInteger(maxlen) || maxlen < 0) {
      throw new Error("ERR MAXLEN can't be negative");
    }

    const hasCount = count !== undefined;
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return hasCount ? [] : null;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();
    this.recordAccess(entry);

    const list = entry.data.value as Buffer[];
    const target = Buffer.isBuffer(element) ? element : Buffer.from(element, 'utf8');
    const maxMatches = count === 0 ? Infinity : (count ?? 1);
    const step = rank > 0 ? 1 : -1;
    let index = rank > 0 ? 0 : list.length - 1;
    let toSkip = Math.abs(rank) - 1;
    let comparisons = 0;
    const matches: number[] = [];

    while (index >= 0 && index < list.length && (maxlen === 0 || comparisons < maxlen)) {
      comparisons++;
      if (list[index]!.equals(target)) {
        if (toSkip > 0) {
          toSkip--;
        } else {
          matches.push(index);
          if (matches.length >= maxMatches) break;
        }
      }
      index += step;
    }

    if (hasCount) return matches;
    return matches.length > 0 ? matches[0]! : null;
  }

  public linsert(
    key: string,
    position: 'BEFORE' | 'AFTER',
    pivot: Buffer | string,
    element: Buffer | string
  ): number {
    if (position !== 'BEFORE' && position !== 'AFTER') {
      throw new Error('ERR syntax error');
    }

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 0;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    const pivotBuf = Buffer.isBuffer(pivot) ? pivot : Buffer.from(pivot, 'utf8');
    let pivotIdx = -1;
    for (let i = 0; i < list.length; i++) {
      if (list[i]!.equals(pivotBuf)) {
        pivotIdx = i;
        break;
      }
    }
    if (pivotIdx === -1) {
      this.recordAccess(entry);
      return -1;
    }

    const elemBuf = Buffer.isBuffer(element) ? element : Buffer.from(element, 'utf8');
    const memDelta = elemBuf.length + 16;
    const insertIdx = position === 'BEFORE' ? pivotIdx : pivotIdx + 1;
    list.splice(insertIdx, 0, elemBuf);
    this.recordAccess(entry);
    this.statsCounters.memoryEstimateBytes += memDelta;
    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      list.splice(insertIdx, 1);
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - memDelta
      );
      throw err;
    }

    if (this.store.has(key)) {
      entry.updatedAt = Date.now();
    }

    this.logAOF(['LINSERT', key, position, pivotBuf, elemBuf]);
    this.emitKeyspace('list', 'linsert', key);
    return list.length;
  }

  public lpushx(key: string, ...values: (Buffer | string)[]): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 0;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    if (values.length === 0) {
      this.recordAccess(entry);
      return list.length;
    }

    const bufs = values.map((v) => (Buffer.isBuffer(v) ? v : Buffer.from(v, 'utf8')));
    let memDelta = 0;
    for (const buf of bufs) {
      list.unshift(buf);
      memDelta += buf.length + 16;
    }

    this.recordAccess(entry);
    this.statsCounters.memoryEstimateBytes += memDelta;
    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      list.splice(0, bufs.length);
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - memDelta
      );
      throw err;
    }

    if (this.store.has(key)) {
      entry.updatedAt = Date.now();
    }

    this.logAOF(['LPUSHX', key, ...bufs]);
    this.emitKeyspace('list', 'lpush', key);
    return list.length;
  }

  public rpushx(key: string, ...values: (Buffer | string)[]): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 0;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    if (values.length === 0) {
      this.recordAccess(entry);
      return list.length;
    }

    const bufs = values.map((v) => (Buffer.isBuffer(v) ? v : Buffer.from(v, 'utf8')));
    const prevLen = list.length;
    let memDelta = 0;
    for (const buf of bufs) {
      list.push(buf);
      memDelta += buf.length + 16;
    }

    this.recordAccess(entry);
    this.statsCounters.memoryEstimateBytes += memDelta;
    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      list.length = prevLen;
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - memDelta
      );
      throw err;
    }

    if (this.store.has(key)) {
      entry.updatedAt = Date.now();
    }

    this.logAOF(['RPUSHX', key, ...bufs]);
    this.emitKeyspace('list', 'rpush', key);
    return list.length;
  }

  public lrem(key: string, count: number, element: Buffer | string): number {
    if (!Number.isInteger(count)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 0;
    }
    if (entry.data.type !== 'list') throw new WrongTypeError();

    const list = entry.data.value as Buffer[];
    const target = Buffer.isBuffer(element) ? element : Buffer.from(element, 'utf8');
    let removed = 0;
    let reclaimed = 0;

    if (count === 0) {
      const kept: Buffer[] = [];
      for (let i = 0; i < list.length; i++) {
        const item = list[i]!;
        if (item.equals(target)) {
          removed++;
          reclaimed += item.length + 16;
        } else {
          kept.push(item);
        }
      }
      if (removed > 0) {
        entry.data.value = kept;
      }
    } else if (count > 0) {
      const kept: Buffer[] = [];
      for (let i = 0; i < list.length; i++) {
        const item = list[i]!;
        if (removed < count && item.equals(target)) {
          removed++;
          reclaimed += item.length + 16;
        } else {
          kept.push(item);
        }
      }
      if (removed > 0) {
        entry.data.value = kept;
      }
    } else {
      const limit = Math.abs(count);
      const keptReversed: Buffer[] = [];
      for (let i = list.length - 1; i >= 0; i--) {
        const item = list[i]!;
        if (removed < limit && item.equals(target)) {
          removed++;
          reclaimed += item.length + 16;
        } else {
          keptReversed.push(item);
        }
      }
      if (removed > 0) {
        keptReversed.reverse();
        entry.data.value = keptReversed;
      }
    }

    if (removed === 0) {
      this.recordAccess(entry);
      return 0;
    }

    this.statsCounters.memoryEstimateBytes = Math.max(
      0,
      this.statsCounters.memoryEstimateBytes - reclaimed
    );
    entry.updatedAt = Date.now();

    const emptied = (entry.data.value as Buffer[]).length === 0;
    if (emptied) {
      this.deleteInternal(key, true);
    }

    this.logAOF(['LREM', key, count.toString(), target]);
    this.emitKeyspace('list', 'lrem', key);
    if (emptied) {
      this.emitKeyspace('generic', 'del', key);
    }
    return removed;
  }

  // ==========================================
  // SET OPERATIONS
  // ==========================================

  public sadd(key: string, ...members: string[]): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    if (!entry) {
      entry = {
        data: { type: 'set', value: new Set<string>() },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      this.store.set(key, entry);
    } else if (entry.data.type !== 'set') {
      throw new WrongTypeError();
    }

    const set = entry.data.value as Set<string>;
    let added = 0;
    for (const mem of members) {
      if (!set.has(mem)) {
        set.add(mem);
        added++;
        this.statsCounters.memoryEstimateBytes += Buffer.byteLength(mem) + 16;
      }
    }
    entry.updatedAt = Date.now();

    if (added > 0) {
      this.logAOF(['SADD', key, ...members]);
      this.emitKeyspace('set', 'sadd', key);
    }
    return added;
  }

  public srem(key: string, ...members: string[]): number {
    return this.sremInternal(key, members, 'srem');
  }

  private sremInternal(key: string, members: string[], eventName: string = 'srem'): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'set') throw new WrongTypeError();

    const set = entry.data.value as Set<string>;
    let removed = 0;
    for (const mem of members) {
      if (set.delete(mem)) {
        removed++;
        this.statsCounters.memoryEstimateBytes -= Buffer.byteLength(mem) + 16;
      }
    }

    if (removed > 0) {
      this.logAOF(['SREM', key, ...members]);
      this.emitKeyspace('set', eventName, key);
    }

    if (set.size === 0) {
      this.deleteInternal(key, true);
      if (removed > 0) {
        this.emitKeyspace('generic', 'del', key);
      }
    }

    return removed;
  }

  public smembers(key: string): string[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();

    return Array.from((entry.data.value as Set<string>).values());
  }

  public sismember(key: string, member: string): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return false;
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();

    return (entry.data.value as Set<string>).has(member);
  }

  public scard(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();
    return (entry.data.value as Set<string>).size;
  }

  public smismember(key: string, members: string[]): number[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return members.map(() => 0);
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();
    this.recordAccess(entry);
    const set = entry.data.value as Set<string>;
    return members.map((m) => (set.has(m) ? 1 : 0));
  }

  public srandmember(key: string, count?: number): string | string[] | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return count === undefined ? null : [];
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();
    this.recordAccess(entry);

    const items = Array.from((entry.data.value as Set<string>).values());
    if (items.length === 0) {
      return count === undefined ? null : [];
    }

    if (count === undefined) {
      return items[Math.floor(Math.random() * items.length)];
    }

    if (count === 0) return [];

    if (count > 0) {
      const pool = [...items];
      const limit = Math.min(count, pool.length);
      for (let i = 0; i < limit; i++) {
        const randIdx = i + Math.floor(Math.random() * (pool.length - i));
        const tmp = pool[i];
        pool[i] = pool[randIdx];
        pool[randIdx] = tmp;
      }
      return pool.slice(0, limit);
    }

    const total = Math.abs(count);
    const result: string[] = [];
    for (let i = 0; i < total; i++) {
      result.push(items[Math.floor(Math.random() * items.length)]);
    }
    return result;
  }

  public spop(key: string, count?: number): string | string[] | null {
    if (count !== undefined && count < 0) {
      throw new Error('ERR value is out of range, must be positive');
    }
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return count === undefined ? null : [];
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();

    if (count === undefined) {
      const picked = this.srandmember(key) as string | null;
      if (picked === null) return null;
      this.sremInternal(key, [picked], 'spop');
      return picked;
    }

    if (count === 0) return [];
    const pickedList = this.srandmember(key, count) as string[];
    if (pickedList.length > 0) {
      this.sremInternal(key, pickedList, 'spop');
    }
    return pickedList;
  }

  public smove(source: string, destination: string, member: string): boolean {
    const srcEntry = this.store.get(source);
    if (!srcEntry || this.isExpired(source, srcEntry)) return false;
    if (srcEntry.data.type !== 'set') throw new WrongTypeError();

    const dstEntry = this.store.get(destination);
    if (dstEntry && !this.isExpired(destination, dstEntry) && dstEntry.data.type !== 'set') {
      throw new WrongTypeError();
    }

    const srcSet = srcEntry.data.value as Set<string>;
    if (!srcSet.has(member)) return false;
    if (source === destination) return true;

    this.srem(source, member);
    this.sadd(destination, member);
    return true;
  }

  private getValidatedSet(key: string): Set<string> | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    if (entry.data.type !== 'set') throw new WrongTypeError();
    this.recordAccess(entry);
    return entry.data.value as Set<string>;
  }

  public sunion(...keys: string[]): string[] {
    const sets = keys.map((k) => this.getValidatedSet(k));
    const union = new Set<string>();
    for (const s of sets) {
      if (s) {
        for (const m of s) union.add(m);
      }
    }
    return Array.from(union);
  }

  public sinter(...keys: string[]): string[] {
    if (keys.length === 0) return [];
    const sets = keys.map((k) => this.getValidatedSet(k));
    for (const s of sets) {
      if (!s || s.size === 0) return [];
    }

    const nonNull = (sets as Set<string>[]).slice().sort((a, b) => a.size - b.size);
    const smallest = nonNull[0];
    const result: string[] = [];

    for (const candidate of smallest) {
      let inAll = true;
      for (let i = 1; i < nonNull.length; i++) {
        if (!nonNull[i].has(candidate)) {
          inAll = false;
          break;
        }
      }
      if (inAll) result.push(candidate);
    }
    return result;
  }

  public sintercard(keys: string[], limit: number = 0): number {
    if (keys.length === 0) return 0;
    const sets = keys.map((k) => this.getValidatedSet(k));
    for (const s of sets) {
      if (!s || s.size === 0) return 0;
    }

    const nonNull = (sets as Set<string>[]).slice().sort((a, b) => a.size - b.size);
    const smallest = nonNull[0];
    let count = 0;

    for (const candidate of smallest) {
      let inAll = true;
      for (let i = 1; i < nonNull.length; i++) {
        if (!nonNull[i].has(candidate)) {
          inAll = false;
          break;
        }
      }
      if (inAll) {
        count++;
        if (limit > 0 && count >= limit) {
          return count;
        }
      }
    }
    return count;
  }

  public sdiff(firstKey: string, ...otherKeys: string[]): string[] {
    const base = this.getValidatedSet(firstKey);
    const others = otherKeys.map((k) => this.getValidatedSet(k));
    if (!base || base.size === 0) return [];

    const result: string[] = [];
    for (const candidate of base) {
      let excluded = false;
      for (const s of others) {
        if (s && s.has(candidate)) {
          excluded = true;
          break;
        }
      }
      if (!excluded) result.push(candidate);
    }
    return result;
  }

  public sunionstore(destination: string, ...keys: string[]): number {
    const members = this.sunion(...keys);
    this.del(destination);
    if (members.length > 0) {
      this.sadd(destination, ...members);
    }
    return members.length;
  }

  public sinterstore(destination: string, ...keys: string[]): number {
    const members = this.sinter(...keys);
    this.del(destination);
    if (members.length > 0) {
      this.sadd(destination, ...members);
    }
    return members.length;
  }

  public sdiffstore(destination: string, firstKey: string, ...otherKeys: string[]): number {
    const members = this.sdiff(firstKey, ...otherKeys);
    this.del(destination);
    if (members.length > 0) {
      this.sadd(destination, ...members);
    }
    return members.length;
  }

  // ==========================================
  // SORTED SET OPERATIONS (SKIPLIST)
  // ==========================================

  public zadd(key: string, score: number, member: string): number {
    return this.zaddInternal(key, score, member, 'zadd');
  }

  private zaddInternal(
    key: string,
    score: number,
    member: string,
    eventName: string = 'zadd'
  ): number {
    let entry = this.store.get(key);
    if (entry && this.isExpired(key, entry)) entry = undefined;

    if (!entry) {
      entry = {
        data: {
          type: 'zset',
          value: new SkipList(),
          memberScores: new Map<string, number>(),
        },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      };
      this.store.set(key, entry);
    } else if (entry.data.type !== 'zset') {
      throw new WrongTypeError();
    }

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const prevScore = zsetData.memberScores.get(member);
    let added = 0;

    if (prevScore !== undefined) {
      if (prevScore !== score) {
        zsetData.value.delete(member, prevScore);
        zsetData.value.insert(member, score);
        zsetData.memberScores.set(member, score);
      }
    } else {
      zsetData.value.insert(member, score);
      zsetData.memberScores.set(member, score);
      added = 1;
      this.statsCounters.memoryEstimateBytes += Buffer.byteLength(member) + 48;
    }
    entry.updatedAt = Date.now();

    this.logAOF(['ZADD', key, score.toString(), member]);
    if (added > 0 || prevScore !== score) {
      this.emitKeyspace('zset', eventName, key);
    }
    return added;
  }

  public zscore(key: string, member: string): number | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return zsetData.memberScores.get(member) ?? null;
  }

  public zmscore(key: string, members: string[]): (string | null)[];
  public zmscore(key: string, ...members: string[]): (string | null)[];
  public zmscore(key: string, ...membersOrArray: (string | string[])[]): (string | null)[] {
    const members: string[] =
      membersOrArray.length === 1 && Array.isArray(membersOrArray[0])
        ? membersOrArray[0]
        : (membersOrArray as string[]);
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return members.map(() => null);
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return members.map((member) => {
      const score = zsetData.memberScores.get(member);
      return score === undefined ? null : score.toString();
    });
  }

  public zintercard(keys: string[], limit: number = 0): number {
    if (keys.length === 0) return 0;
    const maps: Array<{ has(member: string): boolean; size: number; keys(): IterableIterator<string> }> = [];

    for (const k of keys) {
      const entry = this.store.get(k);
      if (!entry || this.isExpired(k, entry)) {
        this.emitKeyspace('missed', 'missed', k);
        maps.push(new Set<string>());
        continue;
      }
      if (entry.data.type === 'zset') {
        this.recordAccess(entry);
        const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
        maps.push(zsetData.memberScores);
      } else if (entry.data.type === 'set') {
        this.recordAccess(entry);
        maps.push(entry.data.value as Set<string>);
      } else {
        throw new WrongTypeError();
      }
    }

    for (const m of maps) {
      if (m.size === 0) return 0;
    }

    const sorted = maps.slice().sort((a, b) => a.size - b.size);
    const smallest = sorted[0];
    let count = 0;

    for (const candidate of smallest.keys()) {
      let inAll = true;
      for (let i = 1; i < sorted.length; i++) {
        if (!sorted[i].has(candidate)) {
          inAll = false;
          break;
        }
      }
      if (inAll) {
        count++;
        if (limit > 0 && count >= limit) {
          return count;
        }
      }
    }
    return count;
  }

  public zrandmember(
    key: string,
    count?: number,
    withScores: boolean = false,
  ): string | string[] | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return count === undefined ? null : [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const items = Array.from(zsetData.memberScores.entries());
    if (items.length === 0) {
      return count === undefined ? null : [];
    }

    if (count === undefined) {
      return items[Math.floor(Math.random() * items.length)][0];
    }

    if (count === 0) return [];

    const appendItem = (out: string[], item: [string, number]): void => {
      out.push(item[0]);
      if (withScores) {
        out.push(item[1].toString());
      }
    };

    const result: string[] = [];
    if (count > 0) {
      const pool = [...items];
      const limit = Math.min(count, pool.length);
      for (let i = 0; i < limit; i++) {
        const randIdx = i + Math.floor(Math.random() * (pool.length - i));
        const tmp = pool[i];
        pool[i] = pool[randIdx];
        pool[randIdx] = tmp;
        appendItem(result, pool[i]);
      }
      return result;
    }

    const total = Math.abs(count);
    for (let i = 0; i < total; i++) {
      appendItem(result, items[Math.floor(Math.random() * items.length)]);
    }
    return result;
  }

  public zrange(key: string, start: number, stop: number): string[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const elements = zsetData.value.getRange(start, stop);
    return elements.map((e) => e.member);
  }

  public zrangeWithScores(
    key: string,
    start: number,
    stop: number
  ): Array<{ member: string; score: number }> {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return zsetData.value.getRange(start, stop);
  }

  public zrem(key: string, ...members: string[]): number {
    return this.zremInternal(key, members, 'zrem');
  }

  private zremInternal(key: string, members: string[], eventName: string = 'zrem'): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    let removed = 0;

    for (const mem of members) {
      const score = zsetData.memberScores.get(mem);
      if (score !== undefined) {
        zsetData.value.delete(mem, score);
        zsetData.memberScores.delete(mem);
        removed++;
        this.statsCounters.memoryEstimateBytes -= Buffer.byteLength(mem) + 48;
      }
    }

    if (removed > 0) {
      this.logAOF(['ZREM', key, ...members]);
      this.emitKeyspace('zset', eventName, key);
    }

    if (zsetData.memberScores.size === 0) {
      this.deleteInternal(key, true);
      if (removed > 0) {
        this.emitKeyspace('generic', 'del', key);
      }
    }

    return removed;
  }

  public zcard(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return zsetData.value.size;
  }

  public zincrby(key: string, increment: number, member: string): number {
    if (Number.isNaN(increment)) {
      throw new Error('ERR value is not a valid float');
    }
    const current = this.zscore(key, member) ?? 0;
    const next = current + increment;
    if (Number.isNaN(next)) {
      throw new Error('ERR resulting score is not a number (NaN)');
    }
    this.zaddInternal(key, next, member, 'zincrby');
    return next;
  }

  public zrank(key: string, member: string): number | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const score = zsetData.memberScores.get(member);
    if (score === undefined) return null;
    return zsetData.value.getRank(member, score);
  }

  public zrevrank(key: string, member: string): number | null {
    const ascRank = this.zrank(key, member);
    if (ascRank === null) return null;
    return this.zcard(key) - 1 - ascRank;
  }

  public zrevrangeWithScores(
    key: string,
    start: number,
    stop: number
  ): Array<{ member: string; score: number }> {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const len = zsetData.value.size;
    if (len === 0) return [];

    let startIdx = start < 0 ? len + start : start;
    let stopIdx = stop < 0 ? len + stop : stop;
    if (startIdx < 0) startIdx = 0;
    if (stopIdx >= len) stopIdx = len - 1;
    if (startIdx > stopIdx) return [];

    const ascStart = len - 1 - stopIdx;
    const ascStop = len - 1 - startIdx;
    return zsetData.value.getRange(ascStart, ascStop).reverse();
  }

  public zrevrange(key: string, start: number, stop: number): string[] {
    return this.zrevrangeWithScores(key, start, stop).map((e) => e.member);
  }

  public zrangebyscore(
    key: string,
    minSpec: string,
    maxSpec: string,
    options: ScoreRangeOptions = {}
  ): Array<{ member: string; score: number }> {
    const min = parseScoreBound(minSpec);
    const max = parseScoreBound(maxSpec);

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return zsetData.value.getRangeByScore(min, max, options);
  }

  public zcount(key: string, minSpec: string, maxSpec: string): number {
    const min = parseScoreBound(minSpec);
    const max = parseScoreBound(maxSpec);

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    return zsetData.value.countByScore(min, max);
  }

  public zpopmin(key: string, count: number = 1): Array<{ member: string; score: number }> {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return [];
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    if (count <= 0) return [];

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const items = zsetData.value.getRange(0, count - 1);
    if (items.length > 0) {
      this.zremInternal(key, items.map((x) => x.member), 'zpopmin');
    }
    return items;
  }

  public zpopmax(key: string, count: number = 1): Array<{ member: string; score: number }> {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return [];
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    if (count <= 0) return [];

    const items = this.zrevrangeWithScores(key, 0, count - 1);
    if (items.length > 0) {
      this.zremInternal(key, items.map((x) => x.member), 'zpopmax');
    }
    return items;
  }

  public zmpop(
    keys: string[],
    direction: 'MIN' | 'MAX',
    count: number = 1
  ): { key: string; elements: Array<{ member: string; score: number }> } | null {
    if (count <= 0) {
      throw new Error('ERR count should be greater than 0');
    }
    for (const key of keys) {
      const entry = this.store.get(key);
      if (!entry || this.isExpired(key, entry)) continue;
      if (entry.data.type !== 'zset') throw new WrongTypeError();

      const elements =
        direction === 'MIN' ? this.zpopmin(key, count) : this.zpopmax(key, count);
      if (elements.length > 0) {
        return { key, elements };
      }
    }
    return null;
  }

  public zremrangebyrank(key: string, start: number, stop: number): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as ZSetData;
    const removed = zsetData.value.removeRangeByRank(start, stop);

    for (const item of removed) {
      zsetData.memberScores.delete(item.member);
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - (Buffer.byteLength(item.member) + 48)
      );
    }

    if (removed.length > 0) {
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['ZREMRANGEBYRANK', key, start.toString(), stop.toString()]);
      this.emitKeyspace('zset', 'zremrangebyrank', key);
    }

    if (zsetData.memberScores.size === 0) {
      this.deleteInternal(key, false, false);
      if (removed.length > 0) {
        this.emitKeyspace('generic', 'del', key);
      }
    }

    return removed.length;
  }

  public zremrangebyscore(key: string, minSpec: string, maxSpec: string): number {
    const min = parseScoreBound(minSpec);
    const max = parseScoreBound(maxSpec);

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'zset') throw new WrongTypeError();

    const zsetData = entry.data as ZSetData;
    const removed = zsetData.value.removeRangeByScore(min, max);

    for (const item of removed) {
      zsetData.memberScores.delete(item.member);
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - (Buffer.byteLength(item.member) + 48)
      );
    }

    if (removed.length > 0) {
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['ZREMRANGEBYSCORE', key, minSpec, maxSpec]);
      this.emitKeyspace('zset', 'zremrangebyscore', key);
    }

    if (zsetData.memberScores.size === 0) {
      this.deleteInternal(key, false, false);
      if (removed.length > 0) {
        this.emitKeyspace('generic', 'del', key);
      }
    }

    return removed.length;
  }

  public zlexcount(key: string, minSpec: string, maxSpec: string): number {
    const min = parseLexBound(minSpec);
    const max = parseLexBound(maxSpec);

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as ZSetData;
    return zsetData.value.lexCount(min, max);
  }

  public zrangebylex(
    key: string,
    minSpec: string,
    maxSpec: string,
    offset?: number,
    count?: number
  ): string[] {
    const min = parseLexBound(minSpec);
    const max = parseLexBound(maxSpec);

    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as ZSetData;
    return zsetData.value.rangeByLex(min, max, offset, count);
  }

  public zunionstore(dest: string, keys: string[], options: ZStoreOptions = {}): number {
    return this.zsetCombineStore(dest, keys, 'union', options);
  }

  public zinterstore(dest: string, keys: string[], options: ZStoreOptions = {}): number {
    return this.zsetCombineStore(dest, keys, 'inter', options);
  }

  private zsetCombineStore(
    dest: string,
    keys: string[],
    mode: 'union' | 'inter',
    options: ZStoreOptions = {}
  ): number {
    const aggregate: ZStoreAggregate = options.aggregate ?? 'SUM';
    if (aggregate !== 'SUM' && aggregate !== 'MIN' && aggregate !== 'MAX') {
      throw new Error('ERR syntax error');
    }

    let weights: number[];
    if (options.weights !== undefined) {
      if (options.weights.length !== keys.length) {
        throw new Error('ERR syntax error');
      }
      for (const w of options.weights) {
        if (Number.isNaN(w)) {
          throw new Error('ERR weight value is not a float');
        }
      }
      weights = options.weights;
    } else {
      weights = keys.map(() => 1);
    }

    type ScoredSource = {
      size: number;
      has(member: string): boolean;
      get(member: string): number | undefined;
      entries(): Iterable<[string, number]>;
    };

    const emptySource: ScoredSource = {
      size: 0,
      has: () => false,
      get: () => undefined,
      entries: () => [],
    };

    const sources: ScoredSource[] = [];
    for (const k of keys) {
      const entry = this.store.get(k);
      if (!entry || this.isExpired(k, entry)) {
        this.emitKeyspace('missed', 'missed', k);
        sources.push(emptySource);
        continue;
      }
      if (entry.data.type === 'zset') {
        this.recordAccess(entry);
        const map = (entry.data as ZSetData).memberScores;
        sources.push(map);
      } else if (entry.data.type === 'set') {
        this.recordAccess(entry);
        const set = entry.data.value as Set<string>;
        sources.push({
          size: set.size,
          has: (m) => set.has(m),
          get: (m) => (set.has(m) ? 1 : undefined),
          entries: function* () {
            for (const m of set) yield [m, 1];
          },
        });
      } else {
        throw new WrongTypeError();
      }
    }

    const applyWeight = (score: number, weight: number): number => {
      const prod = score * weight;
      if (Number.isNaN(prod) || Object.is(prod, -0)) return 0;
      return prod;
    };

    const combineScore = (a: number, b: number): number => {
      let out: number;
      if (aggregate === 'SUM') {
        out = a + b;
      } else if (aggregate === 'MIN') {
        out = a < b ? a : b;
      } else {
        out = a > b ? a : b;
      }
      if (Number.isNaN(out) || Object.is(out, -0)) return 0;
      return out;
    };

    const resultMap = new Map<string, number>();
    if (mode === 'union') {
      for (let i = 0; i < sources.length; i++) {
        const w = weights[i]!;
        for (const [member, rawScore] of sources[i]!.entries()) {
          const ws = applyWeight(rawScore, w);
          const prev = resultMap.get(member);
          resultMap.set(member, prev === undefined ? ws : combineScore(prev, ws));
        }
      }
    } else if (sources.length > 0 && sources.every((s) => s.size > 0)) {
      let smallestIdx = 0;
      for (let i = 1; i < sources.length; i++) {
        if (sources[i]!.size < sources[smallestIdx]!.size) {
          smallestIdx = i;
        }
      }
      for (const [candidate] of sources[smallestIdx]!.entries()) {
        let inAll = true;
        for (let i = 0; i < sources.length; i++) {
          if (i !== smallestIdx && !sources[i]!.has(candidate)) {
            inAll = false;
            break;
          }
        }
        if (!inAll) continue;
        let acc = applyWeight(sources[0]!.get(candidate)!, weights[0]!);
        for (let i = 1; i < sources.length; i++) {
          acc = combineScore(acc, applyWeight(sources[i]!.get(candidate)!, weights[i]!));
        }
        resultMap.set(candidate, acc);
      }
    }

    const cmdName = mode === 'union' ? 'ZUNIONSTORE' : 'ZINTERSTORE';
    const aofArgs: (string | Buffer)[] = [cmdName, dest, keys.length.toString(), ...keys];
    if (options.weights !== undefined) {
      aofArgs.push('WEIGHTS', ...options.weights.map((w) => w.toString()));
    }
    if (aggregate !== 'SUM') {
      aofArgs.push('AGGREGATE', aggregate);
    }

    const destEntry = this.store.get(dest);
    const destExists = destEntry !== undefined && !this.isExpired(dest, destEntry);

    if (resultMap.size === 0) {
      if (destExists) {
        this.deleteInternal(dest, false, false);
        this.emitKeyspace('generic', 'del', dest);
      }
      if (keys.length > 0) {
        this.logAOF(aofArgs);
      }
      return 0;
    }

    const newSkipList = new SkipList();
    for (const [member, score] of resultMap.entries()) {
      newSkipList.insert(member, score);
    }
    const newData: ZSetData = {
      type: 'zset',
      value: newSkipList,
      memberScores: resultMap,
    };

    const prevBytes = this.statsCounters.memoryEstimateBytes;
    const newKeyTotal = Buffer.byteLength(dest) + 64 + this.calculateDataMemory(newData);
    const oldKeyTotal =
      destExists && destEntry
        ? Buffer.byteLength(dest) + 64 + this.calculateDataMemory(destEntry.data)
        : 0;
    const nextBytes = Math.max(0, prevBytes - oldKeyTotal + newKeyTotal);
    const appliedDelta = nextBytes - prevBytes;
    this.statsCounters.memoryEstimateBytes = nextBytes;

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - appliedDelta
      );
      throw err;
    }

    if (destExists && destEntry && destEntry.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(dest);
    }
    if (this.expires.has(dest)) {
      this.expires.delete(dest);
      this.removeFromExpiringList(dest);
    }

    const now = Date.now();
    this.store.set(dest, {
      data: newData,
      expiresAt: null,
      createdAt: now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: now,
    });

    this.logAOF(aofArgs);
    this.emitKeyspace('zset', mode === 'union' ? 'zunionstore' : 'zinterstore', dest);
    return resultMap.size;
  }

  // ==========================================
  // STREAM OPERATIONS
  // ==========================================

  public xadd(
    key: string,
    idSpec: string,
    fields: [string, Buffer][],
    maxlen?: number
  ): string {
    let entry = this.store.get(key);
    let stream: RedisStream;

    if (!entry || this.isExpired(key, entry)) {
      stream = new RedisStream();
      const data: StorageData = { type: 'stream', value: stream };
      this.trackMemoryEstimate(key, data);
      this.memoryGovernor.evictIfNeeded();

      const now = Date.now();
      entry = {
        data,
        expiresAt: null,
        createdAt: now,
        updatedAt: now,
        lastAccessTime: now,
        lfuCounter: LFU_INIT_VAL,
        lfuDecayTime: now,
      };
      this.store.set(key, entry);
    } else {
      if (entry.data.type !== 'stream') throw new WrongTypeError();
      stream = entry.data.value;
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
    }

    const addedId = stream.add(idSpec, fields, maxlen);

    let memDelta = 32;
    for (const [k, v] of fields) {
      memDelta += Buffer.byteLength(k) + v.length + 16;
    }
    this.statsCounters.memoryEstimateBytes += memDelta;

    const aofArgs: (string | Buffer)[] = ['XADD', key, addedId];
    for (const [k, v] of fields) {
      aofArgs.push(k, v);
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', 'xadd', key);

    return addedId;
  }

  public xrange(key: string, start: string, end: string, count?: number): StreamEntry[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'stream') throw new WrongTypeError();
    this.recordAccess(entry);
    return entry.data.value.range(start, end, count);
  }

  public xrevrange(key: string, end: string, start: string, count?: number): StreamEntry[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }
    if (entry.data.type !== 'stream') throw new WrongTypeError();
    this.recordAccess(entry);
    return entry.data.value.revrange(end, start, count);
  }

  public xlen(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    if (entry.data.type !== 'stream') throw new WrongTypeError();
    return entry.data.value.len();
  }

  public xread(
    streams: { key: string; lastId: string }[],
    count?: number
  ): { key: string; entries: StreamEntry[] }[] {
    const results: { key: string; entries: StreamEntry[] }[] = [];
    for (const { key, lastId } of streams) {
      const entry = this.store.get(key);
      if (!entry || this.isExpired(key, entry)) continue;
      if (entry.data.type !== 'stream') throw new WrongTypeError();
      this.recordAccess(entry);
      const items = entry.data.value.readAfter(lastId, count);
      if (items.length > 0) {
        results.push({ key, entries: items });
      }
    }
    return results;
  }

  public xdel(key: string, ...ids: string[]): number {
    const entry = this.store.get(key);
    const exists = entry !== undefined && !this.isExpired(key, entry);
    if (exists && entry!.data.type !== 'stream') {
      throw new WrongTypeError();
    }
    // Validate all IDs upfront so invalid syntax is always rejected atomically
    for (const id of ids) {
      RedisStream.parseEntryId(id);
    }
    if (!exists || ids.length === 0) {
      return 0;
    }

    const stream = entry!.data.value as RedisStream;
    const removed = stream.removeIds(ids);

    if (removed.length > 0) {
      let reclaimed = 0;
      for (const item of removed) {
        reclaimed += RedisStream.estimateEntryBytes(item);
      }
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - reclaimed
      );
      entry!.updatedAt = Date.now();
      this.recordAccess(entry!);
      this.logAOF(['XDEL', key, ...ids]);
      this.emitKeyspace('module', 'xdel', key);
    }

    return removed.length;
  }

  public xtrim(
    key: string,
    strategy: StreamTrimStrategy,
    threshold: number | string,
    exact: boolean = true
  ): number {
    const entry = this.store.get(key);
    const exists = entry !== undefined && !this.isExpired(key, entry);
    if (exists && entry!.data.type !== 'stream') {
      throw new WrongTypeError();
    }

    if (strategy === 'MAXLEN') {
      const maxlen = typeof threshold === 'number' ? threshold : Number(threshold);
      if (
        (typeof threshold === 'string' && !/^[+-]?\d+$/.test(threshold)) ||
        !Number.isSafeInteger(maxlen)
      ) {
        throw new Error('ERR value is not an integer or out of range');
      }
      if (maxlen < 0) {
        throw new Error('ERR The MAXLEN argument must be >= 0.');
      }
    } else if (strategy === 'MINID') {
      RedisStream.parseEntryId(String(threshold));
    } else {
      throw new Error('ERR syntax error');
    }

    if (!exists) {
      return 0;
    }

    const stream = entry!.data.value as RedisStream;
    const removed = stream.trimEntries(strategy, threshold, exact);

    if (removed.length > 0) {
      let reclaimed = 0;
      for (const item of removed) {
        reclaimed += RedisStream.estimateEntryBytes(item);
      }
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes - reclaimed
      );
      entry!.updatedAt = Date.now();
      this.recordAccess(entry!);
      this.logAOF(['XTRIM', key, strategy, exact ? '=' : '~', String(threshold)]);
      this.emitKeyspace('module', 'xtrim', key);
    }

    return removed.length;
  }

  private requireExistingStream(
    key: string,
    missingMessage: string = 'ERR no such key'
  ): { entry: StorageEntry; stream: RedisStream } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      throw new StreamError(missingMessage);
    }
    if (entry.data.type !== 'stream') {
      throw new WrongTypeError();
    }
    return { entry, stream: entry.data.value };
  }

  private adjustStreamMemory(prevGroupBytes: number, stream: RedisStream): void {
    const delta = stream.estimateGroupBytes() - prevGroupBytes;
    if (delta !== 0) {
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes + delta
      );
    }
  }

  public xinfoStream(key: string): StreamInfo {
    const { entry, stream } = this.requireExistingStream(key, 'ERR no such key');
    this.recordAccess(entry);
    return stream.info();
  }

  public xgroupCreate(
    key: string,
    groupName: string,
    idSpec: string,
    mkstream: boolean = false,
    entriesRead?: number | null
  ): void {
    const existing = this.store.get(key);
    const exists = existing !== undefined && !this.isExpired(key, existing);

    if (!exists) {
      if (!mkstream) {
        throw new StreamError(
          'ERR The XGROUP subcommand requires the key to exist. Note that for CREATE you may want to use the MKSTREAM option to create an empty stream automatically.'
        );
      }
      const stream = new RedisStream();
      stream.createGroup(groupName, idSpec, entriesRead);
      const data: StorageData = { type: 'stream', value: stream };
      this.trackMemoryEstimate(key, data);
      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.reclaimMemoryEstimate(key, data);
        throw err;
      }
      const now = Date.now();
      this.store.set(key, {
        data,
        expiresAt: null,
        createdAt: now,
        updatedAt: now,
        lastAccessTime: now,
        lfuCounter: LFU_INIT_VAL,
        lfuDecayTime: now,
      });
      const loggedId = idSpec === '$' ? stream.getLastIdString() : idSpec;
      const aofArgs: string[] = ['XGROUP', 'CREATE', key, groupName, loggedId, 'MKSTREAM'];
      if (entriesRead !== undefined && entriesRead !== null) {
        aofArgs.push('ENTRIESREAD', String(entriesRead));
      }
      this.logAOF(aofArgs);
      this.emitKeyspace('module', 'xgroup-create', key);
      return;
    }

    if (existing!.data.type !== 'stream') {
      throw new WrongTypeError();
    }
    const stream = existing!.data.value;
    const prevBytes = stream.estimateGroupBytes();
    stream.createGroup(groupName, idSpec, entriesRead);
    this.adjustStreamMemory(prevBytes, stream);
    existing!.updatedAt = Date.now();
    this.recordAccess(existing!);
    const loggedId = idSpec === '$' ? stream.getLastIdString() : idSpec;
    const aofArgs: string[] = ['XGROUP', 'CREATE', key, groupName, loggedId];
    if (mkstream) aofArgs.push('MKSTREAM');
    if (entriesRead !== undefined && entriesRead !== null) {
      aofArgs.push('ENTRIESREAD', String(entriesRead));
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', 'xgroup-create', key);
  }

  public xgroupDestroy(key: string, groupName: string): number {
    const { entry, stream } = this.requireExistingStream(
      key,
      'ERR The XGROUP subcommand requires the key to exist'
    );
    const prevBytes = stream.estimateGroupBytes();
    const destroyed = stream.destroyGroup(groupName);
    if (destroyed > 0) {
      this.adjustStreamMemory(prevBytes, stream);
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['XGROUP', 'DESTROY', key, groupName]);
      this.emitKeyspace('module', 'xgroup-destroy', key);
    }
    return destroyed;
  }

  public xgroupSetId(
    key: string,
    groupName: string,
    idSpec: string,
    entriesRead?: number | null
  ): void {
    const { entry, stream } = this.requireExistingStream(
      key,
      'ERR The XGROUP subcommand requires the key to exist'
    );
    stream.setGroupId(groupName, idSpec, entriesRead, key);
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    const loggedId = idSpec === '$' ? stream.getLastIdString() : idSpec;
    const aofArgs: string[] = ['XGROUP', 'SETID', key, groupName, loggedId];
    if (entriesRead !== undefined && entriesRead !== null) {
      aofArgs.push('ENTRIESREAD', String(entriesRead));
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', 'xgroup-setid', key);
  }

  public xgroupCreateConsumer(key: string, groupName: string, consumerName: string): number {
    const { entry, stream } = this.requireExistingStream(
      key,
      'ERR The XGROUP subcommand requires the key to exist'
    );
    const prevBytes = stream.estimateGroupBytes();
    const created = stream.createConsumer(groupName, consumerName, Date.now(), key);
    if (created > 0) {
      this.adjustStreamMemory(prevBytes, stream);
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['XGROUP', 'CREATECONSUMER', key, groupName, consumerName]);
      this.emitKeyspace('module', 'xgroup-createconsumer', key);
    }
    return created;
  }

  public xgroupDelConsumer(key: string, groupName: string, consumerName: string): number {
    const { entry, stream } = this.requireExistingStream(
      key,
      'ERR The XGROUP subcommand requires the key to exist'
    );
    const prevBytes = stream.estimateGroupBytes();
    const hadConsumer = stream.getGroup(groupName)?.consumers.has(consumerName) ?? false;
    const removedPending = stream.delConsumer(groupName, consumerName, key);
    if (hadConsumer) {
      this.adjustStreamMemory(prevBytes, stream);
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['XGROUP', 'DELCONSUMER', key, groupName, consumerName]);
      this.emitKeyspace('module', 'xgroup-delconsumer', key);
    }
    return removedPending;
  }

  public xreadGroup(
    groupName: string,
    consumerName: string,
    streams: Array<{ key: string; id: string }>,
    options: StreamReadGroupOptions = {}
  ): Array<{ key: string; entries: StreamGroupReadEntry[] }> {
    if (options.count !== undefined) {
      RedisStream.assertNonNegativeInt(options.count);
    }
    if (streams.length === 0) {
      throw new StreamError("wrong number of arguments for 'xreadgroup' command");
    }

    // Validate all stream keys, groups, and IDs atomically before mutating any state
    const resolved: Array<{
      key: string;
      id: string;
      entry: StorageEntry;
      stream: RedisStream;
    }> = [];
    for (const spec of streams) {
      if (spec.id !== '>') {
        RedisStream.parseEntryId(spec.id);
      }
      const entry = this.store.get(spec.key);
      if (!entry || this.isExpired(spec.key, entry)) {
        throw StreamError.noGroup(groupName, spec.key, 'XREADGROUP');
      }
      if (entry.data.type !== 'stream') {
        throw new WrongTypeError();
      }
      const stream = entry.data.value;
      if (!stream.getGroup(groupName)) {
        throw StreamError.noGroup(groupName, spec.key, 'XREADGROUP');
      }
      resolved.push({ key: spec.key, id: spec.id, entry, stream });
    }

    const now = options.now ?? Date.now();
    const results: Array<{ key: string; entries: StreamGroupReadEntry[] }> = [];

    for (const { key, id, entry, stream } of resolved) {
      const group = stream.getGroup(groupName)!;
      const consumerExisted = group.consumers.has(consumerName);
      const prevBytes = stream.estimateGroupBytes();
      const entries = stream.readGroup(groupName, consumerName, id, { ...options, now }, key);
      this.adjustStreamMemory(prevBytes, stream);
      entry.updatedAt = now;
      this.recordAccess(entry);

      if (id === '>') {
        if (entries.length > 0) {
          results.push({ key, entries });
          const aofCmd = ['XREADGROUP', 'GROUP', groupName, consumerName, 'COUNT', String(entries.length)];
          if (options.noAck) aofCmd.push('NOACK');
          aofCmd.push('STREAMS', key, '>');
          this.logAOF(aofCmd);
          this.emitKeyspace('module', 'xreadgroup', key);
        } else if (!consumerExisted) {
          this.logAOF(['XGROUP', 'CREATECONSUMER', key, groupName, consumerName]);
        }
      } else {
        if (!consumerExisted) {
          this.logAOF(['XGROUP', 'CREATECONSUMER', key, groupName, consumerName]);
        }
        results.push({ key, entries });
      }
    }

    return results;
  }

  public xack(key: string, groupName: string, ...ids: string[]): number {
    for (const id of ids) {
      RedisStream.parseEntryId(id);
    }
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return 0;
    }
    if (entry.data.type !== 'stream') {
      throw new WrongTypeError();
    }
    const stream = entry.data.value;
    const prevBytes = stream.estimateGroupBytes();
    const acked = stream.ackGroup(groupName, ids);
    if (acked > 0) {
      this.adjustStreamMemory(prevBytes, stream);
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      this.logAOF(['XACK', key, groupName, ...ids]);
      this.emitKeyspace('module', 'xack', key);
    }
    return acked;
  }

  private requireStreamWithGroup(
    key: string,
    groupName: string,
    context: string
  ): { entry: StorageEntry; stream: RedisStream } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.emitKeyspace('missed', 'missed', key);
      throw StreamError.noGroup(groupName, key, context);
    }
    if (entry.data.type !== 'stream') {
      throw new WrongTypeError();
    }
    return { entry, stream: entry.data.value };
  }

  public xpendingSummary(key: string, groupName: string): StreamPendingSummary {
    const { entry, stream } = this.requireStreamWithGroup(key, groupName, 'XPENDING');
    this.recordAccess(entry);
    return stream.pendingSummary(groupName, key);
  }

  public xpendingRange(
    key: string,
    groupName: string,
    options: StreamPendingRangeOptions
  ): StreamPendingDetail[] {
    const { entry, stream } = this.requireStreamWithGroup(key, groupName, 'XPENDING');
    this.recordAccess(entry);
    return stream.pendingRange(groupName, options, key);
  }

  public xclaim(
    key: string,
    groupName: string,
    consumerName: string,
    minIdleTime: number,
    ids: string[],
    options: StreamClaimOptions = {}
  ): StreamClaimResult {
    const { entry, stream } = this.requireStreamWithGroup(key, groupName, 'XCLAIM');
    const prevBytes = stream.estimateGroupBytes();
    const group = stream.getGroup(groupName);
    const pelBefore = group
      ? new Set(ids.map((raw) => {
          try {
            const idStr = RedisStream.formatId(RedisStream.parseEntryId(raw));
            return group.pel.has(idStr) ? idStr : '';
          } catch {
            return '';
          }
        }).filter(Boolean))
      : new Set<string>();

    const result = stream.claimGroup(groupName, consumerName, minIdleTime, ids, options, key);
    this.adjustStreamMemory(prevBytes, stream);

    const claimedIds = result.justId ? result.ids : result.entries.map((e) => e.id);
    const claimedSet = new Set(claimedIds);
    const deadRemoved: string[] = [];
    if (group) {
      for (const id of pelBefore) {
        if (!claimedSet.has(id) && !group.pel.has(id)) {
          deadRemoved.push(id);
        }
      }
    }

    if (claimedIds.length > 0 || deadRemoved.length > 0) {
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
      if (group) {
        for (const id of claimedIds) {
          const pe = group.pel.get(id);
          if (pe) {
            this.logAOF([
              'XCLAIM',
              key,
              groupName,
              consumerName,
              '0',
              id,
              'TIME',
              String(pe.deliveryTime),
              'RETRYCOUNT',
              String(pe.deliveryCount),
              'FORCE',
              'JUSTID',
            ]);
          }
        }
      }
      if (deadRemoved.length > 0) {
        this.logAOF(['XACK', key, groupName, ...deadRemoved]);
      }
      if (claimedIds.length > 0) {
        this.emitKeyspace('module', 'xclaim', key);
      }
    }
    return result;
  }

  public xinfoGroups(key: string): StreamGroupInfo[] {
    const { entry, stream } = this.requireExistingStream(key, 'ERR no such key');
    this.recordAccess(entry);
    return stream.infoGroups();
  }

  public xinfoConsumers(key: string, groupName: string): StreamConsumerInfo[] {
    const { entry, stream } = this.requireExistingStream(key, 'ERR no such key');
    this.recordAccess(entry);
    return stream.infoConsumers(groupName, Date.now(), key);
  }

  // ==========================================
  // CURSOR SCAN OPERATIONS
  // ==========================================

  public scan(
    cursor: number,
    matchPattern?: string,
    count: number = 10
  ): { cursor: number; keys: string[] } {
    const allKeys: string[] = [];
    for (const [k, entry] of this.store.entries()) {
      if (!this.isExpired(k, entry)) {
        allKeys.push(k);
      }
    }

    if (cursor >= allKeys.length) {
      return { cursor: 0, keys: [] };
    }

    const regex = matchPattern ? this.globToRegex(matchPattern) : null;
    const matchedKeys: string[] = [];
    const endIndex = Math.min(cursor + count, allKeys.length);

    for (let i = cursor; i < endIndex; i++) {
      const key = allKeys[i];
      if (!regex || regex.test(key)) {
        matchedKeys.push(key);
      }
    }

    const nextCursor = endIndex >= allKeys.length ? 0 : endIndex;
    return { cursor: nextCursor, keys: matchedKeys };
  }

  public hscan(
    key: string,
    cursor: number,
    matchPattern?: string,
    count: number = 10
  ): { cursor: number; entries: (string | Buffer)[] } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return { cursor: 0, entries: [] };
    }
    if (entry.data.type !== 'hash') throw new WrongTypeError();
    this.recordAccess(entry);

    const hash = entry.data.value;
    const fields = Array.from(hash.keys());
    if (cursor >= fields.length) {
      return { cursor: 0, entries: [] };
    }

    const regex = matchPattern ? this.globToRegex(matchPattern) : null;
    const matched: (string | Buffer)[] = [];
    const endIndex = Math.min(cursor + count, fields.length);

    for (let i = cursor; i < endIndex; i++) {
      const f = fields[i];
      if (!regex || regex.test(f)) {
        matched.push(f, hash.get(f)!);
      }
    }

    const nextCursor = endIndex >= fields.length ? 0 : endIndex;
    return { cursor: nextCursor, entries: matched };
  }

  public sscan(
    key: string,
    cursor: number,
    matchPattern?: string,
    count: number = 10
  ): { cursor: number; members: string[] } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return { cursor: 0, members: [] };
    }
    if (entry.data.type !== 'set') throw new WrongTypeError();
    this.recordAccess(entry);

    const set = entry.data.value;
    const members = Array.from(set.values());
    if (cursor >= members.length) {
      return { cursor: 0, members: [] };
    }

    const regex = matchPattern ? this.globToRegex(matchPattern) : null;
    const matched: string[] = [];
    const endIndex = Math.min(cursor + count, members.length);

    for (let i = cursor; i < endIndex; i++) {
      const m = members[i];
      if (!regex || regex.test(m)) {
        matched.push(m);
      }
    }

    const nextCursor = endIndex >= members.length ? 0 : endIndex;
    return { cursor: nextCursor, members: matched };
  }

  public zscan(
    key: string,
    cursor: number,
    matchPattern?: string,
    count: number = 10
  ): { cursor: number; entries: (string | string)[] } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return { cursor: 0, entries: [] };
    }
    if (entry.data.type !== 'zset') throw new WrongTypeError();
    this.recordAccess(entry);

    const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
    const members = Array.from(zsetData.memberScores.keys());
    if (cursor >= members.length) {
      return { cursor: 0, entries: [] };
    }

    const regex = matchPattern ? this.globToRegex(matchPattern) : null;
    const matched: string[] = [];
    const endIndex = Math.min(cursor + count, members.length);

    for (let i = cursor; i < endIndex; i++) {
      const m = members[i];
      if (!regex || regex.test(m)) {
        matched.push(m, zsetData.memberScores.get(m)!.toString());
      }
    }

    const nextCursor = endIndex >= members.length ? 0 : endIndex;
    return { cursor: nextCursor, entries: matched };
  }

  // ==========================================
  // GENERAL KEY MANAGEMENT
  // ==========================================

  public del(...keys: string[]): number {
    let count = 0;
    const deletedKeys: string[] = [];
    for (const key of keys) {
      const entry = this.store.get(key);
      if (entry) {
        if (!this.isExpired(key, entry)) {
          this.deleteInternal(key, true);
          deletedKeys.push(key);
          count++;
        }
      }
    }

    if (deletedKeys.length > 0) {
      this.logAOF(['DEL', ...deletedKeys]);
      for (const k of deletedKeys) {
        this.emitKeyspace('generic', 'del', k);
      }
    }
    return count;
  }

  /**
   * Unlinks one or more keys (non-blocking alias of DEL with distinct keyspace/AOF semantics).
   */
  public unlink(...keys: string[]): number {
    let count = 0;
    const unlinkedKeys: string[] = [];
    for (const key of keys) {
      const entry = this.store.get(key);
      if (entry && !this.isExpired(key, entry)) {
        this.deleteInternal(key, false, false);
        unlinkedKeys.push(key);
        count++;
      }
    }
    if (unlinkedKeys.length > 0) {
      this.logAOF(['UNLINK', ...unlinkedKeys]);
      for (const k of unlinkedKeys) {
        this.emitKeyspace('generic', 'unlink', k);
      }
    }
    return count;
  }

  /**
   * Updates last-access LRU/LFU metadata for one or more existing keys without altering TTL.
   */
  public touch(...keys: string[]): number {
    let touched = 0;
    for (const key of keys) {
      const entry = this.store.get(key);
      if (entry && !this.isExpired(key, entry)) {
        this.recordAccess(entry);
        touched++;
      }
    }
    return touched;
  }

  /**
   * Returns a random non-expired key from the store, or null if empty.
   */
  public randomkey(): string | null {
    const candidates = Array.from(this.store.keys());
    while (candidates.length > 0) {
      const idx = Math.floor(Math.random() * candidates.length);
      const key = candidates[idx]!;
      const entry = this.store.get(key);
      if (entry && !this.isExpired(key, entry)) {
        return key;
      }
      candidates.splice(idx, 1);
    }
    return null;
  }

  /**
   * Renames `source` to `destination`, overwriting `destination` if it exists and preserving TTL.
   */
  public rename(source: string, destination: string): void {
    const srcEntry = this.store.get(source);
    if (!srcEntry || this.isExpired(source, srcEntry)) {
      throw new Error('ERR no such key');
    }
    if (source === destination) {
      return;
    }

    const destEntry = this.store.get(destination);
    if (destEntry && !this.isExpired(destination, destEntry)) {
      this.deleteInternal(destination, false, false);
    }

    // Move memory estimate from source key name to destination key name.
    this.reclaimMemoryEstimate(source, srcEntry.data);
    this.trackMemoryEstimate(destination, srcEntry.data);

    if (srcEntry.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(source);
      this.indexTimeSeriesLabels(destination, srcEntry.data.value as TimeSeries);
    }

    this.store.delete(source);
    if (this.expires.has(source)) {
      this.expires.delete(source);
      this.removeFromExpiringList(source);
    }

    const now = Date.now();
    srcEntry.updatedAt = now;
    this.store.set(destination, srcEntry);
    if (srcEntry.expiresAt !== null) {
      this.addToExpiringList(destination, srcEntry.expiresAt);
    }

    this.logAOF(['RENAME', source, destination]);
    this.emitKeyspace('generic', 'rename_from', source);
    this.emitKeyspace('generic', 'rename_to', destination);
  }

  /**
   * Renames `source` to `destination` only if `destination` does not already exist.
   * Returns true if renamed, false if destination already exists.
   */
  public renamenx(source: string, destination: string): boolean {
    const srcEntry = this.store.get(source);
    if (!srcEntry || this.isExpired(source, srcEntry)) {
      throw new Error('ERR no such key');
    }
    if (source === destination) {
      return false;
    }
    const destEntry = this.store.get(destination);
    if (destEntry && !this.isExpired(destination, destEntry)) {
      return false;
    }
    this.rename(source, destination);
    return true;
  }

  /**
   * Deep-copies the value and TTL of `source` to `destination`.
   * Returns true if copied, false if `source` does not exist or `destination` exists without `replace`.
   */
  public copy(source: string, destination: string, replace: boolean = false): boolean {
    const srcEntry = this.store.get(source);
    if (!srcEntry || this.isExpired(source, srcEntry)) {
      return false;
    }

    if (source === destination) {
      return true;
    }

    const destEntry = this.store.get(destination);
    const destExists = destEntry !== undefined && !this.isExpired(destination, destEntry);
    if (destExists && !replace) {
      return false;
    }

    const serialized = RDBEncoder.dumpValue(srcEntry.data);
    const clonedData = RDBDecoder.restorePayload(serialized);

    if (destExists && destEntry) {
      this.reclaimMemoryEstimate(destination, destEntry.data);
    }

    this.trackMemoryEstimate(destination, clonedData);
    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(destination, clonedData);
      if (destExists && destEntry) {
        this.trackMemoryEstimate(destination, destEntry.data);
      }
      throw err;
    }

    if (destExists && destEntry && destEntry.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(destination);
    }

    const now = Date.now();
    const clonedEntry: StorageEntry = {
      data: clonedData,
      expiresAt: srcEntry.expiresAt,
      createdAt: now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: now,
    };

    this.store.set(destination, clonedEntry);
    if (clonedData.type === 'TSDB-TYPE') {
      this.indexTimeSeriesLabels(destination, clonedData.value as TimeSeries);
    }
    if (clonedEntry.expiresAt !== null) {
      this.addToExpiringList(destination, clonedEntry.expiresAt);
    } else if (this.expires.has(destination)) {
      this.expires.delete(destination);
      this.removeFromExpiringList(destination);
    }

    this.logAOF(replace ? ['COPY', source, destination, 'REPLACE'] : ['COPY', source, destination]);
    this.emitKeyspace('generic', 'copy_to', destination);
    return true;
  }

  public exists(...keys: string[]): number {
    let count = 0;
    for (const key of keys) {
      const entry = this.store.get(key);
      if (entry && !this.isExpired(key, entry)) {
        count++;
      }
    }
    return count;
  }

  public ttl(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return -2;
    if (entry.expiresAt === null) return -1;
    return Math.max(0, Math.floor((entry.expiresAt - Date.now()) / 1000));
  }

  public pttl(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return -2;
    if (entry.expiresAt === null) return -1;
    return Math.max(0, entry.expiresAt - Date.now());
  }

  public expire(key: string, seconds: number): boolean {
    return this.pexpire(key, seconds * 1000);
  }

  public pexpire(key: string, ms: number): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;

    const expiresAt = Date.now() + Math.round(ms);
    return this.pexpireat(key, expiresAt);
  }

  public expireat(key: string, unixSeconds: number): boolean {
    return this.pexpireat(key, Math.round(unixSeconds * 1000));
  }

  public pexpireat(key: string, unixMs: number): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;

    const expiresAt = Math.round(unixMs);
    if (expiresAt <= Date.now()) {
      this.deleteInternal(key, true);
      this.logAOF(['DEL', key]);
      this.emitKeyspace('generic', 'del', key);
      return true;
    }

    entry.expiresAt = expiresAt;
    this.addToExpiringList(key, expiresAt);
    this.logAOF(['PEXPIREAT', key, expiresAt.toString()]);
    this.emitKeyspace('generic', 'expire', key);
    return true;
  }

  public expiretime(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return -2;
    if (entry.expiresAt === null) return -1;
    return Math.floor(entry.expiresAt / 1000);
  }

  public pexpiretime(key: string): number {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return -2;
    if (entry.expiresAt === null) return -1;
    return entry.expiresAt;
  }

  public persist(key: string): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;
    if (entry.expiresAt === null) return false;

    entry.expiresAt = null;
    this.expires.delete(key);
    this.removeFromExpiringList(key);
    this.logAOF(['PERSIST', key]);
    this.emitKeyspace('generic', 'persist', key);
    return true;
  }

  public keys(pattern: string): string[] {
    const regex = this.globToRegex(pattern);
    const matched: string[] = [];

    for (const [key, entry] of this.store.entries()) {
      if (!this.isExpired(key, entry) && regex.test(key)) {
        matched.push(key);
      }
    }
    return matched;
  }

  public dbsize(): number {
    let count = 0;
    for (const [key, entry] of this.store.entries()) {
      if (!this.isExpired(key, entry)) count++;
    }
    return count;
  }

  public flushall(): void {
    this.store.clear();
    this.expires.clear();
    this.expiringKeyList = [];
    this.expiringKeyIndex.clear();
    this.clearTimeSeriesLabelIndex();
    this.statsCounters.memoryEstimateBytes = 0;
    this.logAOF(['FLUSHALL']);
  }

  public stats(): StorageStats {
    return {
      totalKeys: this.dbsize(),
      expiringKeys: this.expiringKeyList.length,
      hits: this.statsCounters.hits,
      misses: this.statsCounters.misses,
      expiredPassive: this.statsCounters.expiredPassive,
      expiredActive: this.statsCounters.expiredActive,
      activeCyclesCount: this.statsCounters.activeCyclesCount,
      memoryEstimateBytes: this.statsCounters.memoryEstimateBytes,
      aofEnabled: this.aof !== null,
      aofFileSize: this.aof?.getFileSize() ?? 0,
      aofRewritesCount: this.aof?.getRewritesCount() ?? 0,
    };
  }

  // ==========================================
  // RECOVERY & REWRITE COMPACTION HELPERS
  // ==========================================

  public executeRecoveredCommand(args: Buffer[]): void {
    if (args.length === 0) return;
    const cmd = args[0].toString('utf8').toUpperCase();

    if (cmd === 'SET' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const val = args[2];
      const opts: SetOptions = {};
      for (let i = 3; i < args.length; i++) {
        const flag = args[i].toString('utf8').toUpperCase();
        if (flag === 'PXAT' && i + 1 < args.length) {
          opts.pxat = Number(args[++i].toString('utf8'));
        }
      }
      this.set(key, val, opts);
    } else if (cmd === 'HSET' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const field = args[2].toString('utf8');
      const val = args[3];
      this.hset(key, field, val);
    } else if (cmd === 'LPUSH' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const vals = args.slice(2);
      this.lpush(key, ...vals);
    } else if (cmd === 'RPUSH' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const vals = args.slice(2);
      this.rpush(key, ...vals);
    } else if (cmd === 'SADD' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const members = args.slice(2).map((b) => b.toString('utf8'));
      this.sadd(key, ...members);
    } else if (cmd === 'ZADD' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const score = Number(args[2].toString('utf8'));
      const member = args[3].toString('utf8');
      this.zadd(key, score, member);
    } else if (cmd === 'DEL' && args.length >= 2) {
      const keys = args.slice(1).map((b) => b.toString('utf8'));
      this.del(...keys);
    } else if (cmd === 'UNLINK' && args.length >= 2) {
      const keys = args.slice(1).map((b) => b.toString('utf8'));
      this.unlink(...keys);
    } else if (cmd === 'RENAME' && args.length >= 3) {
      const source = args[1].toString('utf8');
      const destination = args[2].toString('utf8');
      if (this.getEntry(source) !== undefined) {
        this.rename(source, destination);
      }
    } else if (cmd === 'RENAMENX' && args.length >= 3) {
      const source = args[1].toString('utf8');
      const destination = args[2].toString('utf8');
      if (this.getEntry(source) !== undefined) {
        this.renamenx(source, destination);
      }
    } else if (cmd === 'COPY' && args.length >= 3) {
      const source = args[1].toString('utf8');
      const destination = args[2].toString('utf8');
      let replace = false;
      for (let i = 3; i < args.length; i++) {
        if (args[i].toString('utf8').toUpperCase() === 'REPLACE') {
          replace = true;
        }
      }
      this.copy(source, destination, replace);
    } else if (cmd === 'SETNX' && args.length >= 3) {
      this.setnx(args[1].toString('utf8'), args[2]);
    } else if (cmd === 'SETEX' && args.length >= 4) {
      const seconds = Number(args[2].toString('utf8'));
      if (Number.isInteger(seconds) && seconds > 0) {
        this.setex(args[1].toString('utf8'), seconds, args[3]);
      }
    } else if (cmd === 'PSETEX' && args.length >= 4) {
      const ms = Number(args[2].toString('utf8'));
      if (Number.isInteger(ms) && ms > 0) {
        this.psetex(args[1].toString('utf8'), ms, args[3]);
      }
    } else if (cmd === 'SETRANGE' && args.length >= 4) {
      const offset = parseInt(args[2].toString('utf8'), 10);
      if (Number.isInteger(offset) && offset >= 0) {
        this.setrange(args[1].toString('utf8'), offset, args[3]);
      }
    } else if (cmd === 'INCRBYFLOAT' && args.length >= 3) {
      this.incrbyfloat(args[1].toString('utf8'), args[2].toString('utf8'));
    } else if (cmd === 'HINCRBYFLOAT' && args.length >= 4) {
      this.hincrbyfloat(
        args[1].toString('utf8'),
        args[2].toString('utf8'),
        args[3].toString('utf8')
      );
    } else if (cmd === 'PEXPIREAT' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const pxat = Number(args[2].toString('utf8'));
      const entry = this.store.get(key);
      if (entry) {
        if (pxat <= Date.now()) {
          this.deleteInternal(key, true);
        } else {
          entry.expiresAt = pxat;
          this.addToExpiringList(key, pxat);
        }
      }
    } else if (cmd === 'PERSIST' && args.length >= 2) {
      this.persist(args[1].toString('utf8'));
    } else if (cmd === 'HDEL' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const fields = args.slice(2).map((b) => b.toString('utf8'));
      this.hdel(key, ...fields);
    } else if (cmd === 'LPOP' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const count = args.length >= 3 ? parseInt(args[2].toString('utf8'), 10) : 1;
      this.lpop(key, count);
    } else if (cmd === 'RPOP' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const count = args.length >= 3 ? parseInt(args[2].toString('utf8'), 10) : 1;
      this.rpop(key, count);
    } else if (cmd === 'LSET' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const idx = parseInt(args[2].toString('utf8'), 10);
      this.lset(key, idx, args[3]);
    } else if (cmd === 'LTRIM' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const start = parseInt(args[2].toString('utf8'), 10);
      const stop = parseInt(args[3].toString('utf8'), 10);
      this.ltrim(key, start, stop);
    } else if (cmd === 'LINSERT' && args.length >= 5) {
      const key = args[1].toString('utf8');
      const pos = args[2].toString('utf8').toUpperCase();
      if (pos === 'BEFORE' || pos === 'AFTER') {
        this.linsert(key, pos, args[3], args[4]);
      }
    } else if (cmd === 'LPUSHX' && args.length >= 3) {
      const key = args[1].toString('utf8');
      this.lpushx(key, ...args.slice(2));
    } else if (cmd === 'RPUSHX' && args.length >= 3) {
      const key = args[1].toString('utf8');
      this.rpushx(key, ...args.slice(2));
    } else if (cmd === 'LREM' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const count = parseInt(args[2].toString('utf8'), 10);
      if (Number.isInteger(count)) {
        this.lrem(key, count, args[3]);
      }
    } else if (cmd === 'SREM' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const members = args.slice(2).map((b) => b.toString('utf8'));
      this.srem(key, ...members);
    } else if (cmd === 'ZREM' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const members = args.slice(2).map((b) => b.toString('utf8'));
      this.zrem(key, ...members);
    } else if (cmd === 'ZREMRANGEBYRANK' && args.length === 4) {
      const key = args[1].toString('utf8');
      const start = parseInt(args[2].toString('utf8'), 10);
      const stop = parseInt(args[3].toString('utf8'), 10);
      if (Number.isInteger(start) && Number.isInteger(stop)) {
        this.zremrangebyrank(key, start, stop);
      }
    } else if (cmd === 'ZREMRANGEBYSCORE' && args.length === 4) {
      const key = args[1].toString('utf8');
      this.zremrangebyscore(key, args[2].toString('utf8'), args[3].toString('utf8'));
    } else if ((cmd === 'ZUNIONSTORE' || cmd === 'ZINTERSTORE') && args.length >= 4) {
      const dest = args[1].toString('utf8');
      const numkeys = parseInt(args[2].toString('utf8'), 10);
      if (Number.isInteger(numkeys) && numkeys >= 0 && args.length >= 3 + numkeys) {
        const keys = args.slice(3, 3 + numkeys).map((b) => b.toString('utf8'));
        let weights: number[] | undefined;
        let aggregate: ZStoreAggregate | undefined;
        for (let i = 3 + numkeys; i < args.length; i++) {
          const opt = args[i].toString('utf8').toUpperCase();
          if (opt === 'WEIGHTS' && i + numkeys < args.length) {
            weights = [];
            for (let j = 0; j < numkeys; j++) {
              weights.push(Number(args[++i].toString('utf8')));
            }
          } else if (opt === 'AGGREGATE' && i + 1 < args.length) {
            const agg = args[++i].toString('utf8').toUpperCase();
            if (agg === 'SUM' || agg === 'MIN' || agg === 'MAX') {
              aggregate = agg;
            }
          }
        }
        if (cmd === 'ZUNIONSTORE') {
          this.zunionstore(dest, keys, { weights, aggregate });
        } else {
          this.zinterstore(dest, keys, { weights, aggregate });
        }
      }
    } else if (cmd === 'XADD' && args.length >= 5) {
      const key = args[1].toString('utf8');
      const id = args[2].toString('utf8');
      const fields: [string, Buffer][] = [];
      for (let i = 3; i + 1 < args.length; i += 2) {
        fields.push([args[i].toString('utf8'), args[i + 1]]);
      }
      this.xadd(key, id, fields);
    } else if (cmd === 'XDEL' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const ids = args.slice(2).map((b) => b.toString('utf8'));
      this.xdel(key, ...ids);
    } else if (cmd === 'XTRIM' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const strategy = args[2].toString('utf8').toUpperCase();
      let idx = 3;
      let exact = true;
      const maybeMod = args[idx].toString('utf8');
      if (maybeMod === '=' || maybeMod === '~') {
        exact = maybeMod === '=';
        idx++;
      }
      if ((strategy === 'MAXLEN' || strategy === 'MINID') && idx < args.length) {
        const rawThreshold = args[idx].toString('utf8');
        const threshold = strategy === 'MAXLEN' ? parseInt(rawThreshold, 10) : rawThreshold;
        this.xtrim(key, strategy, threshold, exact);
      }
    } else if (cmd === 'XGROUP' && args.length >= 4) {
      this.replayRecoveredXGroup(args);
    } else if (cmd === 'XACK' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const groupName = args[2].toString('utf8');
      const ids = args.slice(3).map((b) => b.toString('utf8'));
      this.xack(key, groupName, ...ids);
    } else if (cmd === 'XREADGROUP' && args.length >= 7) {
      this.replayRecoveredXReadGroup(args);
    } else if (cmd === 'XCLAIM' && args.length >= 6) {
      this.replayRecoveredXClaim(args);
    } else if (cmd === 'TOPK.RESERVE' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const k = Number(args[2].toString('utf8'));
      const width = args.length >= 6 ? Number(args[3].toString('utf8')) : 8;
      const depth = args.length >= 6 ? Number(args[4].toString('utf8')) : 7;
      const decay = args.length >= 6 ? Number(args[5].toString('utf8')) : 0.9;
      this.topkReserve(key, k, width, depth, decay);
    } else if (cmd === 'TOPK.ADD' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const items = args.slice(2).map((b) => b.toString('utf8'));
      this.topkAdd(key, items);
    } else if (cmd === 'TOPK.INCRBY' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const pairs: Array<{ item: string; increment: number }> = [];
      for (let i = 2; i + 1 < args.length; i += 2) {
        pairs.push({
          item: args[i].toString('utf8'),
          increment: Number(args[i + 1].toString('utf8')),
        });
      }
      this.topkIncrBy(key, pairs);
    } else if (cmd === 'TDIGEST.CREATE' && args.length >= 2) {
      const key = args[1].toString('utf8');
      let compression = 100;
      if (args.length >= 4 && args[2].toString('utf8').toUpperCase() === 'COMPRESSION') {
        compression = Number(args[3].toString('utf8'));
      }
      this.tdigestCreate(key, compression);
    } else if (cmd === 'TDIGEST.ADD' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const values = args.slice(2).map((b) => Number(b.toString('utf8')));
      this.tdigestAdd(key, values);
    } else if (cmd === 'TDIGEST.RESET' && args.length === 2) {
      this.tdigestReset(args[1].toString('utf8'));
    } else if (cmd === 'TDIGEST.MERGE' && args.length >= 4) {
      const destKey = args[1].toString('utf8');
      const numKeys = Number(args[2].toString('utf8'));
      if (Number.isInteger(numKeys) && numKeys > 0 && args.length >= 3 + numKeys) {
        const srcKeys = args.slice(3, 3 + numKeys).map((b) => b.toString('utf8'));
        let compression: number | undefined;
        let override = false;
        for (let i = 3 + numKeys; i < args.length; i++) {
          const opt = args[i].toString('utf8').toUpperCase();
          if (opt === 'COMPRESSION' && i + 1 < args.length) {
            compression = Number(args[++i].toString('utf8'));
          } else if (opt === 'OVERRIDE') {
            override = true;
          }
        }
        this.tdigestMerge(destKey, srcKeys, { compression, override });
      }
    } else if (cmd === 'TS.CREATE' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const opts = this.parseTsCreateAofOptions(args, 2);
      this.tsCreate(key, opts);
    } else if (cmd === 'TS.ADD' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const rawTs = args[2].toString('utf8');
      const ts: number | '*' = rawTs === '*' ? '*' : Number(rawTs);
      const val = Number(args[3].toString('utf8'));
      const opts = this.parseTsAddAofOptions(args, 4);
      this.tsAdd(key, ts, val, opts);
    } else if (cmd === 'TS.MADD' && args.length >= 4 && (args.length - 1) % 3 === 0) {
      const entries: Array<{ key: string; timestamp: number | '*'; value: number }> = [];
      for (let i = 1; i + 2 < args.length; i += 3) {
        const rawTs = args[i + 1].toString('utf8');
        entries.push({
          key: args[i].toString('utf8'),
          timestamp: rawTs === '*' ? '*' : Number(rawTs),
          value: Number(args[i + 2].toString('utf8')),
        });
      }
      this.tsMAdd(entries);
    } else if ((cmd === 'TS.INCRBY' || cmd === 'TS.DECRBY') && args.length >= 3) {
      const key = args[1].toString('utf8');
      const delta = Number(args[2].toString('utf8'));
      const opts = this.parseTsIncrAofOptions(args, 3);
      if (cmd === 'TS.INCRBY') {
        this.tsIncrBy(key, delta, opts);
      } else {
        this.tsDecrBy(key, delta, opts);
      }
    } else if (cmd === 'JSON.SET' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const path = args[2].toString('utf8');
      const val = args[3].toString('utf8');
      const opts: JsonSetOptions = {};
      if (args.length >= 5) {
        const flag = args[4].toString('utf8').toUpperCase();
        if (flag === 'NX') opts.nx = true;
        else if (flag === 'XX') opts.xx = true;
      }
      this.jsonSet(key, path, val, opts);
    } else if ((cmd === 'JSON.DEL' || cmd === 'JSON.FORGET') && args.length >= 2) {
      const key = args[1].toString('utf8');
      const path = args.length >= 3 ? args[2].toString('utf8') : '$';
      this.jsonDel(key, path);
    } else if (cmd === 'JSON.CLEAR' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const path = args.length >= 3 ? args[2].toString('utf8') : '$';
      this.jsonClear(key, path);
    } else if ((cmd === 'JSON.NUMINCRBY' || cmd === 'JSON.NUMMULTBY') && args.length >= 4) {
      const key = args[1].toString('utf8');
      const path = args[2].toString('utf8');
      const operand = Number(args[3].toString('utf8'));
      if (cmd === 'JSON.NUMINCRBY') {
        this.jsonNumIncrBy(key, path, operand);
      } else {
        this.jsonNumMultBy(key, path, operand);
      }
    } else if (cmd === 'JSON.TOGGLE' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const path = args.length >= 3 ? args[2].toString('utf8') : '$';
      this.jsonToggle(key, path);
    } else if (cmd === 'JSON.STRAPPEND' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const path = args.length >= 4 ? args[2].toString('utf8') : '$';
      const rawSuffix = (args.length >= 4 ? args[3] : args[2]).toString('utf8');
      const parsed = parseJsonValue(rawSuffix);
      if (typeof parsed === 'string') {
        this.jsonStrAppend(key, path, parsed);
      }
    } else if (cmd === 'JSON.ARRAPPEND' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const path = args[2].toString('utf8');
      const vals = args.slice(3).map((b) => b.toString('utf8'));
      this.jsonArrAppend(key, path, ...vals);
    } else if (cmd === 'JSON.ARRINSERT' && args.length >= 5) {
      const key = args[1].toString('utf8');
      const path = args[2].toString('utf8');
      const index = parseInt(args[3].toString('utf8'), 10);
      const vals = args.slice(4).map((b) => b.toString('utf8'));
      this.jsonArrInsert(key, path, index, ...vals);
    } else if (cmd === 'JSON.ARRPOP' && args.length >= 2) {
      const key = args[1].toString('utf8');
      const path = args.length >= 3 ? args[2].toString('utf8') : '$';
      const index = args.length >= 4 ? parseInt(args[3].toString('utf8'), 10) : -1;
      this.jsonArrPop(key, path, index);
    } else if (cmd === 'JSON.ARRTRIM' && args.length >= 5) {
      const key = args[1].toString('utf8');
      const path = args[2].toString('utf8');
      const start = parseInt(args[3].toString('utf8'), 10);
      const stop = parseInt(args[4].toString('utf8'), 10);
      this.jsonArrTrim(key, path, start, stop);
    } else if (cmd === 'VADD' && args.length >= 5) {
      this.replayRecoveredVAdd(args);
    } else if (cmd === 'VREM' && args.length >= 3) {
      const key = args[1].toString('utf8');
      const element = args[2].toString('utf8');
      this.vrem(key, element);
    } else if (cmd === 'VSETATTR' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const element = args[2].toString('utf8');
      const rawJson = args[3].toString('utf8');
      this.vsetattr(key, element, rawJson);
    } else if (cmd === 'RESTORE' && args.length >= 4) {
      const key = args[1].toString('utf8');
      const ttlMs = Number(args[2].toString('utf8'));
      const payload = args[3];
      const opts: RestoreOptions = {};
      for (let i = 4; i < args.length; i++) {
        const flag = args[i].toString('utf8').toUpperCase();
        if (flag === 'REPLACE') opts.replace = true;
        else if (flag === 'ABSTTL') opts.absttl = true;
      }
      this.restore(key, ttlMs, payload, opts);
    } else if (cmd === 'FLUSHALL') {
      this.flushall();
    }
  }

  private replayRecoveredXGroup(args: Buffer[]): void {
    const sub = args[1].toString('utf8').toUpperCase();
    const key = args[2].toString('utf8');
    const group = args[3].toString('utf8');

    if (sub === 'CREATE' && args.length >= 5) {
      const idSpec = args[4].toString('utf8');
      let mkstream = false;
      let entriesRead: number | undefined;
      for (let i = 5; i < args.length; i++) {
        const opt = args[i].toString('utf8').toUpperCase();
        if (opt === 'MKSTREAM') {
          mkstream = true;
        } else if (opt === 'ENTRIESREAD' && i + 1 < args.length) {
          entriesRead = Number(args[++i].toString('utf8'));
        }
      }
      this.xgroupCreate(key, group, idSpec, mkstream, entriesRead);
    } else if (sub === 'DESTROY' && args.length === 4) {
      if (this.getEntry(key) !== undefined) {
        this.xgroupDestroy(key, group);
      }
    } else if (sub === 'SETID' && args.length >= 5) {
      const idSpec = args[4].toString('utf8');
      let entriesRead: number | undefined;
      if (
        args.length >= 7 &&
        args[5].toString('utf8').toUpperCase() === 'ENTRIESREAD'
      ) {
        entriesRead = Number(args[6].toString('utf8'));
      }
      this.xgroupSetId(key, group, idSpec, entriesRead);
    } else if (sub === 'CREATECONSUMER' && args.length === 5) {
      this.xgroupCreateConsumer(key, group, args[4].toString('utf8'));
    } else if (sub === 'DELCONSUMER' && args.length === 5) {
      this.xgroupDelConsumer(key, group, args[4].toString('utf8'));
    }
  }

  private replayRecoveredXReadGroup(args: Buffer[]): void {
    if (args[1].toString('utf8').toUpperCase() !== 'GROUP') return;
    const group = args[2].toString('utf8');
    const consumer = args[3].toString('utf8');
    let count: number | undefined;
    let noAck = false;
    let streamsIdx = -1;

    for (let i = 4; i < args.length; i++) {
      const tok = args[i].toString('utf8').toUpperCase();
      if ((tok === 'COUNT' || tok === 'BLOCK') && i + 1 < args.length) {
        const val = parseInt(args[++i].toString('utf8'), 10);
        if (tok === 'COUNT' && Number.isInteger(val) && val >= 0) {
          count = val;
        }
      } else if (tok === 'NOACK') {
        noAck = true;
      } else if (tok === 'STREAMS') {
        streamsIdx = i;
        break;
      }
    }

    if (streamsIdx === -1) return;
    const rest = args.slice(streamsIdx + 1);
    if (rest.length < 2 || rest.length % 2 !== 0) return;
    const half = rest.length / 2;
    const specs: Array<{ key: string; id: string }> = [];
    for (let i = 0; i < half; i++) {
      specs.push({
        key: rest[i].toString('utf8'),
        id: rest[half + i].toString('utf8'),
      });
    }
    this.xreadGroup(group, consumer, specs, { count, noAck });
  }

  private replayRecoveredXClaim(args: Buffer[]): void {
    const key = args[1].toString('utf8');
    const group = args[2].toString('utf8');
    const consumer = args[3].toString('utf8');
    const minIdle = parseInt(args[4].toString('utf8'), 10);
    if (!Number.isInteger(minIdle) || minIdle < 0) return;

    const ids: string[] = [args[5].toString('utf8')];
    const opts: StreamClaimOptions = {};
    let inOptions = false;
    for (let i = 6; i < args.length; i++) {
      const tok = args[i].toString('utf8');
      const upper = tok.toUpperCase();
      if (
        !inOptions &&
        upper !== 'IDLE' &&
        upper !== 'TIME' &&
        upper !== 'RETRYCOUNT' &&
        upper !== 'FORCE' &&
        upper !== 'JUSTID' &&
        upper !== 'LASTID'
      ) {
        ids.push(tok);
        continue;
      }
      inOptions = true;
      if (upper === 'IDLE' && i + 1 < args.length) {
        opts.idle = parseInt(args[++i].toString('utf8'), 10);
      } else if (upper === 'TIME' && i + 1 < args.length) {
        opts.time = parseInt(args[++i].toString('utf8'), 10);
      } else if (upper === 'RETRYCOUNT' && i + 1 < args.length) {
        opts.retryCount = parseInt(args[++i].toString('utf8'), 10);
      } else if (upper === 'FORCE') {
        opts.force = true;
      } else if (upper === 'JUSTID') {
        opts.justId = true;
      } else if (upper === 'LASTID' && i + 1 < args.length) {
        i++;
      }
    }
    this.xclaim(key, group, consumer, minIdle, ids, opts);
  }

  public dumpAllToAOFCommands(): (string | Buffer)[][] {
    const commands: (string | Buffer)[][] = [];

    for (const [key, entry] of this.store.entries()) {
      if (this.isExpired(key, entry)) continue;

      switch (entry.data.type) {
        case 'string':
          commands.push(['SET', key, entry.data.value]);
          break;

        case 'hash': {
          const map = entry.data.value as Map<string, Buffer>;
          for (const [f, v] of map.entries()) {
            commands.push(['HSET', key, f, v]);
          }
          break;
        }

        case 'list': {
          const list = entry.data.value as Buffer[];
          if (list.length > 0) {
            commands.push(['RPUSH', key, ...list]);
          }
          break;
        }

        case 'set': {
          const set = entry.data.value as Set<string>;
          if (set.size > 0) {
            commands.push(['SADD', key, ...Array.from(set.values())]);
          }
          break;
        }

        case 'zset': {
          const zsetData = entry.data as { type: 'zset'; value: SkipList; memberScores: Map<string, number> };
          const range = zsetData.value.getRange(0, -1);
          for (const item of range) {
            commands.push(['ZADD', key, item.score.toString(), item.member]);
          }
          break;
        }

        case 'stream': {
          const stream = entry.data.value as RedisStream;
          for (const sEntry of stream.getEntries()) {
            const flatFields: (string | Buffer)[] = [];
            for (const [k, v] of sEntry.fields) {
              flatFields.push(k, v);
            }
            commands.push(['XADD', key, sEntry.id, ...flatFields]);
          }
          for (const group of stream.getGroups().values()) {
            const createCmd: string[] = [
              'XGROUP',
              'CREATE',
              key,
              group.name,
              RedisStream.formatId(group.lastDeliveredId),
              'MKSTREAM',
            ];
            if (group.entriesRead !== null) {
              createCmd.push('ENTRIESREAD', String(group.entriesRead));
            }
            commands.push(createCmd);
            for (const consumer of group.consumers.values()) {
              commands.push(['XGROUP', 'CREATECONSUMER', key, group.name, consumer.name]);
            }
            for (const pe of group.pel.values()) {
              commands.push([
                'XCLAIM',
                key,
                group.name,
                pe.consumer,
                '0',
                pe.id,
                'TIME',
                String(pe.deliveryTime),
                'RETRYCOUNT',
                String(pe.deliveryCount),
                'FORCE',
                'JUSTID',
              ]);
            }
          }
          break;
        }

        case 'MBbloom--':
        case 'CMSketch-':
        case 'Cuckoo---':
        case 'TDigest--':
        case 'TSDB-TYPE': {
          const dumped = RDBEncoder.dumpValue(entry.data);
          commands.push(['RESTORE', key, '0', dumped, 'REPLACE']);
          break;
        }

        case 'ReJSON-RL': {
          const doc = entry.data.value as JsonDocument;
          commands.push(['JSON.SET', key, '$', doc.toJsonString()]);
          break;
        }

        case 'vectorset': {
          const vset = entry.data.value as VectorSetData;
          const entries = vset.entriesList();
          if (vset.reduceDim > 0 || entries.length === 0) {
            const dumped = RDBEncoder.dumpValue(entry.data);
            commands.push(['RESTORE', key, '0', dumped, 'REPLACE']);
          } else {
            for (const item of entries) {
              const cmdArgs: string[] = [
                'VADD',
                key,
                'VALUES',
                item.vector.length.toString(),
                ...item.vector.map((v) => v.toString()),
                item.element,
                vset.quantization,
                'METRIC',
                vset.metric,
              ];
              if (item.attrJson !== null) {
                cmdArgs.push('SETATTR', item.attrJson);
              }
              commands.push(cmdArgs);
            }
          }
          break;
        }

        case 'TopK-': {
          const topk = entry.data.value as TopK;
          const info = topk.info();
          commands.push([
            'TOPK.RESERVE',
            key,
            info.k.toString(),
            info.width.toString(),
            info.depth.toString(),
            info.decay.toString(),
          ]);
          const items = topk.list(true) as TopKListEntry[];
          if (items.length > 0) {
            const flat: string[] = [];
            for (const entryItem of items) {
              flat.push(entryItem.item, entryItem.count.toString());
            }
            commands.push(['TOPK.INCRBY', key, ...flat]);
          }
          break;
        }
      }

      if (entry.expiresAt !== null) {
        commands.push(['PEXPIREAT', key, entry.expiresAt.toString()]);
      }
    }

    return commands;
  }

  /**
   * Retrieves all non-expired entries in the storage engine (used for snapshots and AOF).
   */
  public getAllEntries(): Array<{ key: string; entry: StorageEntry }> {
    const entries: Array<{ key: string; entry: StorageEntry }> = [];
    for (const [key, entry] of this.store.entries()) {
      if (this.isExpired(key, entry)) continue;
      entries.push({ key, entry });
    }
    return entries;
  }

  /**
   * Returns a raw StorageEntry if it exists and has not expired.
   */
  public getEntry(key: string): StorageEntry | undefined {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return undefined;
    return entry;
  }

  /**
   * Serializes a key's value (any of the 10 supported Redis/probabilistic data types)
   * into the Redis RDB DUMP binary wire format with RDB version + CRC64 checksum.
   * Returns null if key does not exist or has expired.
   */
  public dump(key: string): Buffer | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }

    this.statsCounters.hits++;
    this.recordAccess(entry);
    return RDBEncoder.dumpValue(entry.data);
  }

  /**
   * Restores a key from a Redis DUMP binary payload with CRC64 & version validation,
   * optional TTL (relative ms or ABSTTL absolute epoch ms), REPLACE semantics,
   * memory-governor enforcement, and binary-safe AOF durability.
   */
  public restore(
    key: string,
    ttlMs: number,
    payload: Buffer,
    options: RestoreOptions = {}
  ): void {
    if (!Number.isInteger(ttlMs) || ttlMs < 0) {
      throw new Error('ERR Invalid TTL value, must be >= 0');
    }

    const existing = this.store.get(key);
    const isExisted = existing !== undefined && !this.isExpired(key, existing);

    if (isExisted && !options.replace) {
      throw new Error('BUSYKEY Target key name already exists.');
    }

    // Validate and decode payload before mutating any storage state
    const data = RDBDecoder.restorePayload(payload);
    const now = Date.now();
    const expiresAt: number | null =
      ttlMs === 0 ? null : options.absttl ? ttlMs : now + ttlMs;

    if (expiresAt !== null && expiresAt <= now) {
      if (isExisted) {
        this.deleteInternal(key, true);
        this.logAOF(['DEL', key]);
        this.emitKeyspace('generic', 'del', key);
      }
      return;
    }

    if (isExisted && existing) {
      this.reclaimMemoryEstimate(key, existing.data);
    }

    this.trackMemoryEstimate(key, data);

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(key, data);
      if (isExisted && existing) {
        this.trackMemoryEstimate(key, existing.data);
      }
      throw err;
    }

    const entry: StorageEntry = {
      data,
      expiresAt,
      createdAt: isExisted && existing ? existing.createdAt : now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: isExisted && existing?.lfuCounter !== undefined ? existing.lfuCounter : LFU_INIT_VAL,
      lfuDecayTime: isExisted && existing?.lfuDecayTime !== undefined ? existing.lfuDecayTime : now,
    };

    this.store.set(key, entry);
    if (isExisted && existing && existing.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(key);
    }
    if (data.type === 'TSDB-TYPE') {
      this.indexTimeSeriesLabels(key, data.value as TimeSeries);
    }

    if (expiresAt !== null) {
      this.addToExpiringList(key, expiresAt);
    } else if (this.expires.has(key)) {
      this.expires.delete(key);
      this.removeFromExpiringList(key);
    }

    if (expiresAt !== null) {
      this.logAOF(['RESTORE', key, expiresAt.toString(), payload, 'REPLACE', 'ABSTTL']);
    } else {
      this.logAOF(['RESTORE', key, '0', payload, 'REPLACE']);
    }
    this.emitKeyspace('generic', 'restore', key);
  }

  /**
   * Directly restores an entry into the storage engine (used by RDB binary loader).
   */
  public restoreEntry(key: string, data: StorageData, expiresAt: number | null = null): void {
    const existing = this.store.get(key);
    if (existing) {
      this.reclaimMemoryEstimate(key, existing.data);
    }

    this.trackMemoryEstimate(key, data);
    const now = Date.now();
    const entry: StorageEntry = {
      data,
      expiresAt,
      createdAt: existing ? existing.createdAt : now,
      updatedAt: now,
    };

    this.store.set(key, entry);
    if (existing && existing.data.type === 'TSDB-TYPE') {
      this.unindexTimeSeriesLabels(key);
    }
    if (data.type === 'TSDB-TYPE') {
      this.indexTimeSeriesLabels(key, data.value as TimeSeries);
    }

    if (expiresAt !== null) {
      this.addToExpiringList(key, expiresAt);
    } else if (this.expires.has(key)) {
      this.expires.delete(key);
      this.removeFromExpiringList(key);
    }
  }

  // ==========================================
  // MEMORY TRACKING & HELPERS
  // ==========================================

  private calculateDataMemory(data: StorageData): number {
    switch (data.type) {
      case 'string':
        return data.value.length;
      case 'hash': {
        let size = 0;
        for (const [f, v] of (data.value as Map<string, Buffer>).entries()) {
          size += Buffer.byteLength(f) + v.length + 32;
        }
        return size;
      }
      case 'list': {
        let size = 0;
        for (const item of (data.value as Buffer[])) {
          size += item.length + 16;
        }
        return size;
      }
      case 'set': {
        let size = 0;
        for (const mem of (data.value as Set<string>)) {
          size += Buffer.byteLength(mem) + 16;
        }
        return size;
      }
      case 'zset': {
        let size = 0;
        const zdata = data as { memberScores: Map<string, number> };
        for (const mem of zdata.memberScores.keys()) {
          size += Buffer.byteLength(mem) + 48;
        }
        return size;
      }
      case 'stream': {
        let size = 0;
        const stream = data.value as RedisStream;
        for (const sEntry of stream.getEntries()) {
          size += 32;
          for (const [k, v] of sEntry.fields) {
            size += Buffer.byteLength(k) + v.length + 16;
          }
        }
        size += stream.estimateGroupBytes();
        return size;
      }
      case 'MBbloom--':
        return (data.value as BloomFilter).byteSize;
      case 'CMSketch-':
        return (data.value as CountMinSketch).byteSize;
      case 'Cuckoo---':
        return (data.value as CuckooFilter).byteSize;
      case 'TopK-':
        return (data.value as TopK).byteSize;
      case 'TDigest--':
        return (data.value as TDigest).byteSize;
      case 'TSDB-TYPE':
        return (data.value as TimeSeries).byteSize;
      case 'ReJSON-RL':
        return (data.value as JsonDocument).byteSize;
      case 'vectorset':
        return (data.value as VectorSetData).byteSize;
      default:
        return 0;
    }
  }

  private trackMemoryEstimate(key: string, data: StorageData): void {
    const keySize = Buffer.byteLength(key) + 64;
    const dataSize = this.calculateDataMemory(data);
    this.statsCounters.memoryEstimateBytes += keySize + dataSize;
  }

  private reclaimMemoryEstimate(key: string, data: StorageData): void {
    const keySize = Buffer.byteLength(key) + 64;
    const dataSize = this.calculateDataMemory(data);
    this.statsCounters.memoryEstimateBytes = Math.max(
      0,
      this.statsCounters.memoryEstimateBytes - (keySize + dataSize)
    );
  }

  private globToRegex(pattern: string): RegExp {
    let regStr = '^';
    let inCharClass = false;

    for (let i = 0; i < pattern.length; i++) {
      const c = pattern[i];
      if (c === '*' && !inCharClass) {
        regStr += '.*';
      } else if (c === '?' && !inCharClass) {
        regStr += '.';
      } else if (c === '[' && !inCharClass) {
        inCharClass = true;
        regStr += '[';
      } else if (c === ']' && inCharClass) {
        inCharClass = false;
        regStr += ']';
      } else if (['.', '+', '(', ')', '{', '}', '^', '$', '|', '\\'].includes(c)) {
        regStr += '\\' + c;
      } else {
        regStr += c;
      }
    }
    regStr += '$';
    return new RegExp(regStr);
  }

  public geoadd(
    key: string,
    items: Array<{ longitude: number; latitude: number; member: string }>
  ): number {
    let added = 0;
    for (const item of items) {
      validateCoordinates(item.longitude, item.latitude);
      const score = encodeGeohash52(item.longitude, item.latitude);
      added += this.zadd(key, score, item.member);
    }
    return added;
  }

  public geopos(key: string, members: string[]): Array<GeoCoordinates | null> {
    return members.map((m) => {
      const score = this.zscore(key, m);
      if (score === null) return null;
      return decodeGeohash52(score);
    });
  }

  public geodist(
    key: string,
    member1: string,
    member2: string,
    unit: GeoUnit = 'm'
  ): number | null {
    const s1 = this.zscore(key, member1);
    const s2 = this.zscore(key, member2);
    if (s1 === null || s2 === null) return null;
    const c1 = decodeGeohash52(s1);
    const c2 = decodeGeohash52(s2);
    const meters = haversineDistanceMeters(c1.longitude, c1.latitude, c2.longitude, c2.latitude);
    return fromMeters(meters, unit);
  }

  public geosearch(
    key: string,
    center: GeoCoordinates,
    radius: number,
    unit: GeoUnit = 'm',
    options?: { withDist?: boolean; withCoord?: boolean; count?: number; sort?: 'ASC' | 'DESC' }
  ): Array<{ member: string; distance?: number; coordinates?: GeoCoordinates }> {
    const entry = this.store.get(key);
    if (!entry) return [];
    if (this.isExpired(key, entry)) return [];
    if (entry.data.type !== 'zset') {
      throw new WrongTypeError('WRONGTYPE Operation against a key holding the wrong kind of value');
    }
    const radiusMeters = toMeters(radius, unit);
    const windows = computeGeohashSearchWindows(
      center.longitude,
      center.latitude,
      radiusMeters * 2,
      radiusMeters * 2
    );
    const skiplist = (entry.data as { value: SkipList }).value;

    const matchedMap = new Map<string, { member: string; distance: number; coordinates: GeoCoordinates }>();

    for (const win of windows) {
      const candidates = skiplist.getRangeByScore(
        { value: win.minScore, inclusive: true },
        { value: win.maxScore, inclusive: true }
      );
      for (const item of candidates) {
        if (matchedMap.has(item.member)) continue;
        const coords = decodeGeohash52(item.score);
        const distMeters = haversineDistanceMeters(
          center.longitude,
          center.latitude,
          coords.longitude,
          coords.latitude
        );
        if (distMeters <= radiusMeters) {
          matchedMap.set(item.member, {
            member: item.member,
            distance: fromMeters(distMeters, unit),
            coordinates: coords,
          });
        }
      }
    }

    let results = Array.from(matchedMap.values());
    if (options?.sort === 'ASC') {
      results.sort((a, b) => a.distance - b.distance);
    } else if (options?.sort === 'DESC') {
      results.sort((a, b) => b.distance - a.distance);
    }

    if (options?.count && options.count > 0) {
      results = results.slice(0, options.count);
    }

    return results;
  }

  public bfReserve(key: string, errorRate: number, capacity: number, expansion = 2): boolean {
    const ok = this.bfReserveInternal(key, errorRate, capacity, expansion);
    this.emitKeyspace('module', 'bf.reserve', key);
    return ok;
  }

  private bfReserveInternal(key: string, errorRate: number, capacity: number, expansion = 2): boolean {
    let entry = this.store.get(key);
    if (entry && !this.isExpired(key, entry)) {
      throw new Error('ERR item exists');
    }
    const filter = new BloomFilter(capacity, errorRate, expansion);
    this.store.set(key, {
      data: { type: 'MBbloom--', value: filter },
      expiresAt: null,
      createdAt: Date.now(),
      updatedAt: Date.now(),
      lastAccessTime: Date.now(),
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: Date.now(),
    });
    return true;
  }

  public bfAdd(key: string, item: string): boolean {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      this.bfReserveInternal(key, 0.01, 1000);
      entry = this.store.get(key)!;
    }
    if (entry.data.type !== 'MBbloom--') {
      throw new WrongTypeError();
    }
    const filter = entry.data.value as BloomFilter;
    const added = filter.add(item);
    entry.updatedAt = Date.now();
    this.emitKeyspace('module', 'bf.add', key);
    return added;
  }

  public bfExists(key: string, item: string): boolean {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;
    if (entry.data.type !== 'MBbloom--') throw new WrongTypeError();
    const filter = entry.data.value as BloomFilter;
    return filter.exists(item);
  }

  public bfInfo(key: string): { capacity: number; size: number; numberOfItemsInserted: number } | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    if (entry.data.type !== 'MBbloom--') throw new WrongTypeError();
    const filter = entry.data.value as BloomFilter;
    return {
      capacity: filter.capacity,
      size: filter.byteSize,
      numberOfItemsInserted: filter.count,
    };
  }

  public memoryUsage(key: string): number | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    const keySize = Buffer.byteLength(key) + 64;
    const dataSize = this.calculateDataMemory(entry.data);
    return keySize + dataSize;
  }

  public objectEncoding(key: string): string | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    switch (entry.data.type) {
      case 'string':
        return Buffer.isBuffer(entry.data.value) && entry.data.value.length < 44 ? 'embstr' : 'raw';
      case 'hash':
        return 'hashtable';
      case 'list':
        return 'quicklist';
      case 'set':
        return 'hashtable';
      case 'zset':
        return 'skiplist';
      case 'stream':
        return 'stream';
      case 'MBbloom--':
        return 'bloomfilter';
      case 'CMSketch-':
        return 'count-min-sketch';
      case 'Cuckoo---':
        return 'cuckoofilter';
      case 'TopK-':
        return 'topk';
      case 'TDigest--':
        return 'tdigest';
      case 'TSDB-TYPE':
        return 'timeseries';
      case 'ReJSON-RL':
        return 'rejson-rl';
      case 'vectorset':
        return 'vectorset';
      default:
        return 'raw';
    }
  }

  public cmsInitByDim(key: string, width: number, depth: number): boolean {
    let entry = this.store.get(key);
    if (entry && !this.isExpired(key, entry)) {
      throw new Error('ERR item exists');
    }
    const sketch = new CountMinSketch(width, depth);
    this.store.set(key, {
      data: { type: 'CMSketch-', value: sketch },
      expiresAt: null,
      createdAt: Date.now(),
      updatedAt: Date.now(),
      lastAccessTime: Date.now(),
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: Date.now(),
    });
    this.emitKeyspace('module', 'cms.initbydim', key);
    return true;
  }

  public cmsInitByProb(key: string, errorRate: number, probability: number): boolean {
    let entry = this.store.get(key);
    if (entry && !this.isExpired(key, entry)) {
      throw new Error('ERR item exists');
    }
    const sketch = CountMinSketch.createByProb(errorRate, probability);
    this.store.set(key, {
      data: { type: 'CMSketch-', value: sketch },
      expiresAt: null,
      createdAt: Date.now(),
      updatedAt: Date.now(),
      lastAccessTime: Date.now(),
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: Date.now(),
    });
    this.emitKeyspace('module', 'cms.initbyprob', key);
    return true;
  }

  public cmsIncrBy(key: string, items: Array<{ item: string; increment: number }>): number[] {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR key does not exist');
    }
    if (entry.data.type !== 'CMSketch-') {
      throw new WrongTypeError();
    }
    const sketch = entry.data.value as CountMinSketch;
    const results = sketch.incrByMultiple(items);
    entry.updatedAt = Date.now();
    this.emitKeyspace('module', 'cms.incrby', key);
    return results;
  }

  public cmsQuery(key: string, items: string[]): number[] {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR key does not exist');
    }
    if (entry.data.type !== 'CMSketch-') {
      throw new WrongTypeError();
    }
    const sketch = entry.data.value as CountMinSketch;
    return sketch.queryMultiple(items);
  }

  public cmsInfo(key: string): CMSInfo | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return null;
    if (entry.data.type !== 'CMSketch-') throw new WrongTypeError();
    const sketch = entry.data.value as CountMinSketch;
    return sketch.info;
  }

  public cmsMerge(destKey: string, srcKeys: string[], weights?: number[]): boolean {
    let destEntry = this.store.get(destKey);
    if (!destEntry || this.isExpired(destKey, destEntry)) {
      throw new Error('ERR dest key does not exist');
    }
    if (destEntry.data.type !== 'CMSketch-') {
      throw new WrongTypeError();
    }
    const destSketch = destEntry.data.value as CountMinSketch;

    const sources: Array<{ sketch: CountMinSketch; weight: number }> = [];
    for (let i = 0; i < srcKeys.length; i++) {
      const srcKey = srcKeys[i]!;
      const srcEntry = this.store.get(srcKey);
      if (!srcEntry || this.isExpired(srcKey, srcEntry)) {
        throw new Error('ERR source key does not exist');
      }
      if (srcEntry.data.type !== 'CMSketch-') {
        throw new WrongTypeError();
      }
      const weight = weights && weights[i] !== undefined ? weights[i]! : 1;
      sources.push({ sketch: srcEntry.data.value as CountMinSketch, weight });
    }

    for (const { sketch, weight } of sources) {
      destSketch.merge(sketch, weight);
    }
    destEntry.updatedAt = Date.now();
    this.emitKeyspace('module', 'cms.merge', destKey);
    return true;
  }

  // --- Cuckoo Filter Methods ---

  public cfReserve(
    key: string,
    capacity: number,
    bucketSize: number = 2,
    maxIterations: number = 500,
    expansion: number = 1,
  ): boolean {
    let entry = this.store.get(key);
    if (entry && !this.isExpired(key, entry)) {
      throw new Error('ERR item exists');
    }
    const filter = new CuckooFilter(capacity, bucketSize, maxIterations, expansion);
    this.store.set(key, {
      data: { type: 'Cuckoo---', value: filter },
      expiresAt: null,
      createdAt: Date.now(),
      updatedAt: Date.now(),
    });
    this.stats.keysCount++;
    this.emitKeyspace('module', 'cf.reserve', key);
    return true;
  }

  public cfAdd(key: string, item: string): boolean {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      const filter = new CuckooFilter(1000, 2);
      filter.add(item);
      this.store.set(key, {
        data: { type: 'Cuckoo---', value: filter },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      });
      this.stats.keysCount++;
      this.emitKeyspace('module', 'cf.add', key);
      return true;
    }
    if (entry.data.type !== 'Cuckoo---') {
      throw new WrongTypeError();
    }
    const filter = entry.data.value as CuckooFilter;
    const added = filter.add(item);
    entry.updatedAt = Date.now();
    this.emitKeyspace('module', 'cf.add', key);
    return added;
  }

  public cfAddNx(key: string, item: string): boolean {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      const filter = new CuckooFilter(1000, 2);
      filter.add(item);
      this.store.set(key, {
        data: { type: 'Cuckoo---', value: filter },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      });
      this.stats.keysCount++;
      this.emitKeyspace('module', 'cf.addnx', key);
      return true;
    }
    if (entry.data.type !== 'Cuckoo---') {
      throw new WrongTypeError();
    }
    const filter = entry.data.value as CuckooFilter;
    const added = filter.addNx(item);
    if (added) {
      entry.updatedAt = Date.now();
      this.emitKeyspace('module', 'cf.addnx', key);
    }
    return added;
  }

  public cfInsert(
    key: string,
    items: string[],
    capacity: number = 1000,
    noCreate: boolean = false,
  ): boolean[] {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      if (noCreate) {
        throw new Error('ERR not found');
      }
      const filter = new CuckooFilter(capacity, 2);
      const results: boolean[] = [];
      for (const item of items) {
        results.push(filter.add(item));
      }
      this.store.set(key, {
        data: { type: 'Cuckoo---', value: filter },
        expiresAt: null,
        createdAt: Date.now(),
        updatedAt: Date.now(),
      });
      this.stats.keysCount++;
      this.emitKeyspace('module', 'cf.insert', key);
      return results;
    }
    if (entry.data.type !== 'Cuckoo---') {
      throw new WrongTypeError();
    }
    const filter = entry.data.value as CuckooFilter;
    const results: boolean[] = [];
    for (const item of items) {
      results.push(filter.add(item));
    }
    entry.updatedAt = Date.now();
    this.emitKeyspace('module', 'cf.insert', key);
    return results;
  }

  public cfExists(key: string, item: string): boolean {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;
    if (entry.data.type !== 'Cuckoo---') throw new WrongTypeError();
    return (entry.data.value as CuckooFilter).exists(item);
  }

  public cfMExists(key: string, items: string[]): boolean[] {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return items.map(() => false);
    }
    if (entry.data.type !== 'Cuckoo---') throw new WrongTypeError();
    const filter = entry.data.value as CuckooFilter;
    return items.map((it) => filter.exists(it));
  }

  public cfDel(key: string, item: string): boolean {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return false;
    if (entry.data.type !== 'Cuckoo---') throw new WrongTypeError();
    const filter = entry.data.value as CuckooFilter;
    const deleted = filter.delete(item);
    if (deleted) {
      entry.updatedAt = Date.now();
      this.emitKeyspace('module', 'cf.del', key);
    }
    return deleted;
  }

  public cfCount(key: string, item: string): number {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) return 0;
    if (entry.data.type !== 'Cuckoo---') throw new WrongTypeError();
    return (entry.data.value as CuckooFilter).countOccurrences(item);
  }

  public cfInfo(key: string): CuckooInfo {
    let entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR not found');
    }
    if (entry.data.type !== 'Cuckoo---') throw new WrongTypeError();
    return (entry.data.value as CuckooFilter).info();
  }

  // --- Top-K HeavyKeeper Methods ---

  private getTopKEntry(key: string): { entry: StorageEntry; topk: TopK } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR key does not exist');
    }
    if (entry.data.type !== 'TopK-') {
      throw new WrongTypeError();
    }
    return { entry, topk: entry.data.value as TopK };
  }

  public topkReserve(
    key: string,
    k: number,
    width: number = 8,
    depth: number = 7,
    decay: number = 0.9,
  ): boolean {
    const existing = this.store.get(key);
    if (existing && !this.isExpired(key, existing)) {
      throw new Error('ERR item exists');
    }
    const topk = new TopK(k, width, depth, decay);
    const data: StorageData = { type: 'TopK-', value: topk };
    this.trackMemoryEstimate(key, data);

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(key, data);
      throw err;
    }

    const now = Date.now();
    this.store.set(key, {
      data,
      expiresAt: null,
      createdAt: now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: now,
    });
    this.logAOF([
      'TOPK.RESERVE',
      key,
      k.toString(),
      width.toString(),
      depth.toString(),
      decay.toString(),
    ]);
    this.emitKeyspace('module', 'topk.reserve', key);
    return true;
  }

  public topkAdd(key: string, items: string[]): (string | null)[] {
    const { entry, topk } = this.getTopKEntry(key);
    this.reclaimMemoryEstimate(key, entry.data);
    const evicted = topk.add(items);
    this.trackMemoryEstimate(key, entry.data);
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    if (items.length > 0) {
      this.logAOF(['TOPK.ADD', key, ...items]);
      this.emitKeyspace('module', 'topk.add', key);
    }
    return evicted;
  }

  public topkIncrBy(
    key: string,
    items: Array<{ item: string; increment: number }>,
  ): (string | null)[] {
    const { entry, topk } = this.getTopKEntry(key);
    this.reclaimMemoryEstimate(key, entry.data);
    const evicted = topk.incrBy(items);
    this.trackMemoryEstimate(key, entry.data);
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    if (items.length > 0) {
      const flat: string[] = [];
      for (const { item, increment } of items) {
        flat.push(item, increment.toString());
      }
      this.logAOF(['TOPK.INCRBY', key, ...flat]);
      this.emitKeyspace('module', 'topk.incrby', key);
    }
    return evicted;
  }

  public topkQuery(key: string, items: string[]): boolean[] {
    const { entry, topk } = this.getTopKEntry(key);
    this.recordAccess(entry);
    return topk.query(items);
  }

  public topkCount(key: string, items: string[]): number[] {
    const { entry, topk } = this.getTopKEntry(key);
    this.recordAccess(entry);
    return topk.count(items);
  }

  public topkList(key: string, withCount = false): Array<string | TopKListEntry> {
    const { entry, topk } = this.getTopKEntry(key);
    this.recordAccess(entry);
    return topk.list(withCount);
  }

  public topkInfo(key: string): TopKInfo {
    const { entry, topk } = this.getTopKEntry(key);
    this.recordAccess(entry);
    return topk.info();
  }

  // --- T-Digest Streaming Quantile Estimator Methods ---

  private getTDigestEntry(key: string): { entry: StorageEntry; tdigest: TDigest } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR T-Digest: key does not exist');
    }
    if (entry.data.type !== 'TDigest--') {
      throw new WrongTypeError();
    }
    return { entry, tdigest: entry.data.value as TDigest };
  }

  private withTDigestRead<T>(key: string, fn: (tdigest: TDigest) => T): T {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.reclaimMemoryEstimate(key, entry.data);
    try {
      const result = fn(tdigest);
      this.recordAccess(entry);
      return result;
    } finally {
      this.trackMemoryEstimate(key, entry.data);
    }
  }

  public tdigestCreate(key: string, compression: number = 100): boolean {
    const existing = this.store.get(key);
    if (existing && !this.isExpired(key, existing)) {
      throw new Error('ERR T-Digest: key already exists');
    }
    const tdigest = new TDigest(compression);
    const data: StorageData = { type: 'TDigest--', value: tdigest };
    this.trackMemoryEstimate(key, data);

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(key, data);
      throw err;
    }

    const now = Date.now();
    this.store.set(key, {
      data,
      expiresAt: null,
      createdAt: now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: now,
    });
    this.logAOF(['TDIGEST.CREATE', key, 'COMPRESSION', compression.toString()]);
    this.emitKeyspace('module', 'tdigest.create', key);
    return true;
  }

  public tdigestAdd(key: string, values: number[]): boolean {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.reclaimMemoryEstimate(key, entry.data);
    try {
      tdigest.add(values);
    } finally {
      this.trackMemoryEstimate(key, entry.data);
    }
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    if (values.length > 0) {
      this.logAOF(['TDIGEST.ADD', key, ...values.map((v) => v.toString())]);
      this.emitKeyspace('module', 'tdigest.add', key);
    }
    return true;
  }

  public tdigestQuantile(key: string, quantiles: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.quantile(quantiles));
  }

  public tdigestCdf(key: string, values: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.cdf(values));
  }

  public tdigestMin(key: string): number {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.recordAccess(entry);
    return tdigest.min;
  }

  public tdigestMax(key: string): number {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.recordAccess(entry);
    return tdigest.max;
  }

  public tdigestRank(key: string, values: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.rank(values));
  }

  public tdigestRevRank(key: string, values: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.revRank(values));
  }

  public tdigestByRank(key: string, ranks: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.byRank(ranks));
  }

  public tdigestByRevRank(key: string, ranks: number[]): number[] {
    return this.withTDigestRead(key, (td) => td.byRevRank(ranks));
  }

  public tdigestTrimmedMean(key: string, lowQ: number, highQ: number): number {
    return this.withTDigestRead(key, (td) => td.trimmedMean(lowQ, highQ));
  }

  public tdigestReset(key: string): boolean {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.reclaimMemoryEstimate(key, entry.data);
    tdigest.reset();
    this.trackMemoryEstimate(key, entry.data);
    entry.updatedAt = Date.now();
    this.recordAccess(entry);
    this.logAOF(['TDIGEST.RESET', key]);
    this.emitKeyspace('module', 'tdigest.reset', key);
    return true;
  }

  public tdigestInfo(key: string): TDigestInfo {
    const { entry, tdigest } = this.getTDigestEntry(key);
    this.recordAccess(entry);
    return tdigest.info();
  }

  public tdigestMerge(
    destKey: string,
    srcKeys: string[],
    options: { compression?: number; override?: boolean } = {}
  ): boolean {
    if (srcKeys.length === 0) {
      throw new Error('ERR wrong number of source keys');
    }
    if (
      options.compression !== undefined &&
      (!Number.isFinite(options.compression) || options.compression < 1)
    ) {
      throw new Error('ERR compression must be >= 1');
    }

    const sources: TDigest[] = [];
    let maxSrcCompression = 100;
    for (let i = 0; i < srcKeys.length; i++) {
      const srcEntry = this.store.get(srcKeys[i]!);
      if (!srcEntry || this.isExpired(srcKeys[i]!, srcEntry)) {
        throw new Error('ERR T-Digest: key does not exist');
      }
      if (srcEntry.data.type !== 'TDigest--') {
        throw new WrongTypeError();
      }
      const td = srcEntry.data.value as TDigest;
      sources.push(td);
      if (i === 0 || td.compression > maxSrcCompression) {
        maxSrcCompression = td.compression;
      }
    }

    const destExisting = this.store.get(destKey);
    const destAlive = destExisting !== undefined && !this.isExpired(destKey, destExisting);
    if (destAlive && destExisting!.data.type !== 'TDigest--') {
      throw new WrongTypeError();
    }

    const now = Date.now();

    if (!destAlive || options.override) {
      const targetCompression = options.compression ?? maxSrcCompression;
      const merged = new TDigest(targetCompression);
      merged.merge(sources);
      const newData: StorageData = { type: 'TDigest--', value: merged };

      if (destAlive && destExisting) {
        this.reclaimMemoryEstimate(destKey, destExisting.data);
      }
      this.trackMemoryEstimate(destKey, newData);

      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.reclaimMemoryEstimate(destKey, newData);
        if (destAlive && destExisting) {
          this.trackMemoryEstimate(destKey, destExisting.data);
        }
        throw err;
      }

      this.store.set(destKey, {
        data: newData,
        expiresAt: null,
        createdAt: destAlive && destExisting ? destExisting.createdAt : now,
        updatedAt: now,
        lastAccessTime: now,
        lfuCounter: destAlive && destExisting?.lfuCounter !== undefined ? destExisting.lfuCounter : LFU_INIT_VAL,
        lfuDecayTime: destAlive && destExisting?.lfuDecayTime !== undefined ? destExisting.lfuDecayTime : now,
      });
      if (destAlive && this.expires.has(destKey)) {
        this.expires.delete(destKey);
        this.removeFromExpiringList(destKey);
      }
      this.logTDigestMergeAOF(destKey, srcKeys, options);
      this.emitKeyspace('module', 'tdigest.merge', destKey);
      return true;
    }

    // Merge into existing destination digest without overriding its existing observations/compression
    const destEntry = destExisting!;
    const currentDigest = destEntry.data.value as TDigest;
    const cloned = TDigest.deserialize(currentDigest.serialize());
    cloned.merge(sources);
    const updatedData: StorageData = { type: 'TDigest--', value: cloned };

    this.reclaimMemoryEstimate(destKey, destEntry.data);
    this.trackMemoryEstimate(destKey, updatedData);
    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(destKey, updatedData);
      this.trackMemoryEstimate(destKey, destEntry.data);
      throw err;
    }

    destEntry.data = updatedData;
    destEntry.updatedAt = now;
    this.recordAccess(destEntry);
    this.logTDigestMergeAOF(destKey, srcKeys, options);
    this.emitKeyspace('module', 'tdigest.merge', destKey);
    return true;
  }

  private logTDigestMergeAOF(
    destKey: string,
    srcKeys: string[],
    options: { compression?: number; override?: boolean }
  ): void {
    const aofArgs: string[] = ['TDIGEST.MERGE', destKey, srcKeys.length.toString(), ...srcKeys];
    if (options.compression !== undefined) {
      aofArgs.push('COMPRESSION', options.compression.toString());
    }
    if (options.override) {
      aofArgs.push('OVERRIDE');
    }
    this.logAOF(aofArgs);
  }

  // --- RedisTimeSeries (TSDB-TYPE) Methods ---

  private indexTimeSeriesLabels(key: string, ts: TimeSeries): void {
    this.unindexTimeSeriesLabels(key);
    const labelsCopy = new Map<string, string>(ts.getLabelsMap());
    this.tsKeyLabels.set(key, labelsCopy);

    for (const [label, value] of labelsCopy.entries()) {
      let valueMap = this.tsLabelIndex.get(label);
      if (!valueMap) {
        valueMap = new Map();
        this.tsLabelIndex.set(label, valueMap);
      }
      let keySet = valueMap.get(value);
      if (!keySet) {
        keySet = new Set();
        valueMap.set(value, keySet);
      }
      keySet.add(key);
    }
  }

  private unindexTimeSeriesLabels(key: string): void {
    const existingLabels = this.tsKeyLabels.get(key);
    if (!existingLabels) return;

    for (const [label, value] of existingLabels.entries()) {
      const valueMap = this.tsLabelIndex.get(label);
      if (!valueMap) continue;
      const keySet = valueMap.get(value);
      if (keySet) {
        keySet.delete(key);
        if (keySet.size === 0) {
          valueMap.delete(value);
        }
      }
      if (valueMap.size === 0) {
        this.tsLabelIndex.delete(label);
      }
    }
    this.tsKeyLabels.delete(key);
  }

  private clearTimeSeriesLabelIndex(): void {
    this.tsLabelIndex.clear();
    this.tsKeyLabels.clear();
  }

  private getTimeSeriesEntry(key: string): { entry: StorageEntry; ts: TimeSeries } {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      throw new Error('ERR TSDB: the key does not exist');
    }
    if (entry.data.type !== 'TSDB-TYPE') {
      throw new WrongTypeError();
    }
    return { entry, ts: entry.data.value as TimeSeries };
  }

  private createTimeSeriesInternal(key: string, options: TimeSeriesOptions = {}): { entry: StorageEntry; ts: TimeSeries } {
    const ts = new TimeSeries(options);
    const data: StorageData = { type: 'TSDB-TYPE', value: ts };
    this.trackMemoryEstimate(key, data);

    try {
      this.memoryGovernor.evictIfNeeded();
    } catch (err) {
      this.reclaimMemoryEstimate(key, data);
      throw err;
    }

    const now = Date.now();
    const entry: StorageEntry = {
      data,
      expiresAt: null,
      createdAt: now,
      updatedAt: now,
      lastAccessTime: now,
      lfuCounter: LFU_INIT_VAL,
      lfuDecayTime: now,
    };
    this.store.set(key, entry);
    this.indexTimeSeriesLabels(key, ts);
    return { entry, ts };
  }

  private parseTsCreateAofOptions(args: Buffer[], startIdx: number): TimeSeriesOptions {
    const opts: TimeSeriesOptions = {};
    for (let i = startIdx; i < args.length; i++) {
      const token = args[i].toString('utf8').toUpperCase();
      if (token === 'RETENTION' && i + 1 < args.length) {
        opts.retentionMs = Number(args[++i].toString('utf8'));
      } else if (token === 'DUPLICATE_POLICY' && i + 1 < args.length) {
        opts.duplicatePolicy = parseDuplicatePolicy(args[++i].toString('utf8'));
      } else if (token === 'LABELS') {
        const labels: Record<string, string> = {};
        while (i + 2 < args.length) {
          const k = args[++i].toString('utf8');
          const v = args[++i].toString('utf8');
          labels[k] = v;
        }
        opts.labels = labels;
      }
    }
    return opts;
  }

  private parseTsAddAofOptions(args: Buffer[], startIdx: number): TimeSeriesAddOptions {
    const opts: TimeSeriesAddOptions = {};
    for (let i = startIdx; i < args.length; i++) {
      const token = args[i].toString('utf8').toUpperCase();
      if (token === 'RETENTION' && i + 1 < args.length) {
        opts.retentionMs = Number(args[++i].toString('utf8'));
      } else if (token === 'DUPLICATE_POLICY' && i + 1 < args.length) {
        opts.duplicatePolicy = parseDuplicatePolicy(args[++i].toString('utf8'));
      } else if (token === 'ON_DUPLICATE' && i + 1 < args.length) {
        opts.onDuplicate = parseDuplicatePolicy(args[++i].toString('utf8'));
      } else if (token === 'LABELS') {
        const labels: Record<string, string> = {};
        while (i + 2 < args.length) {
          const k = args[++i].toString('utf8');
          const v = args[++i].toString('utf8');
          labels[k] = v;
        }
        opts.labels = labels;
      }
    }
    return opts;
  }

  private parseTsIncrAofOptions(
    args: Buffer[],
    startIdx: number
  ): { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> } {
    const opts: { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> } = {};
    for (let i = startIdx; i < args.length; i++) {
      const token = args[i].toString('utf8').toUpperCase();
      if (token === 'TIMESTAMP' && i + 1 < args.length) {
        const rawTs = args[++i].toString('utf8');
        opts.timestamp = rawTs === '*' ? '*' : Number(rawTs);
      } else if (token === 'RETENTION' && i + 1 < args.length) {
        opts.retentionMs = Number(args[++i].toString('utf8'));
      } else if (token === 'LABELS') {
        const labels: Record<string, string> = {};
        while (i + 2 < args.length) {
          const k = args[++i].toString('utf8');
          const v = args[++i].toString('utf8');
          labels[k] = v;
        }
        opts.labels = labels;
      }
    }
    return opts;
  }

  public tsCreate(key: string, options: TimeSeriesOptions = {}): boolean {
    const existing = this.store.get(key);
    if (existing && !this.isExpired(key, existing)) {
      throw new Error('ERR TSDB: key already exists');
    }

    const { ts } = this.createTimeSeriesInternal(key, options);
    const aofArgs: string[] = [
      'TS.CREATE',
      key,
      'RETENTION',
      ts.retentionMs.toString(),
      'DUPLICATE_POLICY',
      ts.duplicatePolicy,
    ];
    const labelPairs = ts.getLabelPairs();
    if (labelPairs.length > 0) {
      aofArgs.push('LABELS');
      for (const [k, v] of labelPairs) {
        aofArgs.push(k, v ?? '');
      }
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', 'ts.create', key);
    return true;
  }

  public tsAdd(
    key: string,
    timestamp: number | '*',
    value: number,
    options: TimeSeriesAddOptions = {}
  ): number {
    if (!Number.isFinite(value)) {
      throw new Error('ERR TSDB: value is not a valid finite float');
    }
    if (timestamp !== '*' && (!Number.isSafeInteger(timestamp) || timestamp < 0)) {
      throw new Error('ERR TSDB: invalid timestamp');
    }
    if (options.onDuplicate !== undefined) {
      parseDuplicatePolicy(options.onDuplicate);
    }

    let entry = this.store.get(key);
    let created = false;
    let ts: TimeSeries;

    if (!entry || this.isExpired(key, entry)) {
      const createdRes = this.createTimeSeriesInternal(key, {
        retentionMs: options.retentionMs,
        duplicatePolicy: options.duplicatePolicy,
        labels: options.labels,
      });
      entry = createdRes.entry;
      ts = createdRes.ts;
      created = true;
    } else {
      if (entry.data.type !== 'TSDB-TYPE') {
        throw new WrongTypeError();
      }
      ts = entry.data.value as TimeSeries;
    }

    this.reclaimMemoryEstimate(key, entry.data);
    let resolvedTs: number;
    try {
      resolvedTs = ts.add(timestamp, value, options.onDuplicate);
    } catch (err) {
      this.trackMemoryEstimate(key, entry.data);
      if (created) {
        this.deleteInternal(key, true);
      }
      throw err;
    }
    this.trackMemoryEstimate(key, entry.data);

    entry.updatedAt = Date.now();
    this.recordAccess(entry);

    const aofArgs: string[] = ['TS.ADD', key, resolvedTs.toString(), value.toString()];
    if (created) {
      if (ts.retentionMs > 0) {
        aofArgs.push('RETENTION', ts.retentionMs.toString());
      }
      if (ts.duplicatePolicy !== 'BLOCK') {
        aofArgs.push('DUPLICATE_POLICY', ts.duplicatePolicy);
      }
    }
    if (options.onDuplicate !== undefined) {
      aofArgs.push('ON_DUPLICATE', parseDuplicatePolicy(options.onDuplicate));
    }
    if (created) {
      const labelPairs = ts.getLabelPairs();
      if (labelPairs.length > 0) {
        aofArgs.push('LABELS');
        for (const [k, v] of labelPairs) {
          aofArgs.push(k, v ?? '');
        }
      }
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', 'ts.add', key);
    return resolvedTs;
  }

  public tsMAdd(
    entries: Array<{ key: string; timestamp: number | '*'; value: number }>
  ): Array<{ timestamp: number } | { error: string }> {
    const results: Array<{ timestamp: number } | { error: string }> = [];
    const succeededAof: string[] = [];
    const succeededKeys: string[] = [];

    for (const item of entries) {
      const existing = this.store.get(item.key);
      if (!existing || this.isExpired(item.key, existing)) {
        results.push({ error: 'ERR TSDB: the key does not exist' });
        continue;
      }
      if (existing.data.type !== 'TSDB-TYPE') {
        results.push({ error: new WrongTypeError().message });
        continue;
      }

      const ts = existing.data.value as TimeSeries;
      this.reclaimMemoryEstimate(item.key, existing.data);
      try {
        const resolvedTs = ts.add(item.timestamp, item.value);
        this.trackMemoryEstimate(item.key, existing.data);
        existing.updatedAt = Date.now();
        this.recordAccess(existing);
        results.push({ timestamp: resolvedTs });
        succeededAof.push(item.key, resolvedTs.toString(), item.value.toString());
        succeededKeys.push(item.key);
      } catch (err: any) {
        this.trackMemoryEstimate(item.key, existing.data);
        results.push({ error: err?.message ?? String(err) });
      }
    }

    if (succeededAof.length > 0) {
      this.logAOF(['TS.MADD', ...succeededAof]);
      for (const k of succeededKeys) {
        this.emitKeyspace('module', 'ts.add', k);
      }
    }
    return results;
  }

  public tsIncrBy(
    key: string,
    delta: number,
    options: { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> } = {}
  ): number {
    return this.tsIncrDecrInternal(key, delta, 'TS.INCRBY', options);
  }

  public tsDecrBy(
    key: string,
    delta: number,
    options: { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> } = {}
  ): number {
    return this.tsIncrDecrInternal(key, delta, 'TS.DECRBY', options);
  }

  private tsIncrDecrInternal(
    key: string,
    delta: number,
    cmdName: 'TS.INCRBY' | 'TS.DECRBY',
    options: { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> }
  ): number {
    if (!Number.isFinite(delta)) {
      throw new Error('ERR TSDB: value is not a valid finite float');
    }
    if (
      options.timestamp !== undefined &&
      options.timestamp !== '*' &&
      (!Number.isSafeInteger(options.timestamp) || options.timestamp < 0)
    ) {
      throw new Error('ERR TSDB: invalid timestamp');
    }

    let entry = this.store.get(key);
    let created = false;
    let ts: TimeSeries;

    if (!entry || this.isExpired(key, entry)) {
      const createdRes = this.createTimeSeriesInternal(key, {
        retentionMs: options.retentionMs,
        labels: options.labels,
      });
      entry = createdRes.entry;
      ts = createdRes.ts;
      created = true;
    } else {
      if (entry.data.type !== 'TSDB-TYPE') {
        throw new WrongTypeError();
      }
      ts = entry.data.value as TimeSeries;
    }

    this.reclaimMemoryEstimate(key, entry.data);
    let resolvedTs: number;
    try {
      resolvedTs =
        cmdName === 'TS.INCRBY'
          ? ts.incrBy(delta, options.timestamp)
          : ts.decrBy(delta, options.timestamp);
    } catch (err) {
      this.trackMemoryEstimate(key, entry.data);
      if (created) {
        this.deleteInternal(key, true);
      }
      throw err;
    }
    this.trackMemoryEstimate(key, entry.data);

    entry.updatedAt = Date.now();
    this.recordAccess(entry);

    const aofArgs: string[] = [cmdName, key, delta.toString(), 'TIMESTAMP', resolvedTs.toString()];
    if (created) {
      if (ts.retentionMs > 0) {
        aofArgs.push('RETENTION', ts.retentionMs.toString());
      }
      const labelPairs = ts.getLabelPairs();
      if (labelPairs.length > 0) {
        aofArgs.push('LABELS');
        for (const [k, v] of labelPairs) {
          aofArgs.push(k, v ?? '');
        }
      }
    }
    this.logAOF(aofArgs);
    this.emitKeyspace('module', cmdName === 'TS.INCRBY' ? 'ts.incrby' : 'ts.decrby', key);
    return resolvedTs;
  }

  public tsGet(key: string): TimeSeriesSample | null {
    const { entry, ts } = this.getTimeSeriesEntry(key);
    this.recordAccess(entry);
    return ts.get();
  }

  public tsRange(
    key: string,
    fromTimestamp: number,
    toTimestamp: number,
    options: TimeSeriesRangeOptions = {}
  ): TimeSeriesSample[] {
    const { entry, ts } = this.getTimeSeriesEntry(key);
    this.recordAccess(entry);
    return ts.range(fromTimestamp, toTimestamp, options);
  }

  public tsRevRange(
    key: string,
    fromTimestamp: number,
    toTimestamp: number,
    options: TimeSeriesRangeOptions = {}
  ): TimeSeriesSample[] {
    const { entry, ts } = this.getTimeSeriesEntry(key);
    this.recordAccess(entry);
    return ts.revRange(fromTimestamp, toTimestamp, options);
  }

  public tsInfo(key: string): TimeSeriesInfo {
    const { entry, ts } = this.getTimeSeriesEntry(key);
    this.recordAccess(entry);
    return ts.info();
  }

  private collectPositiveCandidates(filters: LabelFilter[]): Set<string> | null {
    let best: Set<string> | null = null;

    for (const filter of filters) {
      let current: Set<string> | null = null;

      if (filter.type === 'eq') {
        const valueMap = this.tsLabelIndex.get(filter.label);
        current = valueMap?.get(filter.value) ? new Set(valueMap.get(filter.value)!) : new Set();
      } else if (filter.type === 'exists') {
        current = new Set<string>();
        const valueMap = this.tsLabelIndex.get(filter.label);
        if (valueMap) {
          for (const keySet of valueMap.values()) {
            for (const k of keySet) current.add(k);
          }
        }
      } else if (filter.type === 'in') {
        current = new Set<string>();
        const valueMap = this.tsLabelIndex.get(filter.label);
        if (valueMap) {
          for (const v of filter.values) {
            const keySet = valueMap.get(v);
            if (keySet) {
              for (const k of keySet) current.add(k);
            }
          }
        }
      }

      if (current !== null) {
        if (best === null || current.size < best.size) {
          best = current;
        }
        if (best.size === 0) return best;
      }
    }

    return best;
  }

  public tsQueryIndex(filterExprs: string[]): string[] {
    if (filterExprs.length === 0) {
      throw new Error('ERR TSDB: please provide at least one filter');
    }

    const filters = filterExprs.map((expr) => parseLabelFilter(expr));
    const candidateSource = this.collectPositiveCandidates(filters) ?? Array.from(this.tsKeyLabels.keys());
    const matched: string[] = [];

    for (const key of candidateSource) {
      const entry = this.store.get(key);
      if (!entry || this.isExpired(key, entry) || entry.data.type !== 'TSDB-TYPE') {
        continue;
      }
      const ts = entry.data.value as TimeSeries;
      if (ts.matchesFilters(filters)) {
        matched.push(key);
      }
    }

    matched.sort();
    return matched;
  }

  public tsMRange(
    fromTimestamp: number,
    toTimestamp: number,
    filterExprs: string[],
    options: TimeSeriesMRangeOptions = {}
  ): TimeSeriesMRangeEntry[] {
    if (options.withLabels && options.selectedLabels !== undefined) {
      throw new Error('ERR TSDB: WITHLABELS and SELECTED_LABELS are mutually exclusive');
    }

    const keys = this.tsQueryIndex(filterExprs);
    const results: TimeSeriesMRangeEntry[] = [];

    for (const key of keys) {
      const entry = this.store.get(key);
      if (!entry || this.isExpired(key, entry) || entry.data.type !== 'TSDB-TYPE') {
        continue;
      }
      const ts = entry.data.value as TimeSeries;
      const samples = ts.range(fromTimestamp, toTimestamp, {
        count: options.count,
        aggregation: options.aggregation,
      });
      this.recordAccess(entry);

      const labels: Array<[string, string | null]> = options.withLabels
        ? ts.getLabelPairs()
        : options.selectedLabels !== undefined
          ? ts.getLabelPairs(options.selectedLabels)
          : [];

      results.push({ key, labels, samples });
    }

    return results;
  }

  // --- RedisJSON (ReJSON-RL) Methods ---

  private getJsonEntryOrNull(key: string): { entry: StorageEntry; doc: JsonDocument } | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return null;
    }
    if (entry.data.type !== 'ReJSON-RL') {
      throw new WrongTypeError();
    }
    return { entry, doc: entry.data.value as JsonDocument };
  }

  private getJsonEntryOrThrow(key: string): { entry: StorageEntry; doc: JsonDocument } {
    const found = this.getJsonEntryOrNull(key);
    if (!found) {
      throw new Error("ERR could not perform this operation on a key that doesn't exist");
    }
    return found;
  }

  private readJsonDocument<T>(key: string, reader: (doc: JsonDocument) => T): T | null {
    const found = this.getJsonEntryOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return reader(found.doc);
  }

  private mutateJsonDocument<T>(
    key: string,
    mutator: (doc: JsonDocument) => { result: T; mutated: boolean }
  ): T {
    const { entry, doc } = this.getJsonEntryOrThrow(key);
    const prevBytes = doc.byteSize;
    const snapshot = doc.getRoot();

    const { result, mutated } = mutator(doc);
    if (!mutated) {
      this.recordAccess(entry);
      return result;
    }

    // Record access prior to eviction check so the target entry itself is not favored for eviction
    this.recordAccess(entry);
    const nextBytes = doc.byteSize;
    const delta = nextBytes - prevBytes;

    if (delta > 0) {
      this.statsCounters.memoryEstimateBytes += delta;
      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.statsCounters.memoryEstimateBytes = Math.max(
          0,
          this.statsCounters.memoryEstimateBytes - delta
        );
        doc.replaceRoot(snapshot);
        throw err;
      }
    } else if (delta < 0) {
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes + delta
      );
    }

    if (this.store.has(key)) {
      entry.updatedAt = Date.now();
    }
    return result;
  }

  public jsonSet(
    key: string,
    path: string,
    rawJson: string | JsonValue,
    options: JsonSetOptions = {}
  ): boolean {
    if (options.nx && options.xx) {
      throw new Error('ERR syntax error');
    }

    const parsedValue = typeof rawJson === 'string' ? parseJsonValue(rawJson) : rawJson;
    const normalizedPath = normalizeJsonPath(path);

    const existing = this.store.get(key);
    const isAlive = existing !== undefined && !this.isExpired(key, existing);

    if (!isAlive) {
      if (normalizedPath !== '$') {
        throw new Error('ERR new objects must be created at the root');
      }
      if (options.xx) {
        return false;
      }

      const doc = new JsonDocument(parsedValue);
      const data: StorageData = { type: 'ReJSON-RL', value: doc };
      this.trackMemoryEstimate(key, data);

      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.reclaimMemoryEstimate(key, data);
        throw err;
      }

      const now = Date.now();
      this.store.set(key, {
        data,
        expiresAt: null,
        createdAt: now,
        updatedAt: now,
        lastAccessTime: now,
        lfuCounter: LFU_INIT_VAL,
        lfuDecayTime: now,
      });

      this.logAOF(['JSON.SET', key, '$', doc.toJsonString()]);
      this.emitKeyspace('module', 'json.set', key);
      return true;
    }

    const updated = this.mutateJsonDocument(key, (doc) => {
      const ok = doc.set(normalizedPath, parsedValue, options);
      return { result: ok, mutated: ok };
    });

    if (updated) {
      this.logAOF(['JSON.SET', key, normalizedPath, JSON.stringify(parsedValue)]);
      this.emitKeyspace('module', 'json.set', key);
    }
    return updated;
  }

  public jsonGet(
    key: string,
    paths: string[] = [],
    format?: JsonFormatOptions
  ): string | null {
    return this.readJsonDocument(key, (doc) => {
      if (paths.length === 0) {
        return doc.toJsonString(format);
      }
      if (paths.length === 1) {
        return doc.formatGetSingle(paths[0]!, format);
      }
      return doc.formatGetMulti(paths, format);
    });
  }

  public jsonMGet(keys: string[], path: string = '$'): Array<string | null> {
    const normalized = normalizeJsonPath(path);
    return keys.map((key) =>
      this.readJsonDocument(key, (doc) => doc.formatGetSingle(normalized))
    );
  }

  public jsonDel(key: string, path: string = '$'): number {
    const normalized = normalizeJsonPath(path);
    const found = this.getJsonEntryOrNull(key);
    if (!found) {
      return 0;
    }

    if (normalized === '$') {
      this.deleteInternal(key, true);
      this.logAOF(['JSON.DEL', key, '$']);
      this.emitKeyspace('module', 'json.del', key);
      return 1;
    }

    const deleted = this.mutateJsonDocument(key, (doc) => {
      const count = doc.del(normalized);
      return { result: count, mutated: count > 0 };
    });

    if (deleted > 0) {
      this.logAOF(['JSON.DEL', key, normalized]);
      this.emitKeyspace('module', 'json.del', key);
    }
    return deleted;
  }

  public jsonClear(key: string, path: string = '$'): number {
    const normalized = normalizeJsonPath(path);
    const found = this.getJsonEntryOrNull(key);
    if (!found) {
      return 0;
    }

    const cleared = this.mutateJsonDocument(key, (doc) => {
      const count = doc.clear(normalized);
      return { result: count, mutated: count > 0 };
    });

    if (cleared > 0) {
      this.logAOF(['JSON.CLEAR', key, normalized]);
      this.emitKeyspace('module', 'json.clear', key);
    }
    return cleared;
  }

  public jsonType(key: string, path: string = '$'): JsonTypeName[] | null {
    return this.readJsonDocument(key, (doc) => doc.type(path));
  }

  public jsonNumIncrBy(
    key: string,
    path: string,
    increment: number
  ): Array<number | null> {
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.numIncrBy(normalized, increment);
      return { result: res, mutated: res.some((v) => v !== null) };
    });
    if (results.some((v) => v !== null)) {
      this.logAOF(['JSON.NUMINCRBY', key, normalized, increment.toString()]);
      this.emitKeyspace('module', 'json.numincrby', key);
    }
    return results;
  }

  public jsonNumMultBy(
    key: string,
    path: string,
    multiplier: number
  ): Array<number | null> {
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.numMultBy(normalized, multiplier);
      return { result: res, mutated: res.some((v) => v !== null) };
    });
    if (results.some((v) => v !== null)) {
      this.logAOF(['JSON.NUMMULTBY', key, normalized, multiplier.toString()]);
      this.emitKeyspace('module', 'json.nummultby', key);
    }
    return results;
  }

  public jsonToggle(key: string, path: string = '$'): Array<boolean | null> {
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.toggle(normalized);
      return { result: res, mutated: res.some((v) => v !== null) };
    });
    if (results.some((v) => v !== null)) {
      this.logAOF(['JSON.TOGGLE', key, normalized]);
      this.emitKeyspace('module', 'json.toggle', key);
    }
    return results;
  }

  public jsonStrAppend(
    key: string,
    path: string,
    suffix: string
  ): Array<number | null> {
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.strAppend(normalized, suffix);
      return { result: res, mutated: res.some((v) => v !== null) };
    });
    if (results.some((v) => v !== null)) {
      this.logAOF(['JSON.STRAPPEND', key, normalized, JSON.stringify(suffix)]);
      this.emitKeyspace('module', 'json.strappend', key);
    }
    return results;
  }

  public jsonStrLen(key: string, path: string = '$'): Array<number | null> | null {
    return this.readJsonDocument(key, (doc) => doc.strLen(path));
  }

  public jsonArrAppend(
    key: string,
    path: string,
    ...rawValues: Array<string | JsonValue>
  ): Array<number | null> {
    const parsedValues = rawValues.map((v) =>
      typeof v === 'string' ? parseJsonValue(v) : v
    );
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.arrAppend(normalized, ...parsedValues);
      return {
        result: res,
        mutated: parsedValues.length > 0 && res.some((v) => v !== null),
      };
    });
    if (parsedValues.length > 0 && results.some((v) => v !== null)) {
      this.logAOF([
        'JSON.ARRAPPEND',
        key,
        normalized,
        ...parsedValues.map((v) => JSON.stringify(v)),
      ]);
      this.emitKeyspace('module', 'json.arrappend', key);
    }
    return results;
  }

  public jsonArrIndex(
    key: string,
    path: string,
    rawValue: string | JsonValue,
    start: number = 0,
    stop: number = 0
  ): Array<number | null> | null {
    const parsedValue =
      typeof rawValue === 'string' ? parseJsonValue(rawValue) : rawValue;
    return this.readJsonDocument(key, (doc) =>
      doc.arrIndex(path, parsedValue, start, stop)
    );
  }

  public jsonArrInsert(
    key: string,
    path: string,
    index: number,
    ...rawValues: Array<string | JsonValue>
  ): Array<number | null> {
    const parsedValues = rawValues.map((v) =>
      typeof v === 'string' ? parseJsonValue(v) : v
    );
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.arrInsert(normalized, index, ...parsedValues);
      return {
        result: res,
        mutated: parsedValues.length > 0 && res.some((v) => v !== null),
      };
    });
    if (parsedValues.length > 0 && results.some((v) => v !== null)) {
      this.logAOF([
        'JSON.ARRINSERT',
        key,
        normalized,
        index.toString(),
        ...parsedValues.map((v) => JSON.stringify(v)),
      ]);
      this.emitKeyspace('module', 'json.arrinsert', key);
    }
    return results;
  }

  public jsonArrLen(key: string, path: string = '$'): Array<number | null> | null {
    return this.readJsonDocument(key, (doc) => doc.arrLen(path));
  }

  public jsonArrPop(
    key: string,
    path: string = '$',
    index: number = -1
  ): Array<JsonValue | undefined> | null {
    const found = this.getJsonEntryOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }

    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.arrPop(normalized, index);
      return { result: res, mutated: res.some((v) => v !== undefined) };
    });
    if (results.some((v) => v !== undefined)) {
      this.logAOF(['JSON.ARRPOP', key, normalized, index.toString()]);
      this.emitKeyspace('module', 'json.arrpop', key);
    }
    return results;
  }

  public jsonArrTrim(
    key: string,
    path: string,
    start: number,
    stop: number
  ): Array<number | null> {
    const normalized = normalizeJsonPath(path);
    const results = this.mutateJsonDocument(key, (doc) => {
      const res = doc.arrTrim(normalized, start, stop);
      return { result: res, mutated: res.some((v) => v !== null) };
    });
    if (results.some((v) => v !== null)) {
      this.logAOF([
        'JSON.ARRTRIM',
        key,
        normalized,
        start.toString(),
        stop.toString(),
      ]);
      this.emitKeyspace('module', 'json.arrtrim', key);
    }
    return results;
  }

  public jsonObjKeys(key: string, path: string = '$'): Array<string[] | null> | null {
    return this.readJsonDocument(key, (doc) => doc.objKeys(path));
  }

  public jsonObjLen(key: string, path: string = '$'): Array<number | null> | null {
    return this.readJsonDocument(key, (doc) => doc.objLen(path));
  }

  // --- Vector Similarity Sets (vectorset / vecset-rl) Methods ---

  private replayRecoveredVAdd(args: Buffer[]): void {
    const key = args[1]!.toString('utf8');
    let idx = 2;
    const options: VectorAddEntryOptions = {};

    if (idx < args.length && args[idx]!.toString('utf8').toUpperCase() === 'REDUCE') {
      if (idx + 1 >= args.length) return;
      options.reduceDim = Number(args[idx + 1]!.toString('utf8'));
      idx += 2;
    }

    if (idx + 1 >= args.length) return;
    const mode = args[idx++]!.toString('utf8').toUpperCase();
    let vector: VectorInput;

    if (mode === 'FP32') {
      vector = parseVectorFP32Blob(args[idx++]!);
    } else if (mode === 'VALUES') {
      const dim = Number(args[idx++]!.toString('utf8'));
      if (!Number.isInteger(dim) || dim <= 0 || idx + dim >= args.length) return;
      const arr = new Array<number>(dim);
      for (let i = 0; i < dim; i++) {
        arr[i] = Number(args[idx++]!.toString('utf8'));
      }
      vector = arr;
    } else {
      return;
    }

    if (idx >= args.length) return;
    const element = args[idx++]!.toString('utf8');

    while (idx < args.length) {
      const token = args[idx++]!.toString('utf8').toUpperCase();
      if (token === 'CAS') {
        options.cas = true;
      } else if (token === 'NOQUANT' || token === 'Q8' || token === 'BIN') {
        options.quantization = parseVectorQuantization(token);
      } else if (token === 'EF' && idx < args.length) {
        options.ef = Number(args[idx++]!.toString('utf8'));
      } else if (token === 'M' && idx < args.length) {
        options.m = Number(args[idx++]!.toString('utf8'));
      } else if (token === 'SETATTR' && idx < args.length) {
        options.setAttr = args[idx++]!.toString('utf8');
      } else if (token === 'METRIC' && idx < args.length) {
        options.metric = parseVectorMetric(args[idx++]!.toString('utf8'));
      }
    }

    this.vadd(key, vector, element, options);
  }

  private getVectorSetOrNull(key: string): { entry: StorageEntry; vset: VectorSetData } | null {
    const entry = this.store.get(key);
    if (!entry || this.isExpired(key, entry)) {
      return null;
    }
    if (entry.data.type !== 'vectorset') {
      throw new WrongTypeError();
    }
    return { entry, vset: entry.data.value as VectorSetData };
  }

  private logVectorAddAOF(
    key: string,
    vector: VectorInput,
    element: string,
    vset: VectorSetData,
    setAttr?: string
  ): void {
    const aofArgs: string[] = ['VADD', key];
    if (vset.reduceDim > 0) {
      aofArgs.push('REDUCE', vset.reduceDim.toString());
    }
    aofArgs.push('VALUES', vector.length.toString());
    for (let i = 0; i < vector.length; i++) {
      aofArgs.push(vector[i]!.toString());
    }
    aofArgs.push(element, vset.quantization, 'METRIC', vset.metric);
    if (setAttr !== undefined) {
      aofArgs.push('SETATTR', setAttr === '' ? '' : (vset.getAttr(element) ?? ''));
    }
    this.logAOF(aofArgs);
  }

  public vadd(
    key: string,
    vector: VectorInput,
    element: string,
    options: VectorAddEntryOptions = {}
  ): boolean {
    const existing = this.store.get(key);
    const isAlive = existing !== undefined && !this.isExpired(key, existing);

    if (!isAlive) {
      const vset = new VectorSetData({
        metric: options.metric,
        quantization: options.quantization,
        reduceDim: options.reduceDim,
      });
      const added = vset.add(element, vector, options);
      const data: StorageData = { type: 'vectorset', value: vset };
      this.trackMemoryEstimate(key, data);

      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.reclaimMemoryEstimate(key, data);
        throw err;
      }

      const now = Date.now();
      this.store.set(key, {
        data,
        expiresAt: null,
        createdAt: now,
        updatedAt: now,
        lastAccessTime: now,
        lfuCounter: LFU_INIT_VAL,
        lfuDecayTime: now,
      });

      this.logVectorAddAOF(key, vector, element, vset, options.setAttr);
      this.emitKeyspace('module', 'vadd', key);
      return added;
    }

    if (existing.data.type !== 'vectorset') {
      throw new WrongTypeError();
    }

    const vset = existing.data.value as VectorSetData;
    const prevBytes = vset.byteSize;
    const prevSnapshot = vset.snapshotEntry(element);

    const added = vset.add(element, vector, options);
    const delta = vset.byteSize - prevBytes;

    // Record access prior to eviction check so the target entry itself is not favored for eviction
    this.recordAccess(existing);

    if (delta > 0) {
      this.statsCounters.memoryEstimateBytes += delta;
      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.statsCounters.memoryEstimateBytes = Math.max(
          0,
          this.statsCounters.memoryEstimateBytes - delta
        );
        vset.restoreEntry(element, prevSnapshot);
        throw err;
      }
    } else if (delta < 0) {
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes + delta
      );
    }

    if (this.store.has(key)) {
      existing.updatedAt = Date.now();
    }
    this.logVectorAddAOF(key, vector, element, vset, options.setAttr);
    this.emitKeyspace('module', 'vadd', key);
    return added;
  }

  public vsim(
    key: string,
    query: VectorInput | string,
    options: VectorSimOptions = {}
  ): VectorSimMatch[] {
    if (options.count !== undefined && (!Number.isInteger(options.count) || options.count < 1)) {
      throw new Error('ERR COUNT must be a positive integer');
    }
    if (
      options.epsilon !== undefined &&
      (!Number.isFinite(options.epsilon) || options.epsilon < 0)
    ) {
      throw new Error('ERR EPSILON must be a non-negative finite number');
    }
    if (options.ef !== undefined && (!Number.isInteger(options.ef) || options.ef < 1)) {
      throw new Error('ERR EF must be a positive integer');
    }
    if (
      options.filterEf !== undefined &&
      (!Number.isInteger(options.filterEf) || options.filterEf < 0)
    ) {
      throw new Error('ERR FILTER-EF must be a non-negative integer');
    }
    if (options.filter !== undefined) {
      compileVectorFilter(options.filter);
    }

    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return [];
    }

    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.sim(query, options);
  }

  public vcard(key: string): number {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.emitKeyspace('missed', 'missed', key);
      return 0;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.card();
  }

  public vrem(key: string, element: string): boolean {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      return false;
    }

    const { entry, vset } = found;
    const prevBytes = vset.byteSize;
    const removed = vset.rem(element);
    if (!removed) {
      this.recordAccess(entry);
      return false;
    }

    const delta = prevBytes - vset.byteSize;
    this.statsCounters.memoryEstimateBytes = Math.max(
      0,
      this.statsCounters.memoryEstimateBytes - delta
    );
    this.logAOF(['VREM', key, element]);
    this.emitKeyspace('module', 'vrem', key);

    if (vset.card() === 0) {
      this.deleteInternal(key, true);
      this.emitKeyspace('generic', 'del', key);
    } else {
      entry.updatedAt = Date.now();
      this.recordAccess(entry);
    }
    return true;
  }

  public vdim(key: string): number {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      throw new Error('ERR key does not exist');
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.dim();
  }

  public vemb(key: string, element: string): number[] | null {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.emb(element);
  }

  public vembRaw(key: string, element: string): VectorEmbRaw | null {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.embRaw(element);
  }

  public vgetattr(key: string, element: string): string | null {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.getAttr(element);
  }

  public vsetattr(key: string, element: string, rawJson: string): boolean {
    // Validate JSON syntax before checking key or mutating state
    parseVectorAttributes(rawJson);

    const found = this.getVectorSetOrNull(key);
    if (!found) {
      return false;
    }

    const { entry, vset } = found;
    const prevAttr = vset.getAttr(element);
    const prevBytes = vset.byteSize;
    const updated = vset.setAttr(element, rawJson);
    if (!updated) {
      this.recordAccess(entry);
      return false;
    }

    const delta = vset.byteSize - prevBytes;
    this.recordAccess(entry);

    if (delta > 0) {
      this.statsCounters.memoryEstimateBytes += delta;
      try {
        this.memoryGovernor.evictIfNeeded();
      } catch (err) {
        this.statsCounters.memoryEstimateBytes = Math.max(
          0,
          this.statsCounters.memoryEstimateBytes - delta
        );
        vset.setAttr(element, prevAttr ?? '');
        throw err;
      }
    } else if (delta < 0) {
      this.statsCounters.memoryEstimateBytes = Math.max(
        0,
        this.statsCounters.memoryEstimateBytes + delta
      );
    }

    if (this.store.has(key)) {
      entry.updatedAt = Date.now();
    }
    this.logAOF(['VSETATTR', key, element, rawJson]);
    this.emitKeyspace('module', 'vsetattr', key);
    return true;
  }

  public vinfo(key: string): VectorSetInfo | null {
    const found = this.getVectorSetOrNull(key);
    if (!found) {
      this.statsCounters.misses++;
      this.emitKeyspace('missed', 'missed', key);
      return null;
    }
    this.statsCounters.hits++;
    this.recordAccess(found.entry);
    return found.vset.info();
  }
}
