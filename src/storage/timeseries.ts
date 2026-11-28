import { Buffer } from 'node:buffer';

/**
 * RedisTimeSeries (TSDB-TYPE) In-Memory Time-Series Data Structure.
 *
 * Features:
 * - Strictly sorted (timestamp, float64) sample series with O(log N) binary search
 * - Configurable sliding retention window relative to the latest sample timestamp
 * - Full RedisTimeSeries duplicate policies: BLOCK, FIRST, LAST, MIN, MAX, SUM
 * - Label metadata and expressive filter evaluation (=, !=, existence, IN / NOT IN)
 * - Streaming O(K) time-bucket aggregations: avg, sum, min, max, count, first, last, range
 * - Compact Delta-of-Delta + ZigZag LEB128 varint binary serialization with pre-allocation bounds checking
 */

const TS_BINARY_VERSION = 1;
const TS_HEADER_BYTES = 18;
const TS_MAX_SAFE_BIGINT = BigInt(Number.MAX_SAFE_INTEGER);

export type DuplicatePolicy = 'BLOCK' | 'FIRST' | 'LAST' | 'MIN' | 'MAX' | 'SUM';

export type AggregationType =
  | 'avg'
  | 'sum'
  | 'min'
  | 'max'
  | 'count'
  | 'first'
  | 'last'
  | 'range';

export interface TimeSeriesSample {
  timestamp: number;
  value: number;
}

export interface TimeSeriesOptions {
  retentionMs?: number;
  duplicatePolicy?: DuplicatePolicy;
  labels?: Record<string, string>;
}

export interface TimeSeriesAddOptions extends TimeSeriesOptions {
  onDuplicate?: DuplicatePolicy;
}

export interface TimeSeriesAggregation {
  type: AggregationType;
  bucketDuration: number;
  align?: number | '-' | '+';
}

export interface TimeSeriesRangeOptions {
  count?: number;
  aggregation?: TimeSeriesAggregation;
}

export interface TimeSeriesMRangeOptions extends TimeSeriesRangeOptions {
  withLabels?: boolean;
  selectedLabels?: string[];
}

export interface TimeSeriesMRangeEntry {
  key: string;
  labels: Array<[string, string | null]>;
  samples: TimeSeriesSample[];
}

export interface TimeSeriesInfo {
  totalSamples: number;
  memoryUsage: number;
  firstTimestamp: number;
  lastTimestamp: number;
  retentionTime: number;
  duplicatePolicy: DuplicatePolicy;
  labels: Record<string, string>;
}

export type LabelFilter =
  | { type: 'eq'; label: string; value: string }
  | { type: 'neq'; label: string; value: string }
  | { type: 'exists'; label: string }
  | { type: 'not_exists'; label: string }
  | { type: 'in'; label: string; values: Set<string> }
  | { type: 'not_in'; label: string; values: Set<string> };

const POLICY_TO_CODE: Record<DuplicatePolicy, number> = {
  BLOCK: 0,
  FIRST: 1,
  LAST: 2,
  MIN: 3,
  MAX: 4,
  SUM: 5,
};

const CODE_TO_POLICY: DuplicatePolicy[] = ['BLOCK', 'FIRST', 'LAST', 'MIN', 'MAX', 'SUM'];

const VALID_AGGREGATIONS = new Set<AggregationType>([
  'avg',
  'sum',
  'min',
  'max',
  'count',
  'first',
  'last',
  'range',
]);

export function parseDuplicatePolicy(raw: string): DuplicatePolicy {
  const upper = raw.toUpperCase();
  if (upper in POLICY_TO_CODE) {
    return upper as DuplicatePolicy;
  }
  throw new Error(`ERR TSDB: invalid duplicate policy '${raw}'`);
}

export function parseAggregationType(raw: string): AggregationType {
  const lower = raw.toLowerCase() as AggregationType;
  if (VALID_AGGREGATIONS.has(lower)) {
    return lower;
  }
  throw new Error(`ERR TSDB: unknown aggregation type '${raw}'`);
}

/**
 * Parses a RedisTimeSeries label filter expression:
 * - `label=value`       (exact match)
 * - `label!=value`      (not equal or label absent)
 * - `label=`            (label does not exist)
 * - `label!=`           (label exists)
 * - `label=(v1,v2,...)` (value in set)
 * - `label!=(v1,v2,...)`(value not in set or label absent)
 */
export function parseLabelFilter(expr: string): LabelFilter {
  const neqIdx = expr.indexOf('!=');
  const eqIdx = expr.indexOf('=');

  if (neqIdx !== -1 && (eqIdx === -1 || neqIdx < eqIdx)) {
    const label = expr.slice(0, neqIdx);
    const rhs = expr.slice(neqIdx + 2);
    if (label.length === 0) {
      throw new Error(`ERR TSDB: failed parsing filter '${expr}'`);
    }
    if (rhs.length === 0) {
      return { type: 'exists', label };
    }
    if (rhs.startsWith('(') && rhs.endsWith(')')) {
      const inner = rhs.slice(1, -1);
      const values = new Set(inner.length === 0 ? [] : inner.split(','));
      return { type: 'not_in', label, values };
    }
    return { type: 'neq', label, value: rhs };
  }

  if (eqIdx !== -1) {
    const label = expr.slice(0, eqIdx);
    const rhs = expr.slice(eqIdx + 1);
    if (label.length === 0) {
      throw new Error(`ERR TSDB: failed parsing filter '${expr}'`);
    }
    if (rhs.length === 0) {
      return { type: 'not_exists', label };
    }
    if (rhs.startsWith('(') && rhs.endsWith(')')) {
      const inner = rhs.slice(1, -1);
      const values = new Set(inner.length === 0 ? [] : inner.split(','));
      return { type: 'in', label, values };
    }
    return { type: 'eq', label, value: rhs };
  }

  throw new Error(`ERR TSDB: failed parsing filter '${expr}'`);
}

export function matchesLabelFilter(labels: ReadonlyMap<string, string>, filter: LabelFilter): boolean {
  const val = labels.get(filter.label);
  switch (filter.type) {
    case 'eq':
      return val === filter.value;
    case 'neq':
      return val !== filter.value;
    case 'exists':
      return val !== undefined;
    case 'not_exists':
      return val === undefined;
    case 'in':
      return val !== undefined && filter.values.has(val);
    case 'not_in':
      return val === undefined || !filter.values.has(val);
  }
}

export function matchesAllFilters(labels: ReadonlyMap<string, string>, filters: LabelFilter[]): boolean {
  for (const filter of filters) {
    if (!matchesLabelFilter(labels, filter)) return false;
  }
  return true;
}

function encodeZigZag(n: bigint): bigint {
  return n >= 0n ? n * 2n : (-n) * 2n - 1n;
}

function decodeZigZag(z: bigint): bigint {
  return (z & 1n) === 0n ? z >> 1n : -((z >> 1n) + 1n);
}

function encodeVarUint64(value: bigint, out: number[]): void {
  let v = value;
  while (v >= 0x80n) {
    out.push(Number((v & 0x7fn) | 0x80n));
    v >>= 7n;
  }
  out.push(Number(v));
}

function decodeVarUint64(buf: Buffer, offsetRef: { offset: number }): bigint {
  let result = 0n;
  let shift = 0n;
  while (true) {
    if (offsetRef.offset >= buf.length) {
      throw new Error('Invalid TimeSeries binary payload: unexpected EOF decoding varint');
    }
    if (shift > 63n) {
      throw new Error('Invalid TimeSeries binary payload: varint overflow');
    }
    const byte = buf[offsetRef.offset++]!;
    result |= BigInt(byte & 0x7f) << shift;
    if ((byte & 0x80) === 0) {
      return result;
    }
    shift += 7n;
  }
}

export class TimeSeries {
  public readonly retentionMs: number;
  public readonly duplicatePolicy: DuplicatePolicy;

  private readonly labels: Map<string, string> = new Map();
  private timestamps: number[] = [];
  private values: number[] = [];

  constructor(options: TimeSeriesOptions = {}) {
    const retention = options.retentionMs ?? 0;
    if (!Number.isSafeInteger(retention) || retention < 0) {
      throw new Error('ERR TSDB: invalid retention time');
    }
    this.retentionMs = retention;

    const policy = options.duplicatePolicy ?? 'BLOCK';
    this.duplicatePolicy = parseDuplicatePolicy(policy);

    if (options.labels) {
      for (const [k, v] of Object.entries(options.labels)) {
        this.labels.set(k, v);
      }
    }
  }

  public get length(): number {
    return this.timestamps.length;
  }

  public get firstTimestamp(): number {
    return this.timestamps.length > 0 ? this.timestamps[0]! : 0;
  }

  public get lastTimestamp(): number {
    return this.timestamps.length > 0 ? this.timestamps[this.timestamps.length - 1]! : 0;
  }

  public get byteSize(): number {
    let labelBytes = 0;
    for (const [k, v] of this.labels.entries()) {
      labelBytes += Buffer.byteLength(k) + Buffer.byteLength(v) + 32;
    }
    return 128 + this.timestamps.length * 16 + labelBytes;
  }

  public getLabelsMap(): ReadonlyMap<string, string> {
    return this.labels;
  }

  public getLabelsRecord(): Record<string, string> {
    const out: Record<string, string> = {};
    const keys = Array.from(this.labels.keys()).sort();
    for (const k of keys) {
      out[k] = this.labels.get(k)!;
    }
    return out;
  }

  public getLabelPairs(selectedLabels?: string[]): Array<[string, string | null]> {
    if (selectedLabels !== undefined) {
      return selectedLabels.map((k) => [k, this.labels.has(k) ? this.labels.get(k)! : null]);
    }
    const keys = Array.from(this.labels.keys()).sort();
    return keys.map((k) => [k, this.labels.get(k)!]);
  }

  public matchesFilters(filters: LabelFilter[]): boolean {
    return matchesAllFilters(this.labels, filters);
  }

  /**
   * Binary search: smallest index `i` such that `timestamps[i] >= target`.
   */
  private lowerBound(target: number): number {
    let lo = 0;
    let hi = this.timestamps.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.timestamps[mid]! < target) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  /**
   * Binary search: smallest index `i` such that `timestamps[i] > target`.
   */
  private upperBound(target: number): number {
    let lo = 0;
    let hi = this.timestamps.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.timestamps[mid]! <= target) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  private pruneRetention(): void {
    if (this.retentionMs <= 0 || this.timestamps.length === 0) return;
    const cutoff = this.timestamps[this.timestamps.length - 1]! - this.retentionMs;
    if (this.timestamps[0]! >= cutoff) return;

    const firstValidIdx = this.lowerBound(cutoff);
    if (firstValidIdx > 0) {
      this.timestamps.splice(0, firstValidIdx);
      this.values.splice(0, firstValidIdx);
    }
  }

  /**
   * Inserts a sample (timestamp, value), applying retention bounds and duplicate policy.
   * Returns the resolved integer timestamp.
   */
  public add(timestamp: number | '*', value: number, onDuplicate?: DuplicatePolicy): number {
    if (!Number.isFinite(value)) {
      throw new Error('ERR TSDB: value is not a valid finite float');
    }

    const ts = timestamp === '*' ? Date.now() : timestamp;
    if (!Number.isSafeInteger(ts) || ts < 0) {
      throw new Error('ERR TSDB: invalid timestamp');
    }

    const policy = onDuplicate !== undefined ? parseDuplicatePolicy(onDuplicate) : this.duplicatePolicy;
    const len = this.timestamps.length;

    if (len > 0 && this.retentionMs > 0) {
      const latest = this.timestamps[len - 1]!;
      if (ts < latest - this.retentionMs) {
        throw new Error('ERR TSDB: Timestamp is older than retention');
      }
    }

    // Fast path: strictly increasing append
    if (len === 0 || ts > this.timestamps[len - 1]!) {
      this.timestamps.push(ts);
      this.values.push(value);
      this.pruneRetention();
      return ts;
    }

    const idx = this.lowerBound(ts);
    if (idx < len && this.timestamps[idx] === ts) {
      const existingVal = this.values[idx]!;
      switch (policy) {
        case 'BLOCK':
          throw new Error(
            'ERR TSDB: Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode'
          );
        case 'FIRST':
          return ts;
        case 'LAST':
          this.values[idx] = value;
          return ts;
        case 'MIN':
          if (value < existingVal) this.values[idx] = value;
          return ts;
        case 'MAX':
          if (value > existingVal) this.values[idx] = value;
          return ts;
        case 'SUM':
          this.values[idx] = existingVal + value;
          return ts;
      }
    }

    // Out-of-order insertion within retention window
    this.timestamps.splice(idx, 0, ts);
    this.values.splice(idx, 0, value);
    return ts;
  }

  /**
   * Increments the latest sample value by `delta` at `timestamp` (or current time >= lastTimestamp).
   * Updates in-place when `timestamp === lastTimestamp` regardless of BLOCK policy.
   */
  public incrBy(delta: number, timestamp?: number | '*'): number {
    if (!Number.isFinite(delta)) {
      throw new Error('ERR TSDB: value is not a valid finite float');
    }

    const len = this.timestamps.length;
    const latestTs = len > 0 ? this.timestamps[len - 1]! : 0;

    let ts: number;
    if (timestamp === undefined || timestamp === '*') {
      const now = Date.now();
      ts = len > 0 && now < latestTs ? latestTs : now;
    } else {
      if (!Number.isSafeInteger(timestamp) || timestamp < 0) {
        throw new Error('ERR TSDB: invalid timestamp');
      }
      if (len > 0 && timestamp < latestTs) {
        throw new Error('ERR TSDB: Timestamp must be equal to or higher than the maximum existing timestamp');
      }
      ts = timestamp;
    }

    const prevValue = len > 0 ? this.values[len - 1]! : 0;
    const nextValue = prevValue + delta;

    if (len > 0 && ts === latestTs) {
      this.values[len - 1] = nextValue;
    } else {
      this.timestamps.push(ts);
      this.values.push(nextValue);
      this.pruneRetention();
    }

    return ts;
  }

  /**
   * Decrements the latest sample value by `delta` at `timestamp`.
   */
  public decrBy(delta: number, timestamp?: number | '*'): number {
    if (!Number.isFinite(delta)) {
      throw new Error('ERR TSDB: value is not a valid finite float');
    }
    return this.incrBy(-delta, timestamp);
  }

  /**
   * Returns the latest sample, or null if the time-series is empty.
   */
  public get(): TimeSeriesSample | null {
    const len = this.timestamps.length;
    if (len === 0) return null;
    return {
      timestamp: this.timestamps[len - 1]!,
      value: this.values[len - 1]!,
    };
  }

  /**
   * Queries samples in [fromTimestamp, toTimestamp] in ascending timestamp order,
   * with optional COUNT limit and time-bucket AGGREGATION.
   */
  public range(
    fromTimestamp: number,
    toTimestamp: number,
    options: TimeSeriesRangeOptions = {}
  ): TimeSeriesSample[] {
    if (options.count !== undefined && (!Number.isInteger(options.count) || options.count < 0)) {
      throw new Error('ERR TSDB: COUNT must be a non-negative integer');
    }

    if (this.timestamps.length === 0 || fromTimestamp > toTimestamp) {
      return [];
    }

    const startIdx = this.lowerBound(fromTimestamp);
    const endIdx = this.upperBound(toTimestamp);
    if (startIdx >= endIdx) {
      return [];
    }

    if (options.aggregation) {
      const aggregated = this.computeAggregatedBuckets(
        startIdx,
        endIdx,
        fromTimestamp,
        toTimestamp,
        options.aggregation
      );
      if (options.count !== undefined) {
        return aggregated.slice(0, options.count);
      }
      return aggregated;
    }

    const limit =
      options.count !== undefined ? Math.min(endIdx - startIdx, options.count) : endIdx - startIdx;
    const result: TimeSeriesSample[] = new Array(limit);
    for (let i = 0; i < limit; i++) {
      result[i] = {
        timestamp: this.timestamps[startIdx + i]!,
        value: this.values[startIdx + i]!,
      };
    }
    return result;
  }

  /**
   * Queries samples in [fromTimestamp, toTimestamp] in descending timestamp order,
   * with optional COUNT limit and time-bucket AGGREGATION.
   */
  public revRange(
    fromTimestamp: number,
    toTimestamp: number,
    options: TimeSeriesRangeOptions = {}
  ): TimeSeriesSample[] {
    if (options.count !== undefined && (!Number.isInteger(options.count) || options.count < 0)) {
      throw new Error('ERR TSDB: COUNT must be a non-negative integer');
    }

    if (this.timestamps.length === 0 || fromTimestamp > toTimestamp) {
      return [];
    }

    const startIdx = this.lowerBound(fromTimestamp);
    const endIdx = this.upperBound(toTimestamp);
    if (startIdx >= endIdx) {
      return [];
    }

    if (options.aggregation) {
      const aggregated = this.computeAggregatedBuckets(
        startIdx,
        endIdx,
        fromTimestamp,
        toTimestamp,
        options.aggregation
      );
      aggregated.reverse();
      if (options.count !== undefined) {
        return aggregated.slice(0, options.count);
      }
      return aggregated;
    }

    const available = endIdx - startIdx;
    const limit = options.count !== undefined ? Math.min(available, options.count) : available;
    const result: TimeSeriesSample[] = new Array(limit);
    for (let i = 0; i < limit; i++) {
      const srcIdx = endIdx - 1 - i;
      result[i] = {
        timestamp: this.timestamps[srcIdx]!,
        value: this.values[srcIdx]!,
      };
    }
    return result;
  }

  private computeAggregatedBuckets(
    startIdx: number,
    endIdx: number,
    fromTimestamp: number,
    toTimestamp: number,
    aggregation: TimeSeriesAggregation
  ): TimeSeriesSample[] {
    const aggType = parseAggregationType(aggregation.type);
    const bucketDuration = aggregation.bucketDuration;
    if (!Number.isSafeInteger(bucketDuration) || bucketDuration <= 0) {
      throw new Error('ERR TSDB: bucketDuration must be a positive integer');
    }

    let alignOrigin = 0;
    if (aggregation.align === '-') {
      alignOrigin = fromTimestamp > 0 ? fromTimestamp : this.timestamps[startIdx]!;
    } else if (aggregation.align === '+') {
      alignOrigin =
        toTimestamp < Number.MAX_SAFE_INTEGER ? toTimestamp : this.timestamps[endIdx - 1]!;
    } else if (typeof aggregation.align === 'number') {
      if (!Number.isSafeInteger(aggregation.align) || aggregation.align < 0) {
        throw new Error('ERR TSDB: invalid ALIGN timestamp');
      }
      alignOrigin = aggregation.align;
    }

    const buckets: TimeSeriesSample[] = [];
    let currentBucketTs: number | null = null;
    let sum = 0;
    let count = 0;
    let min = Infinity;
    let max = -Infinity;
    let first = 0;
    let last = 0;

    const flushBucket = () => {
      if (currentBucketTs === null || count === 0) return;
      let val: number;
      switch (aggType) {
        case 'avg':
          val = sum / count;
          break;
        case 'sum':
          val = sum;
          break;
        case 'min':
          val = min;
          break;
        case 'max':
          val = max;
          break;
        case 'count':
          val = count;
          break;
        case 'first':
          val = first;
          break;
        case 'last':
          val = last;
          break;
        case 'range':
          val = max - min;
          break;
      }
      buckets.push({ timestamp: currentBucketTs, value: val });
    };

    for (let i = startIdx; i < endIdx; i++) {
      const ts = this.timestamps[i]!;
      const v = this.values[i]!;
      const bucketTs =
        alignOrigin + Math.floor((ts - alignOrigin) / bucketDuration) * bucketDuration;

      if (currentBucketTs !== bucketTs) {
        flushBucket();
        currentBucketTs = bucketTs;
        sum = v;
        count = 1;
        min = v;
        max = v;
        first = v;
        last = v;
      } else {
        sum += v;
        count++;
        if (v < min) min = v;
        if (v > max) max = v;
        last = v;
      }
    }
    flushBucket();

    return buckets;
  }

  public info(): TimeSeriesInfo {
    return {
      totalSamples: this.timestamps.length,
      memoryUsage: this.byteSize,
      firstTimestamp: this.firstTimestamp,
      lastTimestamp: this.lastTimestamp,
      retentionTime: this.retentionMs,
      duplicatePolicy: this.duplicatePolicy,
      labels: this.getLabelsRecord(),
    };
  }

  /**
   * Serializes TimeSeries configuration, labels, and samples into a portable
   * little-endian binary Buffer using Delta-of-Delta + ZigZag LEB128 varint
   * compression for timestamps and lossless IEEE 754 float64 for values.
   */
  public serialize(): Buffer {
    const chunks: Buffer[] = [];
    const header = Buffer.allocUnsafe(TS_HEADER_BYTES);
    header[0] = TS_BINARY_VERSION;
    header[1] = POLICY_TO_CODE[this.duplicatePolicy];
    header.writeBigUInt64LE(BigInt(this.retentionMs), 2);
    header.writeUInt32LE(this.labels.size, 10);
    header.writeUInt32LE(this.timestamps.length, 14);
    chunks.push(header);

    const sortedLabelKeys = Array.from(this.labels.keys()).sort();
    for (const key of sortedLabelKeys) {
      const val = this.labels.get(key)!;
      const keyBuf = Buffer.from(key, 'utf8');
      const valBuf = Buffer.from(val, 'utf8');
      const pairBuf = Buffer.allocUnsafe(8 + keyBuf.length + valBuf.length);
      pairBuf.writeUInt32LE(keyBuf.length, 0);
      keyBuf.copy(pairBuf, 4);
      pairBuf.writeUInt32LE(valBuf.length, 4 + keyBuf.length);
      valBuf.copy(pairBuf, 8 + keyBuf.length);
      chunks.push(pairBuf);
    }

    const sampleCount = this.timestamps.length;
    if (sampleCount > 0) {
      // First sample: raw uint64LE timestamp + float64LE value
      const firstSample = Buffer.allocUnsafe(16);
      let prevTs = BigInt(this.timestamps[0]!);
      firstSample.writeBigUInt64LE(prevTs, 0);
      firstSample.writeDoubleLE(this.values[0]!, 8);
      chunks.push(firstSample);

      if (sampleCount > 1) {
        // Subsequent samples: Delta (i=1) / ZigZag Delta-of-Delta (i>=2) varints + float64LE value
        const tsVarintBytes: number[] = [];
        let prevDelta = 0n;
        const valBuf = Buffer.allocUnsafe((sampleCount - 1) * 8);

        for (let i = 1; i < sampleCount; i++) {
          const curTs = BigInt(this.timestamps[i]!);
          const delta = curTs - prevTs;
          if (i === 1) {
            encodeVarUint64(delta, tsVarintBytes);
          } else {
            const dod = delta - prevDelta;
            encodeVarUint64(encodeZigZag(dod), tsVarintBytes);
          }
          prevDelta = delta;
          prevTs = curTs;
          valBuf.writeDoubleLE(this.values[i]!, (i - 1) * 8);
        }

        chunks.push(Buffer.from(tsVarintBytes));
        chunks.push(valBuf);
      }
    }

    return Buffer.concat(chunks);
  }

  public toBinary(): Buffer {
    return this.serialize();
  }

  /**
   * Reconstructs a TimeSeries bit-for-bit from a binary Delta-of-Delta snapshot,
   * validating all header invariants and payload length bounds prior to allocation.
   */
  public static deserialize(buf: Buffer): TimeSeries {
    if (!Buffer.isBuffer(buf) || buf.length < TS_HEADER_BYTES) {
      throw new Error('Invalid TimeSeries binary payload: buffer too short');
    }

    const version = buf[0];
    if (version !== TS_BINARY_VERSION) {
      throw new Error(`Unsupported TimeSeries binary version: ${version}`);
    }

    const policyCode = buf[1]!;
    if (policyCode >= CODE_TO_POLICY.length) {
      throw new Error(`Invalid TimeSeries binary payload: unknown duplicate policy code ${policyCode}`);
    }
    const duplicatePolicy = CODE_TO_POLICY[policyCode]!;

    const retentionBig = buf.readBigUInt64LE(2);
    if (retentionBig > TS_MAX_SAFE_BIGINT) {
      throw new Error('Invalid TimeSeries binary payload: retention out of safe integer range');
    }
    const retentionMs = Number(retentionBig);

    const labelCount = buf.readUInt32LE(10);
    const sampleCount = buf.readUInt32LE(14);

    // Pre-allocation bounds check: each label needs >= 8 bytes;
    // samples need >= 16 bytes (first) + (sampleCount - 1) * 9 bytes (min 1B varint + 8B float64).
    const minLabelBytes = BigInt(labelCount) * 8n;
    const minSampleBytes = sampleCount === 0 ? 0n : 16n + BigInt(sampleCount - 1) * 9n;
    if (BigInt(buf.length - TS_HEADER_BYTES) < minLabelBytes + minSampleBytes) {
      throw new Error('Invalid TimeSeries binary payload: truncated labels or samples');
    }

    const offsetRef = { offset: TS_HEADER_BYTES };
    const labels: Record<string, string> = {};

    for (let i = 0; i < labelCount; i++) {
      if (offsetRef.offset + 4 > buf.length) {
        throw new Error('Invalid TimeSeries binary payload: unexpected EOF reading label key length');
      }
      const keyLen = buf.readUInt32LE(offsetRef.offset);
      offsetRef.offset += 4;
      if (offsetRef.offset + keyLen + 4 > buf.length) {
        throw new Error('Invalid TimeSeries binary payload: unexpected EOF reading label key');
      }
      const key = buf.toString('utf8', offsetRef.offset, offsetRef.offset + keyLen);
      offsetRef.offset += keyLen;

      const valLen = buf.readUInt32LE(offsetRef.offset);
      offsetRef.offset += 4;
      if (offsetRef.offset + valLen > buf.length) {
        throw new Error('Invalid TimeSeries binary payload: unexpected EOF reading label value');
      }
      const val = buf.toString('utf8', offsetRef.offset, offsetRef.offset + valLen);
      offsetRef.offset += valLen;

      if (Object.prototype.hasOwnProperty.call(labels, key)) {
        throw new Error('Invalid TimeSeries binary payload: duplicate label key');
      }
      labels[key] = val;
    }

    const ts = new TimeSeries({ retentionMs, duplicatePolicy, labels });

    if (sampleCount > 0) {
      if (offsetRef.offset + 16 > buf.length) {
        throw new Error('Invalid TimeSeries binary payload: unexpected EOF reading first sample');
      }
      let prevTs = buf.readBigUInt64LE(offsetRef.offset);
      offsetRef.offset += 8;
      const firstVal = buf.readDoubleLE(offsetRef.offset);
      offsetRef.offset += 8;

      if (prevTs > TS_MAX_SAFE_BIGINT || !Number.isFinite(firstVal)) {
        throw new Error('Invalid TimeSeries binary payload: invalid first sample');
      }

      const timestamps: number[] = new Array(sampleCount);
      const values: number[] = new Array(sampleCount);
      timestamps[0] = Number(prevTs);
      values[0] = firstVal;

      if (sampleCount > 1) {
        const valueBytes = (sampleCount - 1) * 8;
        const tsEndBound = buf.length - valueBytes;
        if (offsetRef.offset > tsEndBound) {
          throw new Error('Invalid TimeSeries binary payload: truncated sample deltas or values');
        }

        let prevDelta = 0n;
        for (let i = 1; i < sampleCount; i++) {
          const encoded = decodeVarUint64(buf, offsetRef);
          const delta = i === 1 ? encoded : prevDelta + decodeZigZag(encoded);
          if (delta <= 0n) {
            throw new Error('Invalid TimeSeries binary payload: timestamps not strictly ascending');
          }
          const curTs = prevTs + delta;
          if (curTs > TS_MAX_SAFE_BIGINT) {
            throw new Error('Invalid TimeSeries binary payload: timestamp out of safe integer range');
          }
          timestamps[i] = Number(curTs);
          prevDelta = delta;
          prevTs = curTs;
        }

        if (offsetRef.offset !== tsEndBound) {
          throw new Error('Invalid TimeSeries binary payload: sample value table offset mismatch');
        }

        for (let i = 1; i < sampleCount; i++) {
          const v = buf.readDoubleLE(offsetRef.offset);
          offsetRef.offset += 8;
          if (!Number.isFinite(v)) {
            throw new Error('Invalid TimeSeries binary payload: non-finite sample value');
          }
          values[i] = v;
        }
      }

      ts.timestamps = timestamps;
      ts.values = values;
    }

    if (offsetRef.offset !== buf.length) {
      throw new Error('Invalid TimeSeries binary payload: unexpected trailing bytes');
    }

    return ts;
  }

  public static fromBinary(buf: Buffer): TimeSeries {
    return TimeSeries.deserialize(buf);
  }
}
