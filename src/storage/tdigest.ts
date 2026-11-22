import { Buffer } from 'node:buffer';

/**
 * T-Digest Streaming Quantile Estimator (Dunning MergingDigest with k1 arcsin scale).
 *
 * Designed for high-accuracy tail-percentile estimation (p95, p99, p99.9) in
 * strictly bounded memory O(compression).
 *
 * Algorithmic properties:
 * - Scale function k1(q) = (compression / (2 * PI)) * asin(2q - 1) concentrates
 *   centroid resolution near q = 0 and q = 1 while allowing larger weights near q = 0.5.
 * - Unmerged sample buffer automatically flushes via alternating left/right compression
 *   passes to eliminate directional quantization drift on sorted streams.
 * - Tracks exact stream min, max, totalWeight, and unmergedCount.
 */

const TDIGEST_BINARY_VERSION = 1;
const TDIGEST_HEADER_BYTES = 37;
const DEFAULT_COMPRESSION = 100;

export interface TDigestCentroid {
  mean: number;
  weight: number;
}

export interface TDigestInfo {
  compression: number;
  capacity: number;
  mergedNodes: number;
  unmergedNodes: number;
  mergedWeight: number;
  unmergedWeight: number;
  observations: number;
  totalCompressions: number;
  memoryUsage: number;
}

interface MeanGroup {
  mean: number;
  weight: number;
  wBefore: number;
  mid: number;
}

function k1(q: number, compression: number): number {
  const clamped = q <= 0 ? 0 : q >= 1 ? 1 : q;
  return (compression / (2 * Math.PI)) * Math.asin(2 * clamped - 1);
}

export class TDigest {
  public readonly compression: number;
  public readonly capacity: number;
  private readonly bufferCapacity: number;

  private centroids: TDigestCentroid[] = [];
  private unmerged: TDigestCentroid[] = [];
  private _min: number = NaN;
  private _max: number = NaN;
  private _mergedWeight: number = 0;
  private _unmergedWeight: number = 0;
  private _totalCompressions: number = 0;

  constructor(compression: number = DEFAULT_COMPRESSION) {
    if (!Number.isFinite(compression) || compression < 1) {
      throw new Error('ERR compression must be >= 1');
    }
    this.compression = compression;
    this.capacity = Math.max(2, Math.ceil(compression * 2));
    this.bufferCapacity = Math.max(64, Math.ceil(compression * 5));
  }

  public get min(): number {
    return this.totalWeight === 0 ? NaN : this._min;
  }

  public get max(): number {
    return this.totalWeight === 0 ? NaN : this._max;
  }

  public get totalWeight(): number {
    return this._mergedWeight + this._unmergedWeight;
  }

  public get unmergedCount(): number {
    return this.unmerged.length;
  }

  public get mergedCount(): number {
    return this.centroids.length;
  }

  public get byteSize(): number {
    return 128 + this.centroids.length * 32 + this.unmerged.length * 32;
  }

  /**
   * Adds one or more numeric observations (weight = 1 each) to the digest.
   * Automatically flushes the unmerged buffer whenever capacity is reached.
   */
  public add(values: number[] | number): void {
    const list = Array.isArray(values) ? values : [values];
    for (const v of list) {
      if (!Number.isFinite(v)) {
        throw new Error('ERR value is not a valid finite float');
      }
    }

    for (const v of list) {
      this.pushCentroid(v, 1);
    }
  }

  /**
   * Adds a single weighted observation to the digest.
   */
  public addWeighted(value: number, weight: number): void {
    if (!Number.isFinite(value)) {
      throw new Error('ERR value is not a valid finite float');
    }
    if (!Number.isFinite(weight) || weight <= 0) {
      throw new Error('ERR weight must be a positive finite number');
    }
    this.pushCentroid(value, weight);
  }

  private pushCentroid(value: number, weight: number): void {
    if (this.totalWeight === 0) {
      this._min = value;
      this._max = value;
    } else {
      if (value < this._min) this._min = value;
      if (value > this._max) this._max = value;
    }

    this.unmerged.push({ mean: value, weight });
    this._unmergedWeight += weight;

    if (this.unmerged.length >= this.bufferCapacity) {
      this.compress();
    }
  }

  /**
   * Flushes all buffered samples into sorted merged centroids using the k1 scale bound.
   */
  public flush(): void {
    this.compress();
  }

  private compress(): void {
    if (this.unmerged.length === 0) {
      return;
    }

    const total = this.totalWeight;
    const all = this.centroids.concat(this.unmerged);
    this.unmerged = [];
    this._unmergedWeight = 0;

    if (all.length === 0 || total === 0) {
      this.centroids = [];
      this._mergedWeight = 0;
      return;
    }

    all.sort((a, b) => a.mean - b.mean);

    // Alternate left-to-right and right-to-left passes to eliminate greedy drift on sorted inputs
    const reversePass = (this._totalCompressions & 1) === 1;
    if (reversePass) {
      all.reverse();
    }

    const merged: TDigestCentroid[] = [];
    let weightSoFar = 0;
    let kStart = k1(0, this.compression);
    let curMean = all[0]!.mean;
    let curWeight = all[0]!.weight;

    for (let i = 1; i < all.length; i++) {
      const item = all[i]!;
      const proposedWeight = curWeight + item.weight;
      const qEnd = (weightSoFar + proposedWeight) / total;
      const kEnd = k1(qEnd, this.compression);

      if (kEnd - kStart <= 1) {
        curMean = curMean + (item.mean - curMean) * (item.weight / proposedWeight);
        if (curMean < this._min) curMean = this._min;
        if (curMean > this._max) curMean = this._max;
        curWeight = proposedWeight;
      } else {
        merged.push({ mean: curMean, weight: curWeight });
        weightSoFar += curWeight;
        kStart = k1(weightSoFar / total, this.compression);
        curMean = item.mean;
        curWeight = item.weight;
      }
    }
    merged.push({ mean: curMean, weight: curWeight });

    if (reversePass) {
      merged.reverse();
    }

    this.centroids = merged;
    this._mergedWeight = total;
    this._totalCompressions++;
  }

  /**
   * Estimates values at each requested quantile q in [0, 1].
   */
  public quantile(quantiles: number[]): number[] {
    for (const q of quantiles) {
      if (!Number.isFinite(q) || q < 0 || q > 1) {
        throw new Error('ERR quantile must be in [0, 1]');
      }
    }

    if (this.totalWeight === 0) {
      return quantiles.map(() => NaN);
    }

    this.compress();
    const total = this.totalWeight;
    return quantiles.map((q) => {
      if (q === 0) return this._min;
      if (q === 1) return this._max;
      return this.quantileAtIndex(q * total);
    });
  }

  private quantileAtIndex(index: number): number {
    const total = this.totalWeight;
    const n = this.centroids.length;
    if (n === 0 || total === 0) return NaN;
    if (index <= 0) return this._min;
    if (index >= total) return this._max;

    if (n === 1) {
      const only = this.centroids[0]!;
      if (this._min === this._max || only.weight <= 1) {
        return only.mean;
      }
      if (index <= 0.5) return this._min;
      if (index >= total - 0.5) return this._max;
      if (index < total / 2) {
        const denom = total / 2 - 0.5;
        return denom <= 0 ? only.mean : this._min + (only.mean - this._min) * ((index - 0.5) / denom);
      }
      const denom = total - 0.5 - total / 2;
      return denom <= 0 ? only.mean : only.mean + (this._max - only.mean) * ((index - total / 2) / denom);
    }

    const first = this.centroids[0]!;
    const midFirst = first.weight / 2;
    if (index < midFirst) {
      if (first.weight <= 1 || index <= 0.5 || first.mean === this._min) {
        return this._min;
      }
      const denom = midFirst - 0.5;
      if (denom <= 0) return this._min;
      return this._min + (first.mean - this._min) * ((index - 0.5) / denom);
    }

    const last = this.centroids[n - 1]!;
    const midLast = total - last.weight / 2;
    if (index > midLast) {
      if (last.weight <= 1 || index >= total - 0.5 || last.mean === this._max) {
        return this._max;
      }
      const denom = total - 0.5 - midLast;
      if (denom <= 0) return this._max;
      return last.mean + (this._max - last.mean) * ((index - midLast) / denom);
    }

    let wCum = first.weight;
    let prevMid = midFirst;
    let prevMean = first.mean;

    for (let i = 1; i < n; i++) {
      const cur = this.centroids[i]!;
      const curMid = wCum + cur.weight / 2;
      if (index <= curMid) {
        const span = curMid - prevMid;
        if (span <= 0) return prevMean;
        const t = (index - prevMid) / span;
        const val = prevMean + t * (cur.mean - prevMean);
        if (val < this._min) return this._min;
        if (val > this._max) return this._max;
        return val;
      }
      wCum += cur.weight;
      prevMid = curMid;
      prevMean = cur.mean;
    }

    return this._max;
  }

  private buildMeanGroups(): MeanGroup[] {
    const groups: MeanGroup[] = [];
    let wSoFar = 0;

    for (let i = 0; i < this.centroids.length; ) {
      const mean = this.centroids[i]!.mean;
      let groupWeight = 0;
      const wBefore = wSoFar;
      while (i < this.centroids.length && this.centroids[i]!.mean === mean) {
        groupWeight += this.centroids[i]!.weight;
        i++;
      }
      groups.push({
        mean,
        weight: groupWeight,
        wBefore,
        mid: wBefore + groupWeight / 2,
      });
      wSoFar += groupWeight;
    }

    return groups;
  }

  private cdfIndexFromGroups(value: number, groups: MeanGroup[]): number {
    const total = this.totalWeight;
    if (total === 0 || groups.length === 0) return NaN;
    if (value < this._min) return 0;
    if (value > this._max) return total;
    if (this._min === this._max) return total * 0.5;

    const k = groups.length;
    if (k === 1) {
      const g = groups[0]!;
      if (value === g.mean) return g.mid;
      if (value < g.mean) {
        const leftIdx = Math.min(0.5, g.weight / 2);
        return leftIdx + (g.mid - leftIdx) * ((value - this._min) / (g.mean - this._min));
      }
      const rightIdx = Math.max(total - 0.5, total - g.weight / 2);
      return g.mid + (rightIdx - g.mid) * ((value - g.mean) / (this._max - g.mean));
    }

    const first = groups[0]!;
    if (value < first.mean) {
      const leftIdx = Math.min(0.5, first.weight / 2);
      return leftIdx + (first.mid - leftIdx) * ((value - this._min) / (first.mean - this._min));
    }
    if (value === first.mean) {
      return first.mid;
    }

    const last = groups[k - 1]!;
    if (value > last.mean) {
      const rightIdx = Math.max(total - 0.5, total - last.weight / 2);
      return last.mid + (rightIdx - last.mid) * ((value - last.mean) / (this._max - last.mean));
    }
    if (value === last.mean) {
      return last.mid;
    }

    // Binary search for adjacent groups bracketing `value`
    let lo = 0;
    let hi = k - 1;
    while (hi - lo > 1) {
      const mid = (lo + hi) >> 1;
      const gMid = groups[mid]!;
      if (gMid.mean === value) {
        return gMid.mid;
      }
      if (gMid.mean < value) {
        lo = mid;
      } else {
        hi = mid;
      }
    }

    const gLo = groups[lo]!;
    const gHi = groups[hi]!;
    if (value === gLo.mean) return gLo.mid;
    if (value === gHi.mean) return gHi.mid;
    return gLo.mid + (gHi.mid - gLo.mid) * ((value - gLo.mean) / (gHi.mean - gLo.mean));
  }

  /**
   * Estimates empirical cumulative distribution fraction in [0, 1] for each value.
   */
  public cdf(values: number[]): number[] {
    for (const v of values) {
      if (!Number.isFinite(v)) {
        throw new Error('ERR value is not a valid finite float');
      }
    }

    if (this.totalWeight === 0) {
      return values.map(() => NaN);
    }

    this.compress();
    const groups = this.buildMeanGroups();
    const total = this.totalWeight;
    return values.map((v) => this.cdfIndexFromGroups(v, groups) / total);
  }

  /**
   * Estimates ascending 0-based rank (smaller + 0.5 * equal) for each input value.
   * Returns -2 when empty, -1 when below min, totalWeight when above max.
   */
  public rank(values: number[]): number[] {
    for (const v of values) {
      if (!Number.isFinite(v)) {
        throw new Error('ERR value is not a valid finite float');
      }
    }

    if (this.totalWeight === 0) {
      return values.map(() => -2);
    }

    this.compress();
    const groups = this.buildMeanGroups();
    const totalInt = Math.round(this.totalWeight);

    return values.map((v) => {
      if (v < this._min) return -1;
      if (v > this._max) return totalInt;
      const idx = this.cdfIndexFromGroups(v, groups);
      return Math.min(Math.max(0, Math.floor(idx + 1e-12)), Math.max(0, totalInt - 1));
    });
  }

  /**
   * Estimates descending 0-based reverse rank (larger + 0.5 * equal) for each input value.
   * Returns -2 when empty, -1 when above max, totalWeight when below min.
   */
  public revRank(values: number[]): number[] {
    for (const v of values) {
      if (!Number.isFinite(v)) {
        throw new Error('ERR value is not a valid finite float');
      }
    }

    if (this.totalWeight === 0) {
      return values.map(() => -2);
    }

    this.compress();
    const groups = this.buildMeanGroups();
    const total = this.totalWeight;
    const totalInt = Math.round(total);

    return values.map((v) => {
      if (v > this._max) return -1;
      if (v < this._min) return totalInt;
      const idx = this.cdfIndexFromGroups(v, groups);
      return Math.min(Math.max(0, Math.floor(total - idx + 1e-12)), Math.max(0, totalInt - 1));
    });
  }

  /**
   * Estimates values corresponding to 0-based ascending ranks.
   * Returns NaN when empty and Infinity when rank >= totalWeight.
   */
  public byRank(ranks: number[]): number[] {
    for (const r of ranks) {
      if (!Number.isInteger(r) || r < 0) {
        throw new Error('ERR rank needs to be non negative');
      }
    }

    if (this.totalWeight === 0) {
      return ranks.map(() => NaN);
    }

    this.compress();
    const total = this.totalWeight;
    return ranks.map((r) => {
      if (r >= total) return Infinity;
      return this.quantileAtIndex(r + 0.5);
    });
  }

  /**
   * Estimates values corresponding to 0-based descending reverse ranks.
   * Returns NaN when empty and -Infinity when rank >= totalWeight.
   */
  public byRevRank(ranks: number[]): number[] {
    for (const r of ranks) {
      if (!Number.isInteger(r) || r < 0) {
        throw new Error('ERR rank needs to be non negative');
      }
    }

    if (this.totalWeight === 0) {
      return ranks.map(() => NaN);
    }

    this.compress();
    const total = this.totalWeight;
    return ranks.map((r) => {
      if (r >= total) return -Infinity;
      return this.quantileAtIndex(total - r - 0.5);
    });
  }

  /**
   * Computes the trimmed mean of observations between quantiles [lowQ, highQ].
   */
  public trimmedMean(lowQ: number, highQ: number): number {
    if (!Number.isFinite(lowQ) || !Number.isFinite(highQ) || lowQ < 0 || highQ > 1 || lowQ >= highQ) {
      throw new Error('ERR low_cut_quantile and high_cut_quantile must satisfy 0 <= low < high <= 1');
    }

    if (this.totalWeight === 0) {
      return NaN;
    }

    this.compress();
    const total = this.totalWeight;
    const lowWeight = lowQ * total;
    const highWeight = highQ * total;

    let sum = 0;
    let coveredWeight = 0;
    let wStart = 0;

    for (const c of this.centroids) {
      const wEnd = wStart + c.weight;
      if (wEnd > lowWeight && wStart < highWeight) {
        const a = Math.max(wStart, lowWeight);
        const b = Math.min(wEnd, highWeight);
        const delta = b - a;
        if (delta > 0) {
          sum += delta * c.mean;
          coveredWeight += delta;
        }
      }
      wStart = wEnd;
      if (wStart >= highWeight) break;
    }

    return coveredWeight > 0 ? sum / coveredWeight : NaN;
  }

  /**
   * Clears all observations and resets min/max/compression stats while keeping compression.
   */
  public reset(): void {
    this.centroids = [];
    this.unmerged = [];
    this._min = NaN;
    this._max = NaN;
    this._mergedWeight = 0;
    this._unmergedWeight = 0;
    this._totalCompressions = 0;
  }

  /**
   * Merges one or more source T-Digests into this instance.
   * Snapshots sources prior to mutating so self-merge is safe.
   */
  public merge(others: TDigest | TDigest[], options: { override?: boolean } = {}): this {
    const sources = Array.isArray(others) ? others : [others];
    const snapshots = sources.map((src) => ({
      centroids: src.centroids.map((c) => ({ mean: c.mean, weight: c.weight })),
      unmerged: src.unmerged.map((c) => ({ mean: c.mean, weight: c.weight })),
      min: src._min,
      max: src._max,
      totalWeight: src.totalWeight,
    }));

    if (options.override) {
      this.reset();
    }

    for (const snap of snapshots) {
      if (snap.totalWeight === 0) continue;

      if (this.totalWeight === 0) {
        this._min = snap.min;
        this._max = snap.max;
      } else {
        if (snap.min < this._min) this._min = snap.min;
        if (snap.max > this._max) this._max = snap.max;
      }

      for (const c of snap.centroids) {
        this.unmerged.push(c);
        this._unmergedWeight += c.weight;
      }
      for (const c of snap.unmerged) {
        this.unmerged.push(c);
        this._unmergedWeight += c.weight;
      }
    }

    this.compress();
    return this;
  }

  public info(): TDigestInfo {
    return {
      compression: this.compression,
      capacity: this.capacity,
      mergedNodes: this.centroids.length,
      unmergedNodes: this.unmerged.length,
      mergedWeight: this._mergedWeight,
      unmergedWeight: this._unmergedWeight,
      observations: this.totalWeight,
      totalCompressions: this._totalCompressions,
      memoryUsage: this.byteSize,
    };
  }

  /**
   * Serializes TDigest configuration, bounds, merged centroids, and unmerged buffer
   * into a compact portable little-endian binary Buffer.
   */
  public serialize(): Buffer {
    const mergedCount = this.centroids.length;
    const unmergedCount = this.unmerged.length;
    const out = Buffer.allocUnsafe(TDIGEST_HEADER_BYTES + (mergedCount + unmergedCount) * 16);

    out[0] = TDIGEST_BINARY_VERSION;
    out.writeDoubleLE(this.compression, 1);
    out.writeDoubleLE(this._min, 9);
    out.writeDoubleLE(this._max, 17);
    out.writeUInt32LE(this._totalCompressions, 25);
    out.writeUInt32LE(mergedCount, 29);
    out.writeUInt32LE(unmergedCount, 33);

    let offset = TDIGEST_HEADER_BYTES;
    for (const c of this.centroids) {
      out.writeDoubleLE(c.mean, offset);
      out.writeDoubleLE(c.weight, offset + 8);
      offset += 16;
    }
    for (const c of this.unmerged) {
      out.writeDoubleLE(c.mean, offset);
      out.writeDoubleLE(c.weight, offset + 8);
      offset += 16;
    }

    return out;
  }

  public toBinary(): Buffer {
    return this.serialize();
  }

  /**
   * Reconstructs a TDigest instance from its binary snapshot after validating
   * header bounds and centroid invariants prior to allocation.
   */
  public static deserialize(buf: Buffer): TDigest {
    if (!Buffer.isBuffer(buf) || buf.length < TDIGEST_HEADER_BYTES) {
      throw new Error('Invalid TDigest binary payload: buffer too short');
    }

    const version = buf[0];
    if (version !== TDIGEST_BINARY_VERSION) {
      throw new Error(`Unsupported TDigest binary version: ${version}`);
    }

    const compression = buf.readDoubleLE(1);
    const min = buf.readDoubleLE(9);
    const max = buf.readDoubleLE(17);
    const totalCompressions = buf.readUInt32LE(25);
    const mergedCount = buf.readUInt32LE(29);
    const unmergedCount = buf.readUInt32LE(33);

    if (!Number.isFinite(compression) || compression < 1) {
      throw new Error('Invalid TDigest binary payload: compression must be >= 1');
    }

    const expectedPayloadBytes = (BigInt(mergedCount) + BigInt(unmergedCount)) * 16n;
    if (BigInt(buf.length - TDIGEST_HEADER_BYTES) !== expectedPayloadBytes) {
      throw new Error('Invalid TDigest binary payload: centroid table size mismatch');
    }

    const digest = new TDigest(compression);
    let offset = TDIGEST_HEADER_BYTES;
    let mergedWeight = 0;
    let prevMean = -Infinity;

    for (let i = 0; i < mergedCount; i++) {
      const mean = buf.readDoubleLE(offset);
      const weight = buf.readDoubleLE(offset + 8);
      offset += 16;
      if (!Number.isFinite(mean) || !Number.isFinite(weight) || weight <= 0) {
        throw new Error('Invalid TDigest binary payload: invalid merged centroid');
      }
      if (i > 0 && mean < prevMean) {
        throw new Error('Invalid TDigest binary payload: merged centroids not sorted');
      }
      prevMean = mean;
      digest.centroids.push({ mean, weight });
      mergedWeight += weight;
    }

    let unmergedWeight = 0;
    for (let i = 0; i < unmergedCount; i++) {
      const mean = buf.readDoubleLE(offset);
      const weight = buf.readDoubleLE(offset + 8);
      offset += 16;
      if (!Number.isFinite(mean) || !Number.isFinite(weight) || weight <= 0) {
        throw new Error('Invalid TDigest binary payload: invalid unmerged centroid');
      }
      digest.unmerged.push({ mean, weight });
      unmergedWeight += weight;
    }

    const total = mergedWeight + unmergedWeight;
    if (total === 0) {
      digest._min = NaN;
      digest._max = NaN;
    } else {
      if (!Number.isFinite(min) || !Number.isFinite(max) || min > max) {
        throw new Error('Invalid TDigest binary payload: invalid min/max bounds');
      }
      digest._min = min;
      digest._max = max;
    }

    digest._mergedWeight = mergedWeight;
    digest._unmergedWeight = unmergedWeight;
    digest._totalCompressions = totalCompressions;

    return digest;
  }

  public static fromBinary(buf: Buffer): TDigest {
    return TDigest.deserialize(buf);
  }
}
