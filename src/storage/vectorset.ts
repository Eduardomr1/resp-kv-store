import { Buffer } from 'node:buffer';

/**
 * Vector Similarity Set (`vectorset` / `vecset-rl`) Core Data Structure.
 *
 * Implements Redis 8 Vector Similarity Sets in zero-dependency TypeScript:
 * - Similarity metrics: COSINE, L2 (Euclidean), and DOT (inner product)
 * - Vector quantization codecs: NOQUANT (Float32), Q8 (Int8 symmetric scalar), BIN (1-bit packed)
 * - Optional deterministic Johnson-Lindenstrauss dimensionality reduction (REDUCE)
 * - Strict dimensionality, finiteness, and configuration invariants
 */

export type VectorMetric = 'COSINE' | 'L2' | 'DOT';
export type VectorQuantization = 'NOQUANT' | 'Q8' | 'BIN';
export type VectorInput = number[] | Float32Array | Float64Array;

export interface VectorSetOptions {
  dim?: number;
  inputDim?: number;
  reduceDim?: number;
  metric?: VectorMetric;
  quantization?: VectorQuantization;
}

export interface VectorAddEntryOptions {
  metric?: VectorMetric;
  quantization?: VectorQuantization;
  reduceDim?: number;
  cas?: boolean;
  ef?: number;
  m?: number;
}

export interface VectorSimOptions {
  count?: number;
  epsilon?: number;
  ef?: number;
  truth?: boolean;
  nothread?: boolean;
}

export interface VectorSimMatch {
  element: string;
  score: number;
}

export interface VectorEmbRaw {
  quantization: VectorQuantization;
  data: Buffer;
  norm: number;
  scale?: number;
}

export interface VectorSetInfo {
  quantType: 'noquant' | 'q8' | 'bin';
  vectorDim: number;
  inputDim: number;
  size: number;
  metric: 'cosine' | 'l2' | 'dot';
  reduceDim: number;
  memoryUsage: number;
}

export interface StoredVectorEntry {
  f32?: Float32Array;
  q8?: Int8Array;
  q8Scale?: number;
  bin?: Uint8Array;
  norm: number;
}

const VALID_METRICS = new Set<VectorMetric>(['COSINE', 'L2', 'DOT']);
const VALID_QUANTS = new Set<VectorQuantization>(['NOQUANT', 'Q8', 'BIN']);
const BASE_OVERHEAD_BYTES = 64;
const ENTRY_OVERHEAD_BYTES = 48;

export function parseVectorMetric(raw: string): VectorMetric {
  const upper = raw.toUpperCase() as VectorMetric;
  if (VALID_METRICS.has(upper)) {
    return upper;
  }
  throw new Error(`ERR Invalid vector metric '${raw}': expected COSINE, L2, or DOT`);
}

export function parseVectorQuantization(raw: string): VectorQuantization {
  const upper = raw.toUpperCase() as VectorQuantization;
  if (VALID_QUANTS.has(upper)) {
    return upper;
  }
  throw new Error(`ERR Invalid quantization type '${raw}': expected NOQUANT, Q8, or BIN`);
}

/**
 * Decodes a little-endian IEEE 754 FP32 binary buffer into a validated Float32Array.
 */
export function parseVectorFP32Blob(buf: Buffer): Float32Array {
  if (!Buffer.isBuffer(buf) || buf.length < 4 || buf.length % 4 !== 0) {
    throw new Error('ERR Invalid FP32 vector blob length: must be a non-empty multiple of 4 bytes');
  }
  const dim = buf.length / 4;
  const out = new Float32Array(dim);
  for (let i = 0; i < dim; i++) {
    const val = buf.readFloatLE(i * 4);
    if (!Number.isFinite(val)) {
      throw new Error('ERR Vector contains non-finite values');
    }
    out[i] = val;
  }
  return out;
}

/**
 * Encodes a numeric vector into a little-endian IEEE 754 FP32 Buffer.
 */
export function encodeVectorFP32Blob(vector: VectorInput): Buffer {
  const buf = Buffer.allocUnsafe(vector.length * 4);
  for (let i = 0; i < vector.length; i++) {
    const v = vector[i]!;
    if (!Number.isFinite(v)) {
      throw new Error('ERR Vector contains non-finite values');
    }
    buf.writeFloatLE(v, i * 4);
  }
  return buf;
}

/**
 * Computes the dot product of two equal-length vectors.
 */
export function dotProduct(a: VectorInput, b: VectorInput): number {
  if (a.length !== b.length) {
    throw new Error(`ERR Vector dimension mismatch: expected ${a.length}, got ${b.length}`);
  }
  let sum = 0;
  for (let i = 0; i < a.length; i++) {
    sum += a[i]! * b[i]!;
  }
  return sum;
}

/**
 * Computes the Euclidean (L2) distance between two equal-length vectors.
 */
export function l2Distance(a: VectorInput, b: VectorInput): number {
  if (a.length !== b.length) {
    throw new Error(`ERR Vector dimension mismatch: expected ${a.length}, got ${b.length}`);
  }
  let sumSq = 0;
  for (let i = 0; i < a.length; i++) {
    const diff = a[i]! - b[i]!;
    sumSq += diff * diff;
  }
  return Math.sqrt(sumSq);
}

/**
 * Computes the Cosine similarity in [-1, 1] (0 if either vector has zero norm).
 */
export function cosineSimilarity(a: VectorInput, b: VectorInput): number {
  if (a.length !== b.length) {
    throw new Error(`ERR Vector dimension mismatch: expected ${a.length}, got ${b.length}`);
  }
  let dot = 0;
  let normA = 0;
  let normB = 0;
  for (let i = 0; i < a.length; i++) {
    const va = a[i]!;
    const vb = b[i]!;
    dot += va * vb;
    normA += va * va;
    normB += vb * vb;
  }
  if (normA === 0 || normB === 0) return 0;
  const sim = dot / (Math.sqrt(normA) * Math.sqrt(normB));
  return Math.max(-1, Math.min(1, sim));
}

/**
 * Deterministic SplitMix32 PRNG for reproducible Johnson-Lindenstrauss projections.
 */
function createSeededPrng(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x9e3779b9) >>> 0;
    let t = Math.imul(state ^ (state >>> 16), 0x85ebca6b);
    t = Math.imul(t ^ (t >>> 13), 0xc2b2ae35);
    return ((t ^ (t >>> 16)) >>> 0) / 4294967296;
  };
}

function buildProjectionMatrix(inputDim: number, targetDim: number): Float32Array {
  const seed = (Math.imul(inputDim, 0x9e3779b1) ^ Math.imul(targetDim, 0x85ebca6b)) >>> 0;
  const rand = createSeededPrng(seed);
  const scale = 1 / Math.sqrt(targetDim);
  const matrix = new Float32Array(targetDim * inputDim);

  for (let i = 0; i < matrix.length; i += 2) {
    const u1 = Math.max(1e-12, rand());
    const u2 = rand();
    const r = Math.sqrt(-2 * Math.log(u1));
    const theta = 2 * Math.PI * u2;
    matrix[i] = r * Math.cos(theta) * scale;
    if (i + 1 < matrix.length) {
      matrix[i + 1] = r * Math.sin(theta) * scale;
    }
  }
  return matrix;
}

export class VectorSetData {
  private _metric: VectorMetric;
  private _quantization: VectorQuantization;
  private _dim: number;
  private _inputDim: number;
  private _reduceDim: number;
  private metricLocked: boolean;
  private quantLocked: boolean;
  private reduceLocked: boolean;
  private projectionMatrix: Float32Array | null = null;
  private entries: Map<string, StoredVectorEntry> = new Map();
  private cachedByteSize: number = BASE_OVERHEAD_BYTES;

  constructor(options: VectorSetOptions = {}) {
    this._metric = options.metric ? parseVectorMetric(options.metric) : 'COSINE';
    this._quantization = options.quantization
      ? parseVectorQuantization(options.quantization)
      : 'NOQUANT';
    this.metricLocked = options.metric !== undefined;
    this.quantLocked = options.quantization !== undefined;

    if (options.reduceDim !== undefined) {
      if (!Number.isInteger(options.reduceDim) || options.reduceDim < 0) {
        throw new Error('ERR REDUCE dimension must be a positive integer');
      }
      this._reduceDim = options.reduceDim;
      this.reduceLocked = true;
    } else {
      this._reduceDim = 0;
      this.reduceLocked = false;
    }

    if (options.dim !== undefined) {
      if (!Number.isInteger(options.dim) || options.dim <= 0) {
        throw new Error('ERR Vector dimension must be a positive integer');
      }
      this._dim = options.dim;
      this._inputDim = options.inputDim ?? options.dim;
      if (this._reduceDim > 0 && this._inputDim > this._dim) {
        this.projectionMatrix = buildProjectionMatrix(this._inputDim, this._dim);
      }
    } else {
      this._dim = 0;
      this._inputDim = 0;
    }
  }

  public get metric(): VectorMetric {
    return this._metric;
  }

  public get quantization(): VectorQuantization {
    return this._quantization;
  }

  public get reduceDim(): number {
    return this._reduceDim;
  }

  public get byteSize(): number {
    return this.cachedByteSize;
  }

  public card(): number {
    return this.entries.size;
  }

  public dim(): number {
    return this._dim;
  }

  public inputDim(): number {
    return this._inputDim;
  }

  public has(element: string): boolean {
    return this.entries.has(element);
  }

  public add(
    element: string,
    vector: VectorInput,
    options: VectorAddEntryOptions = {}
  ): boolean {
    if (options.ef !== undefined && (!Number.isInteger(options.ef) || options.ef < 1)) {
      throw new Error('ERR EF must be a positive integer');
    }
    if (options.m !== undefined && (!Number.isInteger(options.m) || options.m < 1)) {
      throw new Error('ERR M must be a positive integer');
    }

    const validated = this.validateAndPrepareInput(vector);

    if (options.metric !== undefined) {
      const m = parseVectorMetric(options.metric);
      if ((this.metricLocked || this._dim > 0) && m !== this._metric) {
        throw new Error('ERR Distance metric cannot be changed for an existing vector set');
      }
      this._metric = m;
      this.metricLocked = true;
    }

    if (options.quantization !== undefined) {
      const q = parseVectorQuantization(options.quantization);
      if ((this.quantLocked || this._dim > 0) && q !== this._quantization) {
        throw new Error('ERR Quantization type cannot be changed for an existing vector set');
      }
      this._quantization = q;
      this.quantLocked = true;
    }

    if (options.reduceDim !== undefined) {
      if (!Number.isInteger(options.reduceDim) || options.reduceDim <= 0) {
        throw new Error('ERR REDUCE dimension must be a positive integer');
      }
      if ((this.reduceLocked || this._dim > 0) && options.reduceDim !== this._reduceDim) {
        throw new Error('ERR REDUCE dimension cannot be changed for an existing vector set');
      }
      this._reduceDim = options.reduceDim;
      this.reduceLocked = true;
    }

    if (this._dim === 0) {
      if (this._reduceDim > 0) {
        if (this._reduceDim >= validated.length) {
          throw new Error('ERR REDUCE dimension must be smaller than input vector dimension');
        }
        this._inputDim = validated.length;
        this._dim = this._reduceDim;
        this.projectionMatrix = buildProjectionMatrix(this._inputDim, this._dim);
      } else {
        this._inputDim = validated.length;
        this._dim = validated.length;
      }
      this.metricLocked = true;
      this.quantLocked = true;
      this.reduceLocked = true;
    } else if (validated.length !== this._inputDim) {
      throw new Error(
        `ERR Vector dimension mismatch: expected ${this._inputDim}, got ${validated.length}`
      );
    }

    const projected = this.projectIfNeeded(validated);
    const encoded = this.encodeVector(projected);

    const prev = this.entries.get(element);
    if (prev) {
      this.cachedByteSize -= this.computeEntryMemory(element, prev);
      this.entries.set(element, encoded);
      this.cachedByteSize += this.computeEntryMemory(element, encoded);
      return false;
    }

    this.entries.set(element, encoded);
    this.cachedByteSize += this.computeEntryMemory(element, encoded);
    return true;
  }

  public rem(element: string): boolean {
    const existing = this.entries.get(element);
    if (!existing) return false;
    this.cachedByteSize = Math.max(
      BASE_OVERHEAD_BYTES,
      this.cachedByteSize - this.computeEntryMemory(element, existing)
    );
    this.entries.delete(element);
    return true;
  }

  public emb(element: string): number[] | null {
    const entry = this.entries.get(element);
    if (!entry) return null;
    return this.decodeEntryToArray(entry);
  }

  public embRaw(element: string): VectorEmbRaw | null {
    const entry = this.entries.get(element);
    if (!entry) return null;

    if (this._quantization === 'NOQUANT') {
      const f32 = entry.f32!;
      return {
        quantization: 'NOQUANT',
        data: Buffer.from(f32.buffer, f32.byteOffset, f32.byteLength),
        norm: entry.norm,
      };
    }

    if (this._quantization === 'Q8') {
      const q8 = entry.q8!;
      return {
        quantization: 'Q8',
        data: Buffer.from(q8.buffer, q8.byteOffset, q8.byteLength),
        norm: entry.norm,
        scale: entry.q8Scale ?? 0,
      };
    }

    const bin = entry.bin!;
    return {
      quantization: 'BIN',
      data: Buffer.from(bin.buffer, bin.byteOffset, bin.byteLength),
      norm: entry.norm,
    };
  }

  public sim(query: VectorInput | string, options: VectorSimOptions = {}): VectorSimMatch[] {
    const count = options.count ?? 10;
    if (!Number.isInteger(count) || count < 1) {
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

    let queryVec: Float32Array | Float64Array;
    if (typeof query === 'string') {
      const stored = this.entries.get(query);
      if (!stored) {
        throw new Error(`ERR element '${query}' not found in vector set`);
      }
      queryVec = this.decodeEntryToFloat32(stored);
    } else {
      const validated = this.validateAndPrepareInput(query);
      if (this._dim === 0) {
        return [];
      }
      if (validated.length !== this._inputDim) {
        throw new Error(
          `ERR Vector dimension mismatch: expected ${this._inputDim}, got ${validated.length}`
        );
      }
      queryVec = this.projectIfNeeded(validated);
    }

    if (this.entries.size === 0) {
      return [];
    }

    let queryNormSq = 0;
    for (let i = 0; i < queryVec.length; i++) {
      const q = queryVec[i]!;
      queryNormSq += q * q;
    }
    const queryNorm = Math.sqrt(queryNormSq);

    const matches: VectorSimMatch[] = [];
    for (const [element, entry] of this.entries.entries()) {
      const { score, distance } = this.scoreAgainstEntry(queryVec, queryNorm, entry);
      if (options.epsilon !== undefined) {
        if (this._metric === 'L2') {
          if (distance > options.epsilon) continue;
        } else if (this._metric === 'COSINE') {
          if (1 - score > options.epsilon) continue;
        } else if (score < -options.epsilon) {
          continue;
        }
      }
      matches.push({ element, score });
    }

    matches.sort((a, b) => {
      if (b.score !== a.score) return b.score - a.score;
      return a.element < b.element ? -1 : a.element > b.element ? 1 : 0;
    });

    return matches.slice(0, count);
  }

  public info(): VectorSetInfo {
    return {
      quantType: this._quantization.toLowerCase() as 'noquant' | 'q8' | 'bin',
      vectorDim: this._dim,
      inputDim: this._inputDim,
      size: this.entries.size,
      metric: this._metric.toLowerCase() as 'cosine' | 'l2' | 'dot',
      reduceDim: this._reduceDim,
      memoryUsage: this.cachedByteSize,
    };
  }

  public snapshotEntry(element: string): StoredVectorEntry | null {
    const entry = this.entries.get(element);
    if (!entry) return null;
    return {
      f32: entry.f32 ? new Float32Array(entry.f32) : undefined,
      q8: entry.q8 ? new Int8Array(entry.q8) : undefined,
      q8Scale: entry.q8Scale,
      bin: entry.bin ? new Uint8Array(entry.bin) : undefined,
      norm: entry.norm,
    };
  }

  public restoreEntry(element: string, snapshot: StoredVectorEntry | null): void {
    const current = this.entries.get(element);
    if (current) {
      this.cachedByteSize -= this.computeEntryMemory(element, current);
      this.entries.delete(element);
    }
    if (snapshot) {
      this.entries.set(element, snapshot);
      this.cachedByteSize += this.computeEntryMemory(element, snapshot);
    }
    this.cachedByteSize = Math.max(BASE_OVERHEAD_BYTES, this.cachedByteSize);
  }

  private validateAndPrepareInput(vector: VectorInput): Float64Array {
    if (!vector || typeof vector.length !== 'number' || vector.length === 0) {
      throw new Error('ERR Vector must have at least 1 dimension');
    }
    const out = new Float64Array(vector.length);
    for (let i = 0; i < vector.length; i++) {
      const v = vector[i]!;
      if (!Number.isFinite(v)) {
        throw new Error('ERR Vector contains non-finite values');
      }
      out[i] = v;
    }
    return out;
  }

  private projectIfNeeded(vec: Float64Array): Float64Array {
    if (this._reduceDim === 0 || !this.projectionMatrix) {
      return vec;
    }
    const out = new Float64Array(this._dim);
    const inDim = this._inputDim;
    for (let row = 0; row < this._dim; row++) {
      const rowOffset = row * inDim;
      let acc = 0;
      for (let col = 0; col < inDim; col++) {
        acc += this.projectionMatrix[rowOffset + col]! * vec[col]!;
      }
      out[row] = acc;
    }
    return out;
  }

  private encodeVector(vec: Float64Array): StoredVectorEntry {
    const dim = this._dim;

    if (this._quantization === 'NOQUANT') {
      const f32 = new Float32Array(dim);
      let normSq = 0;
      for (let i = 0; i < dim; i++) {
        const val = Math.fround(vec[i]!);
        f32[i] = val;
        normSq += val * val;
      }
      return { f32, norm: Math.sqrt(normSq) };
    }

    if (this._quantization === 'Q8') {
      let maxAbs = 0;
      for (let i = 0; i < dim; i++) {
        const abs = Math.abs(vec[i]!);
        if (abs > maxAbs) maxAbs = abs;
      }
      const scale = maxAbs === 0 ? 0 : maxAbs / 127;
      const q8 = new Int8Array(dim);
      let normSq = 0;
      if (scale > 0) {
        for (let i = 0; i < dim; i++) {
          const q = Math.max(-127, Math.min(127, Math.round(vec[i]! / scale)));
          q8[i] = q;
          const dequant = q * scale;
          normSq += dequant * dequant;
        }
      }
      return { q8, q8Scale: scale, norm: Math.sqrt(normSq) };
    }

    // BIN (1-bit packed quantization: bit 1 -> +1, bit 0 -> -1)
    const byteLen = Math.ceil(dim / 8);
    const bin = new Uint8Array(byteLen);
    for (let i = 0; i < dim; i++) {
      if (vec[i]! >= 0) {
        bin[i >>> 3]! |= 1 << (i & 7);
      }
    }
    return { bin, norm: Math.sqrt(dim) };
  }

  private decodeEntryToArray(entry: StoredVectorEntry): number[] {
    const dim = this._dim;
    const out = new Array<number>(dim);
    if (this._quantization === 'NOQUANT') {
      const f32 = entry.f32!;
      for (let i = 0; i < dim; i++) out[i] = f32[i]!;
      return out;
    }
    if (this._quantization === 'Q8') {
      const q8 = entry.q8!;
      const scale = entry.q8Scale ?? 0;
      for (let i = 0; i < dim; i++) out[i] = q8[i]! * scale;
      return out;
    }
    const bin = entry.bin!;
    for (let i = 0; i < dim; i++) {
      out[i] = ((bin[i >>> 3]! >>> (i & 7)) & 1) === 1 ? 1 : -1;
    }
    return out;
  }

  private decodeEntryToFloat32(entry: StoredVectorEntry): Float32Array {
    const dim = this._dim;
    if (this._quantization === 'NOQUANT') {
      return entry.f32!;
    }
    const out = new Float32Array(dim);
    if (this._quantization === 'Q8') {
      const q8 = entry.q8!;
      const scale = entry.q8Scale ?? 0;
      for (let i = 0; i < dim; i++) out[i] = q8[i]! * scale;
      return out;
    }
    const bin = entry.bin!;
    for (let i = 0; i < dim; i++) {
      out[i] = ((bin[i >>> 3]! >>> (i & 7)) & 1) === 1 ? 1 : -1;
    }
    return out;
  }

  private scoreAgainstEntry(
    query: Float32Array | Float64Array,
    queryNorm: number,
    entry: StoredVectorEntry
  ): { score: number; distance: number } {
    const dim = this._dim;
    let dot = 0;
    let distSq = 0;

    if (this._quantization === 'NOQUANT') {
      const f32 = entry.f32!;
      for (let i = 0; i < dim; i++) {
        const q = query[i]!;
        const s = f32[i]!;
        dot += q * s;
        const d = q - s;
        distSq += d * d;
      }
    } else if (this._quantization === 'Q8') {
      const q8 = entry.q8!;
      const scale = entry.q8Scale ?? 0;
      for (let i = 0; i < dim; i++) {
        const q = query[i]!;
        const s = q8[i]! * scale;
        dot += q * s;
        const d = q - s;
        distSq += d * d;
      }
    } else {
      const bin = entry.bin!;
      for (let i = 0; i < dim; i++) {
        const q = query[i]!;
        const s = ((bin[i >>> 3]! >>> (i & 7)) & 1) === 1 ? 1 : -1;
        dot += q * s;
        const d = q - s;
        distSq += d * d;
      }
    }

    const distance = Math.sqrt(distSq);

    if (this._metric === 'DOT') {
      return { score: dot, distance };
    }

    if (this._metric === 'L2') {
      return { score: 1 / (1 + distance), distance };
    }

    // COSINE
    if (queryNorm === 0 || entry.norm === 0) {
      return { score: 0, distance };
    }
    const cos = Math.max(-1, Math.min(1, dot / (queryNorm * entry.norm)));
    return { score: cos, distance };
  }

  private computeEntryMemory(element: string, entry: StoredVectorEntry): number {
    let payloadBytes = 0;
    if (entry.f32) payloadBytes = entry.f32.byteLength;
    else if (entry.q8) payloadBytes = entry.q8.byteLength + 8;
    else if (entry.bin) payloadBytes = entry.bin.byteLength;
    return Buffer.byteLength(element, 'utf8') + ENTRY_OVERHEAD_BYTES + payloadBytes;
  }
}
