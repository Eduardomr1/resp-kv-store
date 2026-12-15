import { Buffer } from 'node:buffer';

/**
 * Vector Similarity Set (`vectorset` / `vecset-rl`) Core Data Structure.
 *
 * Implements Redis 8 Vector Similarity Sets in zero-dependency TypeScript:
 * - Similarity metrics: COSINE, L2 (Euclidean), and DOT (inner product)
 * - Vector quantization codecs: NOQUANT (Float32), Q8 (Int8 symmetric scalar), BIN (1-bit packed)
 * - Optional deterministic Johnson-Lindenstrauss dimensionality reduction (REDUCE)
 * - JSON attribute metadata per element (`VSETATTR` / `VGETATTR` / `SETATTR`)
 * - Compiled AST filter predicate engine (`FILTER` with logical, comparison, and `in` ops)
 * - Deterministic framed binary codec (`VSET` magic) with strict bounds checking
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
  setAttr?: string;
}

export interface VectorSimOptions {
  count?: number;
  epsilon?: number;
  ef?: number;
  filter?: string;
  filterEf?: number;
  truth?: boolean;
  nothread?: boolean;
  withScores?: boolean;
  withAttribs?: boolean;
}

export interface VectorSimMatch {
  element: string;
  score: number;
  attributes: string | null;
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
  attributesCount: number;
  memoryUsage: number;
}

export interface StoredVectorEntry {
  f32?: Float32Array;
  q8?: Int8Array;
  q8Scale?: number;
  bin?: Uint8Array;
  norm: number;
  attrJson: string | null;
  attrValue: unknown;
}

export type VectorFilterPredicate = (attrValue: unknown) => boolean;

const VSET_BINARY_MAGIC = 'VSET';
const VSET_BINARY_VERSION = 1;
const VSET_HEADER_BYTES = 24;

const METRIC_TO_CODE: Record<VectorMetric, number> = {
  COSINE: 0,
  L2: 1,
  DOT: 2,
};
const CODE_TO_METRIC: VectorMetric[] = ['COSINE', 'L2', 'DOT'];

const QUANT_TO_CODE: Record<VectorQuantization, number> = {
  NOQUANT: 0,
  Q8: 1,
  BIN: 2,
};
const CODE_TO_QUANT: VectorQuantization[] = ['NOQUANT', 'Q8', 'BIN'];

const VALID_METRICS = new Set<VectorMetric>(['COSINE', 'L2', 'DOT']);
const VALID_QUANTS = new Set<VectorQuantization>(['NOQUANT', 'Q8', 'BIN']);
const BASE_OVERHEAD_BYTES = 64;
const ENTRY_OVERHEAD_BYTES = 48;
const ATTR_OVERHEAD_BYTES = 24;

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
 * Parses and canonicalizes JSON attribute payload. Empty string clears attributes (returns null).
 */
export function parseVectorAttributes(
  rawJson: string
): { attrJson: string; attrValue: unknown } | null {
  if (rawJson === '') {
    return null;
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(rawJson);
  } catch {
    throw new Error('ERR Invalid JSON attributes');
  }
  return {
    attrJson: JSON.stringify(parsed),
    attrValue: parsed,
  };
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

// ==========================================
// FILTER EXPRESSION TOKENIZER & AST COMPILER
// ==========================================

type FilterToken =
  | { kind: 'lparen' }
  | { kind: 'rparen' }
  | { kind: 'lbracket' }
  | { kind: 'rbracket' }
  | { kind: 'comma' }
  | { kind: 'minus' }
  | { kind: 'op'; value: '==' | '!=' | '<' | '<=' | '>' | '>=' }
  | { kind: 'logic'; value: 'and' | 'or' | 'not' }
  | { kind: 'in' }
  | { kind: 'literal'; value: number | string | boolean | null }
  | { kind: 'field'; path: string[] };

const FILTER_KEYWORDS = new Set(['and', 'or', 'not', 'in', 'true', 'false', 'null']);
const UNSAFE_PROP_NAMES = new Set(['__proto__', 'constructor', 'prototype']);

function tokenizeFilter(expr: string): FilterToken[] {
  const tokens: FilterToken[] = [];
  let i = 0;
  const len = expr.length;

  while (i < len) {
    const ch = expr[i]!;
    if (ch === ' ' || ch === '\t' || ch === '\n' || ch === '\r') {
      i++;
      continue;
    }

    if (ch === '(') {
      tokens.push({ kind: 'lparen' });
      i++;
      continue;
    }
    if (ch === ')') {
      tokens.push({ kind: 'rparen' });
      i++;
      continue;
    }
    if (ch === '[') {
      tokens.push({ kind: 'lbracket' });
      i++;
      continue;
    }
    if (ch === ']') {
      tokens.push({ kind: 'rbracket' });
      i++;
      continue;
    }
    if (ch === ',') {
      tokens.push({ kind: 'comma' });
      i++;
      continue;
    }

    if (ch === '&' && expr[i + 1] === '&') {
      tokens.push({ kind: 'logic', value: 'and' });
      i += 2;
      continue;
    }
    if (ch === '|' && expr[i + 1] === '|') {
      tokens.push({ kind: 'logic', value: 'or' });
      i += 2;
      continue;
    }

    if (ch === '=' && expr[i + 1] === '=') {
      tokens.push({ kind: 'op', value: '==' });
      i += 2;
      continue;
    }
    if (ch === '!' && expr[i + 1] === '=') {
      tokens.push({ kind: 'op', value: '!=' });
      i += 2;
      continue;
    }
    if (ch === '!') {
      tokens.push({ kind: 'logic', value: 'not' });
      i++;
      continue;
    }
    if (ch === '<') {
      if (expr[i + 1] === '=') {
        tokens.push({ kind: 'op', value: '<=' });
        i += 2;
      } else {
        tokens.push({ kind: 'op', value: '<' });
        i++;
      }
      continue;
    }
    if (ch === '>') {
      if (expr[i + 1] === '=') {
        tokens.push({ kind: 'op', value: '>=' });
        i += 2;
      } else {
        tokens.push({ kind: 'op', value: '>' });
        i++;
      }
      continue;
    }

    if (ch === '"' || ch === "'") {
      const quote = ch;
      i++;
      let str = '';
      let closed = false;
      while (i < len) {
        const c = expr[i]!;
        if (c === '\\') {
          i++;
          if (i >= len) {
            throw new Error('ERR invalid FILTER expression: trailing escape in string literal');
          }
          const esc = expr[i]!;
          if (esc === 'n') str += '\n';
          else if (esc === 't') str += '\t';
          else if (esc === 'r') str += '\r';
          else if (esc === '\\' || esc === '"' || esc === "'") str += esc;
          else if (esc === 'u' && i + 4 < len && /^[0-9a-fA-F]{4}$/.test(expr.slice(i + 1, i + 5))) {
            str += String.fromCharCode(parseInt(expr.slice(i + 1, i + 5), 16));
            i += 4;
          } else {
            str += esc;
          }
          i++;
        } else if (c === quote) {
          closed = true;
          i++;
          break;
        } else {
          str += c;
          i++;
        }
      }
      if (!closed) {
        throw new Error('ERR invalid FILTER expression: unterminated string literal');
      }
      tokens.push({ kind: 'literal', value: str });
      continue;
    }

    if (ch === '-') {
      tokens.push({ kind: 'minus' });
      i++;
      continue;
    }

    if (ch >= '0' && ch <= '9') {
      const numMatch = /^(?:0|[1-9]\d*)(?:\.\d+)?(?:[eE][+-]?\d+)?/.exec(expr.slice(i));
      if (!numMatch) {
        throw new Error(`ERR invalid FILTER expression: malformed number at index ${i}`);
      }
      const num = Number(numMatch[0]);
      if (!Number.isFinite(num)) {
        throw new Error(`ERR invalid FILTER expression: non-finite number '${numMatch[0]}'`);
      }
      tokens.push({ kind: 'literal', value: num });
      i += numMatch[0].length;
      continue;
    }

    // Dot-prefixed field selector: .category or .meta.rating
    if (ch === '.') {
      const path: string[] = [];
      while (i < len && expr[i] === '.') {
        i++;
        const segMatch = /^[A-Za-z0-9_]+/.exec(expr.slice(i));
        if (!segMatch) {
          throw new Error(`ERR invalid FILTER expression: invalid field path at index ${i}`);
        }
        path.push(segMatch[0]);
        i += segMatch[0].length;
      }
      tokens.push({ kind: 'field', path });
      continue;
    }

    // Bare identifier or keyword
    if ((ch >= 'A' && ch <= 'Z') || (ch >= 'a' && ch <= 'z') || ch === '_') {
      const idMatch = /^[A-Za-z_][A-Za-z0-9_]*/.exec(expr.slice(i))!;
      const word = idMatch[0];
      const lower = word.toLowerCase();
      i += word.length;

      if (lower === 'and' || lower === 'or' || lower === 'not') {
        tokens.push({ kind: 'logic', value: lower });
      } else if (lower === 'in') {
        tokens.push({ kind: 'in' });
      } else if (lower === 'true') {
        tokens.push({ kind: 'literal', value: true });
      } else if (lower === 'false') {
        tokens.push({ kind: 'literal', value: false });
      } else if (lower === 'null') {
        tokens.push({ kind: 'literal', value: null });
      } else {
        const path = [word];
        while (i < len && expr[i] === '.') {
          i++;
          const segMatch = /^[A-Za-z0-9_]+/.exec(expr.slice(i));
          if (!segMatch) {
            throw new Error(`ERR invalid FILTER expression: invalid field path at index ${i}`);
          }
          path.push(segMatch[0]);
          i += segMatch[0].length;
        }
        tokens.push({ kind: 'field', path });
      }
      continue;
    }

    throw new Error(`ERR invalid FILTER expression: unexpected character '${ch}' at index ${i}`);
  }

  return tokens;
}

type ValueEval = (attrValue: unknown) => unknown;

function resolveAttrPath(attrValue: unknown, path: string[]): unknown {
  let cur: unknown = attrValue;
  for (const part of path) {
    if (UNSAFE_PROP_NAMES.has(part)) return undefined;
    if (cur === null || cur === undefined || typeof cur !== 'object') {
      return undefined;
    }
    if (Array.isArray(cur)) {
      if (!/^\d+$/.test(part)) return undefined;
      const idx = Number(part);
      cur = idx >= 0 && idx < cur.length ? cur[idx] : undefined;
    } else if (Object.hasOwn(cur, part)) {
      cur = (cur as Record<string, unknown>)[part];
    } else {
      return undefined;
    }
  }
  return cur;
}

function isFilterTruthy(val: unknown): boolean {
  return Boolean(val);
}

function filterEquals(a: unknown, b: unknown): boolean {
  const aNullish = a === null || a === undefined;
  const bNullish = b === null || b === undefined;
  if (aNullish && bNullish) return true;
  if (aNullish || bNullish) return false;
  return a === b;
}

function filterRelCompare(a: unknown, b: unknown, op: '<' | '<=' | '>' | '>='): boolean {
  if (typeof a === 'number' && typeof b === 'number') {
    if (op === '<') return a < b;
    if (op === '<=') return a <= b;
    if (op === '>') return a > b;
    return a >= b;
  }
  if (typeof a === 'string' && typeof b === 'string') {
    if (op === '<') return a < b;
    if (op === '<=') return a <= b;
    if (op === '>') return a > b;
    return a >= b;
  }
  return false;
}

function filterIn(needle: unknown, haystack: unknown): boolean {
  if (!Array.isArray(haystack)) return false;
  for (let i = 0; i < haystack.length; i++) {
    if (filterEquals(needle, haystack[i])) {
      return true;
    }
  }
  return false;
}

/**
 * Compiles a structured Redis VectorSet FILTER expression into a safe predicate function.
 * Supports: `.field` / nested paths, `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not in`,
 * `and`/`&&`, `or`/`||`, `not`/`!`, parentheses, and JSON literals/arrays.
 */
export function compileVectorFilter(expr: string): VectorFilterPredicate {
  if (typeof expr !== 'string' || expr.trim().length === 0) {
    throw new Error('ERR invalid FILTER expression: expression cannot be empty');
  }

  const tokens = tokenizeFilter(expr);
  if (tokens.length === 0) {
    throw new Error('ERR invalid FILTER expression: expression cannot be empty');
  }

  let pos = 0;
  const peek = (): FilterToken | undefined => tokens[pos];
  const consume = (): FilterToken => tokens[pos++]!;

  const parseOr = (): ValueEval => {
    let left = parseAnd();
    while (true) {
      const tok = peek();
      if (tok?.kind === 'logic' && tok.value === 'or') {
        consume();
        const right = parseAnd();
        const prev = left;
        left = (attr) => isFilterTruthy(prev(attr)) || isFilterTruthy(right(attr));
      } else {
        break;
      }
    }
    return left;
  };

  const parseAnd = (): ValueEval => {
    let left = parseNot();
    while (true) {
      const tok = peek();
      if (tok?.kind === 'logic' && tok.value === 'and') {
        consume();
        const right = parseNot();
        const prev = left;
        left = (attr) => isFilterTruthy(prev(attr)) && isFilterTruthy(right(attr));
      } else {
        break;
      }
    }
    return left;
  };

  const parseNot = (): ValueEval => {
    const tok = peek();
    if (tok?.kind === 'logic' && tok.value === 'not') {
      consume();
      const inner = parseNot();
      return (attr) => !isFilterTruthy(inner(attr));
    }
    return parseComparison();
  };

  const parseComparison = (): ValueEval => {
    const left = parsePrimary();
    const tok = peek();

    if (tok?.kind === 'op') {
      consume();
      const right = parsePrimary();
      const op = tok.value;
      if (op === '==') return (attr) => filterEquals(left(attr), right(attr));
      if (op === '!=') return (attr) => !filterEquals(left(attr), right(attr));
      return (attr) => filterRelCompare(left(attr), right(attr), op);
    }

    if (tok?.kind === 'in') {
      consume();
      const right = parsePrimary();
      return (attr) => filterIn(left(attr), right(attr));
    }

    if (tok?.kind === 'logic' && tok.value === 'not' && tokens[pos + 1]?.kind === 'in') {
      consume();
      consume();
      const right = parsePrimary();
      return (attr) => !filterIn(left(attr), right(attr));
    }

    return left;
  };

  const parsePrimary = (): ValueEval => {
    const tok = peek();
    if (!tok) {
      throw new Error('ERR invalid FILTER expression: unexpected end of expression');
    }

    if (tok.kind === 'lparen') {
      consume();
      const inner = parseOr();
      const close = peek();
      if (close?.kind !== 'rparen') {
        throw new Error("ERR invalid FILTER expression: missing closing ')'");
      }
      consume();
      return inner;
    }

    if (tok.kind === 'lbracket') {
      consume();
      const items: ValueEval[] = [];
      if (peek()?.kind !== 'rbracket') {
        items.push(parsePrimary());
        while (peek()?.kind === 'comma') {
          consume();
          items.push(parsePrimary());
        }
      }
      if (peek()?.kind !== 'rbracket') {
        throw new Error("ERR invalid FILTER expression: missing closing ']'");
      }
      consume();
      return (attr) => items.map((fn) => fn(attr));
    }

    if (tok.kind === 'minus') {
      consume();
      const inner = parsePrimary();
      return (attr) => {
        const val = inner(attr);
        return typeof val === 'number' ? -val : NaN;
      };
    }

    if (tok.kind === 'literal') {
      consume();
      const val = tok.value;
      return () => val;
    }

    if (tok.kind === 'field') {
      consume();
      const path = tok.path;
      if (path.length === 1 && FILTER_KEYWORDS.has(path[0]!.toLowerCase())) {
        throw new Error(`ERR invalid FILTER expression: unexpected keyword '${path[0]}'`);
      }
      return (attr) => resolveAttrPath(attr, path);
    }

    throw new Error(`ERR invalid FILTER expression: unexpected token '${tok.kind}'`);
  };

  const root = parseOr();
  if (pos !== tokens.length) {
    throw new Error(`ERR invalid FILTER expression: unexpected trailing token at position ${pos}`);
  }

  return (attrValue: unknown) => isFilterTruthy(root(attrValue));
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
  private attributesCount: number = 0;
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

    // Parse attributes eagerly before any mutation so invalid JSON is rejected atomically
    const parsedAttr =
      options.setAttr !== undefined ? parseVectorAttributes(options.setAttr) : undefined;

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
    const prev = this.entries.get(element);

    let attrJson: string | null = prev ? prev.attrJson : null;
    let attrValue: unknown = prev ? prev.attrValue : undefined;
    if (parsedAttr === null) {
      attrJson = null;
      attrValue = undefined;
    } else if (parsedAttr !== undefined) {
      attrJson = parsedAttr.attrJson;
      attrValue = parsedAttr.attrValue;
    }

    const encoded = this.encodeVector(projected, attrJson, attrValue);

    if (prev) {
      if (prev.attrJson !== null) this.attributesCount--;
      if (encoded.attrJson !== null) this.attributesCount++;
      this.cachedByteSize -= this.computeEntryMemory(element, prev);
      this.entries.set(element, encoded);
      this.cachedByteSize += this.computeEntryMemory(element, encoded);
      return false;
    }

    if (encoded.attrJson !== null) this.attributesCount++;
    this.entries.set(element, encoded);
    this.cachedByteSize += this.computeEntryMemory(element, encoded);
    return true;
  }

  public rem(element: string): boolean {
    const existing = this.entries.get(element);
    if (!existing) return false;
    if (existing.attrJson !== null) {
      this.attributesCount = Math.max(0, this.attributesCount - 1);
    }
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

  public getAttr(element: string): string | null {
    const entry = this.entries.get(element);
    if (!entry) return null;
    return entry.attrJson;
  }

  public setAttr(element: string, rawJson: string): boolean {
    const parsed = parseVectorAttributes(rawJson);
    const entry = this.entries.get(element);
    if (!entry) return false;

    const prevMem = this.computeEntryMemory(element, entry);
    const hadAttr = entry.attrJson !== null;

    if (parsed === null) {
      entry.attrJson = null;
      entry.attrValue = undefined;
      if (hadAttr) {
        this.attributesCount = Math.max(0, this.attributesCount - 1);
      }
    } else {
      entry.attrJson = parsed.attrJson;
      entry.attrValue = parsed.attrValue;
      if (!hadAttr) {
        this.attributesCount++;
      }
    }

    const nextMem = this.computeEntryMemory(element, entry);
    this.cachedByteSize = Math.max(BASE_OVERHEAD_BYTES, this.cachedByteSize + (nextMem - prevMem));
    return true;
  }

  public entriesList(): Array<{ element: string; vector: number[]; attrJson: string | null }> {
    const out: Array<{ element: string; vector: number[]; attrJson: string | null }> = [];
    for (const [element, entry] of this.entries.entries()) {
      out.push({
        element,
        vector: this.decodeEntryToArray(entry),
        attrJson: entry.attrJson,
      });
    }
    return out;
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
    if (
      options.filterEf !== undefined &&
      (!Number.isInteger(options.filterEf) || options.filterEf < 0)
    ) {
      throw new Error('ERR FILTER-EF must be a non-negative integer');
    }

    const predicate = options.filter !== undefined ? compileVectorFilter(options.filter) : null;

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
      if (predicate && !predicate(entry.attrValue)) {
        continue;
      }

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
      matches.push({ element, score, attributes: entry.attrJson });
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
      attributesCount: this.attributesCount,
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
      attrJson: entry.attrJson,
      attrValue: entry.attrJson !== null ? JSON.parse(entry.attrJson) : undefined,
    };
  }

  public restoreEntry(element: string, snapshot: StoredVectorEntry | null): void {
    const current = this.entries.get(element);
    if (current) {
      if (current.attrJson !== null) {
        this.attributesCount = Math.max(0, this.attributesCount - 1);
      }
      this.cachedByteSize -= this.computeEntryMemory(element, current);
      this.entries.delete(element);
    }
    if (snapshot) {
      if (snapshot.attrJson !== null) {
        this.attributesCount++;
      }
      this.entries.set(element, snapshot);
      this.cachedByteSize += this.computeEntryMemory(element, snapshot);
    }
    this.cachedByteSize = Math.max(BASE_OVERHEAD_BYTES, this.cachedByteSize);
  }

  /**
   * Serializes the VectorSetData into a compact framed binary payload:
   * - Header (24B):
   *   [4B magic 'VSET'][1B version=1][1B flags=0][1B metricCode][1B quantCode]
   *   [4B uint32LE dim][4B uint32LE inputDim][4B uint32LE reduceDim][4B uint32LE count]
   * - Per-element record (count times):
   *   [4B uint32LE nameLen][name UTF-8][quantized vector bytes][1B hasAttr][optional: 4B attrLen + attr UTF-8]
   */
  public serialize(): Buffer {
    const chunks: Buffer[] = [];
    const header = Buffer.allocUnsafe(VSET_HEADER_BYTES);
    header.write(VSET_BINARY_MAGIC, 0, 4, 'ascii');
    header[4] = VSET_BINARY_VERSION;
    header[5] = 0;
    header[6] = METRIC_TO_CODE[this._metric];
    header[7] = QUANT_TO_CODE[this._quantization];
    header.writeUInt32LE(this._dim, 8);
    header.writeUInt32LE(this._inputDim, 12);
    header.writeUInt32LE(this._reduceDim, 16);
    header.writeUInt32LE(this.entries.size, 20);
    chunks.push(header);

    const binByteLen = Math.ceil(this._dim / 8);

    for (const [element, entry] of this.entries.entries()) {
      const nameBuf = Buffer.from(element, 'utf8');
      const attrBuf = entry.attrJson !== null ? Buffer.from(entry.attrJson, 'utf8') : null;

      let vecPayloadSize = 0;
      if (this._quantization === 'NOQUANT') vecPayloadSize = this._dim * 4;
      else if (this._quantization === 'Q8') vecPayloadSize = 8 + this._dim;
      else vecPayloadSize = binByteLen;

      const attrFrameSize = attrBuf ? 1 + 4 + attrBuf.length : 1;
      const rec = Buffer.allocUnsafe(4 + nameBuf.length + vecPayloadSize + attrFrameSize);
      let pos = 0;

      rec.writeUInt32LE(nameBuf.length, pos);
      pos += 4;
      nameBuf.copy(rec, pos);
      pos += nameBuf.length;

      if (this._quantization === 'NOQUANT') {
        const f32 = entry.f32!;
        for (let i = 0; i < this._dim; i++) {
          rec.writeFloatLE(f32[i]!, pos);
          pos += 4;
        }
      } else if (this._quantization === 'Q8') {
        rec.writeDoubleLE(entry.q8Scale ?? 0, pos);
        pos += 8;
        const q8 = entry.q8!;
        for (let i = 0; i < this._dim; i++) {
          rec.writeInt8(q8[i]!, pos);
          pos += 1;
        }
      } else {
        const bin = entry.bin!;
        rec.set(bin, pos);
        pos += binByteLen;
      }

      if (attrBuf) {
        rec[pos++] = 1;
        rec.writeUInt32LE(attrBuf.length, pos);
        pos += 4;
        attrBuf.copy(rec, pos);
      } else {
        rec[pos++] = 0;
      }

      chunks.push(rec);
    }

    return Buffer.concat(chunks);
  }

  public toBinary(): Buffer {
    return this.serialize();
  }

  public static deserialize(buf: Buffer): VectorSetData {
    if (!Buffer.isBuffer(buf) || buf.length < VSET_HEADER_BYTES) {
      throw new Error('Invalid VectorSet binary payload: buffer too short');
    }

    const magic = buf.toString('ascii', 0, 4);
    if (magic !== VSET_BINARY_MAGIC) {
      throw new Error(`Invalid VectorSet binary payload: bad magic '${magic}'`);
    }

    const version = buf[4]!;
    if (version !== VSET_BINARY_VERSION) {
      throw new Error(`Unsupported VectorSet binary version: ${version}`);
    }

    if (buf[5] !== 0) {
      throw new Error(`Invalid VectorSet binary payload: unsupported flags ${buf[5]}`);
    }

    const metricCode = buf[6]!;
    const quantCode = buf[7]!;
    const metric = CODE_TO_METRIC[metricCode];
    const quantization = CODE_TO_QUANT[quantCode];
    if (!metric) {
      throw new Error(`Invalid VectorSet binary payload: unknown metric code ${metricCode}`);
    }
    if (!quantization) {
      throw new Error(`Invalid VectorSet binary payload: unknown quantization code ${quantCode}`);
    }

    const dim = buf.readUInt32LE(8);
    const inputDim = buf.readUInt32LE(12);
    const reduceDim = buf.readUInt32LE(16);
    const count = buf.readUInt32LE(20);

    if (count > 0 && dim === 0) {
      throw new Error('Invalid VectorSet binary payload: non-empty vector set cannot have dim 0');
    }
    if (dim > 0) {
      if (reduceDim > 0) {
        if (reduceDim !== dim || inputDim <= dim) {
          throw new Error('Invalid VectorSet binary payload: inconsistent REDUCE dimensions');
        }
      } else if (inputDim !== dim) {
        throw new Error('Invalid VectorSet binary payload: dim and inputDim mismatch');
      }
    }

    const perEntryVecBytes =
      quantization === 'NOQUANT'
        ? dim * 4
        : quantization === 'Q8'
          ? 8 + dim
          : Math.ceil(dim / 8);
    const minBytesPerRecord = 4 + perEntryVecBytes + 1;
    if (count * minBytesPerRecord > buf.length - VSET_HEADER_BYTES) {
      throw new Error('Invalid VectorSet binary payload: entry count exceeds remaining buffer bounds');
    }

    const vset = new VectorSetData({
      metric,
      quantization,
      reduceDim: reduceDim > 0 ? reduceDim : undefined,
      dim: dim > 0 ? dim : undefined,
      inputDim: inputDim > 0 ? inputDim : undefined,
    });
    if (dim > 0) {
      vset.metricLocked = true;
      vset.quantLocked = true;
      vset.reduceLocked = true;
    }

    let pos = VSET_HEADER_BYTES;
    const binByteLen = Math.ceil(dim / 8);

    for (let idx = 0; idx < count; idx++) {
      if (pos + 4 > buf.length) {
        throw new Error('Invalid VectorSet binary payload: truncated element name length');
      }
      const nameLen = buf.readUInt32LE(pos);
      pos += 4;
      if (pos + nameLen > buf.length) {
        throw new Error('Invalid VectorSet binary payload: truncated element name');
      }
      const element = buf.toString('utf8', pos, pos + nameLen);
      pos += nameLen;

      if (vset.entries.has(element)) {
        throw new Error(`Invalid VectorSet binary payload: duplicate element '${element}'`);
      }

      if (pos + perEntryVecBytes > buf.length) {
        throw new Error('Invalid VectorSet binary payload: truncated vector payload');
      }

      let stored: StoredVectorEntry;
      if (quantization === 'NOQUANT') {
        const f32 = new Float32Array(dim);
        let normSq = 0;
        for (let i = 0; i < dim; i++) {
          const val = buf.readFloatLE(pos);
          pos += 4;
          if (!Number.isFinite(val)) {
            throw new Error('Invalid VectorSet binary payload: non-finite float32 coordinate');
          }
          f32[i] = val;
          normSq += val * val;
        }
        stored = { f32, norm: Math.sqrt(normSq), attrJson: null, attrValue: undefined };
      } else if (quantization === 'Q8') {
        const scale = buf.readDoubleLE(pos);
        pos += 8;
        if (!Number.isFinite(scale) || scale < 0) {
          throw new Error('Invalid VectorSet binary payload: invalid Q8 scale');
        }
        const q8 = new Int8Array(dim);
        let normSq = 0;
        for (let i = 0; i < dim; i++) {
          const q = buf.readInt8(pos);
          pos += 1;
          q8[i] = q;
          const deq = q * scale;
          normSq += deq * deq;
        }
        stored = { q8, q8Scale: scale, norm: Math.sqrt(normSq), attrJson: null, attrValue: undefined };
      } else {
        const bin = new Uint8Array(binByteLen);
        bin.set(buf.subarray(pos, pos + binByteLen));
        pos += binByteLen;
        stored = { bin, norm: Math.sqrt(dim), attrJson: null, attrValue: undefined };
      }

      if (pos + 1 > buf.length) {
        throw new Error('Invalid VectorSet binary payload: missing attribute flag');
      }
      const hasAttr = buf[pos++]!;
      if (hasAttr !== 0 && hasAttr !== 1) {
        throw new Error(`Invalid VectorSet binary payload: invalid attribute flag ${hasAttr}`);
      }

      if (hasAttr === 1) {
        if (pos + 4 > buf.length) {
          throw new Error('Invalid VectorSet binary payload: truncated attribute length');
        }
        const attrLen = buf.readUInt32LE(pos);
        pos += 4;
        if (pos + attrLen > buf.length) {
          throw new Error('Invalid VectorSet binary payload: truncated attribute JSON');
        }
        const rawAttr = buf.toString('utf8', pos, pos + attrLen);
        pos += attrLen;
        const parsedAttr = parseVectorAttributes(rawAttr);
        if (!parsedAttr) {
          throw new Error('Invalid VectorSet binary payload: empty attribute string with flag=1');
        }
        stored.attrJson = parsedAttr.attrJson;
        stored.attrValue = parsedAttr.attrValue;
        vset.attributesCount++;
      }

      vset.entries.set(element, stored);
      vset.cachedByteSize += vset.computeEntryMemory(element, stored);
    }

    if (pos !== buf.length) {
      throw new Error('Invalid VectorSet binary payload: unexpected trailing bytes');
    }

    return vset;
  }

  public static fromBinary(buf: Buffer): VectorSetData {
    return VectorSetData.deserialize(buf);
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

  private encodeVector(
    vec: Float64Array,
    attrJson: string | null,
    attrValue: unknown
  ): StoredVectorEntry {
    const dim = this._dim;

    if (this._quantization === 'NOQUANT') {
      const f32 = new Float32Array(dim);
      let normSq = 0;
      for (let i = 0; i < dim; i++) {
        const val = Math.fround(vec[i]!);
        f32[i] = val;
        normSq += val * val;
      }
      return { f32, norm: Math.sqrt(normSq), attrJson, attrValue };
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
      return { q8, q8Scale: scale, norm: Math.sqrt(normSq), attrJson, attrValue };
    }

    // BIN (1-bit packed quantization: bit 1 -> +1, bit 0 -> -1)
    const byteLen = Math.ceil(dim / 8);
    const bin = new Uint8Array(byteLen);
    for (let i = 0; i < dim; i++) {
      if (vec[i]! >= 0) {
        bin[i >>> 3]! |= 1 << (i & 7);
      }
    }
    return { bin, norm: Math.sqrt(dim), attrJson, attrValue };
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
    const attrBytes =
      entry.attrJson !== null ? Buffer.byteLength(entry.attrJson, 'utf8') + ATTR_OVERHEAD_BYTES : 0;
    return Buffer.byteLength(element, 'utf8') + ENTRY_OVERHEAD_BYTES + payloadBytes + attrBytes;
  }
}
