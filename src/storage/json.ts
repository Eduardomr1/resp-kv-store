import { Buffer } from 'node:buffer';

const JSON_BINARY_MAGIC = 'RJSN';
const JSON_BINARY_VERSION = 1;
const JSON_BINARY_HEADER_BYTES = 10;

export type JsonPrimitive = string | number | boolean | null;
export type JsonValue = JsonPrimitive | JsonValue[] | { [key: string]: JsonValue };
export type JsonObject = { [key: string]: JsonValue };
export type JsonTypeName =
  | 'null'
  | 'boolean'
  | 'integer'
  | 'number'
  | 'string'
  | 'array'
  | 'object';

export interface JsonSetOptions {
  nx?: boolean;
  xx?: boolean;
}

export interface JsonFormatOptions {
  indent?: string;
  newline?: string;
  space?: string;
}

export type PathUnionItem =
  | { type: 'key'; key: string }
  | { type: 'index'; index: number };

export type PathSegment =
  | { type: 'key'; key: string }
  | { type: 'index'; index: number }
  | { type: 'slice'; start: number | null; end: number | null; step: number | null }
  | { type: 'union'; items: PathUnionItem[] }
  | { type: 'wildcard' }
  | { type: 'recursive_key'; key: string }
  | { type: 'recursive_wildcard' };

export interface ParsedJsonPath {
  normalized: string;
  segments: PathSegment[];
}

export interface PathTarget {
  parent: JsonObject | JsonValue[] | null;
  keyOrIndex: string | number | null;
  value: JsonValue;
}

export function isJsonObject(value: JsonValue): value is JsonObject {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

export function setOwnJsonProperty(obj: JsonObject, key: string, value: JsonValue): void {
  if (key === '__proto__') {
    Object.defineProperty(obj, key, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  } else {
    obj[key] = value;
  }
}

export function deepCloneJson<T extends JsonValue>(value: T): T {
  if (value === null || typeof value !== 'object') {
    return value;
  }
  if (Array.isArray(value)) {
    return value.map((item) => deepCloneJson(item)) as T;
  }
  const cloned: JsonObject = {};
  for (const key of Object.keys(value)) {
    setOwnJsonProperty(cloned, key, deepCloneJson(value[key]!));
  }
  return cloned as T;
}

export function parseJsonValue(raw: string): JsonValue {
  try {
    return JSON.parse(raw) as JsonValue;
  } catch {
    throw new Error('ERR invalid JSON payload');
  }
}

export function getJsonType(value: JsonValue): JsonTypeName {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'array';
  switch (typeof value) {
    case 'boolean':
      return 'boolean';
    case 'string':
      return 'string';
    case 'number':
      return Number.isInteger(value) ? 'integer' : 'number';
    default:
      return 'object';
  }
}

export function jsonDeepEqual(a: JsonValue, b: JsonValue): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== 'object' || typeof b !== 'object') {
    return false;
  }
  const aIsArray = Array.isArray(a);
  if (aIsArray !== Array.isArray(b)) return false;

  if (aIsArray && Array.isArray(b)) {
    if (a.length !== b.length) return false;
    for (let i = 0; i < a.length; i++) {
      if (!jsonDeepEqual(a[i]!, b[i]!)) return false;
    }
    return true;
  }

  const objA = a as JsonObject;
  const objB = b as JsonObject;
  const keysA = Object.keys(objA);
  const keysB = Object.keys(objB);
  if (keysA.length !== keysB.length) return false;

  for (const key of keysA) {
    if (!Object.hasOwn(objB, key)) return false;
    if (!jsonDeepEqual(objA[key]!, objB[key]!)) return false;
  }
  return true;
}

export function estimateJsonMemory(value: JsonValue): number {
  if (value === null || typeof value === 'boolean' || typeof value === 'number') {
    return 8;
  }
  if (typeof value === 'string') {
    return 24 + Buffer.byteLength(value, 'utf8');
  }
  if (Array.isArray(value)) {
    let total = 32 + value.length * 8;
    for (let i = 0; i < value.length; i++) {
      total += estimateJsonMemory(value[i]!);
    }
    return total;
  }
  let total = 48;
  for (const key of Object.keys(value)) {
    total += 24 + Buffer.byteLength(key, 'utf8') + estimateJsonMemory(value[key]!);
  }
  return total;
}

function renderFormattedJson(
  value: JsonValue,
  indent: string,
  newline: string,
  space: string,
  depth: number
): string {
  if (value === null || typeof value !== 'object') {
    return JSON.stringify(value);
  }

  if (Array.isArray(value)) {
    if (value.length === 0) return '[]';
    const childIndent = indent.repeat(depth + 1);
    const closeIndent = indent.repeat(depth);
    const items = value.map(
      (item) => `${childIndent}${renderFormattedJson(item, indent, newline, space, depth + 1)}`
    );
    return `[${newline}${items.join(`,${newline}`)}${newline}${closeIndent}]`;
  }

  const keys = Object.keys(value);
  if (keys.length === 0) return '{}';
  const childIndent = indent.repeat(depth + 1);
  const closeIndent = indent.repeat(depth);
  const entries = keys.map(
    (k) =>
      `${childIndent}${JSON.stringify(k)}:${space}${renderFormattedJson(
        value[k]!,
        indent,
        newline,
        space,
        depth + 1
      )}`
  );
  return `{${newline}${entries.join(`,${newline}`)}${newline}${closeIndent}}`;
}

export function formatJsonValue(value: JsonValue, format?: JsonFormatOptions): string {
  if (
    !format ||
    (format.indent === undefined && format.newline === undefined && format.space === undefined)
  ) {
    return JSON.stringify(value);
  }
  return renderFormattedJson(
    value,
    format.indent ?? '',
    format.newline ?? '',
    format.space ?? '',
    0
  );
}

/**
 * Normalizes legacy root ('.' or '') and relative dot/bracket paths into
 * canonical '$'-rooted JSONPath expressions.
 */
export function normalizeJsonPath(rawPath?: string): string {
  if (rawPath === undefined || rawPath === '' || rawPath === '.') {
    return '$';
  }
  if (rawPath.startsWith('$')) {
    return rawPath;
  }
  if (rawPath.startsWith('.') || rawPath.startsWith('[')) {
    return `$${rawPath}`;
  }
  return `$.${rawPath}`;
}

function parseQuotedString(input: string, startIdx: number, rawPath: string): { value: string; nextIdx: number } {
  const quote = input[startIdx]!;
  let i = startIdx + 1;
  let result = '';

  while (i < input.length) {
    const ch = input[i]!;
    if (ch === '\\') {
      i++;
      if (i >= input.length) {
        throw new Error(`ERR invalid JSONPath '${rawPath}'`);
      }
      const esc = input[i]!;
      switch (esc) {
        case '\\':
        case "'":
        case '"':
          result += esc;
          break;
        case 'n':
          result += '\n';
          break;
        case 'r':
          result += '\r';
          break;
        case 't':
          result += '\t';
          break;
        default:
          result += esc;
          break;
      }
      i++;
      continue;
    }
    if (ch === quote) {
      return { value: result, nextIdx: i + 1 };
    }
    result += ch;
    i++;
  }

  throw new Error(`ERR invalid JSONPath '${rawPath}'`);
}

function readIdentifier(input: string, startIdx: number): { ident: string; nextIdx: number } {
  let i = startIdx;
  while (i < input.length) {
    const ch = input[i]!;
    if (
      ch === '.' ||
      ch === '[' ||
      ch === ']' ||
      ch === '*' ||
      ch === ' ' ||
      ch === '\t' ||
      ch === '\r' ||
      ch === '\n' ||
      ch === "'" ||
      ch === '"'
    ) {
      break;
    }
    i++;
  }
  return { ident: input.slice(startIdx, i), nextIdx: i };
}

function parseOptionalInt(raw: string, rawPath: string): number | null {
  const trimmed = raw.trim();
  if (trimmed === '') return null;
  if (!/^[+-]?\d+$/.test(trimmed)) {
    throw new Error(`ERR invalid JSONPath '${rawPath}'`);
  }
  const num = Number(trimmed);
  if (!Number.isSafeInteger(num)) {
    throw new Error(`ERR invalid JSONPath '${rawPath}'`);
  }
  return num;
}

function parseBracketSegment(
  input: string,
  startIdx: number,
  rawPath: string
): { segment: PathSegment; nextIdx: number } {
  let i = startIdx + 1; // skip '['
  while (i < input.length && (input[i] === ' ' || input[i] === '\t')) i++;

  if (i >= input.length || input[i] === ']') {
    throw new Error(`ERR invalid JSONPath '${rawPath}'`);
  }

  // Wildcard [*]
  if (input[i] === '*') {
    i++;
    while (i < input.length && (input[i] === ' ' || input[i] === '\t')) i++;
    if (i >= input.length || input[i] !== ']') {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    return { segment: { type: 'wildcard' }, nextIdx: i + 1 };
  }

  // Scan bracket items or slice parts while respecting quoted strings
  const items: Array<{ kind: 'quoted'; value: string } | { kind: 'raw'; value: string }> = [];
  let hasComma = false;
  let hasColon = false;

  while (i < input.length) {
    while (i < input.length && (input[i] === ' ' || input[i] === '\t')) i++;
    if (i >= input.length) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }

    if (input[i] === "'" || input[i] === '"') {
      const parsed = parseQuotedString(input, i, rawPath);
      items.push({ kind: 'quoted', value: parsed.value });
      i = parsed.nextIdx;
      while (i < input.length && (input[i] === ' ' || input[i] === '\t')) i++;
      if (input[i] === ',') {
        hasComma = true;
        i++;
        continue;
      }
      if (input[i] === ']') {
        i++;
        break;
      }
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }

    // Raw token up to ',', ':', or ']'
    const tokenStart = i;
    while (
      i < input.length &&
      input[i] !== ',' &&
      input[i] !== ':' &&
      input[i] !== ']' &&
      input[i] !== '['
    ) {
      i++;
    }
    if (i >= input.length || input[i] === '[') {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }

    const delim = input[i]!;
    if (delim === ':') {
      hasColon = true;
      break;
    }

    const token = input.slice(tokenStart, i).trim();
    if (token.length === 0) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    items.push({ kind: 'raw', value: token });

    if (delim === ',') {
      hasComma = true;
      i++;
      continue;
    }
    if (delim === ']') {
      i++;
      break;
    }
  }

  if (hasColon) {
    if (hasComma || items.length > 0) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    // Re-parse full slice expression from startIdx + 1 up to ']'
    const closeIdx = input.indexOf(']', startIdx + 1);
    if (closeIdx === -1) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    const sliceBody = input.slice(startIdx + 1, closeIdx);
    const parts = sliceBody.split(':');
    if (parts.length < 2 || parts.length > 3) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    const start = parseOptionalInt(parts[0]!, rawPath);
    const end = parseOptionalInt(parts[1]!, rawPath);
    const step = parts.length === 3 ? parseOptionalInt(parts[2]!, rawPath) : null;
    if (step === 0) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    return { segment: { type: 'slice', start, end, step }, nextIdx: closeIdx + 1 };
  }

  if (items.length === 0) {
    throw new Error(`ERR invalid JSONPath '${rawPath}'`);
  }

  if (!hasComma && items.length === 1) {
    const only = items[0]!;
    if (only.kind === 'quoted') {
      return { segment: { type: 'key', key: only.value }, nextIdx: i };
    }
    const index = parseOptionalInt(only.value, rawPath);
    if (index === null) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    return { segment: { type: 'index', index }, nextIdx: i };
  }

  const unionItems: PathUnionItem[] = items.map((item) => {
    if (item.kind === 'quoted') {
      return { type: 'key', key: item.value };
    }
    const index = parseOptionalInt(item.value, rawPath);
    if (index === null) {
      throw new Error(`ERR invalid JSONPath '${rawPath}'`);
    }
    return { type: 'index', index };
  });

  return { segment: { type: 'union', items: unionItems }, nextIdx: i };
}

export function parseJsonPath(rawPath?: string): ParsedJsonPath {
  const normalized = normalizeJsonPath(rawPath);
  const label = rawPath ?? '$';
  if (normalized[0] !== '$') {
    throw new Error(`ERR invalid JSONPath '${label}'`);
  }

  const segments: PathSegment[] = [];
  let i = 1;

  while (i < normalized.length) {
    if (normalized.startsWith('..', i)) {
      i += 2;
      if (i >= normalized.length || normalized[i] === '.') {
        throw new Error(`ERR invalid JSONPath '${label}'`);
      }
      if (normalized[i] === '*') {
        segments.push({ type: 'recursive_wildcard' });
        i++;
      } else if (normalized[i] === '[') {
        const parsed = parseBracketSegment(normalized, i, label);
        if (parsed.segment.type === 'key') {
          segments.push({ type: 'recursive_key', key: parsed.segment.key });
        } else if (parsed.segment.type === 'wildcard') {
          segments.push({ type: 'recursive_wildcard' });
        } else {
          segments.push({ type: 'recursive_wildcard' });
          segments.push(parsed.segment);
        }
        i = parsed.nextIdx;
      } else {
        const { ident, nextIdx } = readIdentifier(normalized, i);
        if (ident.length === 0) {
          throw new Error(`ERR invalid JSONPath '${label}'`);
        }
        segments.push({ type: 'recursive_key', key: ident });
        i = nextIdx;
      }
      continue;
    }

    if (normalized[i] === '.') {
      i++;
      if (i >= normalized.length) {
        throw new Error(`ERR invalid JSONPath '${label}'`);
      }
      if (normalized[i] === '*') {
        segments.push({ type: 'wildcard' });
        i++;
      } else {
        const { ident, nextIdx } = readIdentifier(normalized, i);
        if (ident.length === 0) {
          throw new Error(`ERR invalid JSONPath '${label}'`);
        }
        segments.push({ type: 'key', key: ident });
        i = nextIdx;
      }
      continue;
    }

    if (normalized[i] === '[') {
      const parsed = parseBracketSegment(normalized, i, label);
      segments.push(parsed.segment);
      i = parsed.nextIdx;
      continue;
    }

    throw new Error(`ERR invalid JSONPath '${label}'`);
  }

  return { normalized, segments };
}

function collectSliceIndices(
  length: number,
  start: number | null,
  end: number | null,
  step: number | null
): number[] {
  const s = step ?? 1;
  const indices: number[] = [];
  if (length === 0) return indices;

  if (s > 0) {
    let from = start === null ? 0 : start < 0 ? length + start : start;
    let to = end === null ? length : end < 0 ? length + end : end;
    if (from < 0) from = 0;
    if (to > length) to = length;
    for (let idx = from; idx < to; idx += s) {
      indices.push(idx);
    }
  } else {
    let from = start === null ? length - 1 : start < 0 ? length + start : start;
    let to = end === null ? -1 : end < 0 ? length + end : end;
    if (from >= length) from = length - 1;
    if (to < -1) to = -1;
    for (let idx = from; idx > to; idx += s) {
      indices.push(idx);
    }
  }

  return indices;
}

function visitRecursiveKey(node: JsonValue, key: string, out: PathTarget[]): void {
  if (isJsonObject(node)) {
    if (Object.hasOwn(node, key)) {
      out.push({ parent: node, keyOrIndex: key, value: node[key]! });
    }
    for (const k of Object.keys(node)) {
      visitRecursiveKey(node[k]!, key, out);
    }
  } else if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i++) {
      visitRecursiveKey(node[i]!, key, out);
    }
  }
}

function visitRecursiveWildcard(node: JsonValue, out: PathTarget[]): void {
  if (isJsonObject(node)) {
    for (const k of Object.keys(node)) {
      const child = node[k]!;
      out.push({ parent: node, keyOrIndex: k, value: child });
      visitRecursiveWildcard(child, out);
    }
  } else if (Array.isArray(node)) {
    for (let i = 0; i < node.length; i++) {
      const child = node[i]!;
      out.push({ parent: node, keyOrIndex: i, value: child });
      visitRecursiveWildcard(child, out);
    }
  }
}

export function resolveTargets(root: JsonValue, segments: PathSegment[]): PathTarget[] {
  let current: PathTarget[] = [{ parent: null, keyOrIndex: null, value: root }];

  for (const seg of segments) {
    const next: PathTarget[] = [];

    for (const target of current) {
      const val = target.value;

      switch (seg.type) {
        case 'key':
          if (isJsonObject(val) && Object.hasOwn(val, seg.key)) {
            next.push({ parent: val, keyOrIndex: seg.key, value: val[seg.key]! });
          }
          break;

        case 'index':
          if (Array.isArray(val)) {
            const idx = seg.index < 0 ? val.length + seg.index : seg.index;
            if (idx >= 0 && idx < val.length) {
              next.push({ parent: val, keyOrIndex: idx, value: val[idx]! });
            }
          }
          break;

        case 'slice':
          if (Array.isArray(val)) {
            const indices = collectSliceIndices(val.length, seg.start, seg.end, seg.step);
            for (const idx of indices) {
              next.push({ parent: val, keyOrIndex: idx, value: val[idx]! });
            }
          }
          break;

        case 'union':
          for (const item of seg.items) {
            if (item.type === 'key' && isJsonObject(val) && Object.hasOwn(val, item.key)) {
              next.push({ parent: val, keyOrIndex: item.key, value: val[item.key]! });
            } else if (item.type === 'index' && Array.isArray(val)) {
              const idx = item.index < 0 ? val.length + item.index : item.index;
              if (idx >= 0 && idx < val.length) {
                next.push({ parent: val, keyOrIndex: idx, value: val[idx]! });
              }
            }
          }
          break;

        case 'wildcard':
          if (Array.isArray(val)) {
            for (let i = 0; i < val.length; i++) {
              next.push({ parent: val, keyOrIndex: i, value: val[i]! });
            }
          } else if (isJsonObject(val)) {
            for (const k of Object.keys(val)) {
              next.push({ parent: val, keyOrIndex: k, value: val[k]! });
            }
          }
          break;

        case 'recursive_key':
          visitRecursiveKey(val, seg.key, next);
          break;

        case 'recursive_wildcard':
          visitRecursiveWildcard(val, next);
          break;
      }
    }

    current = next;
    if (current.length === 0) break;
  }

  return current;
}

/**
 * RedisJSON-compatible in-memory JSON document supporting normalized JSONPath
 * resolution, atomic in-place mutations, and compact binary persistence.
 */
export class JsonDocument {
  private data: JsonValue;
  private cachedByteSize: number;

  constructor(initialValue: JsonValue = {}) {
    this.data = deepCloneJson(initialValue);
    this.cachedByteSize = 64 + estimateJsonMemory(this.data);
  }

  public static fromJSON(raw: string): JsonDocument {
    return new JsonDocument(parseJsonValue(raw));
  }

  public get byteSize(): number {
    return this.cachedByteSize;
  }

  private refreshByteSize(): void {
    this.cachedByteSize = 64 + estimateJsonMemory(this.data);
  }

  public getRoot(): JsonValue {
    return deepCloneJson(this.data);
  }

  public replaceRoot(value: JsonValue): void {
    this.data = deepCloneJson(value);
    this.refreshByteSize();
  }

  public clone(): JsonDocument {
    return new JsonDocument(this.data);
  }

  public toJsonString(format?: JsonFormatOptions): string {
    return formatJsonValue(this.data, format);
  }

  protected resolve(path?: string): { parsed: ParsedJsonPath; targets: PathTarget[] } {
    const parsed = parseJsonPath(path);
    const targets = resolveTargets(this.data, parsed.segments);
    return { parsed, targets };
  }

  protected replaceTargetValue(target: PathTarget, newValue: JsonValue): void {
    if (target.parent === null) {
      this.data = newValue;
    } else if (Array.isArray(target.parent) && typeof target.keyOrIndex === 'number') {
      target.parent[target.keyOrIndex] = newValue;
    } else if (!Array.isArray(target.parent) && typeof target.keyOrIndex === 'string') {
      setOwnJsonProperty(target.parent, target.keyOrIndex, newValue);
    }
    target.value = newValue;
  }

  public get(path?: string): JsonValue[] {
    const { targets } = this.resolve(path);
    return targets.map((t) => deepCloneJson(t.value));
  }

  public formatGetSingle(path: string, format?: JsonFormatOptions): string {
    return formatJsonValue(this.get(path), format);
  }

  public formatGetMulti(paths: string[], format?: JsonFormatOptions): string {
    const combined: JsonObject = {};
    for (const p of paths) {
      setOwnJsonProperty(combined, p, this.get(p));
    }
    return formatJsonValue(combined, format);
  }

  public set(path: string, value: JsonValue, options: JsonSetOptions = {}): boolean {
    if (options.nx && options.xx) {
      throw new Error('ERR syntax error');
    }

    const parsed = parseJsonPath(path);
    if (parsed.segments.length === 0) {
      if (options.nx) return false;
      this.data = deepCloneJson(value);
      this.refreshByteSize();
      return true;
    }

    const parentSegments = parsed.segments.slice(0, -1);
    const lastSeg = parsed.segments[parsed.segments.length - 1]!;

    if (lastSeg.type === 'key') {
      const parents = resolveTargets(this.data, parentSegments);
      let updated = 0;

      for (const p of parents) {
        if (!isJsonObject(p.value)) continue;
        const exists = Object.hasOwn(p.value, lastSeg.key);
        if (options.nx && exists) continue;
        if (options.xx && !exists) continue;
        setOwnJsonProperty(p.value, lastSeg.key, deepCloneJson(value));
        updated++;
      }

      if (updated > 0) this.refreshByteSize();
      return updated > 0;
    }

    // For index, recursive_key, wildcard, slice, or union: targets must already exist
    if (options.nx) {
      return false;
    }

    const targets = resolveTargets(this.data, parsed.segments);
    if (targets.length === 0) return false;

    for (const t of targets) {
      this.replaceTargetValue(t, deepCloneJson(value));
    }
    this.refreshByteSize();
    return true;
  }

  public del(path: string = '$'): number {
    const parsed = parseJsonPath(path);
    if (parsed.segments.length === 0) {
      return 1;
    }

    const targets = resolveTargets(this.data, parsed.segments);
    if (targets.length === 0) return 0;

    let deleted = 0;
    const arrayDeletes = new Map<JsonValue[], Set<number>>();

    for (const t of targets) {
      if (t.parent === null) continue;
      if (Array.isArray(t.parent) && typeof t.keyOrIndex === 'number') {
        let idxSet = arrayDeletes.get(t.parent);
        if (!idxSet) {
          idxSet = new Set();
          arrayDeletes.set(t.parent, idxSet);
        }
        idxSet.add(t.keyOrIndex);
      } else if (!Array.isArray(t.parent) && typeof t.keyOrIndex === 'string') {
        if (Object.hasOwn(t.parent, t.keyOrIndex)) {
          delete t.parent[t.keyOrIndex];
          deleted++;
        }
      }
    }

    for (const [arr, idxSet] of arrayDeletes.entries()) {
      const sorted = Array.from(idxSet).sort((a, b) => b - a);
      for (const idx of sorted) {
        if (idx >= 0 && idx < arr.length) {
          arr.splice(idx, 1);
          deleted++;
        }
      }
    }

    if (deleted > 0) this.refreshByteSize();
    return deleted;
  }

  public clear(path: string = '$'): number {
    const { targets } = this.resolve(path);
    let cleared = 0;

    for (const t of targets) {
      if (Array.isArray(t.value)) {
        if (t.value.length > 0) {
          t.value.length = 0;
          cleared++;
        }
      } else if (isJsonObject(t.value)) {
        const keys = Object.keys(t.value);
        if (keys.length > 0) {
          for (const k of keys) {
            delete t.value[k];
          }
          cleared++;
        }
      } else if (typeof t.value === 'number' && t.value !== 0) {
        this.replaceTargetValue(t, 0);
        cleared++;
      }
    }

    if (cleared > 0) this.refreshByteSize();
    return cleared;
  }

  public type(path: string = '$'): JsonTypeName[] {
    const { targets } = this.resolve(path);
    return targets.map((t) => getJsonType(t.value));
  }

  private applyNumericOp(
    path: string,
    operand: number,
    op: (current: number, operand: number) => number
  ): Array<number | null> {
    if (!Number.isFinite(operand)) {
      throw new Error('ERR value is not a valid finite float');
    }

    const { targets } = this.resolve(path);
    const computed: Array<{ target: PathTarget; next: number } | null> = [];

    // Pre-validate all numeric updates before mutating so overflow is atomic
    for (const t of targets) {
      if (typeof t.value === 'number') {
        const next = op(t.value, operand);
        if (!Number.isFinite(next)) {
          throw new Error('ERR result is not a finite number');
        }
        computed.push({ target: t, next });
      } else {
        computed.push(null);
      }
    }

    const results: Array<number | null> = [];
    let mutated = false;
    for (const item of computed) {
      if (item === null) {
        results.push(null);
      } else {
        this.replaceTargetValue(item.target, item.next);
        results.push(item.next);
        mutated = true;
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public numIncrBy(path: string, increment: number): Array<number | null> {
    return this.applyNumericOp(path, increment, (cur, inc) => cur + inc);
  }

  public numMultBy(path: string, multiplier: number): Array<number | null> {
    return this.applyNumericOp(path, multiplier, (cur, mul) => cur * mul);
  }

  public toggle(path: string = '$'): Array<boolean | null> {
    const { targets } = this.resolve(path);
    const results: Array<boolean | null> = [];
    let mutated = false;

    for (const t of targets) {
      if (typeof t.value === 'boolean') {
        const next = !t.value;
        this.replaceTargetValue(t, next);
        results.push(next);
        mutated = true;
      } else {
        results.push(null);
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public strAppend(path: string = '$', suffix: string): Array<number | null> {
    const { targets } = this.resolve(path);
    const results: Array<number | null> = [];
    let mutated = false;

    for (const t of targets) {
      if (typeof t.value === 'string') {
        const next = t.value + suffix;
        this.replaceTargetValue(t, next);
        results.push(next.length);
        mutated = true;
      } else {
        results.push(null);
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public strLen(path: string = '$'): Array<number | null> {
    const { targets } = this.resolve(path);
    return targets.map((t) => (typeof t.value === 'string' ? t.value.length : null));
  }

  public arrAppend(path: string, ...values: JsonValue[]): Array<number | null> {
    const { targets } = this.resolve(path);
    const results: Array<number | null> = [];
    let mutated = false;

    for (const t of targets) {
      if (Array.isArray(t.value)) {
        for (const v of values) {
          t.value.push(deepCloneJson(v));
        }
        results.push(t.value.length);
        if (values.length > 0) mutated = true;
      } else {
        results.push(null);
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public arrIndex(
    path: string,
    value: JsonValue,
    start: number = 0,
    stop: number = 0
  ): Array<number | null> {
    if (!Number.isInteger(start) || !Number.isInteger(stop)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const { targets } = this.resolve(path);
    return targets.map((t) => {
      if (!Array.isArray(t.value)) return null;
      const arr = t.value;
      const len = arr.length;
      if (len === 0) return -1;

      const from = start < 0 ? Math.max(0, len + start) : Math.min(start, len);
      const to =
        stop === 0 ? len : stop < 0 ? Math.max(0, len + stop) : Math.min(stop, len);

      for (let i = from; i < to; i++) {
        if (jsonDeepEqual(arr[i]!, value)) {
          return i;
        }
      }
      return -1;
    });
  }

  public arrInsert(path: string, index: number, ...values: JsonValue[]): Array<number | null> {
    if (!Number.isInteger(index)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const { targets } = this.resolve(path);
    const plans: Array<{ arr: JsonValue[]; insertAt: number } | null> = [];

    for (const t of targets) {
      if (!Array.isArray(t.value)) {
        plans.push(null);
        continue;
      }
      const arr = t.value;
      const insertAt = index < 0 ? arr.length + index : index;
      if (insertAt < 0 || insertAt > arr.length) {
        throw new Error('ERR index out of range');
      }
      plans.push({ arr, insertAt });
    }

    const results: Array<number | null> = [];
    let mutated = false;
    for (const plan of plans) {
      if (plan === null) {
        results.push(null);
      } else {
        const cloned = values.map((v) => deepCloneJson(v));
        plan.arr.splice(plan.insertAt, 0, ...cloned);
        results.push(plan.arr.length);
        if (cloned.length > 0) mutated = true;
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public arrLen(path: string = '$'): Array<number | null> {
    const { targets } = this.resolve(path);
    return targets.map((t) => (Array.isArray(t.value) ? t.value.length : null));
  }

  public arrPop(path: string = '$', index: number = -1): Array<JsonValue | undefined> {
    if (!Number.isInteger(index)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const { targets } = this.resolve(path);
    const results: Array<JsonValue | undefined> = [];
    let mutated = false;

    for (const t of targets) {
      if (!Array.isArray(t.value) || t.value.length === 0) {
        results.push(undefined);
        continue;
      }
      const arr = t.value;
      let idx = index < 0 ? arr.length + index : index;
      if (idx < 0) idx = 0;
      if (idx >= arr.length) idx = arr.length - 1;
      const [popped] = arr.splice(idx, 1);
      results.push(popped);
      mutated = true;
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public arrTrim(path: string, start: number, stop: number): Array<number | null> {
    if (!Number.isInteger(start) || !Number.isInteger(stop)) {
      throw new Error('ERR value is not an integer or out of range');
    }

    const { targets } = this.resolve(path);
    const results: Array<number | null> = [];
    let mutated = false;

    for (const t of targets) {
      if (!Array.isArray(t.value)) {
        results.push(null);
        continue;
      }
      const arr = t.value;
      const len = arr.length;
      if (len === 0) {
        results.push(0);
        continue;
      }

      const s = start < 0 ? Math.max(0, len + start) : start;
      const e = stop < 0 ? len + stop : Math.min(stop, len - 1);

      if (s > e || s >= len || e < 0) {
        arr.length = 0;
        mutated = true;
        results.push(0);
      } else {
        if (s > 0 || e < len - 1) {
          const kept = arr.slice(s, e + 1);
          arr.splice(0, len, ...kept);
          mutated = true;
        }
        results.push(arr.length);
      }
    }

    if (mutated) this.refreshByteSize();
    return results;
  }

  public objKeys(path: string = '$'): Array<string[] | null> {
    const { targets } = this.resolve(path);
    return targets.map((t) => (isJsonObject(t.value) ? Object.keys(t.value) : null));
  }

  public objLen(path: string = '$'): Array<number | null> {
    const { targets } = this.resolve(path);
    return targets.map((t) => (isJsonObject(t.value) ? Object.keys(t.value).length : null));
  }

  /**
   * Serializes the document into a compact framed UTF-8 binary payload:
   * [4B magic 'RJSN'][1B version=1][1B flags=0][4B uint32LE payloadLen][UTF-8 JSON]
   */
  public serialize(): Buffer {
    const jsonBytes = Buffer.from(JSON.stringify(this.data), 'utf8');
    const out = Buffer.allocUnsafe(JSON_BINARY_HEADER_BYTES + jsonBytes.length);
    out.write(JSON_BINARY_MAGIC, 0, 4, 'ascii');
    out[4] = JSON_BINARY_VERSION;
    out[5] = 0;
    out.writeUInt32LE(jsonBytes.length, 6);
    jsonBytes.copy(out, JSON_BINARY_HEADER_BYTES);
    return out;
  }

  public toBinary(): Buffer {
    return this.serialize();
  }

  public static deserialize(buf: Buffer): JsonDocument {
    if (!Buffer.isBuffer(buf) || buf.length < JSON_BINARY_HEADER_BYTES) {
      throw new Error('Invalid JsonDocument binary payload: buffer too short');
    }

    const magic = buf.toString('ascii', 0, 4);
    if (magic !== JSON_BINARY_MAGIC) {
      throw new Error(`Invalid JsonDocument binary payload: bad magic '${magic}'`);
    }

    const version = buf[4];
    if (version !== JSON_BINARY_VERSION) {
      throw new Error(`Unsupported JsonDocument binary version: ${version}`);
    }

    if (buf[5] !== 0) {
      throw new Error(`Invalid JsonDocument binary payload: unsupported flags ${buf[5]}`);
    }

    const payloadLen = buf.readUInt32LE(6);
    if (JSON_BINARY_HEADER_BYTES + payloadLen !== buf.length) {
      throw new Error(
        `Invalid JsonDocument binary payload: length mismatch (expected ${JSON_BINARY_HEADER_BYTES + payloadLen}, got ${buf.length})`
      );
    }

    const rawJson = buf.toString('utf8', JSON_BINARY_HEADER_BYTES, buf.length);
    return JsonDocument.fromJSON(rawJson);
  }

  public static fromBinary(buf: Buffer): JsonDocument {
    return JsonDocument.deserialize(buf);
  }
}
