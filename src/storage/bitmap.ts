/**
 * Redis Bitmap Operations Helper
 * Implements byte-level bit manipulation, fast Hamming weight popcount,
 * bitpos searches, and bitwise operations (AND, OR, XOR, NOT).
 */

export class BitmapHelper {
  /**
   * Sets bit at offset to value (0 or 1).
   * Big-endian bit ordering: bit 0 is the most significant bit (0x80) of byte 0.
   * Expands buffer if offset exceeds current buffer capacity.
   */
  public static setBit(
    source: Buffer,
    offset: number,
    value: 0 | 1
  ): { buffer: Buffer; oldBit: 0 | 1 } {
    if (offset < 0) {
      throw new Error('ERR bit offset is not an integer or out of range');
    }

    const byteIndex = Math.floor(offset / 8);
    const bitOffset = 7 - (offset % 8);
    const mask = 1 << bitOffset;

    let target = source;
    if (byteIndex >= source.length) {
      target = Buffer.alloc(byteIndex + 1);
      source.copy(target, 0, 0, source.length);
    }

    const oldByte = target[byteIndex];
    const oldBit: 0 | 1 = (oldByte & mask) !== 0 ? 1 : 0;

    if (value === 1) {
      target[byteIndex] = oldByte | mask;
    } else {
      target[byteIndex] = oldByte & ~mask;
    }

    return { buffer: target, oldBit };
  }

  /**
   * Gets bit at offset (0 or 1).
   */
  public static getBit(source: Buffer, offset: number): 0 | 1 {
    if (offset < 0) {
      throw new Error('ERR bit offset is not an integer or out of range');
    }

    const byteIndex = Math.floor(offset / 8);
    if (byteIndex >= source.length) {
      return 0;
    }

    const bitOffset = 7 - (offset % 8);
    const mask = 1 << bitOffset;
    return (source[byteIndex] & mask) !== 0 ? 1 : 0;
  }

  /**
   * Computes population count (Hamming weight) of set bits in byte range.
   */
  public static bitCount(source: Buffer, start?: number, end?: number): number {
    if (source.length === 0) return 0;

    let s = start !== undefined ? start : 0;
    let e = end !== undefined ? end : source.length - 1;

    // Normalizes negative indices
    if (s < 0) s = source.length + s;
    if (e < 0) e = source.length + e;
    s = Math.max(0, s);
    e = Math.min(source.length - 1, e);

    if (s > e || s >= source.length) {
      return 0;
    }

    let count = 0;
    for (let i = s; i <= e; i++) {
      let byte = source[i];
      // 8-bit popcount using Kernighan's bit trick
      while (byte > 0) {
        byte &= byte - 1;
        count++;
      }
    }

    return count;
  }

  /**
   * Finds the first position of bit (0 or 1) in byte range.
   * Returns -1 if not found.
   */
  public static bitPos(
    source: Buffer,
    bit: 0 | 1,
    start?: number,
    end?: number
  ): number {
    if (source.length === 0) {
      return bit === 0 ? 0 : -1;
    }

    let s = start !== undefined ? start : 0;
    let e = end !== undefined ? end : source.length - 1;

    if (s < 0) s = source.length + s;
    if (e < 0) e = source.length + e;
    s = Math.max(0, s);
    e = Math.min(source.length - 1, e);

    if (s > e || s >= source.length) {
      return -1;
    }

    for (let i = s; i <= e; i++) {
      const byte = source[i];
      if (bit === 1 && byte === 0) continue;
      if (bit === 0 && byte === 0xff) continue;

      for (let b = 7; b >= 0; b--) {
        const currentBit: 0 | 1 = (byte & (1 << b)) !== 0 ? 1 : 0;
        if (currentBit === bit) {
          return i * 8 + (7 - b);
        }
      }
    }

    // If searching for 0 and reached end of buffer without explicit end boundary,
    // bit after the last byte is an implicit 0
    if (bit === 0 && end === undefined) {
      return source.length * 8;
    }

    return -1;
  }

  /**
   * Bitwise operations across multiple buffers: AND, OR, XOR, NOT.
   */
  public static bitOp(
    operation: 'AND' | 'OR' | 'XOR' | 'NOT',
    buffers: Buffer[]
  ): Buffer {
    if (operation === 'NOT') {
      if (buffers.length !== 1) {
        throw new Error("ERR BITOP NOT takes exactly 1 source key");
      }
      const src = buffers[0];
      const result = Buffer.alloc(src.length);
      for (let i = 0; i < src.length; i++) {
        result[i] = ~src[i] & 0xff;
      }
      return result;
    }

    if (buffers.length === 0) {
      return Buffer.alloc(0);
    }

    // Find maximum length among source buffers
    let maxLen = 0;
    for (const buf of buffers) {
      if (buf.length > maxLen) maxLen = buf.length;
    }

    const result = Buffer.alloc(maxLen);

    for (let i = 0; i < maxLen; i++) {
      let byte = buffers[0][i] ?? 0;
      for (let b = 1; b < buffers.length; b++) {
        const nextByte = buffers[b][i] ?? 0;
        if (operation === 'AND') {
          byte &= nextByte;
        } else if (operation === 'OR') {
          byte |= nextByte;
        } else if (operation === 'XOR') {
          byte ^= nextByte;
        }
      }
      result[i] = byte;
    }

    return result;
  }

  /**
   * Parses a BITFIELD encoding specification (e.g., i8, u16, i64, u63).
   */
  public static parseBitfieldEncoding(raw: string): BitfieldEncoding {
    const match = /^([iu])([1-9]\d*)$/.exec(raw);
    if (!match) {
      throw new Error(
        'ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.'
      );
    }
    const signed = match[1] === 'i';
    const bits = Number(match[2]);
    if (!Number.isSafeInteger(bits) || bits < 1 || (signed ? bits > 64 : bits > 63)) {
      throw new Error(
        'ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.'
      );
    }
    return { signed, bits };
  }

  /**
   * Parses a BITFIELD offset (either direct bit offset or #<index> multiplier).
   */
  public static parseBitfieldOffset(raw: string, encodingBits: number): number {
    let offset: number;
    if (raw.startsWith('#')) {
      const idxStr = raw.slice(1);
      if (!/^\d+$/.test(idxStr)) {
        throw new Error('ERR bit offset is not an integer or out of range');
      }
      const idx = Number(idxStr);
      offset = idx * encodingBits;
    } else {
      if (!/^\d+$/.test(raw)) {
        throw new Error('ERR bit offset is not an integer or out of range');
      }
      offset = Number(raw);
    }

    // Redis limits string bitmaps to 512MB (2^32 bits = 4294967296).
    if (!Number.isSafeInteger(offset) || offset < 0 || offset + encodingBits > 4294967296) {
      throw new Error('ERR bit offset is not an integer or out of range');
    }
    return offset;
  }

  /**
   * Executes a sequence of BITFIELD operations (GET, SET, INCRBY, OVERFLOW)
   * on a source buffer without mutating the input buffer in-place.
   */
  public static bitfield(
    source: Buffer,
    ops: BitfieldOp[]
  ): { buffer: Buffer; results: (number | bigint | null)[]; mutated: boolean } {
    let working = source;
    let cloned = false;
    let mutated = false;
    let overflowMode: BitfieldOverflowMode = 'WRAP';
    const results: (number | bigint | null)[] = [];

    for (const op of ops) {
      if (op.type === 'OVERFLOW') {
        overflowMode = op.mode;
        continue;
      }

      if (op.type === 'GET') {
        const val = BitmapHelper.readBitfieldValue(working, op.offset, op.encoding);
        results.push(BitmapHelper.toResultInt(val));
        continue;
      }

      const oldVal = BitmapHelper.readBitfieldValue(working, op.offset, op.encoding);
      const rawNext = op.type === 'SET' ? op.value : oldVal + op.increment;
      const nextVal = BitmapHelper.applyOverflow(rawNext, op.encoding, overflowMode);

      if (nextVal === null) {
        results.push(null);
        continue;
      }

      const endByte = Math.floor((op.offset + op.encoding.bits - 1) / 8);
      if (endByte >= working.length) {
        const expanded = Buffer.alloc(endByte + 1);
        working.copy(expanded, 0, 0, working.length);
        working = expanded;
        cloned = true;
      } else if (!cloned) {
        working = Buffer.from(working);
        cloned = true;
      }

      BitmapHelper.writeBitfieldValue(working, op.offset, op.encoding.bits, nextVal);
      mutated = true;
      results.push(BitmapHelper.toResultInt(op.type === 'SET' ? oldVal : nextVal));
    }

    return { buffer: working, results, mutated };
  }

  private static toResultInt(val: bigint): number | bigint {
    const asNum = Number(val);
    return Number.isSafeInteger(asNum) ? asNum : val;
  }

  private static readBitfieldValue(
    buf: Buffer,
    offset: number,
    encoding: BitfieldEncoding
  ): bigint {
    const startByte = Math.floor(offset / 8);
    if (startByte >= buf.length) {
      return 0n;
    }

    let raw = 0n;
    for (let k = 0; k < encoding.bits; k++) {
      const bitPos = offset + k;
      const byteIdx = Math.floor(bitPos / 8);
      const bitInByte = 7 - (bitPos % 8);
      const bit = byteIdx < buf.length ? BigInt((buf[byteIdx] >> bitInByte) & 1) : 0n;
      raw = (raw << 1n) | bit;
    }

    if (encoding.signed) {
      const signBit = 1n << BigInt(encoding.bits - 1);
      if ((raw & signBit) !== 0n) {
        return raw - (1n << BigInt(encoding.bits));
      }
    }
    return raw;
  }

  private static writeBitfieldValue(
    target: Buffer,
    offset: number,
    bits: number,
    value: bigint
  ): void {
    const mask = (1n << BigInt(bits)) - 1n;
    const masked = value & mask;
    for (let k = 0; k < bits; k++) {
      const bitPos = offset + k;
      const byteIdx = Math.floor(bitPos / 8);
      const bitInByte = 7 - (bitPos % 8);
      const bit = Number((masked >> BigInt(bits - 1 - k)) & 1n);
      if (bit === 1) {
        target[byteIdx] |= 1 << bitInByte;
      } else {
        target[byteIdx] &= ~(1 << bitInByte);
      }
    }
  }

  private static applyOverflow(
    val: bigint,
    encoding: BitfieldEncoding,
    mode: BitfieldOverflowMode
  ): bigint | null {
    const bitsBig = BigInt(encoding.bits);
    const mod = 1n << bitsBig;
    const min = encoding.signed ? -(1n << (bitsBig - 1n)) : 0n;
    const max = encoding.signed ? (1n << (bitsBig - 1n)) - 1n : mod - 1n;

    if (val >= min && val <= max) {
      return val;
    }
    if (mode === 'FAIL') {
      return null;
    }
    if (mode === 'SAT') {
      return val < min ? min : max;
    }

    // WRAP mode
    let wrapped = val & (mod - 1n);
    if (encoding.signed && (wrapped & (1n << (bitsBig - 1n))) !== 0n) {
      wrapped -= mod;
    }
    return wrapped;
  }
}

export type BitfieldOverflowMode = 'WRAP' | 'SAT' | 'FAIL';

export interface BitfieldEncoding {
  signed: boolean;
  bits: number;
}

export type BitfieldOp =
  | { type: 'GET'; encoding: BitfieldEncoding; offset: number }
  | { type: 'SET'; encoding: BitfieldEncoding; offset: number; value: bigint }
  | { type: 'INCRBY'; encoding: BitfieldEncoding; offset: number; increment: bigint }
  | { type: 'OVERFLOW'; mode: BitfieldOverflowMode };
