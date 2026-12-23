import type { SkipList } from './skiplist.ts';
import type { RedisStream } from './stream.ts';
import type { EvictionPolicy } from '../eviction/types.ts';

import type { BloomFilter } from './bloom.ts';
import type { CountMinSketch } from './cms.ts';
import type { CuckooFilter } from './cuckoo.ts';
import type { TopK } from './topk.ts';
import type { TDigest } from './tdigest.ts';
import type { TimeSeries } from './timeseries.ts';
import type { JsonDocument } from './json.ts';
import type { VectorSetData } from './vectorset.ts';
import type { KeyspaceNotifier } from '../pubsub/keyspace.ts';

export type {
  VectorMetric,
  VectorQuantization,
  VectorInput,
  VectorSetOptions,
  VectorAddEntryOptions,
  VectorSimOptions,
  VectorSimMatch,
  VectorEmbRaw,
  VectorSetInfo,
} from './vectorset.ts';

export type RedisDataType = 'string' | 'hash' | 'list' | 'set' | 'zset' | 'stream' | 'MBbloom--' | 'CMSketch-' | 'Cuckoo---' | 'TopK-' | 'TDigest--' | 'TSDB-TYPE' | 'ReJSON-RL' | 'vectorset';

export class WrongTypeError extends Error {
  constructor() {
    super('WRONGTYPE Operation against a key holding the wrong kind of value');
    this.name = 'WrongTypeError';
  }
}

export interface StringData {
  type: 'string';
  value: Buffer;
}

export interface HashData {
  type: 'hash';
  value: Map<string, Buffer>;
}

export interface ListData {
  type: 'list';
  value: Buffer[];
}

export interface SetData {
  type: 'set';
  value: Set<string>;
}

export interface ZSetData {
  type: 'zset';
  value: SkipList;
  memberScores: Map<string, number>;
}

export interface StreamData {
  type: 'stream';
  value: RedisStream;
}

export interface BloomData {
  type: 'MBbloom--';
  value: BloomFilter;
}

export interface CMSData {
  type: 'CMSketch-';
  value: CountMinSketch;
}

export interface CuckooData {
  type: 'Cuckoo---';
  value: CuckooFilter;
}

export interface TopKData {
  type: 'TopK-';
  value: TopK;
}

export interface TDigestData {
  type: 'TDigest--';
  value: TDigest;
}

export interface TimeSeriesData {
  type: 'TSDB-TYPE';
  value: TimeSeries;
}

export interface JsonData {
  type: 'ReJSON-RL';
  value: JsonDocument;
}

export interface VectorSetStorageData {
  type: 'vectorset';
  value: VectorSetData;
}

export type StorageData =
  | StringData
  | HashData
  | ListData
  | SetData
  | ZSetData
  | StreamData
  | BloomData
  | CMSData
  | CuckooData
  | TopKData
  | TDigestData
  | TimeSeriesData
  | JsonData
  | VectorSetStorageData;

export interface StorageEntry {
  data: StorageData;
  expiresAt: number | null; // Milliseconds timestamp, null = persistent
  createdAt: number;
  updatedAt: number;
  lastAccessTime?: number;
  lfuCounter?: number;
  lfuDecayTime?: number;
}

export interface SetOptions {
  ex?: number;       // Expire time in seconds
  px?: number;       // Expire time in milliseconds
  exat?: number;     // Expire absolute Unix timestamp in seconds
  pxat?: number;     // Expire absolute Unix timestamp in milliseconds
  nx?: boolean;      // Only set if key does not exist
  xx?: boolean;      // Only set if key already exists
  keepttl?: boolean; // Retain current TTL
}

export interface GetExOptions {
  ex?: number;       // Expire time in seconds
  px?: number;       // Expire time in milliseconds
  exat?: number;     // Expire absolute Unix timestamp in seconds
  pxat?: number;     // Expire absolute Unix timestamp in milliseconds
  persist?: boolean; // Remove existing TTL
}

export interface RestoreOptions {
  replace?: boolean; // Overwrite existing key if present
  absttl?: boolean;  // Interpret TTL as absolute Unix timestamp in milliseconds
}

export interface LPosOptions {
  rank?: number;   // 1-based match rank (positive: head->tail, negative: tail->head; cannot be 0)
  count?: number;  // Number of matches to return (0 = all matches; undefined = single index or null)
  maxlen?: number; // Max elements to compare (0 = unlimited)
}

export type ZStoreAggregate = 'SUM' | 'MIN' | 'MAX';

export interface ZStoreOptions {
  weights?: number[];
  aggregate?: ZStoreAggregate;
}

export type StreamTrimStrategy = 'MAXLEN' | 'MINID';

export type FsyncPolicy = 'always' | 'everysec' | 'no';

export interface EngineOptions {
  activeExpireIntervalMs?: number;      // Interval between active sweeps (default: 100ms)
  activeExpireSampleSize?: number;      // Number of random expiring keys sampled per iteration (default: 20)
  activeExpireMaxTimeBudgetMs?: number; // Max execution time budget per cycle in ms (default: 5ms)
  activeExpireThresholdRatio?: number;  // Threshold of expired sampled keys to trigger consecutive cycle (default: 0.25)
  aofEnabled?: boolean;                 // Enable Append-Only File persistence (default: false)
  aofFilePath?: string;                 // Path to AOF file (default: './appendonly.aof')
  aofFsyncPolicy?: FsyncPolicy;         // Fsync flush policy (default: 'everysec')
  maxmemory?: number;                   // Max memory in bytes (0 = unlimited, default: 0)
  maxmemoryPolicy?: EvictionPolicy;     // Cache eviction policy (default: 'noeviction')
  evictionSampleSize?: number;          // Eviction pool candidate sample size (default: 5)
  keyspaceNotifier?: KeyspaceNotifier | null; // Optional keyspace/keyevent notification router
}

export interface StorageStats {
  totalKeys: number;
  expiringKeys: number;
  hits: number;
  misses: number;
  expiredPassive: number;
  expiredActive: number;
  activeCyclesCount: number;
  memoryEstimateBytes: number;
  aofEnabled: boolean;
  aofFileSize: number;
  aofRewritesCount: number;
}
