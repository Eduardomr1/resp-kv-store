import crypto from 'node:crypto';
import { globToRegex } from '../pubsub/hub.ts';
import type { RESPValue } from '../resp/types.ts';

/**
 * Key access mode required by a command for ACL key-pattern enforcement.
 */
export type AclKeyAccessMode = 'read' | 'write' | 'readwrite';

/**
 * Key glob permission entry (`~pat`, `%R~pat`, `%W~pat`).
 */
export interface AclKeyRule {
  pattern: string;
  read: boolean;
  write: boolean;
}

/**
 * Key access request evaluated by `AclManager.checkPermission`.
 */
export interface AclKeyAccess {
  key: string;
  mode: AclKeyAccessMode;
}

/**
 * Pub/Sub channel access request evaluated by `AclManager.checkPermission`.
 */
export interface AclChannelAccess {
  channel: string;
  isPattern?: boolean;
}

/**
 * Outcome returned by `AclManager.checkPermission` with exact `-NOPERM` diagnostics.
 */
export type AclCheckResult =
  | { allowed: true }
  | {
      allowed: false;
      reason: 'disabled' | 'command' | 'key' | 'channel';
      error: string;
    };

/**
 * Structured representation returned by `ACL GETUSER <username>`.
 */
export interface AclUserGetResult {
  flags: string[];
  passwords: string[];
  commands: string;
  keys: string[];
  channels: string[];
}

/**
 * Immutable public snapshot of an ACL user entry.
 */
export interface AclUserSnapshot {
  username: string;
  enabled: boolean;
  nopass: boolean;
  passwords: string[];
  keyRules: AclKeyRule[];
  channelPatterns: string[];
  commandRules: string[];
  allowedCommands: string[];
  allowUnregistered: boolean;
  sanitizePayload: boolean | null;
}

/**
 * Internal mutable state for an ACL user.
 */
export interface AclUserRecord {
  username: string;
  enabled: boolean;
  nopass: boolean;
  passwords: Set<string>;
  keyRules: AclKeyRule[];
  channelPatterns: string[];
  enabledCommands: Set<string>;
  allowUnregistered: boolean;
  commandRules: string[];
  sanitizePayload: boolean | null;
}

const SHA256_HEX_REGEX = /^[0-9a-fA-F]{64}$/;
const INVALID_USERNAME_REGEX = /[\s\0]/;
const KEY_RULE_PREFIX_REGEX = /^%(RW|R|W)~(.*)$/i;
const GLOB_META_REGEX = /[*?[\]\\]/;
const compiledGlobCache = new Map<string, RegExp>();

/**
 * Evaluates a Redis ACL glob pattern (`*`, `?`, `[abc]`, escapes) against a target string.
 */
export function matchAclGlob(pattern: string, target: string): boolean {
  if (pattern === '*') return true;
  let regex = compiledGlobCache.get(pattern);
  if (!regex) {
    regex = globToRegex(pattern);
    if (compiledGlobCache.size > 4096) {
      compiledGlobCache.clear();
    }
    compiledGlobCache.set(pattern, regex);
  }
  return regex.test(target);
}

/**
 * Computes the lowercase SHA-256 hex digest of a plaintext ACL password.
 */
export function hashAclPassword(password: string): string {
  return crypto.createHash('sha256').update(password, 'utf8').digest('hex');
}

/**
 * Verifies a plaintext password against stored SHA-256 hex digests in constant time.
 * Iterates across all stored hashes without early return to avoid timing side-channels.
 */
export function verifyAclPassword(password: string, storedHashes: ReadonlySet<string>): boolean {
  const candidate = crypto.createHash('sha256').update(password, 'utf8').digest();
  if (storedHashes.size === 0) {
    // Perform a dummy constant-time comparison so empty sets take comparable time
    crypto.timingSafeEqual(candidate, Buffer.alloc(32));
    return false;
  }

  let matched = false;
  for (const hex of storedHashes) {
    if (!SHA256_HEX_REGEX.test(hex)) continue;
    const expected = Buffer.from(hex, 'hex');
    if (expected.length === candidate.length && crypto.timingSafeEqual(candidate, expected)) {
      matched = true;
    }
  }
  return matched;
}

/**
 * Validates that an ACL username is non-empty and free of whitespace or null bytes.
 */
export function validateAclUsername(username: string): void {
  if (username.length === 0 || INVALID_USERNAME_REGEX.test(username)) {
    throw new Error('ERR Usernames cannot be empty or contain spaces, newlines, or null bytes');
  }
}

/**
 * Ordered list of public Redis ACL category names exposed by `ACL CAT`.
 */
export const ACL_CATEGORY_NAMES = [
  'read',
  'write',
  'admin',
  'dangerous',
  'pubsub',
  'stream',
  'json',
  'vectorset',
  'timeseries',
  'bloom',
  'tdigest',
  'scripting',
  'fast',
  'slow',
  'blocking',
  'connection',
  'transaction',
  'keyspace',
  'string',
  'hash',
  'list',
  'set',
  'sortedset',
  'geo',
  'bitmap',
  'hyperloglog',
] as const;

export type AclCategoryName = (typeof ACL_CATEGORY_NAMES)[number];

/**
 * Canonical command and subcommand -> ACL categories mapping.
 * Every command supported by TCPServer (plus scripting placeholders) is registered here.
 */
const RAW_COMMAND_CATEGORIES: Record<string, readonly AclCategoryName[]> = {
  // Connection & Base
  ping: ['fast', 'connection'],
  echo: ['fast', 'connection'],
  quit: ['fast', 'connection'],
  reset: ['fast', 'connection'],
  auth: ['fast', 'connection'],
  command: ['slow', 'connection'],
  time: ['fast'],

  // Client Tracking (parent + subcommands)
  client: ['admin', 'slow', 'connection'],
  'client|id': ['fast', 'connection'],
  'client|setname': ['fast', 'connection'],
  'client|getname': ['fast', 'connection'],
  'client|list': ['admin', 'slow', 'connection'],

  // ACL Administration (parent + subcommands)
  acl: ['admin', 'slow', 'dangerous'],
  'acl|setuser': ['admin', 'slow', 'dangerous'],
  'acl|getuser': ['admin', 'slow', 'dangerous'],
  'acl|list': ['admin', 'slow', 'dangerous'],
  'acl|deluser': ['admin', 'slow', 'dangerous'],
  'acl|users': ['admin', 'slow', 'dangerous'],
  'acl|cat': ['admin', 'slow', 'dangerous'],
  'acl|whoami': ['fast'],

  // Transactions
  multi: ['fast', 'transaction'],
  exec: ['slow', 'transaction'],
  discard: ['fast', 'transaction'],
  watch: ['fast', 'transaction'],
  unwatch: ['fast', 'transaction'],

  // Pub/Sub
  subscribe: ['pubsub', 'slow'],
  unsubscribe: ['pubsub', 'slow'],
  psubscribe: ['pubsub', 'slow'],
  punsubscribe: ['pubsub', 'slow'],
  publish: ['pubsub', 'fast'],
  ssubscribe: ['pubsub', 'slow'],
  sunsubscribe: ['pubsub', 'slow'],
  spublish: ['pubsub', 'fast'],
  pubsub: ['pubsub', 'slow'],
  'pubsub|channels': ['pubsub', 'slow'],
  'pubsub|numsub': ['pubsub', 'slow'],
  'pubsub|numpat': ['pubsub', 'slow'],
  'pubsub|shardchannels': ['pubsub', 'slow'],
  'pubsub|shardnumsub': ['pubsub', 'slow'],
  'pubsub|help': ['pubsub', 'slow'],

  // Strings
  get: ['read', 'fast', 'string'],
  mget: ['read', 'fast', 'string'],
  strlen: ['read', 'fast', 'string'],
  getrange: ['read', 'slow', 'string'],
  set: ['write', 'slow', 'string'],
  setnx: ['write', 'fast', 'string'],
  setex: ['write', 'slow', 'string'],
  psetex: ['write', 'slow', 'string'],
  setrange: ['write', 'slow', 'string'],
  mset: ['write', 'slow', 'string'],
  msetnx: ['write', 'slow', 'string'],
  incr: ['write', 'fast', 'string'],
  incrby: ['write', 'fast', 'string'],
  incrbyfloat: ['write', 'fast', 'string'],
  decr: ['write', 'fast', 'string'],
  decrby: ['write', 'fast', 'string'],
  append: ['write', 'fast', 'string'],
  getdel: ['write', 'fast', 'string'],
  getex: ['write', 'fast', 'string'],

  // Bitmaps
  getbit: ['read', 'fast', 'bitmap'],
  bitcount: ['read', 'slow', 'bitmap'],
  bitpos: ['read', 'slow', 'bitmap'],
  setbit: ['write', 'slow', 'bitmap'],
  bitop: ['write', 'slow', 'bitmap'],
  bitfield: ['write', 'slow', 'bitmap'],
  bitfield_ro: ['read', 'fast', 'bitmap'],

  // HyperLogLog
  pfcount: ['read', 'slow', 'hyperloglog'],
  pfadd: ['write', 'fast', 'hyperloglog'],
  pfmerge: ['write', 'slow', 'hyperloglog'],

  // Hashes
  hget: ['read', 'fast', 'hash'],
  hmget: ['read', 'fast', 'hash'],
  hexists: ['read', 'fast', 'hash'],
  hgetall: ['read', 'slow', 'hash'],
  hkeys: ['read', 'slow', 'hash'],
  hvals: ['read', 'slow', 'hash'],
  hlen: ['read', 'fast', 'hash'],
  hstrlen: ['read', 'fast', 'hash'],
  hrandfield: ['read', 'slow', 'hash'],
  hscan: ['read', 'slow', 'hash'],
  hset: ['write', 'fast', 'hash'],
  hsetnx: ['write', 'fast', 'hash'],
  hincrby: ['write', 'fast', 'hash'],
  hincrbyfloat: ['write', 'fast', 'hash'],
  hdel: ['write', 'fast', 'hash'],

  // Lists
  lrange: ['read', 'slow', 'list'],
  llen: ['read', 'fast', 'list'],
  lindex: ['read', 'slow', 'list'],
  lpos: ['read', 'slow', 'list'],
  lpush: ['write', 'fast', 'list'],
  lpushx: ['write', 'fast', 'list'],
  rpush: ['write', 'fast', 'list'],
  rpushx: ['write', 'fast', 'list'],
  lpop: ['write', 'fast', 'list'],
  rpop: ['write', 'fast', 'list'],
  lset: ['write', 'slow', 'list'],
  ltrim: ['write', 'slow', 'list'],
  lmove: ['write', 'slow', 'list'],
  linsert: ['write', 'slow', 'list'],
  lrem: ['write', 'slow', 'list'],
  blpop: ['write', 'slow', 'list', 'blocking'],
  brpop: ['write', 'slow', 'list', 'blocking'],

  // Sets
  smembers: ['read', 'slow', 'set'],
  sismember: ['read', 'fast', 'set'],
  scard: ['read', 'fast', 'set'],
  smismember: ['read', 'fast', 'set'],
  srandmember: ['read', 'slow', 'set'],
  sscan: ['read', 'slow', 'set'],
  sunion: ['read', 'slow', 'set'],
  sinter: ['read', 'slow', 'set'],
  sintercard: ['read', 'slow', 'set'],
  sdiff: ['read', 'slow', 'set'],
  sadd: ['write', 'fast', 'set'],
  srem: ['write', 'fast', 'set'],
  spop: ['write', 'fast', 'set'],
  smove: ['write', 'fast', 'set'],
  sunionstore: ['write', 'slow', 'set'],
  sinterstore: ['write', 'slow', 'set'],
  sdiffstore: ['write', 'slow', 'set'],

  // Sorted Sets
  zscore: ['read', 'fast', 'sortedset'],
  zmscore: ['read', 'fast', 'sortedset'],
  zrange: ['read', 'slow', 'sortedset'],
  zcard: ['read', 'fast', 'sortedset'],
  zintercard: ['read', 'slow', 'sortedset'],
  zrandmember: ['read', 'slow', 'sortedset'],
  zrank: ['read', 'fast', 'sortedset'],
  zrevrank: ['read', 'fast', 'sortedset'],
  zrevrange: ['read', 'slow', 'sortedset'],
  zrangebyscore: ['read', 'slow', 'sortedset'],
  zrevrangebyscore: ['read', 'slow', 'sortedset'],
  zcount: ['read', 'fast', 'sortedset'],
  zlexcount: ['read', 'fast', 'sortedset'],
  zrangebylex: ['read', 'slow', 'sortedset'],
  zscan: ['read', 'slow', 'sortedset'],
  zadd: ['write', 'fast', 'sortedset'],
  zrem: ['write', 'fast', 'sortedset'],
  zremrangebyrank: ['write', 'slow', 'sortedset'],
  zremrangebyscore: ['write', 'slow', 'sortedset'],
  zunionstore: ['write', 'slow', 'sortedset'],
  zinterstore: ['write', 'slow', 'sortedset'],
  zincrby: ['write', 'fast', 'sortedset'],
  zpopmin: ['write', 'fast', 'sortedset'],
  zpopmax: ['write', 'fast', 'sortedset'],
  zmpop: ['write', 'slow', 'sortedset'],

  // Geospatial
  geoadd: ['write', 'slow', 'geo'],
  geopos: ['read', 'slow', 'geo'],
  geodist: ['read', 'slow', 'geo'],
  geosearch: ['read', 'slow', 'geo'],

  // Probabilistic Modules (Bloom, CMS, Cuckoo, TopK)
  'bf.reserve': ['write', 'fast', 'bloom'],
  'bf.add': ['write', 'fast', 'bloom'],
  'bf.madd': ['write', 'slow', 'bloom'],
  'bf.exists': ['read', 'fast', 'bloom'],
  'bf.mexists': ['read', 'slow', 'bloom'],
  'bf.info': ['read', 'fast', 'bloom'],
  'cms.initbydim': ['write', 'fast', 'bloom'],
  'cms.initbyprob': ['write', 'fast', 'bloom'],
  'cms.incrby': ['write', 'fast', 'bloom'],
  'cms.query': ['read', 'fast', 'bloom'],
  'cms.info': ['read', 'fast', 'bloom'],
  'cms.merge': ['write', 'slow', 'bloom'],
  'cf.reserve': ['write', 'fast', 'bloom'],
  'cf.add': ['write', 'fast', 'bloom'],
  'cf.addnx': ['write', 'fast', 'bloom'],
  'cf.insert': ['write', 'slow', 'bloom'],
  'cf.exists': ['read', 'fast', 'bloom'],
  'cf.mexists': ['read', 'slow', 'bloom'],
  'cf.del': ['write', 'fast', 'bloom'],
  'cf.count': ['read', 'fast', 'bloom'],
  'cf.info': ['read', 'fast', 'bloom'],
  'topk.reserve': ['write', 'fast', 'bloom'],
  'topk.add': ['write', 'fast', 'bloom'],
  'topk.incrby': ['write', 'fast', 'bloom'],
  'topk.query': ['read', 'fast', 'bloom'],
  'topk.count': ['read', 'fast', 'bloom'],
  'topk.list': ['read', 'slow', 'bloom'],
  'topk.info': ['read', 'fast', 'bloom'],

  // T-Digest
  'tdigest.create': ['write', 'fast', 'tdigest', 'bloom'],
  'tdigest.add': ['write', 'fast', 'tdigest', 'bloom'],
  'tdigest.reset': ['write', 'fast', 'tdigest', 'bloom'],
  'tdigest.merge': ['write', 'slow', 'tdigest', 'bloom'],
  'tdigest.quantile': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.cdf': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.min': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.max': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.rank': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.revrank': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.byrank': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.byrevrank': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.trimmed_mean': ['read', 'fast', 'tdigest', 'bloom'],
  'tdigest.info': ['read', 'fast', 'tdigest', 'bloom'],

  // TimeSeries
  'ts.create': ['write', 'fast', 'timeseries'],
  'ts.add': ['write', 'fast', 'timeseries'],
  'ts.madd': ['write', 'slow', 'timeseries'],
  'ts.incrby': ['write', 'fast', 'timeseries'],
  'ts.decrby': ['write', 'fast', 'timeseries'],
  'ts.get': ['read', 'fast', 'timeseries'],
  'ts.range': ['read', 'slow', 'timeseries'],
  'ts.revrange': ['read', 'slow', 'timeseries'],
  'ts.queryindex': ['read', 'slow', 'timeseries'],
  'ts.mrange': ['read', 'slow', 'timeseries'],
  'ts.info': ['read', 'fast', 'timeseries'],

  // RedisJSON
  'json.set': ['write', 'slow', 'json'],
  'json.get': ['read', 'slow', 'json'],
  'json.mget': ['read', 'slow', 'json'],
  'json.del': ['write', 'slow', 'json'],
  'json.forget': ['write', 'slow', 'json'],
  'json.clear': ['write', 'slow', 'json'],
  'json.type': ['read', 'fast', 'json'],
  'json.numincrby': ['write', 'fast', 'json'],
  'json.nummultby': ['write', 'fast', 'json'],
  'json.toggle': ['write', 'fast', 'json'],
  'json.strappend': ['write', 'fast', 'json'],
  'json.strlen': ['read', 'fast', 'json'],
  'json.arrappend': ['write', 'fast', 'json'],
  'json.arrinsert': ['write', 'slow', 'json'],
  'json.arrlen': ['read', 'fast', 'json'],
  'json.arrpop': ['write', 'fast', 'json'],
  'json.arrindex': ['read', 'slow', 'json'],
  'json.arrtrim': ['write', 'slow', 'json'],
  'json.objkeys': ['read', 'slow', 'json'],
  'json.objlen': ['read', 'fast', 'json'],

  // Vector Similarity Sets
  vadd: ['write', 'slow', 'vectorset'],
  vsim: ['read', 'slow', 'vectorset'],
  vcard: ['read', 'fast', 'vectorset'],
  vrem: ['write', 'fast', 'vectorset'],
  vdim: ['read', 'fast', 'vectorset'],
  vemb: ['read', 'fast', 'vectorset'],
  vgetattr: ['read', 'fast', 'vectorset'],
  vsetattr: ['write', 'fast', 'vectorset'],
  vinfo: ['read', 'fast', 'vectorset'],

  // Streams
  xadd: ['write', 'fast', 'stream'],
  xdel: ['write', 'fast', 'stream'],
  xtrim: ['write', 'slow', 'stream'],
  xgroup: ['write', 'slow', 'stream'],
  'xgroup|create': ['write', 'slow', 'stream'],
  'xgroup|destroy': ['write', 'slow', 'stream'],
  'xgroup|setid': ['write', 'slow', 'stream'],
  'xgroup|createconsumer': ['write', 'slow', 'stream'],
  'xgroup|delconsumer': ['write', 'slow', 'stream'],
  xreadgroup: ['write', 'slow', 'stream', 'blocking'],
  xack: ['write', 'fast', 'stream'],
  xpending: ['read', 'slow', 'stream'],
  xclaim: ['write', 'fast', 'stream'],
  xinfo: ['read', 'slow', 'stream'],
  'xinfo|stream': ['read', 'slow', 'stream'],
  'xinfo|groups': ['read', 'slow', 'stream'],
  'xinfo|consumers': ['read', 'slow', 'stream'],
  xrange: ['read', 'slow', 'stream'],
  xrevrange: ['read', 'slow', 'stream'],
  xlen: ['read', 'fast', 'stream'],
  xread: ['read', 'slow', 'stream', 'blocking'],

  // Keyspace & Generic Management
  type: ['read', 'fast', 'keyspace'],
  del: ['write', 'slow', 'keyspace'],
  unlink: ['write', 'fast', 'keyspace'],
  touch: ['read', 'fast', 'keyspace'],
  randomkey: ['read', 'slow', 'keyspace'],
  rename: ['write', 'fast', 'keyspace'],
  renamenx: ['write', 'fast', 'keyspace'],
  copy: ['write', 'slow', 'keyspace'],
  exists: ['read', 'fast', 'keyspace'],
  ttl: ['read', 'fast', 'keyspace'],
  pttl: ['read', 'fast', 'keyspace'],
  expire: ['write', 'fast', 'keyspace'],
  pexpire: ['write', 'fast', 'keyspace'],
  expireat: ['write', 'fast', 'keyspace'],
  pexpireat: ['write', 'fast', 'keyspace'],
  expiretime: ['read', 'fast', 'keyspace'],
  pexpiretime: ['read', 'fast', 'keyspace'],
  persist: ['write', 'fast', 'keyspace'],
  scan: ['read', 'slow', 'keyspace'],
  keys: ['read', 'slow', 'dangerous', 'keyspace'],
  dbsize: ['read', 'fast', 'keyspace'],
  dump: ['read', 'slow', 'keyspace'],
  restore: ['write', 'slow', 'dangerous', 'keyspace'],
  flushall: ['write', 'slow', 'dangerous', 'keyspace', 'admin'],
  flushdb: ['write', 'slow', 'dangerous', 'keyspace', 'admin'],

  // Introspection, Config, Persistence, Replication & Telemetry
  memory: ['read', 'slow'],
  'memory|usage': ['read', 'slow'],
  object: ['read', 'slow'],
  'object|encoding': ['read', 'slow'],
  config: ['admin', 'slow', 'dangerous'],
  'config|get': ['admin', 'slow', 'dangerous'],
  'config|set': ['admin', 'slow', 'dangerous'],
  slowlog: ['admin', 'slow', 'dangerous'],
  'slowlog|get': ['admin', 'slow', 'dangerous'],
  'slowlog|len': ['admin', 'slow', 'dangerous'],
  'slowlog|reset': ['admin', 'slow', 'dangerous'],
  bgrewriteaof: ['admin', 'slow', 'dangerous'],
  save: ['admin', 'slow', 'dangerous'],
  bgsave: ['admin', 'slow', 'dangerous'],
  info: ['slow', 'dangerous', 'admin'],
  replicaof: ['admin', 'slow', 'dangerous'],
  replconf: ['admin', 'fast', 'dangerous'],
  psync: ['admin', 'slow', 'dangerous'],

  // Scripting category entries (for ACL category completeness)
  eval: ['slow', 'scripting'],
  evalsha: ['slow', 'scripting'],
  eval_ro: ['read', 'slow', 'scripting'],
  evalsha_ro: ['read', 'slow', 'scripting'],
  script: ['slow', 'scripting'],
  function: ['write', 'slow', 'scripting'],
  fcall: ['slow', 'scripting'],
  fcall_ro: ['read', 'slow', 'scripting'],
};

/**
 * Map of lowercase command/subcommand name -> ReadonlySet of categories.
 */
export const COMMAND_CATEGORY_MAP: ReadonlyMap<string, ReadonlySet<AclCategoryName>> = new Map(
  Object.entries(RAW_COMMAND_CATEGORIES).map(([cmd, cats]) => [cmd, new Set(cats)])
);

/**
 * Map of category name -> ordered array of lowercase command/subcommand names.
 */
export const CATEGORY_COMMANDS_MAP: ReadonlyMap<AclCategoryName, readonly string[]> = (() => {
  const index = new Map<AclCategoryName, string[]>();
  for (const cat of ACL_CATEGORY_NAMES) {
    index.set(cat, []);
  }
  for (const [cmd, cats] of Object.entries(RAW_COMMAND_CATEGORIES)) {
    for (const cat of cats) {
      index.get(cat)!.push(cmd);
    }
  }
  return index;
})();

/**
 * Parent commands that expose subcommands via `parent|sub` ACL rules.
 */
export const PARENT_SUBCOMMANDS_MAP: ReadonlyMap<string, readonly string[]> = (() => {
  const parents = new Map<string, string[]>();
  for (const cmd of Object.keys(RAW_COMMAND_CATEGORIES)) {
    const pipeIdx = cmd.indexOf('|');
    if (pipeIdx !== -1) {
      const parent = cmd.slice(0, pipeIdx);
      let list = parents.get(parent);
      if (!list) {
        list = [];
        parents.set(parent, list);
      }
      list.push(cmd);
    }
  }
  return parents;
})();

/**
 * Formats a single key rule into canonical Redis ACL syntax (`~pat`, `%R~pat`, `%W~pat`).
 */
export function formatAclKeyRule(rule: AclKeyRule): string {
  if (rule.read && rule.write) return `~${rule.pattern}`;
  if (rule.read) return `%R~${rule.pattern}`;
  return `%W~${rule.pattern}`;
}

/**
 * Manages Redis ACL users, timing-safe SHA-256 credentials, command category registry,
 * and serialized/sanitized ACL rules.
 */
export class AclManager {
  private readonly users: Map<string, AclUserRecord> = new Map();

  constructor() {
    this.users.set('default', this.createDefaultUser());
  }

  private createDefaultUser(): AclUserRecord {
    return {
      username: 'default',
      enabled: true,
      nopass: true,
      passwords: new Set<string>(),
      keyRules: [{ pattern: '*', read: true, write: true }],
      channelPatterns: ['*'],
      enabledCommands: new Set<string>(COMMAND_CATEGORY_MAP.keys()),
      allowUnregistered: true,
      commandRules: ['+@all'],
      sanitizePayload: null,
    };
  }

  private createEmptyUser(username: string): AclUserRecord {
    return {
      username,
      enabled: false,
      nopass: false,
      passwords: new Set<string>(),
      keyRules: [],
      channelPatterns: [],
      enabledCommands: new Set<string>(),
      allowUnregistered: false,
      commandRules: ['-@all'],
      sanitizePayload: null,
    };
  }

  protected cloneUserRecord(src: AclUserRecord): AclUserRecord {
    return {
      username: src.username,
      enabled: src.enabled,
      nopass: src.nopass,
      passwords: new Set(src.passwords),
      keyRules: src.keyRules.map((kr) => ({ ...kr })),
      channelPatterns: [...src.channelPatterns],
      enabledCommands: new Set(src.enabledCommands),
      allowUnregistered: src.allowUnregistered,
      commandRules: [...src.commandRules],
      sanitizePayload: src.sanitizePayload,
    };
  }

  /**
   * Returns true when unauthenticated TCP connections should auto-bind to `default`.
   */
  public isDefaultAutoAuth(): boolean {
    const def = this.users.get('default');
    return Boolean(def && def.enabled && def.nopass);
  }

  public hasUser(username: string): boolean {
    return this.users.has(username);
  }

  public getUser(username: string): AclUserSnapshot | null {
    const rec = this.users.get(username);
    if (!rec) return null;
    return {
      username: rec.username,
      enabled: rec.enabled,
      nopass: rec.nopass,
      passwords: Array.from(rec.passwords),
      keyRules: rec.keyRules.map((kr) => ({ ...kr })),
      channelPatterns: [...rec.channelPatterns],
      commandRules: [...rec.commandRules],
      allowedCommands: Array.from(rec.enabledCommands),
      allowUnregistered: rec.allowUnregistered,
      sanitizePayload: rec.sanitizePayload,
    };
  }

  public listUsernames(): string[] {
    return Array.from(this.users.keys());
  }

  /**
   * Formats a user into its sanitized ACL rule string (`user <name> ...`),
   * strictly using SHA-256 hex hashes (`#<hash>`) and never exposing plaintext passwords.
   */
  public formatUserRule(user: AclUserRecord): string {
    const parts: string[] = ['user', user.username, user.enabled ? 'on' : 'off'];

    if (user.nopass) {
      parts.push('nopass');
    } else if (user.passwords.size > 0) {
      for (const hash of user.passwords) {
        parts.push(`#${hash}`);
      }
    } else {
      parts.push('resetpass');
    }

    if (user.sanitizePayload === true) {
      parts.push('sanitize-payload');
    } else if (user.sanitizePayload === false) {
      parts.push('skip-sanitize-payload');
    }

    if (user.keyRules.length === 0) {
      parts.push('resetkeys');
    } else {
      for (const kr of user.keyRules) {
        parts.push(formatAclKeyRule(kr));
      }
    }

    if (user.channelPatterns.length === 0) {
      parts.push('resetchannels');
    } else {
      for (const ch of user.channelPatterns) {
        parts.push(`&${ch}`);
      }
    }

    for (const cmdRule of user.commandRules) {
      parts.push(cmdRule);
    }

    return parts.join(' ');
  }

  public listUsers(): string[] {
    const result: string[] = [];
    for (const user of this.users.values()) {
      result.push(this.formatUserRule(user));
    }
    return result;
  }

  public getUserInfo(username: string): AclUserGetResult | null {
    const user = this.users.get(username);
    if (!user) return null;

    const flags: string[] = [user.enabled ? 'on' : 'off'];
    if (user.nopass) {
      flags.push('nopass');
    }
    if (user.sanitizePayload === true) {
      flags.push('sanitize-payload');
    } else if (user.sanitizePayload === false) {
      flags.push('skip-sanitize-payload');
    }

    return {
      flags,
      passwords: Array.from(user.passwords),
      commands: user.commandRules.join(' '),
      keys: user.keyRules.map(formatAclKeyRule),
      channels: user.channelPatterns.map((ch) => `&${ch}`),
    };
  }

  public getCategories(): string[] {
    return [...ACL_CATEGORY_NAMES];
  }

  public getCategoryCommands(category: string): string[] | null {
    const normalized = category.toLowerCase() as AclCategoryName;
    const cmds = CATEGORY_COMMANDS_MAP.get(normalized);
    return cmds ? [...cmds] : null;
  }

  /**
   * Authenticates a username + password pair using timing-safe SHA-256 comparison.
   */
  public authenticate(username: string, password: string): boolean {
    const user = this.users.get(username);
    if (!user || !user.enabled) {
      // Perform dummy hash/verify work to reduce user-enumeration timing delta
      verifyAclPassword(password, new Set());
      return false;
    }
    if (user.nopass) {
      return true;
    }
    return verifyAclPassword(password, user.passwords);
  }

  /**
   * Deletes one or more ACL users, refusing removal of `default` or the caller's active user.
   */
  public deleteUser(usernames: string[], currentUsername?: string): number {
    for (const name of usernames) {
      if (name === 'default') {
        throw new Error("ERR The 'default' user cannot be removed");
      }
      if (currentUsername !== undefined && name === currentUsername) {
        throw new Error("ERR You can't delete the user you are authenticated with");
      }
    }

    let deleted = 0;
    for (const name of usernames) {
      if (this.users.delete(name)) {
        deleted++;
      }
    }
    return deleted;
  }

  /**
   * Creates or updates an ACL user atomically across all provided rule tokens.
   */
  public setUser(username: string, ...rules: string[]): void {
    validateAclUsername(username);
    const existing = this.users.get(username);
    const draft = existing ? this.cloneUserRecord(existing) : this.createEmptyUser(username);

    for (const rawRule of rules) {
      this.applyRuleToken(draft, rawRule);
    }

    this.users.set(username, draft);
  }

  /**
   * Sanitizes a list of ACL rule modifiers into a canonical, password-redacted string.
   * Plaintext passwords (`>pass`) are converted to SHA-256 `#hash` tokens.
   */
  public sanitizeRules(username: string, ...rules: string[]): string {
    validateAclUsername(username);
    const draft = this.createEmptyUser(username);
    for (const rawRule of rules) {
      this.applyRuleToken(draft, rawRule);
    }
    return this.formatUserRule(draft);
  }

  /**
   * Evaluates whether `username` is enabled and permitted to run `commandName`
   * against the requested keys (`read` / `write` / `readwrite`) and Pub/Sub channels.
   * Returns exact `-NOPERM` diagnostics on denial.
   */
  public checkPermission(
    username: string,
    commandName: string,
    subcommand?: string,
    keys: readonly AclKeyAccess[] = [],
    channels: readonly AclChannelAccess[] = []
  ): AclCheckResult {
    const user = this.users.get(username);
    if (!user || !user.enabled) {
      return {
        allowed: false,
        reason: 'disabled',
        error: `NOPERM User '${username}' is disabled or does not exist`,
      };
    }

    const cmd = commandName.toLowerCase();
    const sub = subcommand !== undefined && subcommand.length > 0 ? subcommand.toLowerCase() : undefined;
    const subcommands = PARENT_SUBCOMMANDS_MAP.get(cmd);
    const cmdLabel = sub && subcommands ? `${cmd}|${sub}` : cmd;

    let commandAllowed = false;
    if (subcommands) {
      if (sub !== undefined) {
        const fullKey = `${cmd}|${sub}`;
        if (COMMAND_CATEGORY_MAP.has(fullKey)) {
          commandAllowed = user.enabledCommands.has(fullKey);
        } else {
          commandAllowed = user.enabledCommands.has(cmd);
        }
      } else {
        commandAllowed =
          user.enabledCommands.has(cmd) || subcommands.some((fullKey) => user.enabledCommands.has(fullKey));
      }
    } else if (COMMAND_CATEGORY_MAP.has(cmd)) {
      commandAllowed = user.enabledCommands.has(cmd);
    } else {
      commandAllowed = user.allowUnregistered;
    }

    if (!commandAllowed) {
      return {
        allowed: false,
        reason: 'command',
        error: `NOPERM User ${username} has no permissions to run the '${cmdLabel}' command`,
      };
    }

    for (const keyAccess of keys) {
      if (!this.isKeyAllowed(user, keyAccess.key, keyAccess.mode)) {
        return {
          allowed: false,
          reason: 'key',
          error: `NOPERM User ${username} has no permissions to access key '${keyAccess.key}' (${keyAccess.mode}) in '${cmdLabel}'`,
        };
      }
    }

    for (const chanAccess of channels) {
      if (!this.isChannelAllowed(user, chanAccess.channel, Boolean(chanAccess.isPattern))) {
        return {
          allowed: false,
          reason: 'channel',
          error: `NOPERM User ${username} has no permissions to access channel '${chanAccess.channel}' in '${cmdLabel}'`,
        };
      }
    }

    return { allowed: true };
  }

  /**
   * Checks whether `user` is permitted to access `key` with the given `mode`.
   */
  public isKeyAllowed(user: AclUserRecord, key: string, mode: AclKeyAccessMode): boolean {
    if (user.keyRules.length === 0) return false;

    let canRead = mode === 'write';
    let canWrite = mode === 'read';

    for (const rule of user.keyRules) {
      if (!matchAclGlob(rule.pattern, key)) continue;
      if (rule.read) canRead = true;
      if (rule.write) canWrite = true;
      if (canRead && canWrite) return true;
    }

    return canRead && canWrite;
  }

  /**
   * Checks whether `user` is permitted to access a Pub/Sub channel or PSUBSCRIBE pattern.
   */
  public isChannelAllowed(user: AclUserRecord, channelOrPattern: string, isPattern: boolean): boolean {
    if (user.channelPatterns.length === 0) return false;

    for (const granted of user.channelPatterns) {
      if (granted === '*') return true;
      if (granted === channelOrPattern) return true;

      if (!isPattern) {
        if (matchAclGlob(granted, channelOrPattern)) return true;
      } else {
        // For PSUBSCRIBE patterns: if target has no glob metacharacters, treat as literal channel;
        // otherwise require a granted wildcard '*' pattern that covers the requested glob pattern.
        if (!GLOB_META_REGEX.test(channelOrPattern)) {
          if (matchAclGlob(granted, channelOrPattern)) return true;
        } else if (granted.includes('*') && matchAclGlob(granted, channelOrPattern)) {
          return true;
        }
      }
    }

    return false;
  }

  private addKeyRule(user: AclUserRecord, pattern: string, read: boolean, write: boolean): void {
    if (pattern.length === 0) {
      throw new Error('ERR Error in ACL SETUSER modifier: empty key pattern');
    }
    const existing = user.keyRules.find((kr) => kr.pattern === pattern);
    if (existing) {
      if (read) existing.read = true;
      if (write) existing.write = true;
      return;
    }
    user.keyRules.push({ pattern, read, write });
  }

  private addChannelPattern(user: AclUserRecord, pattern: string): void {
    if (pattern.length === 0) {
      throw new Error('ERR Error in ACL SETUSER modifier: empty channel pattern');
    }
    if (!user.channelPatterns.includes(pattern)) {
      user.channelPatterns.push(pattern);
    }
  }

  private applyCommandRule(user: AclUserRecord, rawRule: string): void {
    const isAdd = rawRule.startsWith('+');
    const body = rawRule.slice(1).toLowerCase();

    if (body.length === 0) {
      throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': empty command rule`);
    }

    if (body === '@all') {
      if (isAdd) {
        user.enabledCommands = new Set<string>(COMMAND_CATEGORY_MAP.keys());
        user.allowUnregistered = true;
        user.commandRules = ['+@all'];
      } else {
        user.enabledCommands.clear();
        user.allowUnregistered = false;
        user.commandRules = ['-@all'];
      }
      return;
    }

    if (body.startsWith('@')) {
      const cat = body.slice(1) as AclCategoryName;
      const cmds = CATEGORY_COMMANDS_MAP.get(cat);
      if (!cmds) {
        throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': unknown category '${cat}'`);
      }
      for (const cmd of cmds) {
        if (isAdd) {
          user.enabledCommands.add(cmd);
        } else {
          user.enabledCommands.delete(cmd);
        }
      }
      user.commandRules.push(`${isAdd ? '+' : '-'}@${cat}`);
      return;
    }

    if (!COMMAND_CATEGORY_MAP.has(body)) {
      throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': unknown command '${body}'`);
    }

    const subcommands = PARENT_SUBCOMMANDS_MAP.get(body);
    if (isAdd) {
      user.enabledCommands.add(body);
      if (subcommands) {
        for (const sub of subcommands) {
          user.enabledCommands.add(sub);
        }
      }
    } else {
      user.enabledCommands.delete(body);
      if (subcommands) {
        for (const sub of subcommands) {
          user.enabledCommands.delete(sub);
        }
      }
      const pipeIdx = body.indexOf('|');
      if (pipeIdx !== -1) {
        user.enabledCommands.delete(body.slice(0, pipeIdx));
      }
    }
    user.commandRules.push(`${isAdd ? '+' : '-'}${body}`);
  }

  protected applyRuleToken(user: AclUserRecord, rawRule: string): void {
    if (rawRule.length === 0) {
      throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': empty rule`);
    }

    if (rawRule === 'on') {
      user.enabled = true;
      return;
    }
    if (rawRule === 'off') {
      user.enabled = false;
      return;
    }
    if (rawRule === 'nopass') {
      user.nopass = true;
      user.passwords.clear();
      return;
    }
    if (rawRule === 'resetpass') {
      user.nopass = false;
      user.passwords.clear();
      return;
    }
    if (rawRule === 'allkeys') {
      this.addKeyRule(user, '*', true, true);
      return;
    }
    if (rawRule === 'resetkeys') {
      user.keyRules = [];
      return;
    }
    if (rawRule === 'allchannels') {
      this.addChannelPattern(user, '*');
      return;
    }
    if (rawRule === 'resetchannels') {
      user.channelPatterns = [];
      return;
    }
    if (rawRule === 'allcommands') {
      this.applyCommandRule(user, '+@all');
      return;
    }
    if (rawRule === 'nocommands') {
      this.applyCommandRule(user, '-@all');
      return;
    }
    if (rawRule === 'reset') {
      user.enabled = false;
      user.nopass = false;
      user.passwords.clear();
      user.keyRules = [];
      user.channelPatterns = [];
      user.enabledCommands.clear();
      user.allowUnregistered = false;
      user.commandRules = ['-@all'];
      user.sanitizePayload = null;
      return;
    }
    if (rawRule === 'sanitize-payload') {
      user.sanitizePayload = true;
      return;
    }
    if (rawRule === 'skip-sanitize-payload') {
      user.sanitizePayload = false;
      return;
    }
    if (rawRule.startsWith('>')) {
      const password = rawRule.slice(1);
      user.passwords.add(hashAclPassword(password));
      return;
    }
    if (rawRule.startsWith('<')) {
      const password = rawRule.slice(1);
      user.passwords.delete(hashAclPassword(password));
      return;
    }
    if (rawRule.startsWith('#')) {
      const hash = rawRule.slice(1);
      if (!SHA256_HEX_REGEX.test(hash)) {
        throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': invalid SHA-256 hash`);
      }
      user.passwords.add(hash.toLowerCase());
      return;
    }
    if (rawRule.startsWith('!')) {
      const hash = rawRule.slice(1);
      if (!SHA256_HEX_REGEX.test(hash)) {
        throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': invalid SHA-256 hash`);
      }
      user.passwords.delete(hash.toLowerCase());
      return;
    }
    if (rawRule.startsWith('~')) {
      this.addKeyRule(user, rawRule.slice(1), true, true);
      return;
    }
    const permMatch = KEY_RULE_PREFIX_REGEX.exec(rawRule);
    if (permMatch) {
      const modeToken = permMatch[1].toUpperCase();
      const pattern = permMatch[2];
      this.addKeyRule(
        user,
        pattern,
        modeToken.includes('R'),
        modeToken.includes('W')
      );
      return;
    }
    if (rawRule.startsWith('&')) {
      this.addChannelPattern(user, rawRule.slice(1));
      return;
    }
    if (rawRule.startsWith('+') || rawRule.startsWith('-')) {
      this.applyCommandRule(user, rawRule);
      return;
    }

    throw new Error(`ERR Error in ACL SETUSER modifier '${rawRule}': unrecognized ACL rule`);
  }
}

/**
 * Per-socket client connection tracking state for `CLIENT ID|SETNAME|GETNAME|LIST`.
 */
export interface ClientSession {
  id: number;
  name: string | null;
  user: string;
  authenticated: boolean;
  addr: string;
  createdAtMs: number;
  lastActiveAtMs: number;
  cmd: string;
}

/**
 * Dynamic per-client metadata merged into `CLIENT LIST` output lines.
 */
export interface ClientListMeta {
  flags?: string;
  sub?: number;
  psub?: number;
  multi?: number;
  nowMs?: number;
}

const INVALID_CLIENT_NAME_REGEX = /[\s\x00-\x20\x7f]/;

/**
 * Validates a Redis `CLIENT SETNAME` name. Empty string clears the name (`null`).
 */
export function validateClientName(name: string): string | null {
  if (name.length === 0) return null;
  if (INVALID_CLIENT_NAME_REGEX.test(name)) {
    throw new Error('ERR Client names cannot contain spaces, newlines or special characters.');
  }
  return name;
}

/**
 * Formats a `ClientSession` into a standard Redis `CLIENT LIST` line.
 */
export function formatClientListLine(session: ClientSession, meta: ClientListMeta = {}): string {
  const nowMs = meta.nowMs ?? Date.now();
  const age = Math.max(0, Math.floor((nowMs - session.createdAtMs) / 1000));
  const idle = Math.max(0, Math.floor((nowMs - session.lastActiveAtMs) / 1000));
  const flags = meta.flags ?? 'N';
  const sub = meta.sub ?? 0;
  const psub = meta.psub ?? 0;
  const multi = meta.multi ?? -1;
  const cmd = session.cmd.length > 0 ? session.cmd : 'NULL';
  const user = session.authenticated ? session.user : '';
  const addr = session.addr.length > 0 ? session.addr : 'local';

  return `id=${session.id} addr=${addr} name=${session.name ?? ''} age=${age} idle=${idle} flags=${flags} db=0 sub=${sub} psub=${psub} multi=${multi} cmd=${cmd} user=${user}`;
}

/**
 * Tracks active client connections with monotonically increasing connection IDs.
 */
export class ClientRegistry<TSocket = unknown> {
  private nextId: number = 1;
  private readonly sessions: Map<TSocket, ClientSession> = new Map();

  public register(
    socket: TSocket,
    addr: string,
    user: string = 'default',
    authenticated: boolean = true,
    nowMs: number = Date.now()
  ): ClientSession {
    const existing = this.sessions.get(socket);
    if (existing) return existing;

    const session: ClientSession = {
      id: this.nextId++,
      name: null,
      user,
      authenticated,
      addr,
      createdAtMs: nowMs,
      lastActiveAtMs: nowMs,
      cmd: '',
    };
    this.sessions.set(socket, session);
    return session;
  }

  public get(socket: TSocket): ClientSession | undefined {
    return this.sessions.get(socket);
  }

  public unregister(socket: TSocket): boolean {
    return this.sessions.delete(socket);
  }

  public touch(socket: TSocket, cmd: string, nowMs: number = Date.now()): void {
    const session = this.sessions.get(socket);
    if (!session) return;
    session.lastActiveAtMs = nowMs;
    session.cmd = cmd.toLowerCase();
  }

  public setName(socket: TSocket, rawName: string): string | null {
    const session = this.sessions.get(socket);
    if (!session) {
      throw new Error('ERR Client session not registered');
    }
    const normalized = validateClientName(rawName);
    session.name = normalized;
    return normalized;
  }

  public count(): number {
    return this.sessions.size;
  }

  public list(): ClientSession[] {
    return Array.from(this.sessions.values());
  }

  public entries(): IterableIterator<[TSocket, ClientSession]> {
    return this.sessions.entries();
  }

  public formatList(rows: Array<{ session: ClientSession; meta?: ClientListMeta }>): string {
    if (rows.length === 0) return '';
    return rows.map((r) => formatClientListLine(r.session, r.meta)).join('\n') + '\n';
  }
}

/**
 * Extracted ACL check targets for a parsed RESP command.
 */
export interface CommandResourceAccess {
  subcommand?: string;
  keys: AclKeyAccess[];
  channels: AclChannelAccess[];
}

function readRespToken(arg: RESPValue | string | Buffer | undefined): string {
  if (arg === undefined) return '';
  if (typeof arg === 'string') return arg;
  if (Buffer.isBuffer(arg)) return arg.toString('utf8');
  if (arg.type === 'bulk_string') return arg.value.toString('utf8');
  if (arg.type === 'simple_string') return arg.value;
  if (arg.type === 'integer') return arg.value.toString();
  return '';
}

const SINGLE_KEY_READ_COMMANDS = new Set([
  'TYPE', 'GET', 'STRLEN', 'GETRANGE',
  'GETBIT', 'BITCOUNT', 'BITPOS', 'BITFIELD_RO',
  'HGET', 'HMGET', 'HEXISTS', 'HGETALL', 'HKEYS', 'HVALS', 'HLEN', 'HSTRLEN', 'HRANDFIELD', 'HSCAN',
  'LRANGE', 'LLEN', 'LINDEX', 'LPOS',
  'SMEMBERS', 'SISMEMBER', 'SCARD', 'SMISMEMBER', 'SRANDMEMBER', 'SSCAN',
  'ZSCORE', 'ZMSCORE', 'ZRANGE', 'ZCARD', 'ZRANDMEMBER', 'ZRANK', 'ZREVRANK', 'ZREVRANGE', 'ZRANGEBYSCORE', 'ZREVRANGEBYSCORE', 'ZCOUNT', 'ZLEXCOUNT', 'ZRANGEBYLEX', 'ZSCAN',
  'GEOPOS', 'GEODIST', 'GEOSEARCH',
  'BF.EXISTS', 'BF.MEXISTS', 'BF.INFO',
  'CMS.QUERY', 'CMS.INFO',
  'CF.EXISTS', 'CF.MEXISTS', 'CF.COUNT', 'CF.INFO',
  'TOPK.QUERY', 'TOPK.COUNT', 'TOPK.LIST', 'TOPK.INFO',
  'TDIGEST.QUANTILE', 'TDIGEST.CDF', 'TDIGEST.MIN', 'TDIGEST.MAX', 'TDIGEST.RANK', 'TDIGEST.REVRANK',
  'TDIGEST.BYRANK', 'TDIGEST.BYREVRANK', 'TDIGEST.TRIMMED_MEAN', 'TDIGEST.INFO',
  'TS.GET', 'TS.RANGE', 'TS.REVRANGE', 'TS.INFO',
  'JSON.GET', 'JSON.TYPE', 'JSON.STRLEN', 'JSON.ARRLEN', 'JSON.ARRINDEX', 'JSON.OBJKEYS', 'JSON.OBJLEN',
  'VSIM', 'VCARD', 'VDIM', 'VEMB', 'VGETATTR', 'VINFO',
  'TTL', 'PTTL', 'EXPIRETIME', 'PEXPIRETIME', 'DUMP',
  'XRANGE', 'XREVRANGE', 'XLEN', 'XPENDING',
]);

const SINGLE_KEY_WRITE_COMMANDS = new Set([
  'SETNX', 'SETEX', 'PSETEX', 'SETRANGE',
  'HSET', 'HSETNX', 'HDEL',
  'LPUSH', 'LPUSHX', 'RPUSH', 'RPUSHX', 'LSET', 'LTRIM', 'LINSERT', 'LREM',
  'SADD', 'SREM',
  'ZADD', 'ZREM', 'ZREMRANGEBYRANK', 'ZREMRANGEBYSCORE',
  'GEOADD',
  'BF.RESERVE', 'BF.ADD', 'BF.MADD',
  'CMS.INITBYDIM', 'CMS.INITBYPROB', 'CMS.INCRBY',
  'CF.RESERVE', 'CF.ADD', 'CF.ADDNX', 'CF.INSERT', 'CF.DEL',
  'TOPK.RESERVE', 'TOPK.ADD', 'TOPK.INCRBY',
  'TDIGEST.CREATE', 'TDIGEST.ADD', 'TDIGEST.RESET',
  'TS.CREATE', 'TS.ADD', 'TS.INCRBY', 'TS.DECRBY',
  'JSON.SET', 'JSON.DEL', 'JSON.FORGET', 'JSON.CLEAR',
  'VADD', 'VREM', 'VSETATTR',
  'EXPIRE', 'PEXPIRE', 'EXPIREAT', 'PEXPIREAT', 'PERSIST', 'RESTORE',
  'XADD', 'XDEL', 'XTRIM', 'XACK', 'SETBIT', 'PFADD',
]);

const SINGLE_KEY_READWRITE_COMMANDS = new Set([
  'INCR', 'INCRBY', 'INCRBYFLOAT', 'DECR', 'DECRBY', 'APPEND', 'GETDEL', 'GETEX',
  'HINCRBY', 'HINCRBYFLOAT',
  'LPOP', 'RPOP',
  'SPOP',
  'ZINCRBY', 'ZPOPMIN', 'ZPOPMAX',
  'JSON.NUMINCRBY', 'JSON.NUMMULTBY', 'JSON.TOGGLE', 'JSON.STRAPPEND',
  'JSON.ARRAPPEND', 'JSON.ARRINSERT', 'JSON.ARRPOP', 'JSON.ARRTRIM',
  'XCLAIM',
]);

const MULTI_KEY_READ_COMMANDS = new Set([
  'EXISTS', 'TOUCH', 'WATCH', 'MGET', 'PFCOUNT', 'SUNION', 'SINTER', 'SDIFF',
]);

/**
 * Extracts subcommand name, key accesses (with R/W mode), and Pub/Sub channels
 * from a parsed RESP command without decoding large value payloads.
 */
export function extractCommandResources(
  commandName: string,
  args: readonly (RESPValue | string | Buffer)[]
): CommandResourceAccess {
  const cmd = commandName.toUpperCase();
  const keys: AclKeyAccess[] = [];
  const channels: AclChannelAccess[] = [];
  let subcommand: string | undefined;

  if (PARENT_SUBCOMMANDS_MAP.has(cmd.toLowerCase()) && args.length >= 2) {
    subcommand = readRespToken(args[1]).toUpperCase();
    if (
      (cmd === 'MEMORY' && subcommand === 'USAGE') ||
      (cmd === 'OBJECT' && subcommand === 'ENCODING') ||
      (cmd === 'XINFO' &&
        (subcommand === 'STREAM' || subcommand === 'GROUPS' || subcommand === 'CONSUMERS'))
    ) {
      if (args.length >= 3) {
        keys.push({ key: readRespToken(args[2]), mode: 'read' });
      }
    } else if (
      cmd === 'XGROUP' &&
      (subcommand === 'CREATE' ||
        subcommand === 'DESTROY' ||
        subcommand === 'SETID' ||
        subcommand === 'CREATECONSUMER' ||
        subcommand === 'DELCONSUMER')
    ) {
      if (args.length >= 3) {
        keys.push({ key: readRespToken(args[2]), mode: 'write' });
      }
    }
    return { subcommand, keys, channels };
  }

  if (SINGLE_KEY_READ_COMMANDS.has(cmd)) {
    if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'read' });
    return { keys, channels };
  }

  if (SINGLE_KEY_WRITE_COMMANDS.has(cmd)) {
    if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'write' });
    return { keys, channels };
  }

  if (SINGLE_KEY_READWRITE_COMMANDS.has(cmd)) {
    if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'readwrite' });
    return { keys, channels };
  }

  if (MULTI_KEY_READ_COMMANDS.has(cmd)) {
    for (let i = 1; i < args.length; i++) {
      keys.push({ key: readRespToken(args[i]), mode: 'read' });
    }
    return { keys, channels };
  }

  switch (cmd) {
    case 'SET': {
      if (args.length >= 2) {
        let hasGet = false;
        for (let i = 3; i < args.length; i++) {
          const opt = readRespToken(args[i]).toUpperCase();
          if (opt === 'GET') {
            hasGet = true;
          } else if (opt === 'EX' || opt === 'PX' || opt === 'EXAT' || opt === 'PXAT') {
            i++;
          }
        }
        keys.push({ key: readRespToken(args[1]), mode: hasGet ? 'readwrite' : 'write' });
      }
      break;
    }

    case 'BITFIELD': {
      if (args.length >= 2) {
        let hasWrite = false;
        for (let i = 2; i < args.length; ) {
          const sub = readRespToken(args[i]).toUpperCase();
          if (sub === 'SET' || sub === 'INCRBY') {
            hasWrite = true;
            i += 4;
          } else if (sub === 'GET') {
            i += 3;
          } else if (sub === 'OVERFLOW') {
            i += 2;
          } else {
            i++;
          }
        }
        keys.push({ key: readRespToken(args[1]), mode: hasWrite ? 'readwrite' : 'read' });
      }
      break;
    }

    case 'DEL':
    case 'UNLINK': {
      for (let i = 1; i < args.length; i++) {
        keys.push({ key: readRespToken(args[i]), mode: 'write' });
      }
      break;
    }

    case 'MSET':
    case 'MSETNX': {
      for (let i = 1; i < args.length; i += 2) {
        keys.push({ key: readRespToken(args[i]), mode: 'write' });
      }
      break;
    }

    case 'BLPOP':
    case 'BRPOP': {
      if (args.length >= 3) {
        for (let i = 1; i < args.length - 1; i++) {
          keys.push({ key: readRespToken(args[i]), mode: 'readwrite' });
        }
      }
      break;
    }

    case 'LMOVE':
    case 'SMOVE':
    case 'RENAME':
    case 'RENAMENX': {
      if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'readwrite' });
      if (args.length >= 3) keys.push({ key: readRespToken(args[2]), mode: 'write' });
      break;
    }

    case 'COPY': {
      if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'read' });
      if (args.length >= 3) keys.push({ key: readRespToken(args[2]), mode: 'write' });
      break;
    }

    case 'SUNIONSTORE':
    case 'SINTERSTORE':
    case 'SDIFFSTORE':
    case 'PFMERGE': {
      if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'write' });
      for (let i = 2; i < args.length; i++) {
        keys.push({ key: readRespToken(args[i]), mode: 'read' });
      }
      break;
    }

    case 'BITOP': {
      if (args.length >= 3) keys.push({ key: readRespToken(args[2]), mode: 'write' });
      for (let i = 3; i < args.length; i++) {
        keys.push({ key: readRespToken(args[i]), mode: 'read' });
      }
      break;
    }

    case 'ZMPOP': {
      if (args.length >= 3) {
        const numKeys = Number(readRespToken(args[1]));
        if (Number.isInteger(numKeys) && numKeys > 0) {
          const limit = Math.min(args.length, 2 + numKeys);
          for (let i = 2; i < limit; i++) {
            keys.push({ key: readRespToken(args[i]), mode: 'readwrite' });
          }
        }
      }
      break;
    }

    case 'CMS.MERGE':
    case 'TDIGEST.MERGE':
    case 'ZUNIONSTORE':
    case 'ZINTERSTORE': {
      if (args.length >= 2) keys.push({ key: readRespToken(args[1]), mode: 'write' });
      if (args.length >= 3) {
        const numKeys = Number(readRespToken(args[2]));
        if (Number.isInteger(numKeys) && numKeys > 0) {
          const limit = Math.min(args.length, 3 + numKeys);
          for (let i = 3; i < limit; i++) {
            keys.push({ key: readRespToken(args[i]), mode: 'read' });
          }
        }
      }
      break;
    }

    case 'TS.MADD': {
      for (let i = 1; i + 2 < args.length; i += 3) {
        keys.push({ key: readRespToken(args[i]), mode: 'write' });
      }
      break;
    }

    case 'JSON.MGET': {
      if (args.length >= 3) {
        for (let i = 1; i < args.length - 1; i++) {
          keys.push({ key: readRespToken(args[i]), mode: 'read' });
        }
      }
      break;
    }

    case 'XREAD':
    case 'XREADGROUP': {
      const mode: AclKeyAccessMode = cmd === 'XREADGROUP' ? 'readwrite' : 'read';
      let i = 1;
      if (cmd === 'XREADGROUP' && i + 2 < args.length && readRespToken(args[i]).toUpperCase() === 'GROUP') {
        i += 3;
      }
      for (; i < args.length; i++) {
        const token = readRespToken(args[i]).toUpperCase();
        if (token === 'COUNT' || token === 'BLOCK') {
          i++;
        } else if (token === 'NOACK') {
          continue;
        } else if (token === 'STREAMS') {
          const remaining = args.length - (i + 1);
          if (remaining >= 2 && remaining % 2 === 0) {
            const half = remaining / 2;
            for (let k = 0; k < half; k++) {
              keys.push({ key: readRespToken(args[i + 1 + k]), mode });
            }
          }
          break;
        }
      }
      break;
    }

    case 'PUBLISH':
    case 'SPUBLISH': {
      if (args.length >= 2) {
        channels.push({ channel: readRespToken(args[1]), isPattern: false });
      }
      break;
    }

    case 'SUBSCRIBE':
    case 'SSUBSCRIBE': {
      for (let i = 1; i < args.length; i++) {
        channels.push({ channel: readRespToken(args[i]), isPattern: false });
      }
      break;
    }

    case 'PSUBSCRIBE': {
      for (let i = 1; i < args.length; i++) {
        channels.push({ channel: readRespToken(args[i]), isPattern: true });
      }
      break;
    }

    default:
      break;
  }

  return { subcommand, keys, channels };
}
