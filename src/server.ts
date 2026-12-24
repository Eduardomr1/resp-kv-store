import net from 'node:net';
import { performance } from 'node:perf_hooks';
import { RESPParser, ProtocolError } from './resp/parser.ts';
import { RESPSerializer, RESP_CONSTANTS } from './resp/serializer.ts';
import type { RESPValue } from './resp/types.ts';
import { StorageEngine } from './storage/engine.ts';
import { BitmapHelper, type BitfieldOp, type BitfieldOverflowMode } from './storage/bitmap.ts';
import {
  WrongTypeError,
  type SetOptions,
  type GetExOptions,
  type RestoreOptions,
  type LPosOptions,
} from './storage/types.ts';
import type { StreamEntry } from './storage/stream.ts';
import {
  parseDuplicatePolicy,
  parseAggregationType,
  type DuplicatePolicy,
  type TimeSeriesOptions,
  type TimeSeriesAddOptions,
  type TimeSeriesRangeOptions,
  type TimeSeriesMRangeOptions,
} from './storage/timeseries.ts';
import {
  parseJsonValue,
  type JsonFormatOptions,
  type JsonSetOptions,
} from './storage/json.ts';
import {
  parseVectorFP32Blob,
  parseVectorMetric,
  parseVectorQuantization,
  type VectorInput,
  type VectorAddEntryOptions,
  type VectorSimOptions,
} from './storage/vectorset.ts';
import { OOMError, type EvictionPolicy } from './eviction/types.ts';
import { RDBEncoder } from './storage/rdb.ts';
import { ReplicationManager } from './replication/manager.ts';
import { PubSubHub, globToRegex } from './pubsub/hub.ts';
import { KeyspaceNotifier, parseKeyspaceFlags } from './pubsub/keyspace.ts';
import { TransactionManager, TransactionSession } from './transactions/manager.ts';
import { BlockingManager } from './blocking/manager.ts';
import { SlowlogManager } from './telemetry/slowlog.ts';
import { AclManager, ClientRegistry, extractCommandResources, type ClientSession } from './security/acl.ts';

export interface ServerOptions {
  port?: number;
  host?: string;
  engine?: StorageEngine;
  replication?: ReplicationManager;
  pubsub?: PubSubHub;
  keyspaceNotifier?: KeyspaceNotifier;
  notifyKeyspaceEvents?: string;
  transactions?: TransactionManager;
  blocking?: BlockingManager;
  slowlog?: SlowlogManager;
  acl?: AclManager;
  rdbFilePath?: string;
}

export class TCPServer {
  private server: net.Server;
  private engine: StorageEngine;
  private replication: ReplicationManager;
  private pubsub: PubSubHub;
  private keyspaceNotifier: KeyspaceNotifier;
  private transactions: TransactionManager;
  private blocking: BlockingManager;
  private slowlog: SlowlogManager;
  private acl: AclManager;
  private clientRegistry: ClientRegistry<net.Socket>;
  private streamListeners: Map<string, Set<() => void>> = new Map();
  private socketSessions: Map<net.Socket, TransactionSession> = new Map();
  private port: number;
  private host: string;
  private rdbFilePath: string;
  private isRunning: boolean = false;
  private lastCommandMutated: boolean = false;
  private lastMutatedKeys: string[] | null = null;
  private lastTimeUs: bigint = 0n;

  constructor(options: ServerOptions = {}) {
    this.port = options.port ?? 6379;
    this.host = options.host ?? '127.0.0.1';
    this.rdbFilePath = options.rdbFilePath ?? './dump.rdb';
    this.engine = options.engine ?? new StorageEngine();
    this.pubsub = options.pubsub ?? new PubSubHub();
    if (options.keyspaceNotifier) {
      this.keyspaceNotifier = options.keyspaceNotifier;
    } else if (options.notifyKeyspaceEvents !== undefined) {
      this.keyspaceNotifier = new KeyspaceNotifier(this.pubsub, options.notifyKeyspaceEvents);
    } else {
      const existingNotifier = this.engine.getKeyspaceNotifier();
      this.keyspaceNotifier =
        existingNotifier && (!options.pubsub || existingNotifier.getPubSub() === this.pubsub)
          ? existingNotifier
          : new KeyspaceNotifier(this.pubsub, '');
    }
    this.engine.setKeyspaceNotifier(this.keyspaceNotifier);
    this.transactions = options.transactions ?? new TransactionManager();
    this.blocking = options.blocking ?? new BlockingManager({ storage: this.engine });
    this.slowlog = options.slowlog ?? new SlowlogManager();
    this.acl = options.acl ?? new AclManager();
    this.clientRegistry = new ClientRegistry<net.Socket>();
    this.replication =
      options.replication ??
      new ReplicationManager({
        engine: this.engine,
        listeningPort: this.port,
      });

    this.server = net.createServer((socket) => this.handleConnection(socket));
    this.server.on('error', (err) => {
      console.error('[Server Error]', err);
    });
  }

  public getStorage(): StorageEngine {
    return this.engine;
  }

  public getReplication(): ReplicationManager {
    return this.replication;
  }

  public getPubSub(): PubSubHub {
    return this.pubsub;
  }

  public getKeyspaceNotifier(): KeyspaceNotifier {
    return this.keyspaceNotifier;
  }

  public getTransactions(): TransactionManager {
    return this.transactions;
  }

  public getBlocking(): BlockingManager {
    return this.blocking;
  }

  public getSlowlog(): SlowlogManager {
    return this.slowlog;
  }

  public getAcl(): AclManager {
    return this.acl;
  }

  public getClients(): ClientSession[] {
    return this.clientRegistry.list();
  }

  public start(): Promise<void> {
    return new Promise((resolve, reject) => {
      this.server.listen(this.port, this.host, () => {
        this.isRunning = true;
        console.log(`[RESP Server] Listening on ${this.host}:${this.port} (Process PID: ${process.pid})`);
        resolve();
      });

      this.server.once('error', (err) => {
        if (!this.isRunning) reject(err);
      });
    });
  }

  public stop(): Promise<void> {
    return new Promise((resolve) => {
      this.replication.disconnect().catch(() => {});
      this.engine.close();
      this.server.close(() => {
        this.isRunning = false;
        resolve();
      });
    });
  }

  private handleConnection(socket: net.Socket): void {
    socket.setNoDelay(true);
    const parser = new RESPParser();
    const session = this.transactions.createSession();
    this.socketSessions.set(socket, session);
    const clientAddr = socket.remoteAddress ? `${socket.remoteAddress}:${socket.remotePort ?? 0}` : '127.0.0.1:0';
    this.clientRegistry.register(socket, clientAddr, 'default', this.acl.isDefaultAutoAuth());

    socket.on('data', (chunk) => {
      try {
        parser.feed(chunk);
        const commands = parser.parse();

        for (const cmd of commands) {
          const startUs = performance.now() * 1000;
          const response = this.executeCommand(cmd, socket);
          const durationUs = performance.now() * 1000 - startUs;

          if (cmd.type === 'array' && cmd.value.length > 0) {
            const firstCmd = (cmd.value[0] as any).value?.toString('utf8').toUpperCase();
            if (firstCmd !== 'SLOWLOG') {
              const cs = this.clientRegistry.get(socket);
              let recordedArgs = cmd.value.map((v: any) => v.value);
              if (firstCmd === 'AUTH') {
                recordedArgs =
                  recordedArgs.length >= 3
                    ? [recordedArgs[0], recordedArgs[1], Buffer.from('(redacted)')]
                    : [recordedArgs[0], Buffer.from('(redacted)')];
              } else if (firstCmd === 'ACL' && recordedArgs.length >= 3) {
                const aclSub = Buffer.isBuffer(recordedArgs[1])
                  ? recordedArgs[1].toString('utf8').toUpperCase()
                  : '';
                if (aclSub === 'SETUSER') {
                  recordedArgs = recordedArgs.map((arg: any, idx: number) => {
                    if (idx < 3 || !Buffer.isBuffer(arg)) return arg;
                    const s = arg.toString('utf8');
                    if (s.startsWith('>') || s.startsWith('<') || s.startsWith('#') || s.startsWith('!')) {
                      return Buffer.from('(redacted)');
                    }
                    return arg;
                  });
                }
              }
              this.slowlog.record(
                durationUs,
                recordedArgs,
                socket.remoteAddress ? `${socket.remoteAddress}:${socket.remotePort}` : '',
                cs?.name ?? ''
              );
            }
          }

          if (response && socket.writable) {
            socket.write(response);
          }
        }
      } catch (err) {
        if (err instanceof ProtocolError) {
          socket.write(RESPSerializer.encodeError(err.message, 'ERR'));
          socket.end();
        } else if (err instanceof WrongTypeError) {
          socket.write(RESPSerializer.encodeError(err.message, 'WRONGTYPE'));
        } else if (err instanceof OOMError) {
          socket.write(RESPSerializer.encodeError(err.message, 'OOM'));
        } else {
          console.error('[Socket Execution Error]', err);
          socket.write(RESPSerializer.encodeError('Internal server error'));
        }
      }
    });

    socket.on('close', () => {
      this.pubsub.removeSubscriber(socket);
      this.blocking.removeClient(socket);
      this.transactions.unwatch(session);
      this.socketSessions.delete(socket);
      this.clientRegistry.unregister(socket);
    });

    socket.on('error', (err) => {
      if ((err as any).code !== 'ECONNRESET') {
        console.error('[Client Socket Error]', err.message);
      }
    });
  }

  private notifyStreamKey(key: string): void {
    const listeners = this.streamListeners.get(key);
    if (listeners) {
      for (const cb of Array.from(listeners)) {
        cb();
      }
    }
  }

  private formatStreamEntriesArray(entries: StreamEntry[]): Buffer {
    const list: any[] = [];
    for (const e of entries) {
      const flat: (string | Buffer)[] = [];
      for (const [k, v] of e.fields) {
        flat.push(k, v);
      }
      list.push([e.id, flat]);
    }
    return RESPSerializer.encodeArray(list);
  }

  private static readonly WRITE_COMMANDS = new Set([
    'SET', 'SETNX', 'SETEX', 'PSETEX', 'SETRANGE', 'MSET', 'MSETNX',
    'INCR', 'INCRBY', 'INCRBYFLOAT', 'DECR', 'DECRBY', 'APPEND', 'GETDEL', 'GETEX',
    'DEL', 'UNLINK', 'RENAME', 'RENAMENX', 'COPY',
    'HSET', 'HSETNX', 'HINCRBY', 'HINCRBYFLOAT', 'HDEL',
    'LPUSH', 'LPUSHX', 'RPUSH', 'RPUSHX', 'LPOP', 'RPOP', 'LSET', 'LTRIM', 'LMOVE', 'LINSERT', 'LREM',
    'SADD', 'SREM', 'SPOP', 'SMOVE', 'SUNIONSTORE', 'SINTERSTORE', 'SDIFFSTORE',
    'ZADD', 'ZINCRBY', 'ZREM', 'ZREMRANGEBYRANK', 'ZREMRANGEBYSCORE', 'ZUNIONSTORE', 'ZINTERSTORE', 'ZPOPMIN', 'ZPOPMAX', 'ZMPOP',
    'EXPIRE', 'PEXPIRE', 'EXPIREAT', 'PEXPIREAT', 'PERSIST',
    'FLUSHALL', 'FLUSHDB', 'XADD', 'XDEL', 'XTRIM', 'SETBIT', 'BITOP', 'BITFIELD', 'PFADD', 'PFMERGE',
    'BF.RESERVE', 'BF.ADD', 'BF.MADD', 'CMS.INITBYDIM', 'CMS.INITBYPROB', 'CMS.INCRBY', 'CMS.MERGE',
    'CF.RESERVE', 'CF.ADD', 'CF.ADDNX', 'CF.INSERT', 'CF.DEL',
    'TOPK.RESERVE', 'TOPK.ADD', 'TOPK.INCRBY',
    'TDIGEST.CREATE', 'TDIGEST.ADD', 'TDIGEST.RESET', 'TDIGEST.MERGE',
    'TS.CREATE', 'TS.ADD', 'TS.MADD', 'TS.INCRBY', 'TS.DECRBY',
    'JSON.SET', 'JSON.DEL', 'JSON.FORGET', 'JSON.CLEAR',
    'JSON.NUMINCRBY', 'JSON.NUMMULTBY', 'JSON.TOGGLE', 'JSON.STRAPPEND',
    'JSON.ARRAPPEND', 'JSON.ARRINSERT', 'JSON.ARRPOP', 'JSON.ARRTRIM',
    'VADD', 'VREM', 'VSETATTR',
    'RESTORE'
  ]);

  private static parseStrictInt64(raw: string): bigint | null {
    if (!/^[+-]?\d+$/.test(raw)) return null;
    try {
      const val = BigInt(raw);
      if (val < -9223372036854775808n || val > 9223372036854775807n) return null;
      return val;
    } catch {
      return null;
    }
  }

  private static parseBitfieldArgs(args: RESPValue[], readOnly: boolean): BitfieldOp[] {
    const ops: BitfieldOp[] = [];
    let i = 2;

    while (i < args.length) {
      const subcmd = (args[i] as any).value.toString('utf8').toUpperCase();
      if (readOnly && subcmd !== 'GET') {
        throw new Error('ERR BITFIELD_RO only supports the GET subcommand');
      }

      if (subcmd === 'GET') {
        if (i + 2 >= args.length) throw new Error('ERR syntax error');
        const encoding = BitmapHelper.parseBitfieldEncoding((args[i + 1] as any).value.toString('utf8'));
        const offset = BitmapHelper.parseBitfieldOffset(
          (args[i + 2] as any).value.toString('utf8'),
          encoding.bits
        );
        ops.push({ type: 'GET', encoding, offset });
        i += 3;
      } else if (subcmd === 'SET' || subcmd === 'INCRBY') {
        if (i + 3 >= args.length) throw new Error('ERR syntax error');
        const encoding = BitmapHelper.parseBitfieldEncoding((args[i + 1] as any).value.toString('utf8'));
        const offset = BitmapHelper.parseBitfieldOffset(
          (args[i + 2] as any).value.toString('utf8'),
          encoding.bits
        );
        const intVal = TCPServer.parseStrictInt64((args[i + 3] as any).value.toString('utf8'));
        if (intVal === null) {
          throw new Error('ERR value is not an integer or out of range');
        }
        if (subcmd === 'SET') {
          ops.push({ type: 'SET', encoding, offset, value: intVal });
        } else {
          ops.push({ type: 'INCRBY', encoding, offset, increment: intVal });
        }
        i += 4;
      } else if (subcmd === 'OVERFLOW') {
        if (i + 1 >= args.length) throw new Error('ERR syntax error');
        const mode = (args[i + 1] as any).value.toString('utf8').toUpperCase();
        if (mode !== 'WRAP' && mode !== 'SAT' && mode !== 'FAIL') {
          throw new Error('ERR Invalid OVERFLOW type specified');
        }
        ops.push({ type: 'OVERFLOW', mode: mode as BitfieldOverflowMode });
        i += 2;
      } else {
        throw new Error('ERR syntax error');
      }
    }

    return ops;
  }

  private getOrCreateClientSession(socket: net.Socket): ClientSession {
    let cs = this.clientRegistry.get(socket);
    if (!cs) {
      const addr = socket.remoteAddress ? `${socket.remoteAddress}:${socket.remotePort ?? 0}` : 'local';
      cs = this.clientRegistry.register(socket, addr, 'default', this.acl.isDefaultAutoAuth());
    }
    return cs;
  }

  private static argToString(arg: RESPValue): string {
    if (arg.type === 'bulk_string') return arg.value.toString('utf8');
    if (arg.type === 'simple_string') return arg.value;
    if (arg.type === 'integer') return arg.value.toString();
    return '';
  }

  private static parseIntercardArgs(
    args: any[],
    cmdName: string,
  ): { keys: string[]; limit: number } | Buffer {
    if (args.length < 3) {
      return RESPSerializer.encodeError(`wrong number of arguments for '${cmdName}' command`);
    }
    const numkeys = TCPServer.parseStrictInt((args[1] as any).value.toString('utf8'));
    if (numkeys === null) {
      return RESPSerializer.encodeError('value is not an integer or out of range');
    }
    if (numkeys <= 0) {
      return RESPSerializer.encodeError("numkeys can't be less than 1");
    }
    if (args.length < 2 + numkeys) {
      return RESPSerializer.encodeError(`wrong number of arguments for '${cmdName}' command`);
    }
    const keys = args.slice(2, 2 + numkeys).map((a: any) => a.value.toString('utf8'));
    let limit = 0;

    if (args.length === 2 + numkeys) {
      return { keys, limit };
    }
    if (
      args.length === 4 + numkeys &&
      (args[2 + numkeys] as any).value.toString('utf8').toUpperCase() === 'LIMIT'
    ) {
      const parsedLimit = TCPServer.parseStrictInt((args[3 + numkeys] as any).value.toString('utf8'));
      if (parsedLimit === null) {
        return RESPSerializer.encodeError('value is not an integer or out of range');
      }
      if (parsedLimit < 0) {
        return RESPSerializer.encodeError("LIMIT can't be negative");
      }
      limit = parsedLimit;
      return { keys, limit };
    }
    return RESPSerializer.encodeError('syntax error');
  }

  private static parseStrictInt(raw: string): number | null {
    if (!/^[+-]?\d+$/.test(raw)) return null;
    const num = Number(raw);
    if (!Number.isSafeInteger(num)) return null;
    return num;
  }

  private static parseStrictFloat(raw: string): number | null {
    const trimmed = raw.trim();
    if (trimmed.length === 0) return null;
    const num = Number(trimmed);
    if (!Number.isFinite(num)) return null;
    return num;
  }

  private static formatFloat(val: number): string {
    if (Number.isNaN(val)) return 'nan';
    if (val === Infinity) return 'inf';
    if (val === -Infinity) return '-inf';
    if (Object.is(val, -0)) return '0';
    return val.toString();
  }

  private static parseTsTimestamp(raw: string): number | '*' | null {
    if (raw === '*') return '*';
    const parsed = TCPServer.parseStrictInt(raw);
    if (parsed === null || parsed < 0) return null;
    return parsed;
  }

  private static parseTsRangeBound(raw: string, bound: 'from' | 'to'): number | null {
    if (bound === 'from' && raw === '-') return 0;
    if (bound === 'to' && raw === '+') return Number.MAX_SAFE_INTEGER;
    const parsed = TCPServer.parseStrictInt(raw);
    if (parsed === null || parsed < 0) return null;
    return parsed;
  }

  private static parseTsAlign(raw: string): number | '-' | '+' | null {
    const lower = raw.toLowerCase();
    if (lower === '-' || lower === 'start') return '-';
    if (lower === '+' || lower === 'end') return '+';
    const parsed = TCPServer.parseStrictInt(raw);
    if (parsed === null || parsed < 0) return null;
    return parsed;
  }

  private static parseTsRangeClause(
    args: RESPValue[],
    startIdx: number,
    cmdName: string
  ): { options: TimeSeriesRangeOptions } | { error: string } {
    const options: TimeSeriesRangeOptions = {};
    let pendingAlign: number | '-' | '+' | undefined;

    for (let i = startIdx; i < args.length; i++) {
      const opt = (args[i] as any).value.toString('utf8').toUpperCase();
      if (opt === 'COUNT') {
        if (i + 1 >= args.length) {
          return { error: `ERR syntax error in ${cmdName}` };
        }
        const count = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
        if (count === null || count < 0) {
          return { error: 'ERR TSDB: COUNT must be a non-negative integer' };
        }
        options.count = count;
      } else if (opt === 'ALIGN') {
        if (i + 1 >= args.length) {
          return { error: `ERR syntax error in ${cmdName}` };
        }
        const align = TCPServer.parseTsAlign((args[++i] as any).value.toString('utf8'));
        if (align === null) {
          return { error: 'ERR TSDB: invalid ALIGN value' };
        }
        pendingAlign = align;
      } else if (opt === 'AGGREGATION') {
        if (i + 2 >= args.length) {
          return { error: `ERR syntax error in ${cmdName}` };
        }
        const rawAgg = (args[++i] as any).value.toString('utf8');
        let aggType;
        try {
          aggType = parseAggregationType(rawAgg);
        } catch (err: any) {
          return { error: err.message };
        }
        const bucketDuration = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
        if (bucketDuration === null || bucketDuration <= 0) {
          return { error: 'ERR TSDB: bucketDuration must be a positive integer' };
        }
        options.aggregation = {
          type: aggType,
          bucketDuration,
          align: pendingAlign,
        };
      } else {
        return { error: `ERR syntax error in ${cmdName}` };
      }
    }

    if (pendingAlign !== undefined) {
      if (!options.aggregation) {
        return { error: 'ERR TSDB: ALIGN cannot be specified without AGGREGATION' };
      }
      options.aggregation.align = pendingAlign;
    }

    return { options };
  }

  private handleJsonIntArrayRead(
    args: RESPValue[],
    commandName: string,
    reader: (key: string, path: string) => Array<number | null> | null
  ): Buffer {
    this.lastCommandMutated = false;
    if (args.length !== 2 && args.length !== 3) {
      return RESPSerializer.encodeError(`wrong number of arguments for '${commandName.toLowerCase()}' command`);
    }
    const key = (args[1] as any).value.toString('utf8');
    const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
    try {
      const res = reader(key, path);
      if (res === null) return RESP_CONSTANTS.NULL_BULK;
      return RESPSerializer.encodeArray(res);
    } catch (err: any) {
      if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
      return RESPSerializer.encodeError(err.message);
    }
  }

  private handleJsonNumberMutate(
    args: RESPValue[],
    commandName: string,
    mutator: (key: string, path: string, operand: number) => Array<number | null>
  ): Buffer {
    if (args.length !== 4) {
      this.lastCommandMutated = false;
      return RESPSerializer.encodeError(`wrong number of arguments for '${commandName.toLowerCase()}' command`);
    }
    const key = (args[1] as any).value.toString('utf8');
    const path = (args[2] as any).value.toString('utf8');
    const operand = TCPServer.parseStrictFloat((args[3] as any).value.toString('utf8'));
    if (operand === null) {
      this.lastCommandMutated = false;
      return RESPSerializer.encodeError('ERR value is not a valid finite float');
    }
    try {
      const res = mutator(key, path, operand);
      if (!res.some((v) => v !== null)) {
        this.lastCommandMutated = false;
      } else {
        this.lastMutatedKeys = [key];
      }
      return RESPSerializer.encodeBulkString(JSON.stringify(res));
    } catch (err: any) {
      if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
      this.lastCommandMutated = false;
      return RESPSerializer.encodeError(err.message);
    }
  }

  private parseVectorInputArgs(
    args: RESPValue[],
    startIdx: number
  ): { vector: VectorInput; nextIdx: number } | { error: string } {
    if (startIdx + 1 >= args.length) {
      return { error: 'ERR syntax error' };
    }
    const mode = (args[startIdx] as any).value.toString('utf8').toUpperCase();
    if (mode === 'FP32') {
      const blob = (args[startIdx + 1] as any).value;
      try {
        return { vector: parseVectorFP32Blob(blob), nextIdx: startIdx + 2 };
      } catch (err: any) {
        return { error: err.message };
      }
    }
    if (mode === 'VALUES') {
      const dim = TCPServer.parseStrictInt((args[startIdx + 1] as any).value.toString('utf8'));
      if (dim === null || dim <= 0) {
        return { error: 'ERR Vector dimension must be a positive integer' };
      }
      if (startIdx + 2 + dim > args.length) {
        return { error: 'ERR syntax error' };
      }
      const vec = new Array<number>(dim);
      for (let i = 0; i < dim; i++) {
        const val = TCPServer.parseStrictFloat((args[startIdx + 2 + i] as any).value.toString('utf8'));
        if (val === null) {
          return { error: 'ERR Vector contains non-finite values' };
        }
        vec[i] = val;
      }
      return { vector: vec, nextIdx: startIdx + 2 + dim };
    }
    return { error: "ERR syntax error: expected 'FP32' or 'VALUES'" };
  }

  private touchKeysForCommand(commandName: string, args: RESPValue[]): void {
    if (this.lastMutatedKeys !== null) {
      for (const k of this.lastMutatedKeys) {
        this.transactions.touchKey(k);
      }
      return;
    }
    if (args.length < 2) return;
    if (commandName === 'FLUSHALL' || commandName === 'FLUSHDB') {
      for (const key of this.transactions.keyVersions.keys()) {
        this.transactions.touchKey(key);
      }
      return;
    }
    if (commandName === 'DEL' || commandName === 'UNLINK' || commandName === 'EXISTS') {
      for (let i = 1; i < args.length; i++) {
        this.transactions.touchKey((args[i] as any).value.toString('utf8'));
      }
      return;
    }
    if ((commandName === 'RENAME' || commandName === 'RENAMENX') && args.length >= 3) {
      this.transactions.touchKey((args[1] as any).value.toString('utf8'));
      this.transactions.touchKey((args[2] as any).value.toString('utf8'));
      return;
    }
    if (commandName === 'COPY' && args.length >= 3) {
      this.transactions.touchKey((args[2] as any).value.toString('utf8'));
      return;
    }
    if (commandName === 'MSET' || commandName === 'MSETNX') {
      for (let i = 1; i < args.length; i += 2) {
        this.transactions.touchKey((args[i] as any).value.toString('utf8'));
      }
      return;
    }
    if (commandName === 'BITOP' && args.length >= 3) {
      const destKey = (args[2] as any).value.toString('utf8');
      this.transactions.touchKey(destKey);
      return;
    }
    const key = (args[1] as any).value.toString('utf8');
    this.transactions.touchKey(key);
  }

  private executeCommand(value: RESPValue, socket: net.Socket): Buffer | null {
    if (value.type !== 'array') {
      return RESPSerializer.encodeError('Expected array command');
    }

    const args = value.value;
    if (args.length === 0) return null;

    const first = args[0];
    if (first.type !== 'bulk_string') {
      return RESPSerializer.encodeError('Invalid command token format');
    }

    const commandName = first.value.toString('utf8').toUpperCase();
    const session = this.socketSessions.get(socket) ?? this.transactions.createSession();
    const clientSession = this.getOrCreateClientSession(socket);
    this.clientRegistry.touch(socket, commandName);

    if (commandName === 'REPLCONF' || commandName === 'PSYNC') {
      return this.replication.handleCommand(value, socket);
    }

    // 0. Authentication & Pre-dispatch ACL Enforcement
    if (commandName !== 'AUTH' && commandName !== 'QUIT' && commandName !== 'RESET') {
      if (!clientSession.authenticated) {
        return RESPSerializer.encodeError('NOAUTH Authentication required.', 'NOAUTH');
      }
      const access = extractCommandResources(commandName, args);
      const aclCheck = this.acl.checkPermission(
        clientSession.user,
        commandName,
        access.subcommand,
        access.keys,
        access.channels
      );
      if (!aclCheck.allowed) {
        return RESPSerializer.encodeError(aclCheck.error, 'NOPERM');
      }
    }

    // 1. PubSub context mode filter
    if (this.pubsub.isPubSubMode(socket)) {
      const allowed = new Set([
        'SUBSCRIBE',
        'PSUBSCRIBE',
        'UNSUBSCRIBE',
        'PUNSUBSCRIBE',
        'SSUBSCRIBE',
        'SUNSUBSCRIBE',
        'PING',
        'RESET',
        'QUIT',
      ]);
      if (!allowed.has(commandName)) {
        return RESPSerializer.encodeError(
          `Can't execute '${commandName.toLowerCase()}': only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT / RESET are allowed in this context`
        );
      }
    }

    // 2. Transaction MULTI queueing check
    if (session.isMulti) {
      if (commandName === 'RESET') {
        return this.dispatchCommand(commandName, args, socket, session);
      }
      if (commandName === 'EXEC') {
        return this.transactions.exec(session);
      }
      if (commandName === 'DISCARD') {
        return this.transactions.discard(session);
      }
      if (commandName === 'MULTI') {
        return this.transactions.multi(session);
      }
      if (commandName === 'WATCH') {
        const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
        return this.transactions.watch(session, ...keys);
      }

      session.enqueue(
        commandName,
        args.map((a: any) => a.value),
        () => {
          if (commandName !== 'AUTH' && commandName !== 'QUIT') {
            if (!clientSession.authenticated) {
              return RESPSerializer.encodeError('NOAUTH Authentication required.', 'NOAUTH');
            }
            const access = extractCommandResources(commandName, args);
            const aclCheck = this.acl.checkPermission(
              clientSession.user,
              commandName,
              access.subcommand,
              access.keys,
              access.channels
            );
            if (!aclCheck.allowed) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError(aclCheck.error, 'NOPERM');
            }
          }
          this.lastCommandMutated = TCPServer.WRITE_COMMANDS.has(commandName);
          this.lastMutatedKeys = null;
          const res = this.dispatchCommand(commandName, args, socket, session) ?? RESP_CONSTANTS.OK;
          if (res && this.lastCommandMutated && res[0] !== 0x2d) {
            this.replication.propagate(RESPSerializer.encodeArray(args));
            this.touchKeysForCommand(commandName, args);
          }
          return res;
        }
      );
      return RESP_CONSTANTS.QUEUED;
    }

    this.lastCommandMutated = TCPServer.WRITE_COMMANDS.has(commandName);
    this.lastMutatedKeys = null;
    const result = this.dispatchCommand(commandName, args, socket, session);
    if (result && this.lastCommandMutated) {
      if (result.length > 0 && result[0] !== 0x2d) {
        this.replication.propagate(RESPSerializer.encodeArray(args));
        this.touchKeysForCommand(commandName, args);
      }
    }
    return result;
  }

  private dispatchCommand(
    commandName: string,
    args: RESPValue[],
    socket: net.Socket,
    session: TransactionSession
  ): Buffer | null {
    try {
      switch (commandName) {
        // =======================
        // CONNECTION & BASE
        // =======================
        case 'PING': {
          if (args.length > 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'ping' command");
          }
          if (args.length === 2 && args[1].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'ping' command");
          }
          if (this.pubsub.isPubSubMode(socket)) {
            const payload = args.length === 2 && args[1].type === 'bulk_string' ? args[1].value : '';
            return RESPSerializer.encodeArray(['pong', payload]);
          }
          if (args.length === 1) return RESP_CONSTANTS.PONG;
          return RESPSerializer.encodeBulkString((args[1] as any).value);
        }

        case 'RESET': {
          if (args.length !== 1) {
            return RESPSerializer.encodeError("wrong number of arguments for 'reset' command");
          }
          this.pubsub.removeSubscriber(socket);
          if (session.isMulti) {
            this.transactions.discard(session);
          }
          this.transactions.unwatch(session);
          const cs = this.clientRegistry.get(socket);
          if (cs) {
            cs.name = null;
            cs.user = 'default';
            cs.authenticated = this.acl.isDefaultAutoAuth();
          }
          return RESPSerializer.encodeSimpleString('RESET');
        }

        case 'ECHO': {
          if (args.length !== 2 || args[1].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'echo' command");
          }
          return RESPSerializer.encodeBulkString(args[1].value);
        }

        case 'TIME': {
          if (args.length !== 1) {
            return RESPSerializer.encodeError("wrong number of arguments for 'time' command");
          }
          const wallMs = BigInt(Date.now());
          const subUs = (process.hrtime.bigint() / 1000n) % 1000n;
          let totalUs = wallMs * 1000n + subUs;
          if (totalUs < this.lastTimeUs && this.lastTimeUs - totalUs < 1000n) {
            totalUs = this.lastTimeUs;
          }
          this.lastTimeUs = totalUs;
          const unixSeconds = (totalUs / 1_000_000n).toString();
          const microSeconds = (totalUs % 1_000_000n).toString();
          return RESPSerializer.encodeArray([unixSeconds, microSeconds]);
        }

        case 'TYPE': {
          if (args.length !== 2 || args[1].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'type' command");
          }
          const key = args[1].value.toString('utf8');
          return RESPSerializer.encodeSimpleString(this.engine.type(key));
        }

        // =======================
        // TRANSACTIONS
        // =======================
        case 'MULTI': {
          return this.transactions.multi(session);
        }

        case 'EXEC': {
          return this.transactions.exec(session);
        }

        case 'DISCARD': {
          return this.transactions.discard(session);
        }

        case 'WATCH': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'watch' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return this.transactions.watch(session, ...keys);
        }

        case 'UNWATCH': {
          return this.transactions.unwatch(session);
        }

        // =======================
        // PUB / SUB
        // =======================
        case 'SUBSCRIBE': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'subscribe' command");
          }
          const channels = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const frames = this.pubsub.subscribe(socket, ...channels);
          return Buffer.concat(frames);
        }

        case 'UNSUBSCRIBE': {
          const channels = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const frames = this.pubsub.unsubscribe(socket, ...channels);
          return Buffer.concat(frames);
        }

        case 'PSUBSCRIBE': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'psubscribe' command");
          }
          const patterns = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const frames = this.pubsub.psubscribe(socket, ...patterns);
          return Buffer.concat(frames);
        }

        case 'PUNSUBSCRIBE': {
          const patterns = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const frames = this.pubsub.punsubscribe(socket, ...patterns);
          return Buffer.concat(frames);
        }

        case 'PUBLISH': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'publish' command");
          }
          const channel = (args[1] as any).value.toString('utf8');
          const message = (args[2] as any).value;
          const count = this.pubsub.publish(channel, message);
          return RESPSerializer.encodeInteger(count);
        }

        case 'SSUBSCRIBE': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'ssubscribe' command");
          }
          const channels = args.slice(1).map((a) => TCPServer.argToString(a));
          const frames = this.pubsub.ssubscribe(socket, ...channels);
          return Buffer.concat(frames);
        }

        case 'SUNSUBSCRIBE': {
          const channels = args.slice(1).map((a) => TCPServer.argToString(a));
          const frames =
            channels.length === 0
              ? this.pubsub.sunsubscribeAll(socket)
              : this.pubsub.sunsubscribe(socket, ...channels);
          return Buffer.concat(frames);
        }

        case 'SPUBLISH': {
          if (args.length !== 3 || args[2].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'spublish' command");
          }
          const channel = TCPServer.argToString(args[1]);
          const message = args[2].value;
          const count = this.pubsub.spublish(channel, message);
          return RESPSerializer.encodeInteger(count);
        }

        case 'PUBSUB': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'pubsub' command");
          }
          const rawSub = TCPServer.argToString(args[1]);
          const sub = rawSub.toUpperCase();

          if (sub === 'CHANNELS') {
            if (args.length > 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'pubsub|channels' command");
            }
            const pattern = args.length === 3 ? TCPServer.argToString(args[2]) : undefined;
            return RESPSerializer.encodeArray(this.pubsub.getActiveChannels(pattern));
          }

          if (sub === 'NUMSUB') {
            const channels = args.slice(2).map((a) => TCPServer.argToString(a));
            const pairs = this.pubsub.getNumSub(channels);
            const flat: (string | number)[] = [];
            for (const [ch, count] of pairs) {
              flat.push(ch, count);
            }
            return RESPSerializer.encodeArray(flat);
          }

          if (sub === 'NUMPAT') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'pubsub|numpat' command");
            }
            return RESPSerializer.encodeInteger(this.pubsub.getNumPat());
          }

          if (sub === 'SHARDCHANNELS') {
            if (args.length > 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'pubsub|shardchannels' command");
            }
            const pattern = args.length === 3 ? TCPServer.argToString(args[2]) : undefined;
            return RESPSerializer.encodeArray(this.pubsub.getShardChannels(pattern));
          }

          if (sub === 'SHARDNUMSUB') {
            const channels = args.slice(2).map((a) => TCPServer.argToString(a));
            const pairs = this.pubsub.getShardNumSub(channels);
            const flat: (string | number)[] = [];
            for (const [ch, count] of pairs) {
              flat.push(ch, count);
            }
            return RESPSerializer.encodeArray(flat);
          }

          if (sub === 'HELP') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'pubsub|help' command");
            }
            return RESPSerializer.encodeArray([
              'PUBSUB <subcommand> [<arg> [value] [opt] ...]. Subcommands are:',
              'CHANNELS [<pattern>]',
              "    Return the currently active channels matching a <pattern> (default: '*').",
              'NUMPAT',
              '    Return number of subscriptions to patterns.',
              'NUMSUB [<channel> ...]',
              '    Return the number of subscribers for the specified channels, excluding',
              '    pattern subscriptions(default: no channels).',
              'SHARDCHANNELS [<pattern>]',
              "    Return the currently active shard level channels matching a <pattern> (default: '*').",
              'SHARDNUMSUB [<shardchannel> ...]',
              '    Return the number of subscribers for the specified shard level channel(s)',
              'HELP',
              '    Print this help.',
            ]);
          }

          return RESPSerializer.encodeError(`ERR unknown subcommand '${rawSub}'. Try PUBSUB HELP.`);
        }

        // =======================
        // STRING OPERATIONS
        // =======================
        case 'SET': {
          if (args.length < 3 || args[1].type !== 'bulk_string' || args[2].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'set' command");
          }

          const key = args[1].value.toString('utf8');
          const val = args[2].value;
          const options: SetOptions = {};
          let returnOld = false;
          let ttlFlagCount = 0;

          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'NX') {
              if (options.xx) return RESPSerializer.encodeError('syntax error');
              options.nx = true;
            } else if (opt === 'XX') {
              if (options.nx) return RESPSerializer.encodeError('syntax error');
              options.xx = true;
            } else if (opt === 'GET') {
              returnOld = true;
            } else if (opt === 'KEEPTTL') {
              ttlFlagCount++;
              options.keepttl = true;
            } else if (opt === 'EX' && i + 1 < args.length) {
              ttlFlagCount++;
              const sec = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(sec) || sec <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'set' command");
              }
              options.ex = sec;
            } else if (opt === 'PX' && i + 1 < args.length) {
              ttlFlagCount++;
              const ms = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(ms) || ms <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'set' command");
              }
              options.px = ms;
            } else if (opt === 'EXAT' && i + 1 < args.length) {
              ttlFlagCount++;
              const sec = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(sec) || sec <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'set' command");
              }
              options.exat = sec;
            } else if (opt === 'PXAT' && i + 1 < args.length) {
              ttlFlagCount++;
              const ms = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(ms) || ms <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'set' command");
              }
              options.pxat = ms;
            } else {
              return RESPSerializer.encodeError(`syntax error near '${opt}'`);
            }
          }

          if (ttlFlagCount > 1) {
            return RESPSerializer.encodeError('syntax error');
          }

          const oldValue = returnOld ? this.engine.get(key) : null;
          const success = this.engine.set(key, val, options);
          this.lastCommandMutated = success;

          if (returnOld) {
            return RESPSerializer.encodeBulkString(oldValue);
          }
          if (options.nx || options.xx) {
            return success ? RESP_CONSTANTS.OK : RESP_CONSTANTS.NULL_BULK;
          }
          return RESP_CONSTANTS.OK;
        }

        case 'GET': {
          if (args.length !== 2 || args[1].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'get' command");
          }
          const key = args[1].value.toString('utf8');
          return RESPSerializer.encodeBulkString(this.engine.get(key));
        }

        case 'MGET': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'mget' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.mget(keys));
        }

        case 'MSET': {
          if (args.length < 3 || (args.length - 1) % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'mset' command");
          }
          const pairs: Array<[string, Buffer]> = [];
          for (let i = 1; i < args.length; i += 2) {
            pairs.push([(args[i] as any).value.toString('utf8'), (args[i + 1] as any).value]);
          }
          this.engine.mset(pairs);
          return RESP_CONSTANTS.OK;
        }

        case 'MSETNX': {
          if (args.length < 3 || (args.length - 1) % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'msetnx' command");
          }
          const pairs: Array<[string, Buffer]> = [];
          for (let i = 1; i < args.length; i += 2) {
            pairs.push([(args[i] as any).value.toString('utf8'), (args[i + 1] as any).value]);
          }
          const ok = this.engine.msetnx(pairs);
          this.lastCommandMutated = ok;
          return RESPSerializer.encodeInteger(ok ? 1 : 0);
        }

        case 'INCR': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'incr' command");
          }
          try {
            const val = this.engine.incr((args[1] as any).value.toString('utf8'));
            return RESPSerializer.encodeInteger(val);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'INCRBY': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'incrby' command");
          }
          try {
            const key = (args[1] as any).value.toString('utf8');
            const inc = (args[2] as any).value.toString('utf8');
            const val = this.engine.incrby(key, inc);
            return RESPSerializer.encodeInteger(val);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'DECR': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'decr' command");
          }
          try {
            const val = this.engine.decr((args[1] as any).value.toString('utf8'));
            return RESPSerializer.encodeInteger(val);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'DECRBY': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'decrby' command");
          }
          try {
            const key = (args[1] as any).value.toString('utf8');
            const dec = (args[2] as any).value.toString('utf8');
            const val = this.engine.decrby(key, dec);
            return RESPSerializer.encodeInteger(val);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'APPEND': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'append' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const val = (args[2] as any).value;
          return RESPSerializer.encodeInteger(this.engine.append(key, val));
        }

        case 'STRLEN': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'strlen' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.strlen(key));
        }

        case 'GETDEL': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'getdel' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const val = this.engine.getdel(key);
          this.lastCommandMutated = val !== null;
          return RESPSerializer.encodeBulkString(val);
        }

        case 'GETEX': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'getex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const opts: GetExOptions = {};
          let optCount = 0;

          for (let i = 2; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'PERSIST') {
              optCount++;
              opts.persist = true;
            } else if (opt === 'EX' && i + 1 < args.length) {
              optCount++;
              const sec = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(sec) || sec <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'getex' command");
              }
              opts.ex = sec;
            } else if (opt === 'PX' && i + 1 < args.length) {
              optCount++;
              const ms = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(ms) || ms <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'getex' command");
              }
              opts.px = ms;
            } else if (opt === 'EXAT' && i + 1 < args.length) {
              optCount++;
              const sec = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(sec) || sec <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'getex' command");
              }
              opts.exat = sec;
            } else if (opt === 'PXAT' && i + 1 < args.length) {
              optCount++;
              const ms = Number((args[++i] as any).value?.toString('utf8'));
              if (!Number.isInteger(ms) || ms <= 0) {
                return RESPSerializer.encodeError("invalid expire time in 'getex' command");
              }
              opts.pxat = ms;
            } else {
              return RESPSerializer.encodeError('syntax error');
            }
          }

          if (optCount > 1) {
            return RESPSerializer.encodeError('syntax error');
          }

          const val = this.engine.getex(key, opts);
          this.lastCommandMutated = val !== null && optCount > 0;
          return RESPSerializer.encodeBulkString(val);
        }

        case 'SETNX': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'setnx' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const val = (args[2] as any).value;
          const ok = this.engine.setnx(key, val);
          this.lastCommandMutated = ok;
          return RESPSerializer.encodeInteger(ok ? 1 : 0);
        }

        case 'SETEX': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'setex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const sec = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (sec === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          if (sec <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("invalid expire time in 'setex' command");
          }
          const val = (args[3] as any).value;
          this.engine.setex(key, sec, val);
          return RESP_CONSTANTS.OK;
        }

        case 'PSETEX': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'psetex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const ms = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (ms === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          if (ms <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("invalid expire time in 'psetex' command");
          }
          const val = (args[3] as any).value;
          this.engine.psetex(key, ms, val);
          return RESP_CONSTANTS.OK;
        }

        case 'GETRANGE': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'getrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          const end = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          if (start === null || end === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          return RESPSerializer.encodeBulkString(this.engine.getrange(key, start, end));
        }

        case 'SETRANGE': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'setrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const offset = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (offset === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          if (offset < 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('offset is out of range');
          }
          const valBuf = (args[3] as any).value as Buffer;
          try {
            const len = this.engine.setrange(key, offset, valBuf);
            this.lastCommandMutated = valBuf.length > 0;
            return RESPSerializer.encodeInteger(len);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'INCRBYFLOAT': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'incrbyfloat' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const rawInc = (args[2] as any).value.toString('utf8');
          try {
            const next = this.engine.incrbyfloat(key, rawInc);
            return RESPSerializer.encodeBulkString(next);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // HASH OPERATIONS
        // =======================
        case 'HSET': {
          if (args.length < 4 || (args.length - 2) % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hset' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let addedCount = 0;
          for (let i = 2; i < args.length; i += 2) {
            const field = (args[i] as any).value.toString('utf8');
            const val = (args[i + 1] as any).value;
            addedCount += this.engine.hset(key, field, val);
          }
          return RESPSerializer.encodeInteger(addedCount);
        }

        case 'HGET': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hget' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const field = (args[2] as any).value.toString('utf8');
          return RESPSerializer.encodeBulkString(this.engine.hget(key, field));
        }

        case 'HMGET': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hmget' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const fields = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.hmget(key, fields));
        }

        case 'HDEL': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hdel' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const fields = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.hdel(key, ...fields));
        }

        case 'HEXISTS': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hexists' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const field = (args[2] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.hexists(key, field) ? 1 : 0);
        }

        case 'HGETALL': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hgetall' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const pairs = this.engine.hgetall(key);
          const flatList: (string | Buffer)[] = [];
          for (const [f, v] of pairs) {
            flatList.push(f, v);
          }
          return RESPSerializer.encodeArray(flatList);
        }

        case 'HKEYS': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hkeys' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeArray(this.engine.hkeys(key));
        }

        case 'HVALS': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hvals' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeArray(this.engine.hvals(key));
        }

        case 'HLEN': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hlen' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.hlen(key));
        }

        case 'HSETNX': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hsetnx' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const field = (args[2] as any).value.toString('utf8');
          const val = (args[3] as any).value;
          const created = this.engine.hsetnx(key, field, val);
          this.lastCommandMutated = created;
          return RESPSerializer.encodeInteger(created ? 1 : 0);
        }

        case 'HINCRBY': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hincrby' command");
          }
          try {
            const key = (args[1] as any).value.toString('utf8');
            const field = (args[2] as any).value.toString('utf8');
            const inc = (args[3] as any).value.toString('utf8');
            const next = this.engine.hincrby(key, field, inc);
            return RESPSerializer.encodeInteger(next);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'HINCRBYFLOAT': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'hincrbyfloat' command");
          }
          try {
            const key = (args[1] as any).value.toString('utf8');
            const field = (args[2] as any).value.toString('utf8');
            const inc = (args[3] as any).value.toString('utf8');
            const next = this.engine.hincrbyfloat(key, field, inc);
            return RESPSerializer.encodeBulkString(next);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'HSTRLEN': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hstrlen' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const field = (args[2] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.hstrlen(key, field));
        }

        case 'HRANDFIELD': {
          if (args.length < 2 || args.length > 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hrandfield' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          if (args.length === 2) {
            const picked = this.engine.hrandfield(key) as string | null;
            return RESPSerializer.encodeBulkString(picked);
          }
          const count = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (count === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          let withValues = false;
          if (args.length === 4) {
            const flag = (args[3] as any).value.toString('utf8').toUpperCase();
            if (flag !== 'WITHVALUES') {
              return RESPSerializer.encodeError('syntax error');
            }
            withValues = true;
          }
          const pickedList = this.engine.hrandfield(key, count, withValues) as (string | Buffer)[];
          return RESPSerializer.encodeArray(pickedList);
        }

        // =======================
        // LIST OPERATIONS
        // =======================
        case 'LPUSH': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lpush' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const values = args.slice(2).map((a: any) => a.value);
          if (this.blocking.hasBlockedClients(key)) {
            for (const val of values) {
              if (!this.blocking.signalPush(key, val, 'left')) {
                this.engine.lpush(key, val);
              }
            }
            return RESPSerializer.encodeInteger(this.engine.llen(key));
          }
          return RESPSerializer.encodeInteger(this.engine.lpush(key, ...values));
        }

        case 'RPUSH': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'rpush' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const values = args.slice(2).map((a: any) => a.value);
          if (this.blocking.hasBlockedClients(key)) {
            for (const val of values) {
              if (!this.blocking.signalPush(key, val, 'right')) {
                this.engine.rpush(key, val);
              }
            }
            return RESPSerializer.encodeInteger(this.engine.llen(key));
          }
          return RESPSerializer.encodeInteger(this.engine.rpush(key, ...values));
        }

        case 'BLPOP': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'blpop' command");
          }
          const timeoutStr = (args[args.length - 1] as any).value.toString('utf8');
          const timeoutSec = Number(timeoutStr);
          if (isNaN(timeoutSec) || timeoutSec < 0) {
            return RESPSerializer.encodeError('timeout is not an integer or out of range');
          }
          const keys = args.slice(1, -1).map((a: any) => a.value.toString('utf8'));

          if (session.isMulti) {
            for (const key of keys) {
              const popped = this.engine.lpop(key);
              if (popped !== null && popped !== undefined) {
                const val = Array.isArray(popped) ? popped[0] : popped;
                if (val !== null && val !== undefined) {
                  return BlockingManager.formatPopResponse(key, val);
                }
              }
            }
            return RESP_CONSTANTS.NULL_ARRAY;
          }

          this.blocking
            .block(socket, keys, timeoutSec, 'left')
            .then((res) => {
              if (res && socket.writable) {
                socket.write(res);
              }
            })
            .catch((err) => {
              if (socket.writable) {
                socket.write(RESPSerializer.encodeError(err.message));
              }
            });
          return null;
        }

        case 'BRPOP': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'brpop' command");
          }
          const timeoutStr = (args[args.length - 1] as any).value.toString('utf8');
          const timeoutSec = Number(timeoutStr);
          if (isNaN(timeoutSec) || timeoutSec < 0) {
            return RESPSerializer.encodeError('timeout is not an integer or out of range');
          }
          const keys = args.slice(1, -1).map((a: any) => a.value.toString('utf8'));

          if (session.isMulti) {
            for (const key of keys) {
              const popped = this.engine.rpop(key);
              if (popped !== null && popped !== undefined) {
                const val = Array.isArray(popped) ? popped[0] : popped;
                if (val !== null && val !== undefined) {
                  return BlockingManager.formatPopResponse(key, val);
                }
              }
            }
            return RESP_CONSTANTS.NULL_ARRAY;
          }

          this.blocking
            .block(socket, keys, timeoutSec, 'right')
            .then((res) => {
              if (res && socket.writable) {
                socket.write(res);
              }
            })
            .catch((err) => {
              if (socket.writable) {
                socket.write(RESPSerializer.encodeError(err.message));
              }
            });
          return null;
        }

        case 'LPOP': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lpop' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const count = args.length >= 3 ? parseInt((args[2] as any).value.toString('utf8'), 10) : 1;
          const res = this.engine.lpop(key, count);
          if (Array.isArray(res)) return RESPSerializer.encodeArray(res);
          return RESPSerializer.encodeBulkString(res);
        }

        case 'RPOP': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'rpop' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const count = args.length >= 3 ? parseInt((args[2] as any).value.toString('utf8'), 10) : 1;
          const res = this.engine.rpop(key, count);
          if (Array.isArray(res)) return RESPSerializer.encodeArray(res);
          return RESPSerializer.encodeBulkString(res);
        }

        case 'LRANGE': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = parseInt((args[2] as any).value.toString('utf8'), 10);
          const stop = parseInt((args[3] as any).value.toString('utf8'), 10);
          return RESPSerializer.encodeArray(this.engine.lrange(key, start, stop));
        }

        case 'LLEN': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'llen' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.llen(key));
        }

        case 'LINDEX': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lindex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const index = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (index === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          return RESPSerializer.encodeBulkString(this.engine.lindex(key, index));
        }

        case 'LSET': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lset' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const index = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (index === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          const val = (args[3] as any).value;
          try {
            this.engine.lset(key, index, val);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'LTRIM': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'ltrim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          const stop = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          if (start === null || stop === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          this.engine.ltrim(key, start, stop);
          return RESP_CONSTANTS.OK;
        }

        case 'LMOVE': {
          if (args.length !== 5) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lmove' command");
          }
          const source = (args[1] as any).value.toString('utf8');
          const destination = (args[2] as any).value.toString('utf8');
          const whereFrom = (args[3] as any).value.toString('utf8').toUpperCase();
          const whereTo = (args[4] as any).value.toString('utf8').toUpperCase();
          if ((whereFrom !== 'LEFT' && whereFrom !== 'RIGHT') || (whereTo !== 'LEFT' && whereTo !== 'RIGHT')) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          const moved = this.engine.lmove(source, destination, whereFrom, whereTo);
          if (moved === null) {
            this.lastCommandMutated = false;
            return RESP_CONSTANTS.NULL_BULK;
          }
          if (this.blocking.hasBlockedClients(destination)) {
            const poppedForBlocked =
              whereTo === 'LEFT'
                ? (this.engine.lpop(destination, 1) as Buffer | null)
                : (this.engine.rpop(destination, 1) as Buffer | null);
            if (poppedForBlocked !== null) {
              if (!this.blocking.signalPush(destination, poppedForBlocked, whereTo === 'LEFT' ? 'left' : 'right')) {
                if (whereTo === 'LEFT') {
                  this.engine.lpush(destination, poppedForBlocked);
                } else {
                  this.engine.rpush(destination, poppedForBlocked);
                }
              }
            }
          }
          this.lastMutatedKeys = source === destination ? [source] : [source, destination];
          return RESPSerializer.encodeBulkString(moved);
        }

        case 'LPUSHX': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'lpushx' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const values = args.slice(2).map((a: any) => a.value);
          const newLen = this.engine.lpushx(key, ...values);
          this.lastCommandMutated = newLen > 0;
          return RESPSerializer.encodeInteger(newLen);
        }

        case 'RPUSHX': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'rpushx' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const values = args.slice(2).map((a: any) => a.value);
          const newLen = this.engine.rpushx(key, ...values);
          this.lastCommandMutated = newLen > 0;
          return RESPSerializer.encodeInteger(newLen);
        }

        case 'LINSERT': {
          if (args.length !== 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'linsert' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const pos = (args[2] as any).value.toString('utf8').toUpperCase();
          if (pos !== 'BEFORE' && pos !== 'AFTER') {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          const pivot = (args[3] as any).value;
          const element = (args[4] as any).value;
          const newLen = this.engine.linsert(key, pos, pivot, element);
          this.lastCommandMutated = newLen > 0;
          return RESPSerializer.encodeInteger(newLen);
        }

        case 'LREM': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'lrem' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const count = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (count === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          const element = (args[3] as any).value;
          const removed = this.engine.lrem(key, count, element);
          this.lastCommandMutated = removed > 0;
          return RESPSerializer.encodeInteger(removed);
        }

        case 'LPOS': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'lpos' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const element = (args[2] as any).value;
          const opts: LPosOptions = {};

          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'RANK') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('syntax error');
              const rank = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (rank === null) return RESPSerializer.encodeError('value is not an integer or out of range');
              if (rank === 0) {
                return RESPSerializer.encodeError(
                  "RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list"
                );
              }
              opts.rank = rank;
            } else if (opt === 'COUNT') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('syntax error');
              const count = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (count === null) return RESPSerializer.encodeError('value is not an integer or out of range');
              if (count < 0) return RESPSerializer.encodeError("COUNT can't be negative");
              opts.count = count;
            } else if (opt === 'MAXLEN') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('syntax error');
              const maxlen = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (maxlen === null) return RESPSerializer.encodeError('value is not an integer or out of range');
              if (maxlen < 0) return RESPSerializer.encodeError("MAXLEN can't be negative");
              opts.maxlen = maxlen;
            } else {
              return RESPSerializer.encodeError('syntax error');
            }
          }

          const res = this.engine.lpos(key, element, opts);
          if (Array.isArray(res)) return RESPSerializer.encodeArray(res);
          if (res === null) return RESP_CONSTANTS.NULL_BULK;
          return RESPSerializer.encodeInteger(res);
        }

        // =======================
        // SET OPERATIONS
        // =======================
        case 'SADD': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.sadd(key, ...members));
        }

        case 'SREM': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'srem' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.srem(key, ...members));
        }

        case 'SMEMBERS': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'smembers' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeArray(this.engine.smembers(key));
        }

        case 'SISMEMBER': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sismember' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const member = (args[2] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.sismember(key, member) ? 1 : 0);
        }

        case 'SCARD': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'scard' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.scard(key));
        }

        case 'SMISMEMBER': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'smismember' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.smismember(key, members));
        }

        case 'SINTERCARD': {
          const parsed = TCPServer.parseIntercardArgs(args, 'sintercard');
          if (Buffer.isBuffer(parsed)) return parsed;
          return RESPSerializer.encodeInteger(this.engine.sintercard(parsed.keys, parsed.limit));
        }

        case 'SRANDMEMBER': {
          if (args.length < 2 || args.length > 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'srandmember' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          if (args.length === 2) {
            return RESPSerializer.encodeBulkString(this.engine.srandmember(key) as string | null);
          }
          const count = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (count === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          return RESPSerializer.encodeArray(this.engine.srandmember(key, count) as string[]);
        }

        case 'SPOP': {
          if (args.length < 2 || args.length > 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'spop' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          if (args.length === 2) {
            const popped = this.engine.spop(key) as string | null;
            this.lastCommandMutated = popped !== null;
            return RESPSerializer.encodeBulkString(popped);
          }
          const count = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (count === null || count < 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is out of range, must be positive');
          }
          const poppedList = this.engine.spop(key, count) as string[];
          this.lastCommandMutated = poppedList.length > 0;
          return RESPSerializer.encodeArray(poppedList);
        }

        case 'SMOVE': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'smove' command");
          }
          const source = (args[1] as any).value.toString('utf8');
          const destination = (args[2] as any).value.toString('utf8');
          const member = (args[3] as any).value.toString('utf8');
          const moved = this.engine.smove(source, destination, member);
          this.lastCommandMutated = moved;
          if (moved) {
            this.lastMutatedKeys = source === destination ? [source] : [source, destination];
          }
          return RESPSerializer.encodeInteger(moved ? 1 : 0);
        }

        case 'SUNION': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sunion' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.sunion(...keys));
        }

        case 'SINTER': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sinter' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.sinter(...keys));
        }

        case 'SDIFF': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sdiff' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.sdiff(keys[0], ...keys.slice(1)));
        }

        case 'SUNIONSTORE': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sunionstore' command");
          }
          const dest = (args[1] as any).value.toString('utf8');
          const keys = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.sunionstore(dest, ...keys));
        }

        case 'SINTERSTORE': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sinterstore' command");
          }
          const dest = (args[1] as any).value.toString('utf8');
          const keys = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.sinterstore(dest, ...keys));
        }

        case 'SDIFFSTORE': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sdiffstore' command");
          }
          const dest = (args[1] as any).value.toString('utf8');
          const keys = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.sdiffstore(dest, keys[0], ...keys.slice(1)));
        }

        // =======================
        // SORTED SET (ZSET)
        // =======================
        case 'ZADD': {
          if (args.length < 4 || (args.length - 2) % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let added = 0;
          for (let i = 2; i < args.length; i += 2) {
            const score = Number((args[i] as any).value.toString('utf8'));
            if (isNaN(score)) return RESPSerializer.encodeError('value is not a valid float');
            const member = (args[i + 1] as any).value.toString('utf8');
            added += this.engine.zadd(key, score, member);
          }
          return RESPSerializer.encodeInteger(added);
        }

        case 'ZSCORE': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zscore' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const member = (args[2] as any).value.toString('utf8');
          const score = this.engine.zscore(key, member);
          return score === null ? RESP_CONSTANTS.NULL_BULK : RESPSerializer.encodeBulkString(score.toString());
        }

        case 'ZMSCORE': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zmscore' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeArray(this.engine.zmscore(key, members));
        }

        case 'ZINTERCARD': {
          const parsed = TCPServer.parseIntercardArgs(args, 'zintercard');
          if (Buffer.isBuffer(parsed)) return parsed;
          return RESPSerializer.encodeInteger(this.engine.zintercard(parsed.keys, parsed.limit));
        }

        case 'ZRANDMEMBER': {
          if (args.length < 2 || args.length > 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrandmember' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          if (args.length === 2) {
            return RESPSerializer.encodeBulkString(this.engine.zrandmember(key) as string | null);
          }
          const count = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (count === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          let withScores = false;
          if (args.length === 4) {
            const flag = (args[3] as any).value.toString('utf8').toUpperCase();
            if (flag !== 'WITHSCORES') {
              return RESPSerializer.encodeError('syntax error');
            }
            withScores = true;
          }
          return RESPSerializer.encodeArray(this.engine.zrandmember(key, count, withScores) as string[]);
        }

        case 'ZRANGE': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = parseInt((args[2] as any).value.toString('utf8'), 10);
          const stop = parseInt((args[3] as any).value.toString('utf8'), 10);
          const withScores = args.length >= 5 && (args[4] as any).value.toString('utf8').toUpperCase() === 'WITHSCORES';

          if (withScores) {
            const list = this.engine.zrangeWithScores(key, start, stop);
            const flat: (string | number)[] = [];
            for (const item of list) {
              flat.push(item.member, item.score.toString());
            }
            return RESPSerializer.encodeArray(flat);
          } else {
            return RESPSerializer.encodeArray(this.engine.zrange(key, start, stop));
          }
        }

        case 'ZREM': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrem' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.zrem(key, ...members));
        }

        case 'ZCARD': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zcard' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.zcard(key));
        }

        case 'ZINCRBY': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zincrby' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const incRaw = (args[2] as any).value.toString('utf8').trim();
          const inc = Number(incRaw);
          if (incRaw.length === 0 || Number.isNaN(inc)) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not a valid float');
          }
          const member = (args[3] as any).value.toString('utf8');
          try {
            const next = this.engine.zincrby(key, inc, member);
            return RESPSerializer.encodeBulkString(next.toString());
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZRANK': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrank' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const member = (args[2] as any).value.toString('utf8');
          const rank = this.engine.zrank(key, member);
          return rank === null ? RESP_CONSTANTS.NULL_BULK : RESPSerializer.encodeInteger(rank);
        }

        case 'ZREVRANK': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrevrank' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const member = (args[2] as any).value.toString('utf8');
          const rank = this.engine.zrevrank(key, member);
          return rank === null ? RESP_CONSTANTS.NULL_BULK : RESPSerializer.encodeInteger(rank);
        }

        case 'ZREVRANGE': {
          if (args.length < 4 || args.length > 5) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrevrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          const stop = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          if (start === null || stop === null) {
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          let withScores = false;
          if (args.length === 5) {
            const flag = (args[4] as any).value.toString('utf8').toUpperCase();
            if (flag !== 'WITHSCORES') {
              return RESPSerializer.encodeError('syntax error');
            }
            withScores = true;
          }
          if (withScores) {
            const list = this.engine.zrevrangeWithScores(key, start, stop);
            const flat: string[] = [];
            for (const item of list) {
              flat.push(item.member, item.score.toString());
            }
            return RESPSerializer.encodeArray(flat);
          }
          return RESPSerializer.encodeArray(this.engine.zrevrange(key, start, stop));
        }

        case 'ZRANGEBYSCORE':
        case 'ZREVRANGEBYSCORE': {
          if (args.length < 4) {
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          const isRev = commandName === 'ZREVRANGEBYSCORE';
          const key = (args[1] as any).value.toString('utf8');
          const minSpec = (args[isRev ? 3 : 2] as any).value.toString('utf8');
          const maxSpec = (args[isRev ? 2 : 3] as any).value.toString('utf8');

          let withScores = false;
          let offset: number | undefined;
          let count: number | undefined;

          for (let i = 4; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'WITHSCORES') {
              withScores = true;
            } else if (opt === 'LIMIT' && i + 2 < args.length) {
              const parsedOffset = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              const parsedCount = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (parsedOffset === null || parsedCount === null) {
                return RESPSerializer.encodeError('value is not an integer or out of range');
              }
              offset = parsedOffset;
              count = parsedCount;
            } else {
              return RESPSerializer.encodeError('syntax error');
            }
          }

          try {
            const items = this.engine.zrangebyscore(key, minSpec, maxSpec, {
              offset,
              count,
              reverse: isRev,
            });
            if (withScores) {
              const flat: string[] = [];
              for (const item of items) {
                flat.push(item.member, item.score.toString());
              }
              return RESPSerializer.encodeArray(flat);
            }
            return RESPSerializer.encodeArray(items.map((x) => x.member));
          } catch (err: any) {
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZCOUNT': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zcount' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const minSpec = (args[2] as any).value.toString('utf8');
          const maxSpec = (args[3] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeInteger(this.engine.zcount(key, minSpec, maxSpec));
          } catch (err: any) {
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZLEXCOUNT': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zlexcount' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const minSpec = (args[2] as any).value.toString('utf8');
          const maxSpec = (args[3] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeInteger(this.engine.zlexcount(key, minSpec, maxSpec));
          } catch (err: any) {
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZRANGEBYLEX': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zrangebylex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const minSpec = (args[2] as any).value.toString('utf8');
          const maxSpec = (args[3] as any).value.toString('utf8');
          let offset: number | undefined;
          let count: number | undefined;
          if (args.length === 7 && (args[4] as any).value.toString('utf8').toUpperCase() === 'LIMIT') {
            const parsedOffset = TCPServer.parseStrictInt((args[5] as any).value.toString('utf8'));
            const parsedCount = TCPServer.parseStrictInt((args[6] as any).value.toString('utf8'));
            if (parsedOffset === null || parsedCount === null) {
              return RESPSerializer.encodeError('value is not an integer or out of range');
            }
            offset = parsedOffset;
            count = parsedCount;
          } else if (args.length !== 4) {
            return RESPSerializer.encodeError('syntax error');
          }
          try {
            return RESPSerializer.encodeArray(this.engine.zrangebylex(key, minSpec, maxSpec, offset, count));
          } catch (err: any) {
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZREMRANGEBYRANK': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'zremrangebyrank' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          const stop = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          if (start === null || stop === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          const removed = this.engine.zremrangebyrank(key, start, stop);
          this.lastCommandMutated = removed > 0;
          return RESPSerializer.encodeInteger(removed);
        }

        case 'ZREMRANGEBYSCORE': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'zremrangebyscore' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const minSpec = (args[2] as any).value.toString('utf8');
          const maxSpec = (args[3] as any).value.toString('utf8');
          try {
            const removed = this.engine.zremrangebyscore(key, minSpec, maxSpec);
            this.lastCommandMutated = removed > 0;
            return RESPSerializer.encodeInteger(removed);
          } catch (err: any) {
            this.lastCommandMutated = false;
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZUNIONSTORE':
        case 'ZINTERSTORE': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          const dest = (args[1] as any).value.toString('utf8');
          const numkeys = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (numkeys === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          if (numkeys <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('at least 1 input key is needed for ' + commandName.toLowerCase() + ' command');
          }
          if (args.length < 3 + numkeys) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          const keys = args.slice(3, 3 + numkeys).map((a: any) => a.value.toString('utf8'));
          let weights: number[] | undefined;
          let aggregate: 'SUM' | 'MIN' | 'MAX' | undefined;
          for (let i = 3 + numkeys; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'WEIGHTS') {
              if (i + numkeys >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('syntax error');
              }
              weights = [];
              for (let j = 0; j < numkeys; j++) {
                const rawW = (args[++i] as any).value.toString('utf8').trim();
                const lowerW = rawW.toLowerCase();
                let parsedW: number;
                if (lowerW === '+inf' || lowerW === 'inf') parsedW = Infinity;
                else if (lowerW === '-inf') parsedW = -Infinity;
                else {
                  parsedW = Number(rawW);
                  if (rawW.length === 0 || Number.isNaN(parsedW)) {
                    this.lastCommandMutated = false;
                    return RESPSerializer.encodeError('weight value is not a float');
                  }
                }
                weights.push(parsedW);
              }
            } else if (opt === 'AGGREGATE') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('syntax error');
              }
              const agg = (args[++i] as any).value.toString('utf8').toUpperCase();
              if (agg !== 'SUM' && agg !== 'MIN' && agg !== 'MAX') {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('syntax error');
              }
              aggregate = agg;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('syntax error');
            }
          }
          try {
            const count =
              commandName === 'ZUNIONSTORE'
                ? this.engine.zunionstore(dest, keys, { weights, aggregate })
                : this.engine.zinterstore(dest, keys, { weights, aggregate });
            return RESPSerializer.encodeInteger(count);
          } catch (err: any) {
            this.lastCommandMutated = false;
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'ZPOPMIN':
        case 'ZPOPMAX': {
          if (args.length < 2 || args.length > 3) {
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          const key = (args[1] as any).value.toString('utf8');
          let count = 1;
          if (args.length === 3) {
            const parsedCount = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
            if (parsedCount === null || parsedCount < 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('value is out of range, must be positive');
            }
            count = parsedCount;
          }
          const popped =
            commandName === 'ZPOPMIN'
              ? this.engine.zpopmin(key, count)
              : this.engine.zpopmax(key, count);
          this.lastCommandMutated = popped.length > 0;
          const flat: string[] = [];
          for (const item of popped) {
            flat.push(item.member, item.score.toString());
          }
          return RESPSerializer.encodeArray(flat);
        }

        case 'ZMPOP': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zmpop' command");
          }
          const numKeys = TCPServer.parseStrictInt((args[1] as any).value.toString('utf8'));
          if (numKeys === null || numKeys <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('numkeys should be greater than 0');
          }
          if (args.length < 2 + numKeys + 1) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          const keys = args.slice(2, 2 + numKeys).map((a: any) => a.value.toString('utf8'));
          const dirToken = (args[2 + numKeys] as any).value.toString('utf8').toUpperCase();
          if (dirToken !== 'MIN' && dirToken !== 'MAX') {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }

          let count = 1;
          const afterDir = 2 + numKeys + 1;
          if (afterDir < args.length) {
            if (
              afterDir + 1 !== args.length - 1 ||
              (args[afterDir] as any).value.toString('utf8').toUpperCase() !== 'COUNT'
            ) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('syntax error');
            }
            const parsedCount = TCPServer.parseStrictInt(
              (args[afterDir + 1] as any).value.toString('utf8')
            );
            if (parsedCount === null || parsedCount <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('count should be greater than 0');
            }
            count = parsedCount;
          }

          const popped = this.engine.zmpop(keys, dirToken, count);
          if (popped === null) {
            this.lastCommandMutated = false;
            return RESP_CONSTANTS.NULL_ARRAY;
          }
          this.lastMutatedKeys = [popped.key];
          return RESPSerializer.encodeArray([
            popped.key,
            popped.elements.map((e) => [e.member, e.score.toString()]),
          ]);
        }

        // =======================
        // GEOSPATIAL (GEO)
        // =======================
        case 'GEOADD': {
          if (args.length < 5 || (args.length - 2) % 3 !== 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'geoadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const items: Array<{ longitude: number; latitude: number; member: string }> = [];
          for (let i = 2; i < args.length; i += 3) {
            const lon = Number((args[i] as any).value.toString('utf8'));
            const lat = Number((args[i + 1] as any).value.toString('utf8'));
            if (isNaN(lon) || isNaN(lat)) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('value is not a valid float');
            }
            const member = (args[i + 2] as any).value.toString('utf8');
            items.push({ longitude: lon, latitude: lat, member });
          }
          try {
            const added = this.engine.geoadd(key, items);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(added);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'GEOPOS': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'geopos' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const members = args.slice(2).map((a: any) => a.value.toString('utf8'));
          const positions = this.engine.geopos(key, members);
          const out = positions.map((pos) => {
            if (!pos) return null;
            return [pos.longitude.toString(), pos.latitude.toString()];
          });
          return RESPSerializer.encodeArray(out as any);
        }

        case 'GEODIST': {
          if (args.length < 4 || args.length > 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'geodist' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const m1 = (args[2] as any).value.toString('utf8');
          const m2 = (args[3] as any).value.toString('utf8');
          const unit = args.length === 5 ? (args[4] as any).value.toString('utf8').toLowerCase() : 'm';
          const dist = this.engine.geodist(key, m1, m2, unit as any);
          if (dist === null) return RESP_CONSTANTS.NULL_BULK;
          return RESPSerializer.encodeBulkString(dist.toFixed(4));
        }

        case 'GEOSEARCH': {
          if (args.length < 6) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'geosearch' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          let centerLon = 0;
          let centerLat = 0;
          let radius = 0;
          let unit = 'm';
          for (let i = 2; i < args.length; i++) {
            const token = (args[i] as any).value.toString('utf8').toUpperCase();
            if (token === 'FROMLONLAT' && i + 2 < args.length) {
              centerLon = Number((args[i + 1] as any).value.toString('utf8'));
              centerLat = Number((args[i + 2] as any).value.toString('utf8'));
              i += 2;
            } else if (token === 'BYRADIUS' && i + 2 < args.length) {
              radius = Number((args[i + 1] as any).value.toString('utf8'));
              unit = (args[i + 2] as any).value.toString('utf8').toLowerCase();
              i += 2;
            }
          }
          const results = this.engine.geosearch(key, { longitude: centerLon, latitude: centerLat }, radius, unit as any);
          return RESPSerializer.encodeArray(results.map((r) => r.member));
        }

        // =======================
        // BLOOM FILTER (BF)
        // =======================
        case 'BF.RESERVE': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.reserve' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const errorRate = Number((args[2] as any).value.toString('utf8'));
          const capacity = Number((args[3] as any).value.toString('utf8'));
          if (isNaN(errorRate) || isNaN(capacity)) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('value is not a valid float or integer');
          }
          try {
            this.engine.bfReserve(key, errorRate, capacity);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeSimpleString('OK');
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'BF.ADD': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.add' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const added = this.engine.bfAdd(key, item);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(added ? 1 : 0);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'BF.MADD': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.madd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const results: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const item = (args[i] as any).value.toString('utf8');
            const added = this.engine.bfAdd(key, item);
            results.push(added ? 1 : 0);
          }
          this.lastMutatedKeys = [key];
          return RESPSerializer.encodeArray(results);
        }

        case 'BF.EXISTS': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.exists' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const exists = this.engine.bfExists(key, item);
            return RESPSerializer.encodeInteger(exists ? 1 : 0);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'BF.MEXISTS': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.mexists' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const results: number[] = [];
          try {
            for (let i = 2; i < args.length; i++) {
              const item = (args[i] as any).value.toString('utf8');
              results.push(this.engine.bfExists(key, item) ? 1 : 0);
            }
            return RESPSerializer.encodeArray(results);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'BF.INFO': {
          if (args.length < 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'bf.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const info = this.engine.bfInfo(key);
          if (!info) return RESPSerializer.encodeError('ERR not found');
          return RESPSerializer.encodeArray([
            'Capacity',
            info.capacity,
            'Size',
            info.size,
            'Number of items inserted',
            info.numberOfItemsInserted,
          ]);
        }

        // =======================
        // COUNT-MIN SKETCH (CMS)
        // =======================
        case 'CMS.INITBYDIM': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.initbydim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const width = Number((args[2] as any).value.toString('utf8'));
          const depth = Number((args[3] as any).value.toString('utf8'));
          if (!Number.isInteger(width) || width <= 0 || !Number.isInteger(depth) || depth <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR width and depth must be positive integers');
          }
          try {
            this.engine.cmsInitByDim(key, width, depth);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CMS.INITBYPROB': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.initbyprob' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const errorRate = Number((args[2] as any).value.toString('utf8'));
          const probability = Number((args[3] as any).value.toString('utf8'));
          if (isNaN(errorRate) || isNaN(probability) || errorRate <= 0 || errorRate >= 1 || probability <= 0 || probability >= 1) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR error rate and probability must be between 0 and 1');
          }
          try {
            this.engine.cmsInitByProb(key, errorRate, probability);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CMS.INCRBY': {
          if (args.length < 4 || (args.length - 2) % 2 !== 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.incrby' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const pairs: Array<{ item: string; increment: number }> = [];
          for (let i = 2; i < args.length; i += 2) {
            const item = (args[i] as any).value.toString('utf8');
            const inc = Number((args[i + 1] as any).value.toString('utf8'));
            if (!Number.isInteger(inc) || inc < 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR increment must be a non-negative integer');
            }
            pairs.push({ item, increment: inc });
          }
          try {
            const results = this.engine.cmsIncrBy(key, pairs);
            return RESPSerializer.encodeArray(results);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CMS.QUERY': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.query' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const items = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const results = this.engine.cmsQuery(key, items);
            return RESPSerializer.encodeArray(results);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CMS.INFO': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const info = this.engine.cmsInfo(key);
          if (!info) return RESPSerializer.encodeError('ERR not found');
          return RESPSerializer.encodeArray([
            'width',
            info.width,
            'depth',
            info.depth,
            'count',
            info.count,
          ]);
        }

        case 'CMS.MERGE': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.merge' command");
          }
          const destKey = (args[1] as any).value.toString('utf8');
          const numKeys = Number((args[2] as any).value.toString('utf8'));
          if (!Number.isInteger(numKeys) || numKeys <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR numKeys must be a positive integer');
          }
          if (args.length < 3 + numKeys) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cms.merge' command");
          }
          const srcKeys: string[] = [];
          for (let i = 0; i < numKeys; i++) {
            srcKeys.push((args[3 + i] as any).value.toString('utf8'));
          }

          let weights: number[] | undefined;
          let idx = 3 + numKeys;
          if (idx < args.length) {
            const opt = (args[idx] as any).value.toString('utf8').toUpperCase();
            if (opt !== 'WEIGHTS' || args.length !== idx + 1 + numKeys) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in CMS.MERGE');
            }
            weights = [];
            for (let i = 0; i < numKeys; i++) {
              const w = Number((args[idx + 1 + i] as any).value.toString('utf8'));
              if (!Number.isInteger(w) || w <= 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR weight must be a positive integer');
              }
              weights.push(w);
            }
          }

          try {
            this.engine.cmsMerge(destKey, srcKeys, weights);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // CUCKOO FILTER (CF)
        // =======================
        case 'CF.RESERVE': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.reserve' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const capacity = Number((args[2] as any).value.toString('utf8'));
          if (!Number.isInteger(capacity) || capacity <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR capacity must be a positive integer');
          }

          let bucketSize = 2;
          let maxIterations = 500;
          let expansion = 1;

          for (let i = 3; i < args.length; i += 2) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (i + 1 >= args.length) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in CF.RESERVE');
            }
            const val = Number((args[i + 1] as any).value.toString('utf8'));
            if (!Number.isInteger(val) || val <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError(`ERR ${opt} must be a positive integer`);
            }
            if (opt === 'BUCKETSIZE') bucketSize = val;
            else if (opt === 'MAXITERATIONS') maxIterations = val;
            else if (opt === 'EXPANSION') expansion = val;
            else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError(`ERR unknown option ${opt}`);
            }
          }

          try {
            this.engine.cfReserve(key, capacity, bucketSize, maxIterations, expansion);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.ADD': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.add' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            this.engine.cfAdd(key, item);
            return RESPSerializer.encodeInteger(1);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.ADDNX': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.addnx' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const added = this.engine.cfAddNx(key, item);
            return RESPSerializer.encodeInteger(added ? 1 : 0);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.INSERT': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.insert' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let capacity = 1000;
          let noCreate = false;
          let itemsIdx = -1;

          for (let i = 2; i < args.length; i++) {
            const token = (args[i] as any).value.toString('utf8').toUpperCase();
            if (token === 'CAPACITY') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in CF.INSERT');
              }
              capacity = Number((args[++i] as any).value.toString('utf8'));
            } else if (token === 'NOCREATE') {
              noCreate = true;
            } else if (token === 'ITEMS') {
              itemsIdx = i + 1;
              break;
            }
          }

          if (itemsIdx === -1 || itemsIdx >= args.length) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR syntax error, missing ITEMS');
          }

          const items: string[] = [];
          for (let i = itemsIdx; i < args.length; i++) {
            items.push((args[i] as any).value.toString('utf8'));
          }

          try {
            const results = this.engine.cfInsert(key, items, capacity, noCreate);
            return RESPSerializer.encodeArray(results.map((r) => (r ? 1 : 0)));
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.EXISTS': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.exists' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const exists = this.engine.cfExists(key, item);
            return RESPSerializer.encodeInteger(exists ? 1 : 0);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.MEXISTS': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.mexists' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const items = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const results = this.engine.cfMExists(key, items);
            return RESPSerializer.encodeArray(results.map((r) => (r ? 1 : 0)));
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.DEL': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.del' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const deleted = this.engine.cfDel(key, item);
            return RESPSerializer.encodeInteger(deleted ? 1 : 0);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.COUNT': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.count' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const item = (args[2] as any).value.toString('utf8');
          try {
            const count = this.engine.cfCount(key, item);
            return RESPSerializer.encodeInteger(count);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'CF.INFO': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'cf.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            const info = this.engine.cfInfo(key);
            return RESPSerializer.encodeArray([
              'Size',
              info.size,
              'Number of buckets',
              info.numBuckets,
              'Number of filters',
              info.numFilters,
              'Number of items inserted',
              info.numItemsInserted,
              'Number of items deleted',
              info.numItemsDeleted,
              'Bucket size',
              info.bucketSize,
              'Expansion rate',
              info.expansion,
              'Max iterations',
              info.maxIterations,
            ]);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // TOP-K HEAVYKEEPER (TOPK)
        // =======================
        case 'TOPK.RESERVE': {
          if (args.length !== 3 && args.length !== 6) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.reserve' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const k = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (k === null || k <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR k must be a positive integer');
          }

          let width = 8;
          let depth = 7;
          let decay = 0.9;

          if (args.length === 6) {
            const parsedWidth = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
            const parsedDepth = TCPServer.parseStrictInt((args[4] as any).value.toString('utf8'));
            const parsedDecay = Number((args[5] as any).value.toString('utf8'));
            if (parsedWidth === null || parsedWidth <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR width must be a positive integer');
            }
            if (parsedDepth === null || parsedDepth <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR depth must be a positive integer');
            }
            if (!Number.isFinite(parsedDecay) || parsedDecay <= 0 || parsedDecay > 1) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR decay must be in (0, 1]');
            }
            width = parsedWidth;
            depth = parsedDepth;
            decay = parsedDecay;
          }

          try {
            this.engine.topkReserve(key, k, width, depth, decay);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.ADD': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.add' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const items = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const evicted = this.engine.topkAdd(key, items);
            return RESPSerializer.encodeArray(evicted);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.INCRBY': {
          if (args.length < 4 || (args.length - 2) % 2 !== 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.incrby' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const entries: Array<{ item: string; increment: number }> = [];
          for (let i = 2; i < args.length; i += 2) {
            const item = (args[i] as any).value.toString('utf8');
            const inc = TCPServer.parseStrictInt((args[i + 1] as any).value.toString('utf8'));
            if (inc === null || inc <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR increment must be a positive integer');
            }
            entries.push({ item, increment: inc });
          }
          try {
            const evicted = this.engine.topkIncrBy(key, entries);
            return RESPSerializer.encodeArray(evicted);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.QUERY': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.query' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const items = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const results = this.engine.topkQuery(key, items);
            return RESPSerializer.encodeArray(results.map((r) => (r ? 1 : 0)));
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.COUNT': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.count' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const items = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const counts = this.engine.topkCount(key, items);
            return RESPSerializer.encodeArray(counts);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.LIST': {
          if (args.length !== 2 && args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.list' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          let withCount = false;
          if (args.length === 3) {
            const opt = (args[2] as any).value.toString('utf8').toUpperCase();
            if (opt !== 'WITHCOUNT') {
              return RESPSerializer.encodeError('ERR syntax error in TOPK.LIST');
            }
            withCount = true;
          }
          try {
            const list = this.engine.topkList(key, withCount);
            if (!withCount) {
              return RESPSerializer.encodeArray(list as string[]);
            }
            const flat: Array<string | number> = [];
            for (const entry of list as Array<{ item: string; count: number }>) {
              flat.push(entry.item, entry.count);
            }
            return RESPSerializer.encodeArray(flat);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TOPK.INFO': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'topk.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            const info = this.engine.topkInfo(key);
            return RESPSerializer.encodeArray([
              'k',
              info.k,
              'width',
              info.width,
              'depth',
              info.depth,
              'decay',
              info.decay.toString(),
            ]);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // T-DIGEST QUANTILES (TDIGEST)
        // =======================
        case 'TDIGEST.CREATE': {
          if (args.length !== 2 && args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.create' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let compression = 100;
          if (args.length === 4) {
            const opt = (args[2] as any).value.toString('utf8').toUpperCase();
            if (opt !== 'COMPRESSION') {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in TDIGEST.CREATE');
            }
            const parsed = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
            if (parsed === null || parsed < 1) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR compression must be a positive integer');
            }
            compression = parsed;
          }
          try {
            this.engine.tdigestCreate(key, compression);
            this.lastMutatedKeys = [key];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.ADD': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.add' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const values: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const val = TCPServer.parseStrictFloat((args[i] as any).value.toString('utf8'));
            if (val === null) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR value is not a valid float');
            }
            values.push(val);
          }
          try {
            this.engine.tdigestAdd(key, values);
            this.lastMutatedKeys = [key];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.QUANTILE': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.quantile' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const quantiles: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const q = TCPServer.parseStrictFloat((args[i] as any).value.toString('utf8'));
            if (q === null || q < 0 || q > 1) {
              return RESPSerializer.encodeError('ERR quantile must be in [0, 1]');
            }
            quantiles.push(q);
          }
          try {
            const res = this.engine.tdigestQuantile(key, quantiles);
            return RESPSerializer.encodeArray(res.map(TCPServer.formatFloat));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.CDF': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.cdf' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const values: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const val = TCPServer.parseStrictFloat((args[i] as any).value.toString('utf8'));
            if (val === null) {
              return RESPSerializer.encodeError('ERR value is not a valid float');
            }
            values.push(val);
          }
          try {
            const res = this.engine.tdigestCdf(key, values);
            return RESPSerializer.encodeArray(res.map(TCPServer.formatFloat));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.MIN': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.min' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeBulkString(TCPServer.formatFloat(this.engine.tdigestMin(key)));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.MAX': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.max' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeBulkString(TCPServer.formatFloat(this.engine.tdigestMax(key)));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.RANK':
        case 'TDIGEST.REVRANK': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const values: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const val = TCPServer.parseStrictFloat((args[i] as any).value.toString('utf8'));
            if (val === null) {
              return RESPSerializer.encodeError('ERR value is not a valid float');
            }
            values.push(val);
          }
          try {
            const ranks =
              commandName === 'TDIGEST.RANK'
                ? this.engine.tdigestRank(key, values)
                : this.engine.tdigestRevRank(key, values);
            return RESPSerializer.encodeArray(ranks);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.BYRANK':
        case 'TDIGEST.BYREVRANK': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const ranks: number[] = [];
          for (let i = 2; i < args.length; i++) {
            const r = TCPServer.parseStrictInt((args[i] as any).value.toString('utf8'));
            if (r === null || r < 0) {
              return RESPSerializer.encodeError('ERR rank needs to be non negative');
            }
            ranks.push(r);
          }
          try {
            const vals =
              commandName === 'TDIGEST.BYRANK'
                ? this.engine.tdigestByRank(key, ranks)
                : this.engine.tdigestByRevRank(key, ranks);
            return RESPSerializer.encodeArray(vals.map(TCPServer.formatFloat));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.TRIMMED_MEAN': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.trimmed_mean' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const lowQ = TCPServer.parseStrictFloat((args[2] as any).value.toString('utf8'));
          const highQ = TCPServer.parseStrictFloat((args[3] as any).value.toString('utf8'));
          if (lowQ === null || highQ === null || lowQ < 0 || highQ > 1 || lowQ >= highQ) {
            return RESPSerializer.encodeError(
              'ERR low_cut_quantile and high_cut_quantile must satisfy 0 <= low < high <= 1'
            );
          }
          try {
            const mean = this.engine.tdigestTrimmedMean(key, lowQ, highQ);
            return RESPSerializer.encodeBulkString(TCPServer.formatFloat(mean));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.RESET': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.reset' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          try {
            this.engine.tdigestReset(key);
            this.lastMutatedKeys = [key];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.INFO': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            const info = this.engine.tdigestInfo(key);
            return RESPSerializer.encodeArray([
              'Compression',
              info.compression,
              'Capacity',
              info.capacity,
              'Merged nodes',
              info.mergedNodes,
              'Unmerged nodes',
              info.unmergedNodes,
              'Merged weight',
              info.mergedWeight,
              'Unmerged weight',
              info.unmergedWeight,
              'Observations',
              info.observations,
              'Total compressions',
              info.totalCompressions,
              'Memory usage',
              info.memoryUsage,
            ]);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TDIGEST.MERGE': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.merge' command");
          }
          const destKey = (args[1] as any).value.toString('utf8');
          const numKeys = TCPServer.parseStrictInt((args[2] as any).value.toString('utf8'));
          if (numKeys === null || numKeys <= 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR numkeys must be a positive integer');
          }
          if (args.length < 3 + numKeys) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'tdigest.merge' command");
          }
          const srcKeys: string[] = [];
          for (let i = 0; i < numKeys; i++) {
            srcKeys.push((args[3 + i] as any).value.toString('utf8'));
          }

          let compression: number | undefined;
          let override = false;
          for (let i = 3 + numKeys; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'COMPRESSION') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TDIGEST.MERGE');
              }
              const parsedComp = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (parsedComp === null || parsedComp < 1) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR compression must be a positive integer');
              }
              compression = parsedComp;
            } else if (opt === 'OVERRIDE') {
              override = true;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in TDIGEST.MERGE');
            }
          }

          try {
            this.engine.tdigestMerge(destKey, srcKeys, { compression, override });
            this.lastMutatedKeys = [destKey];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // REDIS TIME SERIES (TS)
        // =======================
        case 'TS.CREATE': {
          if (args.length < 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.create' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const opts: TimeSeriesOptions = {};

          for (let i = 2; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'RETENTION') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TS.CREATE');
              }
              const ret = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (ret === null || ret < 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: invalid retention time');
              }
              opts.retentionMs = ret;
            } else if (opt === 'DUPLICATE_POLICY') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TS.CREATE');
              }
              try {
                opts.duplicatePolicy = parseDuplicatePolicy((args[++i] as any).value.toString('utf8'));
              } catch (err: any) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(err.message);
              }
            } else if (opt === 'LABELS') {
              const remaining = args.length - (i + 1);
              if (remaining % 2 !== 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: LABELS requires key-value pairs');
              }
              const labels: Record<string, string> = {};
              while (i + 2 < args.length) {
                const lk = (args[++i] as any).value.toString('utf8');
                const lv = (args[++i] as any).value.toString('utf8');
                labels[lk] = lv;
              }
              opts.labels = labels;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in TS.CREATE');
            }
          }

          try {
            this.engine.tsCreate(key, opts);
            this.lastMutatedKeys = [key];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.ADD': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.add' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const ts = TCPServer.parseTsTimestamp((args[2] as any).value.toString('utf8'));
          if (ts === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR TSDB: invalid timestamp');
          }
          const val = TCPServer.parseStrictFloat((args[3] as any).value.toString('utf8'));
          if (val === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR TSDB: invalid value');
          }

          const opts: TimeSeriesAddOptions = {};
          for (let i = 4; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'RETENTION') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TS.ADD');
              }
              const ret = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (ret === null || ret < 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: invalid retention time');
              }
              opts.retentionMs = ret;
            } else if (opt === 'DUPLICATE_POLICY') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TS.ADD');
              }
              try {
                opts.duplicatePolicy = parseDuplicatePolicy((args[++i] as any).value.toString('utf8'));
              } catch (err: any) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(err.message);
              }
            } else if (opt === 'ON_DUPLICATE') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error in TS.ADD');
              }
              try {
                opts.onDuplicate = parseDuplicatePolicy((args[++i] as any).value.toString('utf8'));
              } catch (err: any) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(err.message);
              }
            } else if (opt === 'LABELS') {
              const remaining = args.length - (i + 1);
              if (remaining % 2 !== 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: LABELS requires key-value pairs');
              }
              const labels: Record<string, string> = {};
              while (i + 2 < args.length) {
                const lk = (args[++i] as any).value.toString('utf8');
                const lv = (args[++i] as any).value.toString('utf8');
                labels[lk] = lv;
              }
              opts.labels = labels;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error in TS.ADD');
            }
          }

          try {
            const resolvedTs = this.engine.tsAdd(key, ts, val, opts);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(resolvedTs);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.MADD': {
          if (args.length < 4 || (args.length - 1) % 3 !== 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.madd' command");
          }
          const entries: Array<{ key: string; timestamp: number | '*'; value: number }> = [];
          for (let i = 1; i + 2 < args.length; i += 3) {
            const key = (args[i] as any).value.toString('utf8');
            const ts = TCPServer.parseTsTimestamp((args[i + 1] as any).value.toString('utf8'));
            if (ts === null) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR TSDB: invalid timestamp');
            }
            const val = TCPServer.parseStrictFloat((args[i + 2] as any).value.toString('utf8'));
            if (val === null) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR TSDB: invalid value');
            }
            entries.push({ key, timestamp: ts, value: val });
          }

          const results = this.engine.tsMAdd(entries);
          const mutatedKeys = new Set<string>();
          const encoded: (number | RESPValue)[] = results.map((res, idx) => {
            if ('timestamp' in res) {
              mutatedKeys.add(entries[idx]!.key);
              return res.timestamp;
            }
            return { type: 'error', value: res.error };
          });

          if (mutatedKeys.size > 0) {
            this.lastMutatedKeys = Array.from(mutatedKeys);
          } else {
            this.lastCommandMutated = false;
          }
          return RESPSerializer.encodeArray(encoded);
        }

        case 'TS.INCRBY':
        case 'TS.DECRBY': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          const key = (args[1] as any).value.toString('utf8');
          const delta = TCPServer.parseStrictFloat((args[2] as any).value.toString('utf8'));
          if (delta === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR TSDB: invalid value');
          }

          const opts: { timestamp?: number | '*'; retentionMs?: number; labels?: Record<string, string> } = {};
          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'TIMESTAMP') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(`ERR syntax error in ${commandName}`);
              }
              const parsedTs = TCPServer.parseTsTimestamp((args[++i] as any).value.toString('utf8'));
              if (parsedTs === null) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: invalid timestamp');
              }
              opts.timestamp = parsedTs;
            } else if (opt === 'RETENTION') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(`ERR syntax error in ${commandName}`);
              }
              const ret = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (ret === null || ret < 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: invalid retention time');
              }
              opts.retentionMs = ret;
            } else if (opt === 'LABELS') {
              const remaining = args.length - (i + 1);
              if (remaining % 2 !== 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR TSDB: LABELS requires key-value pairs');
              }
              const labels: Record<string, string> = {};
              while (i + 2 < args.length) {
                const lk = (args[++i] as any).value.toString('utf8');
                const lv = (args[++i] as any).value.toString('utf8');
                labels[lk] = lv;
              }
              opts.labels = labels;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError(`ERR syntax error in ${commandName}`);
            }
          }

          try {
            const resolvedTs =
              commandName === 'TS.INCRBY'
                ? this.engine.tsIncrBy(key, delta, opts)
                : this.engine.tsDecrBy(key, delta, opts);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(resolvedTs);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.GET': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.get' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            const sample = this.engine.tsGet(key);
            if (!sample) return RESP_CONSTANTS.EMPTY_ARRAY;
            return RESPSerializer.encodeArray([sample.timestamp, TCPServer.formatFloat(sample.value)]);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.RANGE':
        case 'TS.REVRANGE': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          const fromTs = TCPServer.parseTsRangeBound((args[2] as any).value.toString('utf8'), 'from');
          const toTs = TCPServer.parseTsRangeBound((args[3] as any).value.toString('utf8'), 'to');
          if (fromTs === null || toTs === null) {
            return RESPSerializer.encodeError('ERR TSDB: invalid timestamp');
          }

          const parsed = TCPServer.parseTsRangeClause(args, 4, commandName);
          if ('error' in parsed) {
            return RESPSerializer.encodeError(parsed.error);
          }

          try {
            const samples =
              commandName === 'TS.RANGE'
                ? this.engine.tsRange(key, fromTs, toTs, parsed.options)
                : this.engine.tsRevRange(key, fromTs, toTs, parsed.options);
            return RESPSerializer.encodeArray(
              samples.map((s) => [s.timestamp, TCPServer.formatFloat(s.value)] as any)
            );
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.QUERYINDEX': {
          if (args.length < 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.queryindex' command");
          }
          this.lastCommandMutated = false;
          const filters = args.slice(1).map((a: any) => a.value.toString('utf8'));
          try {
            const keys = this.engine.tsQueryIndex(filters);
            return RESPSerializer.encodeArray(keys);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.MRANGE': {
          if (args.length < 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.mrange' command");
          }
          this.lastCommandMutated = false;
          const fromTs = TCPServer.parseTsRangeBound((args[1] as any).value.toString('utf8'), 'from');
          const toTs = TCPServer.parseTsRangeBound((args[2] as any).value.toString('utf8'), 'to');
          if (fromTs === null || toTs === null) {
            return RESPSerializer.encodeError('ERR TSDB: invalid timestamp');
          }

          const opts: TimeSeriesMRangeOptions = {};
          let pendingAlign: number | '-' | '+' | undefined;
          let filterIdx = -1;

          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'FILTER') {
              filterIdx = i + 1;
              break;
            } else if (opt === 'COUNT') {
              if (i + 1 >= args.length) {
                return RESPSerializer.encodeError('ERR syntax error in TS.MRANGE');
              }
              const count = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (count === null || count < 0) {
                return RESPSerializer.encodeError('ERR TSDB: COUNT must be a non-negative integer');
              }
              opts.count = count;
            } else if (opt === 'ALIGN') {
              if (i + 1 >= args.length) {
                return RESPSerializer.encodeError('ERR syntax error in TS.MRANGE');
              }
              const align = TCPServer.parseTsAlign((args[++i] as any).value.toString('utf8'));
              if (align === null) {
                return RESPSerializer.encodeError('ERR TSDB: invalid ALIGN value');
              }
              pendingAlign = align;
            } else if (opt === 'AGGREGATION') {
              if (i + 2 >= args.length) {
                return RESPSerializer.encodeError('ERR syntax error in TS.MRANGE');
              }
              let aggType;
              try {
                aggType = parseAggregationType((args[++i] as any).value.toString('utf8'));
              } catch (err: any) {
                return RESPSerializer.encodeError(err.message);
              }
              const bucketDuration = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (bucketDuration === null || bucketDuration <= 0) {
                return RESPSerializer.encodeError('ERR TSDB: bucketDuration must be a positive integer');
              }
              opts.aggregation = {
                type: aggType,
                bucketDuration,
                align: pendingAlign,
              };
            } else if (opt === 'WITHLABELS') {
              opts.withLabels = true;
            } else if (opt === 'SELECTED_LABELS') {
              const selected: string[] = [];
              const stopWords = new Set(['FILTER', 'COUNT', 'ALIGN', 'AGGREGATION', 'WITHLABELS']);
              while (i + 1 < args.length) {
                const next = (args[i + 1] as any).value.toString('utf8');
                if (stopWords.has(next.toUpperCase())) break;
                selected.push(next);
                i++;
              }
              if (selected.length === 0) {
                return RESPSerializer.encodeError('ERR TSDB: SELECTED_LABELS requires at least one label');
              }
              opts.selectedLabels = selected;
            } else {
              return RESPSerializer.encodeError('ERR syntax error in TS.MRANGE');
            }
          }

          if (pendingAlign !== undefined) {
            if (!opts.aggregation) {
              return RESPSerializer.encodeError('ERR TSDB: ALIGN cannot be specified without AGGREGATION');
            }
            opts.aggregation.align = pendingAlign;
          }

          if (filterIdx === -1 || filterIdx >= args.length) {
            return RESPSerializer.encodeError('ERR TSDB: FILTER clause with at least one filter is required');
          }

          const filters = args.slice(filterIdx).map((a: any) => a.value.toString('utf8'));
          try {
            const entries = this.engine.tsMRange(fromTs, toTs, filters, opts);
            const payload = entries.map((e) => [
              e.key,
              e.labels.map(([k, v]) => [k, v]),
              e.samples.map((s) => [s.timestamp, TCPServer.formatFloat(s.value)]),
            ]);
            return RESPSerializer.encodeArray(payload as any);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'TS.INFO': {
          if (args.length !== 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'ts.info' command");
          }
          this.lastCommandMutated = false;
          const key = (args[1] as any).value.toString('utf8');
          try {
            const info = this.engine.tsInfo(key);
            const labelPairs = Object.entries(info.labels).map(([k, v]) => [k, v]);
            return RESPSerializer.encodeArray([
              'totalSamples',
              info.totalSamples,
              'memoryUsage',
              info.memoryUsage,
              'firstTimestamp',
              info.firstTimestamp,
              'lastTimestamp',
              info.lastTimestamp,
              'retentionTime',
              info.retentionTime,
              'duplicatePolicy',
              info.duplicatePolicy.toLowerCase(),
              'labels',
              labelPairs as any,
            ]);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // REDIS JSON (ReJSON-RL)
        // =======================
        case 'JSON.SET': {
          if (args.length < 4 || args.length > 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.set' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = (args[2] as any).value.toString('utf8');
          const rawJson = (args[3] as any).value.toString('utf8');
          const opts: JsonSetOptions = {};
          if (args.length === 5) {
            const flag = (args[4] as any).value.toString('utf8').toUpperCase();
            if (flag === 'NX') opts.nx = true;
            else if (flag === 'XX') opts.xx = true;
            else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error');
            }
          }
          try {
            const updated = this.engine.jsonSet(key, path, rawJson, opts);
            if (!updated) {
              this.lastCommandMutated = false;
              return RESP_CONSTANTS.NULL_BULK;
            }
            this.lastMutatedKeys = [key];
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.GET': {
          this.lastCommandMutated = false;
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'json.get' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const format: JsonFormatOptions = {};
          const paths: string[] = [];
          for (let i = 2; i < args.length; i++) {
            const token = (args[i] as any).value.toString('utf8');
            const upper = token.toUpperCase();
            if (upper === 'INDENT') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              format.indent = (args[++i] as any).value.toString('utf8');
            } else if (upper === 'NEWLINE') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              format.newline = (args[++i] as any).value.toString('utf8');
            } else if (upper === 'SPACE') {
              if (i + 1 >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              format.space = (args[++i] as any).value.toString('utf8');
            } else {
              paths.push(token);
            }
          }
          try {
            const out = this.engine.jsonGet(key, paths, format);
            if (out === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeBulkString(out);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.MGET': {
          this.lastCommandMutated = false;
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'json.mget' command");
          }
          const keys = args.slice(1, -1).map((a: any) => a.value.toString('utf8'));
          const path = (args[args.length - 1] as any).value.toString('utf8');
          try {
            const results = this.engine.jsonMGet(keys, path);
            return RESPSerializer.encodeArray(results);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.DEL':
        case 'JSON.FORGET': {
          if (args.length !== 2 && args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(
              `wrong number of arguments for '${commandName.toLowerCase()}' command`
            );
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
          try {
            const count = this.engine.jsonDel(key, path);
            if (count === 0) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(count);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.CLEAR': {
          if (args.length !== 2 && args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.clear' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
          try {
            const count = this.engine.jsonClear(key, path);
            if (count === 0) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(count);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.TYPE': {
          this.lastCommandMutated = false;
          if (args.length !== 2 && args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'json.type' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
          try {
            const types = this.engine.jsonType(key, path);
            if (types === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray(types);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.NUMINCRBY':
          return this.handleJsonNumberMutate(args, commandName, (k, p, n) =>
            this.engine.jsonNumIncrBy(k, p, n)
          );

        case 'JSON.NUMMULTBY':
          return this.handleJsonNumberMutate(args, commandName, (k, p, n) =>
            this.engine.jsonNumMultBy(k, p, n)
          );

        case 'JSON.TOGGLE': {
          if (args.length !== 2 && args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.toggle' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
          try {
            const res = this.engine.jsonToggle(key, path);
            if (!res.some((v) => v !== null)) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeArray(res.map((v) => (v === null ? null : v ? 1 : 0)));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.STRAPPEND': {
          if (args.length !== 3 && args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.strappend' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 4 ? (args[2] as any).value.toString('utf8') : '$';
          const rawVal = (args.length === 4 ? (args[3] as any) : (args[2] as any)).value.toString('utf8');
          let parsedSuffix: unknown;
          try {
            parsedSuffix = parseJsonValue(rawVal);
          } catch (err: any) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
          if (typeof parsedSuffix !== 'string') {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR value must be a JSON string');
          }
          try {
            const res = this.engine.jsonStrAppend(key, path, parsedSuffix);
            if (!res.some((v) => v !== null)) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeArray(res);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.STRLEN':
          return this.handleJsonIntArrayRead(args, commandName, (k, p) =>
            this.engine.jsonStrLen(k, p)
          );

        case 'JSON.ARRAPPEND': {
          if (args.length < 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.arrappend' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = (args[2] as any).value.toString('utf8');
          const values = args.slice(3).map((a: any) => a.value.toString('utf8'));
          try {
            const res = this.engine.jsonArrAppend(key, path, ...values);
            if (!res.some((v) => v !== null)) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeArray(res);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.ARRINSERT': {
          if (args.length < 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.arrinsert' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = (args[2] as any).value.toString('utf8');
          const index = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          if (index === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR value is not an integer or out of range');
          }
          const values = args.slice(4).map((a: any) => a.value.toString('utf8'));
          try {
            const res = this.engine.jsonArrInsert(key, path, index, ...values);
            if (!res.some((v) => v !== null)) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeArray(res);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.ARRLEN':
          return this.handleJsonIntArrayRead(args, commandName, (k, p) =>
            this.engine.jsonArrLen(k, p)
          );

        case 'JSON.ARRPOP': {
          if (args.length < 2 || args.length > 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.arrpop' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length >= 3 ? (args[2] as any).value.toString('utf8') : '$';
          const index =
            args.length === 4 ? TCPServer.parseStrictInt((args[3] as any).value.toString('utf8')) : -1;
          if (index === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR value is not an integer or out of range');
          }
          try {
            const popped = this.engine.jsonArrPop(key, path, index);
            if (popped === null) {
              this.lastCommandMutated = false;
              return RESP_CONSTANTS.NULL_BULK;
            }
            if (!popped.some((v) => v !== undefined)) {
              this.lastCommandMutated = false;
            } else {
              this.lastMutatedKeys = [key];
            }
            return RESPSerializer.encodeArray(
              popped.map((v) => (v === undefined ? null : JSON.stringify(v)))
            );
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.ARRINDEX': {
          this.lastCommandMutated = false;
          if (args.length < 4 || args.length > 6) {
            return RESPSerializer.encodeError("wrong number of arguments for 'json.arrindex' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = (args[2] as any).value.toString('utf8');
          const rawVal = (args[3] as any).value.toString('utf8');
          const start =
            args.length >= 5 ? TCPServer.parseStrictInt((args[4] as any).value.toString('utf8')) : 0;
          const stop =
            args.length === 6 ? TCPServer.parseStrictInt((args[5] as any).value.toString('utf8')) : 0;
          if (start === null || stop === null) {
            return RESPSerializer.encodeError('ERR value is not an integer or out of range');
          }
          try {
            const res = this.engine.jsonArrIndex(key, path, rawVal, start, stop);
            if (res === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray(res);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.ARRTRIM': {
          if (args.length !== 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'json.arrtrim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = (args[2] as any).value.toString('utf8');
          const start = TCPServer.parseStrictInt((args[3] as any).value.toString('utf8'));
          const stop = TCPServer.parseStrictInt((args[4] as any).value.toString('utf8'));
          if (start === null || stop === null) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR value is not an integer or out of range');
          }
          try {
            const res = this.engine.jsonArrTrim(key, path, start, stop);
            if (!res.some((v) => v !== null)) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeArray(res);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.OBJKEYS': {
          this.lastCommandMutated = false;
          if (args.length !== 2 && args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'json.objkeys' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const path = args.length === 3 ? (args[2] as any).value.toString('utf8') : '$';
          try {
            const res = this.engine.jsonObjKeys(key, path);
            if (res === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray(res as any);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'JSON.OBJLEN':
          return this.handleJsonIntArrayRead(args, commandName, (k, p) =>
            this.engine.jsonObjLen(k, p)
          );

        // =======================
        // VECTOR SIMILARITY SETS
        // =======================
        case 'VADD': {
          if (args.length < 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'vadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let idx = 2;
          const options: VectorAddEntryOptions = {};

          if (idx < args.length && (args[idx] as any).value.toString('utf8').toUpperCase() === 'REDUCE') {
            if (idx + 1 >= args.length) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error');
            }
            const reduceDim = TCPServer.parseStrictInt((args[idx + 1] as any).value.toString('utf8'));
            if (reduceDim === null || reduceDim <= 0) {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR REDUCE dimension must be a positive integer');
            }
            options.reduceDim = reduceDim;
            idx += 2;
          }

          const parsedVec = this.parseVectorInputArgs(args, idx);
          if ('error' in parsedVec) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(parsedVec.error);
          }
          idx = parsedVec.nextIdx;

          if (idx >= args.length) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'vadd' command");
          }
          const element = (args[idx++] as any).value.toString('utf8');

          while (idx < args.length) {
            const flag = (args[idx++] as any).value.toString('utf8').toUpperCase();
            if (flag === 'CAS') {
              options.cas = true;
            } else if (flag === 'NOQUANT' || flag === 'Q8' || flag === 'BIN') {
              const q = parseVectorQuantization(flag);
              if (options.quantization !== undefined && options.quantization !== q) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR Conflicting quantization flags');
              }
              options.quantization = q;
            } else if (flag === 'EF') {
              if (idx >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error');
              }
              const ef = TCPServer.parseStrictInt((args[idx++] as any).value.toString('utf8'));
              if (ef === null || ef < 1) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR EF must be a positive integer');
              }
              options.ef = ef;
            } else if (flag === 'M') {
              if (idx >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error');
              }
              const m = TCPServer.parseStrictInt((args[idx++] as any).value.toString('utf8'));
              if (m === null || m < 1) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR M must be a positive integer');
              }
              options.m = m;
            } else if (flag === 'SETATTR') {
              if (idx >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error');
              }
              options.setAttr = (args[idx++] as any).value.toString('utf8');
            } else if (flag === 'METRIC') {
              if (idx >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('ERR syntax error');
              }
              try {
                options.metric = parseVectorMetric((args[idx++] as any).value.toString('utf8'));
              } catch (err: any) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError(err.message);
              }
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('ERR syntax error');
            }
          }

          try {
            const added = this.engine.vadd(key, parsedVec.vector, element, options);
            this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(added ? 1 : 0);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VSIM': {
          this.lastCommandMutated = false;
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vsim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let idx = 2;
          let query: VectorInput | string;

          const mode = (args[idx] as any).value.toString('utf8').toUpperCase();
          if (mode === 'ELE') {
            if (idx + 1 >= args.length) {
              return RESPSerializer.encodeError('ERR syntax error');
            }
            query = (args[idx + 1] as any).value.toString('utf8');
            idx += 2;
          } else {
            const parsedVec = this.parseVectorInputArgs(args, idx);
            if ('error' in parsedVec) {
              return RESPSerializer.encodeError(parsedVec.error);
            }
            query = parsedVec.vector;
            idx = parsedVec.nextIdx;
          }

          const options: VectorSimOptions = {};
          while (idx < args.length) {
            const flag = (args[idx++] as any).value.toString('utf8').toUpperCase();
            if (flag === 'WITHSCORES') {
              options.withScores = true;
            } else if (flag === 'WITHATTRIBS') {
              options.withAttribs = true;
            } else if (flag === 'TRUTH') {
              options.truth = true;
            } else if (flag === 'NOTHREAD') {
              options.nothread = true;
            } else if (flag === 'COUNT') {
              if (idx >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              const count = TCPServer.parseStrictInt((args[idx++] as any).value.toString('utf8'));
              if (count === null || count < 1) {
                return RESPSerializer.encodeError('ERR COUNT must be a positive integer');
              }
              options.count = count;
            } else if (flag === 'EPSILON') {
              if (idx >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              const epsilon = TCPServer.parseStrictFloat((args[idx++] as any).value.toString('utf8'));
              if (epsilon === null || epsilon < 0) {
                return RESPSerializer.encodeError('ERR EPSILON must be a non-negative finite number');
              }
              options.epsilon = epsilon;
            } else if (flag === 'EF') {
              if (idx >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              const ef = TCPServer.parseStrictInt((args[idx++] as any).value.toString('utf8'));
              if (ef === null || ef < 1) {
                return RESPSerializer.encodeError('ERR EF must be a positive integer');
              }
              options.ef = ef;
            } else if (flag === 'FILTER') {
              if (idx >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              options.filter = (args[idx++] as any).value.toString('utf8');
            } else if (flag === 'FILTER-EF') {
              if (idx >= args.length) return RESPSerializer.encodeError('ERR syntax error');
              const filterEf = TCPServer.parseStrictInt((args[idx++] as any).value.toString('utf8'));
              if (filterEf === null || filterEf < 0) {
                return RESPSerializer.encodeError('ERR FILTER-EF must be a non-negative integer');
              }
              options.filterEf = filterEf;
            } else {
              return RESPSerializer.encodeError('ERR syntax error');
            }
          }

          try {
            const matches = this.engine.vsim(key, query, options);
            if (!options.withScores && !options.withAttribs) {
              return RESPSerializer.encodeArray(matches.map((m) => m.element));
            }
            const flat: (string | null)[] = [];
            for (const m of matches) {
              flat.push(m.element);
              if (options.withScores) {
                flat.push(TCPServer.formatFloat(m.score));
              }
              if (options.withAttribs) {
                flat.push(m.attributes);
              }
            }
            return RESPSerializer.encodeArray(flat);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VCARD': {
          this.lastCommandMutated = false;
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vcard' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeInteger(this.engine.vcard(key));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VREM': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'vrem' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const element = (args[2] as any).value.toString('utf8');
          try {
            const removed = this.engine.vrem(key, element);
            if (!removed) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(removed ? 1 : 0);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VDIM': {
          this.lastCommandMutated = false;
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vdim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          try {
            return RESPSerializer.encodeInteger(this.engine.vdim(key));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VEMB': {
          this.lastCommandMutated = false;
          if (args.length !== 3 && args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vemb' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const element = (args[2] as any).value.toString('utf8');
          let rawMode = false;
          if (args.length === 4) {
            if ((args[3] as any).value.toString('utf8').toUpperCase() !== 'RAW') {
              return RESPSerializer.encodeError('ERR syntax error');
            }
            rawMode = true;
          }
          try {
            if (rawMode) {
              const raw = this.engine.vembRaw(key, element);
              if (!raw) return RESP_CONSTANTS.NULL_BULK;
              const arr: (string | Buffer)[] = [
                raw.quantization.toLowerCase(),
                raw.data,
                TCPServer.formatFloat(raw.norm),
              ];
              if (raw.scale !== undefined) {
                arr.push(TCPServer.formatFloat(raw.scale));
              }
              return RESPSerializer.encodeArray(arr);
            }
            const vec = this.engine.vemb(key, element);
            if (!vec) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray(vec.map((v) => TCPServer.formatFloat(v)));
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VGETATTR': {
          this.lastCommandMutated = false;
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vgetattr' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const element = (args[2] as any).value.toString('utf8');
          try {
            const attr = this.engine.vgetattr(key, element);
            return RESPSerializer.encodeBulkString(attr);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VSETATTR': {
          if (args.length !== 4) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'vsetattr' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const element = (args[2] as any).value.toString('utf8');
          const rawJson = (args[3] as any).value.toString('utf8');
          try {
            const updated = this.engine.vsetattr(key, element, rawJson);
            if (!updated) this.lastCommandMutated = false;
            else this.lastMutatedKeys = [key];
            return RESPSerializer.encodeInteger(updated ? 1 : 0);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'VINFO': {
          this.lastCommandMutated = false;
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'vinfo' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          try {
            const info = this.engine.vinfo(key);
            if (!info) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray([
              'quant-type',
              info.quantType,
              'vector-dim',
              info.vectorDim,
              'size',
              info.size,
              'metric',
              info.metric,
              'reduce-dim',
              info.reduceDim,
              'attributes-count',
              info.attributesCount,
              'memory-usage',
              info.memoryUsage,
            ]);
          } catch (err: any) {
            if (err instanceof WrongTypeError || err instanceof OOMError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        // =======================
        // KEY & DB MANAGEMENT
        // =======================
        case 'DEL': {
          if (args.length < 2) return RESPSerializer.encodeError("wrong number of arguments for 'del' command");
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.del(...keys));
        }

        case 'UNLINK': {
          if (args.length < 2) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'unlink' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const existingBefore = keys.filter((k) => this.engine.getEntry(k) !== undefined);
          const unlinked = this.engine.unlink(...keys);
          this.lastCommandMutated = unlinked > 0;
          if (unlinked > 0) {
            this.lastMutatedKeys = existingBefore;
          }
          return RESPSerializer.encodeInteger(unlinked);
        }

        case 'TOUCH': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'touch' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.touch(...keys));
        }

        case 'RANDOMKEY': {
          if (args.length !== 1) {
            return RESPSerializer.encodeError("wrong number of arguments for 'randomkey' command");
          }
          const key = this.engine.randomkey();
          return key === null ? RESP_CONSTANTS.NULL_BULK : RESPSerializer.encodeBulkString(key);
        }

        case 'RENAME': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'rename' command");
          }
          const source = (args[1] as any).value.toString('utf8');
          const destination = (args[2] as any).value.toString('utf8');
          try {
            this.engine.rename(source, destination);
            if (source === destination) {
              this.lastCommandMutated = false;
            } else {
              this.lastMutatedKeys = [source, destination];
            }
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'RENAMENX': {
          if (args.length !== 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'renamenx' command");
          }
          const source = (args[1] as any).value.toString('utf8');
          const destination = (args[2] as any).value.toString('utf8');
          try {
            const renamed = this.engine.renamenx(source, destination);
            this.lastCommandMutated = renamed;
            if (renamed) {
              this.lastMutatedKeys = [source, destination];
            }
            return RESPSerializer.encodeInteger(renamed ? 1 : 0);
          } catch (err: any) {
            if (err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'COPY': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'copy' command");
          }
          const source = (args[1] as any).value.toString('utf8');
          const destination = (args[2] as any).value.toString('utf8');
          let replace = false;

          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value.toString('utf8').toUpperCase();
            if (opt === 'REPLACE') {
              replace = true;
            } else if (opt === 'DB') {
              if (i + 1 >= args.length) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('syntax error');
              }
              const dbIdx = TCPServer.parseStrictInt((args[++i] as any).value.toString('utf8'));
              if (dbIdx === null) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('value is not an integer or out of range');
              }
              if (dbIdx !== 0) {
                this.lastCommandMutated = false;
                return RESPSerializer.encodeError('DB index is out of range');
              }
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('syntax error');
            }
          }

          const copied = this.engine.copy(source, destination, replace);
          this.lastCommandMutated = copied && source !== destination;
          if (this.lastCommandMutated) {
            this.lastMutatedKeys = [destination];
          }
          return RESPSerializer.encodeInteger(copied ? 1 : 0);
        }

        case 'EXISTS': {
          if (args.length < 2) return RESPSerializer.encodeError("wrong number of arguments for 'exists' command");
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          return RESPSerializer.encodeInteger(this.engine.exists(...keys));
        }

        case 'TTL': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'ttl' command");
          return RESPSerializer.encodeInteger(this.engine.ttl((args[1] as any).value.toString('utf8')));
        }

        case 'PTTL': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'pttl' command");
          return RESPSerializer.encodeInteger(this.engine.pttl((args[1] as any).value.toString('utf8')));
        }

        case 'EXPIRE': {
          if (args.length !== 3) return RESPSerializer.encodeError("wrong number of arguments for 'expire' command");
          const key = (args[1] as any).value.toString('utf8');
          const sec = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(sec)) return RESPSerializer.encodeError('value is not an integer or out of range');
          return RESPSerializer.encodeInteger(this.engine.expire(key, sec) ? 1 : 0);
        }

        case 'PEXPIRE': {
          if (args.length !== 3) return RESPSerializer.encodeError("wrong number of arguments for 'pexpire' command");
          const key = (args[1] as any).value.toString('utf8');
          const ms = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(ms)) return RESPSerializer.encodeError('value is not an integer or out of range');
          const applied = this.engine.pexpire(key, ms);
          this.lastCommandMutated = applied;
          return RESPSerializer.encodeInteger(applied ? 1 : 0);
        }

        case 'EXPIREAT': {
          if (args.length !== 3) return RESPSerializer.encodeError("wrong number of arguments for 'expireat' command");
          const key = (args[1] as any).value.toString('utf8');
          const sec = Number((args[2] as any).value.toString('utf8'));
          if (!Number.isInteger(sec)) return RESPSerializer.encodeError('value is not an integer or out of range');
          const applied = this.engine.expireat(key, sec);
          this.lastCommandMutated = applied;
          return RESPSerializer.encodeInteger(applied ? 1 : 0);
        }

        case 'PEXPIREAT': {
          if (args.length !== 3) return RESPSerializer.encodeError("wrong number of arguments for 'pexpireat' command");
          const key = (args[1] as any).value.toString('utf8');
          const ms = Number((args[2] as any).value.toString('utf8'));
          if (!Number.isInteger(ms)) return RESPSerializer.encodeError('value is not an integer or out of range');
          const applied = this.engine.pexpireat(key, ms);
          this.lastCommandMutated = applied;
          return RESPSerializer.encodeInteger(applied ? 1 : 0);
        }

        case 'EXPIRETIME': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'expiretime' command");
          return RESPSerializer.encodeInteger(this.engine.expiretime((args[1] as any).value.toString('utf8')));
        }

        case 'PEXPIRETIME': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'pexpiretime' command");
          return RESPSerializer.encodeInteger(this.engine.pexpiretime((args[1] as any).value.toString('utf8')));
        }

        case 'PERSIST': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'persist' command");
          const applied = this.engine.persist((args[1] as any).value.toString('utf8'));
          this.lastCommandMutated = applied;
          return RESPSerializer.encodeInteger(applied ? 1 : 0);
        }

        case 'KEYS': {
          if (args.length !== 2) return RESPSerializer.encodeError("wrong number of arguments for 'keys' command");
          return RESPSerializer.encodeArray(this.engine.keys((args[1] as any).value.toString('utf8')));
        }

        case 'DBSIZE': {
          return RESPSerializer.encodeInteger(this.engine.dbsize());
        }

        case 'MEMORY': {
          this.lastCommandMutated = false;
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'memory' command");
          }
          const subcmd = (args[1] as any).value.toString('utf8').toUpperCase();
          if (subcmd === 'USAGE') {
            const key = (args[2] as any).value.toString('utf8');
            const usage = this.engine.memoryUsage(key);
            if (usage === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeInteger(usage);
          }
          return RESPSerializer.encodeError(`unknown subcommand '${subcmd}' for 'MEMORY'`);
        }

        case 'OBJECT': {
          this.lastCommandMutated = false;
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'object' command");
          }
          const subcmd = (args[1] as any).value.toString('utf8').toUpperCase();
          if (subcmd === 'ENCODING') {
            const key = (args[2] as any).value.toString('utf8');
            const enc = this.engine.objectEncoding(key);
            if (enc === null) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeBulkString(enc);
          }
          return RESPSerializer.encodeError(`unknown subcommand '${subcmd}' for 'OBJECT'`);
        }

        case 'FLUSHALL':
        case 'FLUSHDB': {
          this.engine.flushall();
          return RESP_CONSTANTS.OK;
        }

        case 'BGREWRITEAOF': {
          const aof = this.engine.getAOF();
          if (!aof) return RESPSerializer.encodeError('AOF persistence is not enabled');
          aof.rewrite(this.engine).catch((err) => console.error('[AOF Rewrite Error]', err));
          return RESPSerializer.encodeSimpleString('Background append only file rewriting started');
        }

        case 'SAVE': {
          try {
            RDBEncoder.save(this.rdbFilePath, this.engine);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            return RESPSerializer.encodeError(`ERR SAVE failed: ${err.message}`);
          }
        }

        case 'BGSAVE': {
          RDBEncoder.bgsave(this.rdbFilePath, this.engine).catch((err) =>
            console.error('[BGSAVE Error]', err)
          );
          return RESPSerializer.encodeSimpleString('Background saving started');
        }

        case 'DUMP': {
          this.lastCommandMutated = false;
          if (args.length !== 2 || args[1].type !== 'bulk_string') {
            return RESPSerializer.encodeError("wrong number of arguments for 'dump' command");
          }
          const key = args[1].value.toString('utf8');
          const payload = this.engine.dump(key);
          return RESPSerializer.encodeBulkString(payload);
        }

        case 'RESTORE': {
          if (args.length < 4 || args[1].type !== 'bulk_string' || args[2].type !== 'bulk_string' || args[3].type !== 'bulk_string') {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'restore' command");
          }
          const key = args[1].value.toString('utf8');
          const ttlMs = TCPServer.parseStrictInt(args[2].value.toString('utf8'));
          if (ttlMs === null || ttlMs < 0) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('ERR Invalid TTL value, must be >= 0');
          }
          const payload = args[3].value;
          const opts: RestoreOptions = {};
          for (let i = 4; i < args.length; i++) {
            const flag = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (flag === 'REPLACE') {
              opts.replace = true;
            } else if (flag === 'ABSTTL') {
              opts.absttl = true;
            } else {
              this.lastCommandMutated = false;
              return RESPSerializer.encodeError('syntax error');
            }
          }

          try {
            this.engine.restore(key, ttlMs, payload, opts);
            return RESP_CONSTANTS.OK;
          } catch (err: any) {
            if (err instanceof OOMError) throw err;
            this.lastCommandMutated = false;
            if (typeof err?.message === 'string' && err.message.startsWith('BUSYKEY')) {
              return RESPSerializer.encodeError(err.message, 'BUSYKEY');
            }
            return RESPSerializer.encodeError(err?.message ?? 'ERR DUMP payload version or checksum are wrong');
          }
        }

        case 'INFO': {
          const stats = this.engine.stats();
          const mem = process.memoryUsage();
          const lines = [
            '# Server',
            'redis_version:7.2.0-compat',
            `process_id:${process.pid}`,
            '# Memory',
            `used_memory:${stats.memoryEstimateBytes}`,
            `used_memory_rss:${mem.rss}`,
            `used_memory_heap:${mem.heapUsed}`,
            `maxmemory:${this.engine.getMemoryGovernor().getMaxMemory()}`,
            `maxmemory_policy:${this.engine.getMemoryGovernor().getPolicy()}`,
            '# Persistence',
            `aof_enabled:${stats.aofEnabled ? 1 : 0}`,
            `aof_current_size:${stats.aofFileSize}`,
            `aof_rewrites:${stats.aofRewritesCount}`,
            '# Stats',
            `keyspace_hits:${stats.hits}`,
            `keyspace_misses:${stats.misses}`,
            `expired_keys_passive:${stats.expiredPassive}`,
            `expired_keys_active:${stats.expiredActive}`,
            `active_sweeps_count:${stats.activeCyclesCount}`,
            '# Keyspace',
            `db0:keys=${stats.totalKeys},expires=${stats.expiringKeys}`,
            '# Replication',
            `role:${this.replication.role}`,
            `connected_slaves:${this.replication.replicas.size}`,
            `master_replid:${this.replication.master_replid}`,
            `master_repl_offset:${this.replication.offset}`,
            'second_repl_offset:-1',
            'repl_backlog_active:1',
            `repl_backlog_size:${this.replication.backlog.size}`,
            `repl_backlog_first_byte_offset:${this.replication.backlog.oldestOffset}`,
            `repl_backlog_histlen:${this.replication.backlog.bufferedBytes}`,
          ];
          return RESPSerializer.encodeBulkString(lines.join('\r\n'));
        }

        case 'CONFIG': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'config' command");
          }
          const subCmd = (args[1] as any).value?.toString('utf8').toUpperCase() ?? '';
          if (subCmd === 'GET') {
            if (args.length < 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'config|get' command");
            }
            const configEntries: Array<[string, () => string]> = [
              ['maxmemory', () => this.engine.getMemoryGovernor().getMaxMemory().toString()],
              ['maxmemory-policy', () => this.engine.getMemoryGovernor().getPolicy()],
              ['notify-keyspace-events', () => this.keyspaceNotifier.getConfig()],
            ];
            const matched = new Set<string>();
            const result: Buffer[] = [];
            for (let i = 2; i < args.length; i++) {
              const pattern = (args[i] as any).value?.toString('utf8').toLowerCase() ?? '';
              const regex = globToRegex(pattern);
              for (const [key, getter] of configEntries) {
                if (!matched.has(key) && regex.test(key)) {
                  matched.add(key);
                  result.push(Buffer.from(key), Buffer.from(getter()));
                }
              }
            }
            return RESPSerializer.encodeArray(result);
          } else if (subCmd === 'SET') {
            if (args.length < 4 || (args.length - 2) % 2 !== 0) {
              return RESPSerializer.encodeError("wrong number of arguments for 'config|set' command");
            }
            const validPolicies = new Set<EvictionPolicy>([
              'noeviction',
              'allkeys-lru',
              'volatile-lru',
              'allkeys-lfu',
              'volatile-lfu',
              'volatile-ttl',
              'allkeys-random',
              'volatile-random',
            ]);
            const updates: Array<() => void> = [];
            for (let i = 2; i < args.length; i += 2) {
              const param = (args[i] as any).value?.toString('utf8').toLowerCase() ?? '';
              const val = (args[i + 1] as any).value?.toString('utf8') ?? '';
              if (param === 'maxmemory') {
                const parsed = Number(val);
                if (val.trim().length === 0 || !Number.isFinite(parsed) || parsed < 0) {
                  return RESPSerializer.encodeError(`Invalid argument '${val}' for CONFIG SET 'maxmemory'`);
                }
                updates.push(() => this.engine.getMemoryGovernor().setMaxMemory(parsed));
              } else if (param === 'maxmemory-policy') {
                if (!validPolicies.has(val as EvictionPolicy)) {
                  return RESPSerializer.encodeError(
                    `Invalid argument '${val}' for CONFIG SET 'maxmemory-policy'`
                  );
                }
                updates.push(() => this.engine.getMemoryGovernor().setPolicy(val as EvictionPolicy));
              } else if (param === 'notify-keyspace-events') {
                try {
                  parseKeyspaceFlags(val);
                } catch (err: any) {
                  return RESPSerializer.encodeError(err.message);
                }
                updates.push(() => this.keyspaceNotifier.setConfig(val));
              } else {
                return RESPSerializer.encodeError(`Unsupported CONFIG parameter ${param}`);
              }
            }
            for (const apply of updates) {
              apply();
            }
            return RESP_CONSTANTS.OK;
          }
          return RESPSerializer.encodeError(`Unknown CONFIG subcommand ${subCmd}`);
        }

        case 'REPLICAOF': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'replicaof' command");
          }
          const targetHost = (args[1] as any).value.toString('utf8');
          const targetPortStr = (args[2] as any).value.toString('utf8');
          if (targetHost.toUpperCase() === 'NO' && targetPortStr.toUpperCase() === 'ONE') {
            this.replication.role = 'master';
            return RESP_CONSTANTS.OK;
          }
          const targetPort = parseInt(targetPortStr, 10);
          this.replication.replicateFrom(targetHost, targetPort).catch((err) => {
            console.error('[Replication Error]', err);
          });
          return RESP_CONSTANTS.OK;
        }

        case 'XADD': {
          if (args.length < 5) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let argIdx = 2;
          let maxlen: number | undefined;

          const token2 = (args[argIdx] as any).value.toString('utf8').toUpperCase();
          if (token2 === 'MAXLEN') {
            argIdx++;
            if (argIdx < args.length && (args[argIdx] as any).value.toString('utf8') === '~') {
              argIdx++;
            }
            if (argIdx >= args.length) return RESPSerializer.encodeError('syntax error');
            maxlen = parseInt((args[argIdx++] as any).value.toString('utf8'), 10);
            if (isNaN(maxlen) || maxlen < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
          }

          if (argIdx >= args.length) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xadd' command");
          }

          const idSpec = (args[argIdx++] as any).value.toString('utf8');
          const remaining = args.length - argIdx;
          if (remaining < 2 || remaining % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xadd' command");
          }

          const fields: [string, Buffer][] = [];
          for (let i = argIdx; i < args.length; i += 2) {
            const f = (args[i] as any).value.toString('utf8');
            const v = (args[i + 1] as any).value;
            fields.push([f, v]);
          }

          try {
            const addedId = this.engine.xadd(key, idSpec, fields, maxlen);
            this.notifyStreamKey(key);
            return RESPSerializer.encodeBulkString(addedId);
          } catch (err: any) {
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'XRANGE': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const start = (args[2] as any).value.toString('utf8');
          const end = (args[3] as any).value.toString('utf8');
          let count: number | undefined;
          if (args.length >= 6 && (args[4] as any).value.toString('utf8').toUpperCase() === 'COUNT') {
            count = parseInt((args[5] as any).value.toString('utf8'), 10);
            if (isNaN(count)) return RESPSerializer.encodeError('value is not an integer or out of range');
          }

          const entries = this.engine.xrange(key, start, end, count);
          return this.formatStreamEntriesArray(entries);
        }

        case 'XREVRANGE': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xrevrange' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const end = (args[2] as any).value.toString('utf8');
          const start = (args[3] as any).value.toString('utf8');
          let count: number | undefined;
          if (args.length >= 6 && (args[4] as any).value.toString('utf8').toUpperCase() === 'COUNT') {
            count = parseInt((args[5] as any).value.toString('utf8'), 10);
            if (isNaN(count)) return RESPSerializer.encodeError('value is not an integer or out of range');
          }

          const entries = this.engine.xrevrange(key, end, start, count);
          return this.formatStreamEntriesArray(entries);
        }

        case 'XLEN': {
          if (args.length !== 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xlen' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          return RESPSerializer.encodeInteger(this.engine.xlen(key));
        }

        case 'XDEL': {
          if (args.length < 3) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'xdel' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const ids = args.slice(2).map((a: any) => a.value.toString('utf8'));
          try {
            const removed = this.engine.xdel(key, ...ids);
            this.lastCommandMutated = removed > 0;
            return RESPSerializer.encodeInteger(removed);
          } catch (err: any) {
            this.lastCommandMutated = false;
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'XTRIM': {
          if (args.length < 4 || args.length > 5) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError("wrong number of arguments for 'xtrim' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const strategy = (args[2] as any).value.toString('utf8').toUpperCase();
          if (strategy !== 'MAXLEN' && strategy !== 'MINID') {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          let idx = 3;
          let exact = true;
          const maybeMod = (args[idx] as any).value.toString('utf8');
          if (maybeMod === '=' || maybeMod === '~') {
            exact = maybeMod === '=';
            idx++;
          }
          if (idx !== args.length - 1) {
            this.lastCommandMutated = false;
            return RESPSerializer.encodeError('syntax error');
          }
          const rawThreshold = (args[idx] as any).value.toString('utf8');
          try {
            const removed = this.engine.xtrim(key, strategy, rawThreshold, exact);
            this.lastCommandMutated = removed > 0;
            return RESPSerializer.encodeInteger(removed);
          } catch (err: any) {
            this.lastCommandMutated = false;
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'XINFO': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xinfo' command");
          }
          const sub = (args[1] as any).value.toString('utf8').toUpperCase();
          if (sub !== 'STREAM' || args.length !== 3) {
            return RESPSerializer.encodeError(
              sub !== 'STREAM'
                ? `unknown subcommand '${sub.toLowerCase()}'. Try XINFO STREAM <key>.`
                : "wrong number of arguments for 'xinfo|stream' command"
            );
          }
          const key = (args[2] as any).value.toString('utf8');
          try {
            const info = this.engine.xinfoStream(key);
            const formatEntry = (e: StreamEntry | null): any => {
              if (!e) return null;
              const flat: (string | Buffer)[] = [];
              for (const [k, v] of e.fields) {
                flat.push(k, v);
              }
              return [e.id, flat];
            };
            return RESPSerializer.encodeArray([
              'length',
              info.length,
              'last-generated-id',
              info['last-generated-id'],
              'entries-added',
              info['entries-added'],
              'first-entry',
              formatEntry(info['first-entry']),
              'last-entry',
              formatEntry(info['last-entry']),
            ]);
          } catch (err: any) {
            if (err instanceof WrongTypeError) throw err;
            return RESPSerializer.encodeError(err.message);
          }
        }

        case 'XREAD': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xread' command");
          }
          let count: number | undefined;
          let blockMs: number | undefined;
          let streamsIdx = -1;

          for (let i = 1; i < args.length; i++) {
            const token = (args[i] as any).value.toString('utf8').toUpperCase();
            if (token === 'COUNT' && i + 1 < args.length) {
              count = parseInt((args[++i] as any).value.toString('utf8'), 10);
              if (isNaN(count) || count < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            } else if (token === 'BLOCK' && i + 1 < args.length) {
              blockMs = parseInt((args[++i] as any).value.toString('utf8'), 10);
              if (isNaN(blockMs) || blockMs < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            } else if (token === 'STREAMS') {
              streamsIdx = i;
              break;
            }
          }

          if (streamsIdx === -1) {
            return RESPSerializer.encodeError("syntax error, STREAMS keyword missing");
          }

          const streamTokens = args.slice(streamsIdx + 1);
          if (streamTokens.length < 2 || streamTokens.length % 2 !== 0) {
            return RESPSerializer.encodeError("wrong number of arguments for 'xread' command");
          }

          const half = streamTokens.length / 2;
          const streamKeys = streamTokens.slice(0, half).map((a: any) => a.value.toString('utf8'));
          const streamIds = streamTokens.slice(half).map((a: any) => a.value.toString('utf8'));
          const streamSpecs = streamKeys.map((k, idx) => ({ key: k, lastId: streamIds[idx] }));

          const formatXreadResult = (res: { key: string; entries: StreamEntry[] }[]) => {
            if (res.length === 0) return RESP_CONSTANTS.NULL_ARRAY;
            const outerList: any[] = [];
            for (const item of res) {
              const entriesFormatted: any[] = [];
              for (const e of item.entries) {
                const flat: (string | Buffer)[] = [];
                for (const [k, v] of e.fields) {
                  flat.push(k, v);
                }
                entriesFormatted.push([e.id, flat]);
              }
              outerList.push([item.key, entriesFormatted]);
            }
            return RESPSerializer.encodeArray(outerList);
          };

          const initial = this.engine.xread(streamSpecs, count);
          if (initial.length > 0 || blockMs === undefined) {
            return formatXreadResult(initial);
          }

          // Asynchronous blocking XREAD
          let timer: NodeJS.Timeout | null = null;
          let isResolved = false;

          const cleanupListeners = () => {
            for (const k of streamKeys) {
              const set = this.streamListeners.get(k);
              if (set) {
                set.delete(onNotify);
                if (set.size === 0) this.streamListeners.delete(k);
              }
            }
            if (timer) clearTimeout(timer);
          };

          const onNotify = () => {
            if (isResolved) return;
            const updated = this.engine.xread(streamSpecs, count);
            if (updated.length > 0) {
              isResolved = true;
              cleanupListeners();
              if (socket.writable) {
                socket.write(formatXreadResult(updated));
              }
            }
          };

          for (const k of streamKeys) {
            let set = this.streamListeners.get(k);
            if (!set) {
              set = new Set();
              this.streamListeners.set(k, set);
            }
            set.add(onNotify);
          }

          if (blockMs > 0) {
            timer = setTimeout(() => {
              if (isResolved) return;
              isResolved = true;
              cleanupListeners();
              if (socket.writable) {
                socket.write(RESP_CONSTANTS.NULL_ARRAY);
              }
            }, blockMs);
          }

          socket.once('close', cleanupListeners);
          return null;
        }

        case 'SCAN': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'scan' command");
          }
          const cursor = parseInt((args[1] as any).value.toString('utf8'), 10);
          if (isNaN(cursor) || cursor < 0) return RESPSerializer.encodeError('value is not an integer or out of range');

          let match: string | undefined;
          let count: number = 10;

          for (let i = 2; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'MATCH' && i + 1 < args.length) {
              match = (args[++i] as any).value?.toString('utf8');
            } else if (opt === 'COUNT' && i + 1 < args.length) {
              count = parseInt((args[++i] as any).value?.toString('utf8'), 10);
              if (isNaN(count) || count < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            }
          }

          const res = this.engine.scan(cursor, match, count);
          return RESPSerializer.encodeArray([res.cursor.toString(), res.keys]);
        }

        case 'HSCAN': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'hscan' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const cursor = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(cursor) || cursor < 0) return RESPSerializer.encodeError('value is not an integer or out of range');

          let match: string | undefined;
          let count: number = 10;
          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'MATCH' && i + 1 < args.length) {
              match = (args[++i] as any).value?.toString('utf8');
            } else if (opt === 'COUNT' && i + 1 < args.length) {
              count = parseInt((args[++i] as any).value?.toString('utf8'), 10);
              if (isNaN(count) || count < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            }
          }

          const res = this.engine.hscan(key, cursor, match, count);
          return RESPSerializer.encodeArray([res.cursor.toString(), res.entries]);
        }

        case 'SSCAN': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'sscan' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const cursor = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(cursor) || cursor < 0) return RESPSerializer.encodeError('value is not an integer or out of range');

          let match: string | undefined;
          let count: number = 10;
          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'MATCH' && i + 1 < args.length) {
              match = (args[++i] as any).value?.toString('utf8');
            } else if (opt === 'COUNT' && i + 1 < args.length) {
              count = parseInt((args[++i] as any).value?.toString('utf8'), 10);
              if (isNaN(count) || count < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            }
          }

          const res = this.engine.sscan(key, cursor, match, count);
          return RESPSerializer.encodeArray([res.cursor.toString(), res.members]);
        }

        case 'ZSCAN': {
          if (args.length < 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'zscan' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const cursor = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(cursor) || cursor < 0) return RESPSerializer.encodeError('value is not an integer or out of range');

          let match: string | undefined;
          let count: number = 10;
          for (let i = 3; i < args.length; i++) {
            const opt = (args[i] as any).value?.toString('utf8').toUpperCase();
            if (opt === 'MATCH' && i + 1 < args.length) {
              match = (args[++i] as any).value?.toString('utf8');
            } else if (opt === 'COUNT' && i + 1 < args.length) {
              count = parseInt((args[++i] as any).value?.toString('utf8'), 10);
              if (isNaN(count) || count < 0) return RESPSerializer.encodeError('value is not an integer or out of range');
            }
          }

          const res = this.engine.zscan(key, cursor, match, count);
          return RESPSerializer.encodeArray([res.cursor.toString(), res.entries]);
        }

        case 'SLOWLOG': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'slowlog' command");
          }
          const sub = (args[1] as any).value?.toString('utf8').toUpperCase();
          if (sub === 'GET') {
            const count = args.length >= 3 ? parseInt((args[2] as any).value?.toString('utf8'), 10) : undefined;
            const entries = this.slowlog.get(count);
            const respEntries = entries.map((e) => [
              e.id,
              e.timestamp,
              e.durationMicroseconds,
              e.args,
              e.clientAddress ?? '',
              e.clientName ?? '',
            ]);
            return RESPSerializer.encodeArray(respEntries);
          } else if (sub === 'LEN') {
            return RESPSerializer.encodeInteger(this.slowlog.len());
          } else if (sub === 'RESET') {
            this.slowlog.reset();
            return RESP_CONSTANTS.OK;
          }
          return RESPSerializer.encodeError(`Unknown SLOWLOG subcommand '${sub}'`);
        }

        case 'SETBIT': {
          if (args.length !== 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'setbit' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const offset = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(offset) || offset < 0 || offset > 4294967295) {
            return RESPSerializer.encodeError('bit offset is not an integer or out of range');
          }
          const bitVal = parseInt((args[3] as any).value.toString('utf8'), 10);
          if (isNaN(bitVal) || (bitVal !== 0 && bitVal !== 1)) {
            return RESPSerializer.encodeError('bit is not an integer or out of range');
          }
          const oldBit = this.engine.setbit(key, offset, bitVal as 0 | 1);
          return RESPSerializer.encodeInteger(oldBit);
        }

        case 'GETBIT': {
          if (args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'getbit' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const offset = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(offset) || offset < 0) {
            return RESPSerializer.encodeError('bit offset is not an integer or out of range');
          }
          const bit = this.engine.getbit(key, offset);
          return RESPSerializer.encodeInteger(bit);
        }

        case 'BITCOUNT': {
          if (args.length !== 2 && args.length !== 4) {
            return RESPSerializer.encodeError("syntax error");
          }
          const key = (args[1] as any).value.toString('utf8');
          if (args.length === 4) {
            const start = parseInt((args[2] as any).value.toString('utf8'), 10);
            const end = parseInt((args[3] as any).value.toString('utf8'), 10);
            if (isNaN(start) || isNaN(end)) {
              return RESPSerializer.encodeError('value is not an integer or out of range');
            }
            return RESPSerializer.encodeInteger(this.engine.bitcount(key, start, end));
          }
          return RESPSerializer.encodeInteger(this.engine.bitcount(key));
        }

        case 'BITPOS': {
          if (args.length < 3 || args.length > 5) {
            return RESPSerializer.encodeError("wrong number of arguments for 'bitpos' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const bit = parseInt((args[2] as any).value.toString('utf8'), 10);
          if (isNaN(bit) || (bit !== 0 && bit !== 1)) {
            return RESPSerializer.encodeError('bit is not an integer or out of range');
          }
          let start: number | undefined;
          let end: number | undefined;
          if (args.length >= 4) {
            start = parseInt((args[3] as any).value.toString('utf8'), 10);
            if (isNaN(start)) return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          if (args.length === 5) {
            end = parseInt((args[4] as any).value.toString('utf8'), 10);
            if (isNaN(end)) return RESPSerializer.encodeError('value is not an integer or out of range');
          }
          return RESPSerializer.encodeInteger(this.engine.bitpos(key, bit as 0 | 1, start, end));
        }

        case 'BITOP': {
          if (args.length < 4) {
            return RESPSerializer.encodeError("wrong number of arguments for 'bitop' command");
          }
          const op = (args[1] as any).value.toString('utf8').toUpperCase();
          if (op !== 'AND' && op !== 'OR' && op !== 'XOR' && op !== 'NOT') {
            return RESPSerializer.encodeError("syntax error");
          }
          if (op === 'NOT' && args.length !== 4) {
            return RESPSerializer.encodeError("BITOP NOT takes exactly one source key.");
          }
          const destKey = (args[2] as any).value.toString('utf8');
          const srcKeys = args.slice(3).map((a: any) => a.value.toString('utf8'));
          const len = this.engine.bitop(op as any, destKey, ...srcKeys);
          return RESPSerializer.encodeInteger(len);
        }

        case 'BITFIELD': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'bitfield' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let ops: BitfieldOp[];
          try {
            ops = TCPServer.parseBitfieldArgs(args, false);
          } catch (err) {
            return RESPSerializer.encodeError((err as Error).message);
          }
          const { results, mutated } = this.engine.bitfieldDetailed(key, ops);
          this.lastCommandMutated = mutated;
          return RESPSerializer.encodeArray(results);
        }

        case 'BITFIELD_RO': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'bitfield_ro' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          let ops: BitfieldOp[];
          try {
            ops = TCPServer.parseBitfieldArgs(args, true);
          } catch (err) {
            return RESPSerializer.encodeError((err as Error).message);
          }
          const results = this.engine.bitfield(key, ops);
          return RESPSerializer.encodeArray(results);
        }

        case 'PFADD': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'pfadd' command");
          }
          const key = (args[1] as any).value.toString('utf8');
          const elements = args.slice(2).map((a: any) => a.value);
          const modified = this.engine.pfadd(key, ...elements);
          return RESPSerializer.encodeInteger(modified);
        }

        case 'PFCOUNT': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'pfcount' command");
          }
          const keys = args.slice(1).map((a: any) => a.value.toString('utf8'));
          const count = this.engine.pfcount(...keys);
          return RESPSerializer.encodeInteger(count);
        }

        case 'PFMERGE': {
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'pfmerge' command");
          }
          const destKey = (args[1] as any).value.toString('utf8');
          const srcKeys = args.slice(2).map((a: any) => a.value.toString('utf8'));
          this.engine.pfmerge(destKey, ...srcKeys);
          return RESP_CONSTANTS.OK;
        }

        case 'COMMAND': {
          return RESPSerializer.encodeArray([]);
        }

        case 'AUTH': {
          this.lastCommandMutated = false;
          if (args.length !== 2 && args.length !== 3) {
            return RESPSerializer.encodeError("wrong number of arguments for 'auth' command");
          }
          const username = args.length === 3 ? TCPServer.argToString(args[1]) : 'default';
          const password = args.length === 3 ? TCPServer.argToString(args[2]) : TCPServer.argToString(args[1]);
          if (!this.acl.authenticate(username, password)) {
            return RESPSerializer.encodeError(
              'WRONGPASS invalid username-password pair or user is disabled.',
              'WRONGPASS'
            );
          }
          const clientSession = this.getOrCreateClientSession(socket);
          clientSession.user = username;
          clientSession.authenticated = true;
          return RESP_CONSTANTS.OK;
        }

        case 'ACL': {
          this.lastCommandMutated = false;
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'acl' command");
          }
          const sub = TCPServer.argToString(args[1]).toUpperCase();
          const clientSession = this.getOrCreateClientSession(socket);

          if (sub === 'WHOAMI') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|whoami' command");
            }
            return RESPSerializer.encodeBulkString(clientSession.user);
          }

          if (sub === 'USERS') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|users' command");
            }
            return RESPSerializer.encodeArray(this.acl.listUsernames());
          }

          if (sub === 'LIST') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|list' command");
            }
            return RESPSerializer.encodeArray(this.acl.listUsers());
          }

          if (sub === 'GETUSER') {
            if (args.length !== 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|getuser' command");
            }
            const username = TCPServer.argToString(args[2]);
            const info = this.acl.getUserInfo(username);
            if (!info) return RESP_CONSTANTS.NULL_BULK;
            return RESPSerializer.encodeArray([
              'flags',
              info.flags,
              'passwords',
              info.passwords,
              'commands',
              info.commands,
              'keys',
              info.keys,
              'channels',
              info.channels,
            ]);
          }

          if (sub === 'SETUSER') {
            if (args.length < 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|setuser' command");
            }
            const username = TCPServer.argToString(args[2]);
            const rules = args.slice(3).map((a) => TCPServer.argToString(a));
            try {
              this.acl.setUser(username, ...rules);
              return RESP_CONSTANTS.OK;
            } catch (err: any) {
              return RESPSerializer.encodeError(err.message);
            }
          }

          if (sub === 'DELUSER') {
            if (args.length < 3) {
              return RESPSerializer.encodeError("wrong number of arguments for 'acl|deluser' command");
            }
            const usernames = args.slice(2).map((a) => TCPServer.argToString(a));
            try {
              const deleted = this.acl.deleteUser(usernames, clientSession.user);
              return RESPSerializer.encodeInteger(deleted);
            } catch (err: any) {
              return RESPSerializer.encodeError(err.message);
            }
          }

          if (sub === 'CAT') {
            if (args.length === 2) {
              return RESPSerializer.encodeArray(this.acl.getCategories());
            }
            if (args.length === 3) {
              const cat = TCPServer.argToString(args[2]);
              const cmds = this.acl.getCategoryCommands(cat);
              if (!cmds) {
                return RESPSerializer.encodeError(`ERR Unknown category '${cat}'`);
              }
              return RESPSerializer.encodeArray(cmds);
            }
            return RESPSerializer.encodeError("wrong number of arguments for 'acl|cat' command");
          }

          return RESPSerializer.encodeError(`ERR Unknown subcommand or wrong number of arguments for '${sub}'`);
        }

        case 'CLIENT': {
          this.lastCommandMutated = false;
          if (args.length < 2) {
            return RESPSerializer.encodeError("wrong number of arguments for 'client' command");
          }
          const sub = TCPServer.argToString(args[1]).toUpperCase();
          const clientSession = this.getOrCreateClientSession(socket);

          if (sub === 'ID') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'client|id' command");
            }
            return RESPSerializer.encodeInteger(clientSession.id);
          }

          if (sub === 'GETNAME') {
            if (args.length !== 2) {
              return RESPSerializer.encodeError("wrong number of arguments for 'client|getname' command");
            }
            return clientSession.name === null
              ? RESP_CONSTANTS.NULL_BULK
              : RESPSerializer.encodeBulkString(clientSession.name);
          }

          if (sub === 'SETNAME') {
            if (args.length !== 3 || args[2].type !== 'bulk_string') {
              return RESPSerializer.encodeError("wrong number of arguments for 'client|setname' command");
            }
            const rawName = args[2].value.toString('utf8');
            try {
              this.clientRegistry.setName(socket, rawName);
              return RESP_CONSTANTS.OK;
            } catch (err: any) {
              return RESPSerializer.encodeError(err.message);
            }
          }

          if (sub === 'LIST') {
            let filterType: 'normal' | 'pubsub' | null = null;
            let filterIds: Set<number> | null = null;

            for (let i = 2; i < args.length; i++) {
              const opt = TCPServer.argToString(args[i]).toUpperCase();
              if (opt === 'TYPE') {
                if (i + 1 >= args.length) {
                  return RESPSerializer.encodeError('ERR syntax error');
                }
                const kind = TCPServer.argToString(args[++i]).toLowerCase();
                if (kind !== 'normal' && kind !== 'pubsub') {
                  return RESPSerializer.encodeError(`ERR Unknown client type '${kind}'`);
                }
                filterType = kind;
              } else if (opt === 'ID') {
                if (i + 1 >= args.length) {
                  return RESPSerializer.encodeError('ERR syntax error');
                }
                filterIds = new Set<number>();
                while (i + 1 < args.length) {
                  const idVal = TCPServer.parseStrictInt(TCPServer.argToString(args[++i]));
                  if (idVal === null || idVal < 0) {
                    return RESPSerializer.encodeError('ERR value is not an integer or out of range');
                  }
                  filterIds.add(idVal);
                }
              } else {
                return RESPSerializer.encodeError('ERR syntax error');
              }
            }

            const nowMs = Date.now();
            const rows: Array<{ session: ClientSession; meta: { flags: string; sub: number; psub: number; multi: number; nowMs: number } }> = [];
            for (const [sock, cs] of this.clientRegistry.entries()) {
              if (filterIds && !filterIds.has(cs.id)) continue;
              const isPubSub = this.pubsub.isPubSubMode(sock);
              if (filterType === 'normal' && isPubSub) continue;
              if (filterType === 'pubsub' && !isPubSub) continue;

              const tx = this.socketSessions.get(sock);
              const subCount = this.pubsub.getChannelCount(sock);
              const psubCount = this.pubsub.getPatternCount(sock);
              const flagParts: string[] = [];
              if (isPubSub) flagParts.push('P');
              if (tx?.isMulti) flagParts.push('x');
              const flags = flagParts.length > 0 ? flagParts.join('') : 'N';
              const multi = tx?.isMulti ? tx.queue.length : -1;

              rows.push({
                session: cs,
                meta: { flags, sub: subCount, psub: psubCount, multi, nowMs },
              });
            }

            return RESPSerializer.encodeBulkString(this.clientRegistry.formatList(rows));
          }

          return RESPSerializer.encodeError(`ERR Unknown subcommand or wrong number of arguments for '${sub}'`);
        }

        case 'QUIT': {
          socket.write(RESP_CONSTANTS.OK);
          socket.end();
          return null;
        }

        default:
          return RESPSerializer.encodeError(`unknown command '${commandName}'`);
      }
    } catch (err) {
      if (err instanceof WrongTypeError) {
        return RESPSerializer.encodeError(err.message, 'WRONGTYPE');
      } else if (err instanceof OOMError) {
        return RESPSerializer.encodeError(err.message, 'OOM');
      }
      throw err;
    }
  }
}
