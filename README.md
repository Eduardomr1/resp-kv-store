# RESP Key-Value Storage Engine

An in-memory key-value storage engine compatible with the **RESP** (Redis Serialization Protocol) built in **TypeScript** over native TCP sockets, with **zero external dependencies** (using only Node.js 22 standard library modules).

Engineered with **Systems & Backend Core Engineering** standards: full binary safety, $O(1)$ memory compaction, non-blocking asynchronous concurrency, dual persistence subsystems, master-replica replication, and optimistic transaction control.

---

## 🏛 System Architecture

```
                      +---------------------------------------+
                      |       RESP Client (redis-cli / TCP)   |
                      +-------------------+-------------------+
                                          | TCP Sockets (TCP_NODELAY)
                                          v
                      +---------------------------------------+
                      |         TCP Server & Dispatcher       |
                      +-------------------+-------------------+
                                          |
        +---------------------------------+---------------------------------+
        |                                 |                                 |
        v                                 v                                 v
+----------------+               +-----------------+               +-----------------+
|  RESP Parser   |               |  Transactions   |               |     Pub/Sub     |
| Streaming Ring |               |   MULTI / EXEC  |               |  Channels &     |
| Buffer O(1)    |               |   WATCH (OCC)   |               |  Glob Patterns  |
+----------------+               +-----------------+               +-----------------+
        |                                 |                                 |
        +---------------------------------+---------------------------------+
                                          |
                                          v
+-----------------------------------------------------------------------------------+
|                            Polymorphic Storage Engine                             |
|  - String (Buffer)                      - Hash (Map<string, Buffer>)              |
|  - List (Buffer[] + BlockingManager)    - Set (Set<string>)                       |
|  - Sorted Set (Probabilistic SkipList, p=0.25, MaxLevel=16)                       |
|  - TimeSeries (TSDB-TYPE) & Streams     - RedisJSON (ReJSON-RL + JSONPath)        |
|  - Vector Similarity Sets (vecset-rl: COSINE / L2 / DOT, NOQUANT / Q8 / BIN)      |
|  - Probabilistic Modules (Bloom, CMS, Cuckoo, TopK, T-Digest, HyperLogLog)        |
+-----------------------------------------+-----------------------------------------+
        |                                 |                                 |
        v                                 v                                 v
+----------------+               +-----------------+               +-----------------+
|   Dual-Layer   |               | Memory Governor |               |   Replication   |
|   TTL Engine   |               | 16-Candidate    |               | Circular Ring   |
| Passive Lazy + |               | Eviction Pool   |               | Backlog (1MB)   |
| Active 100ms   |               | Morris LFU / LRU|               | PSYNC2 Master / |
| Probabilistic  |               | Volatile-TTL    |               | Replica Stream  |
+----------------+               +-----------------+               +-----------------+
        |                                                           |
        +---------------------------------+-------------------------+
                                          |
                                          v
                      +---------------------------------------+
                      |           Data Persistence            |
                      |  - AOF (Append-Only File + Rewrite)   |
                      |  - RDB (Binary Snapshot REDIS0011)    |
                      +---------------------------------------+
```

---

## ⚡ Key Technical Features

### 1. Zero External Dependencies
- Built strictly on Node.js 22 native primitives:
  - `node:net` for low-latency TCP networking with `TCP_NODELAY` flags.
  - `node:buffer` for binary-safe memory manipulation and low-level layouts.
  - `node:fs` and `node:fs/promises` for atomic I/O streams and on-disk durability.
  - `node:crypto` for cryptographically strong pseudo-random identifiers (`replid`).
  - `node:events` and `node:perf_hooks` for reactive signaling and microsecond telemetry.
  - `node:test` and `node:assert` for the comprehensive test suite.
- Native TypeScript execution on Node 22 via `--experimental-strip-types` (no external compilers, Webpack, or bundlers).

### 2. High-Throughput Streaming RESP2 Parser & Serializer
- **Continuous read cursor**: Processes fragmented or pipelined TCP chunks in an amortized $O(1)$ compact ring buffer.
- **Zero-Copy & Binary Safety**: Handles arbitrary binary payloads containing null bytes (`\0`) and CRLF sequences (`\r\n`) inside Bulk Strings without protocol framing drift.
- **Preallocated buffers**: Common responses (`+OK\r\n`, `+PONG\r\n`, `+QUEUED\r\n`, `$-1\r\n`, `*-1\r\n`) are served from shared immutable buffers, reducing Garbage Collector pressure.
- Supports both Telnet-style inline commands and structured RESP Array commands.

### 3. Polymorphic Storage Engine & Sorted Sets (SkipList)
- Native data types:
  - **Strings**: Pure binary `Buffer` values.
  - **Hashes**: `Map<string, Buffer>` with byte-level field manipulation.
  - **Lists**: `Buffer[]` supporting head/tail operations and blocking queues.
  - **Sets**: `Set<string>` with strict uniqueness and $O(1)$ cardinality.
  - **Sorted Sets (ZSet)**: Probabilistic **SkipList** ($p=0.25$, max height 16 levels) with rank indexing, deterministic lexicographical tie-breaking (`ZLEXCOUNT`, `ZRANGEBYLEX`), range deletions (`ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`), set algebra (`ZUNIONSTORE`, `ZINTERSTORE` with `WEIGHTS` and `AGGREGATE SUM|MIN|MAX`), and $O(\log N)$ reverse member lookup.
- Strict type checking returning protocol error `-WRONGTYPE Operation against a key holding the wrong kind of value`.

### 4. Lifecycle & Dual-Layer TTL Engine
- **Passive (Lazy) Eviction**: Any key lookup checks its expiration timestamp against the system clock; expired keys are immediately purged and return `nil`.
- **Active Probabilistic Sweeper**: Adaptive cron loop (100 ms cycle) inspired by Redis internals. Samples 20 random keys from the dense expiration secondary index; if >25% are expired, it iterates immediately within a 5 ms time budget to prevent orphaned memory retention.
- **Dense Swap-and-Pop Index**: Maintains the expiration secondary index in a contiguous array using $O(1)$ *swap-and-pop* deletion, avoiding holes and memory fragmentation.

### 5. Memory Governor & Eviction Policies
- Dynamic memory governance with runtime-configurable `maxmemory` threshold (`CONFIG SET maxmemory <bytes>`).
- **16-Candidate Eviction Pool**: Maintains the best eviction candidates sorted by the active policy metric.
- Supported policies:
  - `noeviction`: Returns `-OOM command not allowed when used memory > 'maxmemory'`.
  - `allkeys-lru` / `volatile-lru`: Eviction based on idle time.
  - `allkeys-lfu` / `volatile-lfu`: Morris logarithmic probabilistic counter (0–255) with time-based decay.
  - `volatile-ttl`: Prioritizes keys with the shortest remaining TTL.
  - `allkeys-random` / `volatile-random`: Uniform random sampling without replacement.

### 6. Asynchronous Blocking Primitives (`BLPOP`, `BRPOP`)
- Supports list-based distributed queues.
- Pops immediately if the list is non-empty.
- If empty, suspends the client socket without blocking the Node.js Event Loop using a FIFO consumer registry.
- On `LPUSH` or `RPUSH`, delivers the element directly to the oldest blocked consumer (`signalPush`) without writing temporarily to the list.
- Supports expiration timeouts returning `*-1\r\n` and automatic cleanup on abrupt socket disconnection.

### 7. Dual Persistence: AOF, Extended RDB Snapshots & `DUMP`/`RESTORE`
- **AOF (Append-Only File)**:
  - Write-Ahead Log serialized in native RESP format.
  - Configurable sync policies: `always` (fsync per command), `everysec` (async flush every second), and `no` (OS-managed).
  - Atomic background rewrite (`BGREWRITEAOF`) via temporary file and atomic rename for compaction, preserving probabilistic structures (`MBbloom--`, `CMSketch-`, `Cuckoo---`, `TopK-`, `TDigest--`), time series (`TSDB-TYPE`), JSON documents (`ReJSON-RL` compacted to `JSON.SET`), Vector Similarity Sets (`vectorset` compacted to `VADD` / `RESTORE`), and `Streams` without state loss.
  - Automatic replay on server restart (including `JSON.*`, `VADD`/`VREM`/`VSETATTR`, and binary `RESTORE` commands).
- **RDB (Binary Snapshot `REDIS0011` across all 14 data types)**:
  - Length-prefixed compact binary dump with full support for:
    - Core types (`0x00`..`0x04`): Strings, Lists, Sets, Sorted Sets, and Hashes.
    - Streams (`0x0F` / `TYPE_STREAM`): Preserves binary entries and exact `lastId` even after `MAXLEN 0` trimming.
    - Probabilistic, Analytical, Document & Vector Modules (`0x07` / `TYPE_MODULE_2`): Deterministic versioned binary codecs for `MBbloom--` (Bloom Filter), `CMSketch-` (Count-Min Sketch), `Cuckoo---` (Cuckoo Filter), `TopK-` (HeavyKeeper + Min-Heap), `TDigest--` (Streaming Quantile Estimator), `TSDB-TYPE` (RedisTimeSeries with Delta-of-Delta + ZigZag LEB128 varint compression), `ReJSON-RL` (RedisJSON with length-validated framed UTF-8 payload), and `vecset-rl` (Vector Similarity Sets with quantized vector payloads and JSON attribute metadata), with pre-allocation bounds checking.
  - Millisecond expirations (`0xFC`) free of orphan opcodes, automatic discard of expired keys on load, and 64-bit CRC64 checksum integrity.
  - Synchronous (`SAVE`) and non-blocking background (`BGSAVE`) operations.
- **Per-Key Migration & Serialization (`DUMP` / `RESTORE`)**:
  - `DUMP key`: Serializes any supported type (including Streams and probabilistic structures) into `[opcode][payload][uint16LE version=11][uint64LE CRC64]`.
  - `RESTORE key ttl serialized-value [REPLACE] [ABSTTL]`: Validates version and CRC64 before mutating storage, enforces `-BUSYKEY` protection, supports relative or absolute millisecond TTLs, cleanly rolls back memory on `-OOM`, notifies `WATCH` (OCC), and propagates across master-replica replication.

### 8. Master-Replica Replication (PSYNC v2)
- Continuous replication via a 1 MB circular backlog (`master_repl_offset`).
- Replica handshake (`PING` -> `REPLCONF listening-port` -> `REPLCONF capa psync2` -> `PSYNC <replid> <offset>`).
- **Partial Resynchronization** (`+CONTINUE`) when a replica reconnects within the backlog window, avoiding unnecessary full transfers.
- **Full Resynchronization** (`+FULLRESYNC`) when the offset falls outside the circular window.
- Real-time propagation of mutating commands to all connected replica sockets.

### 9. Transactions & Optimistic Concurrency Control (OCC)
- Atomic sequential execution blocks: `MULTI`, `EXEC`, `DISCARD`.
- Optimistic locking via `WATCH` and `UNWATCH`: Per-key version tracking (`keyVersions`). If a watched key is modified by another client before `EXEC`, the transaction safely aborts and returns Null Array (`*-1\r\n`).

### 10. Pub/Sub Engine, Introspection, Sharded Pub/Sub & Keyspace Events
- **Classic Pub/Sub**: Direct channels (`SUBSCRIBE`, `UNSUBSCRIBE`), glob pattern channels (`PSUBSCRIBE`, `PUNSUBSCRIBE`), and multi-subscriber broadcasting (`PUBLISH`).
- **Redis 7.0 Sharded Pub/Sub**: Isolated sharded channel subscriptions (`SSUBSCRIBE`, `SUNSUBSCRIBE`) and binary-safe publishing (`SPUBLISH`) emitting `['ssubscribe', channel, count]`, `['sunsubscribe', channel, count]`, and `['smessage', channel, payload]` frames independent of classic channels and glob patterns, with full ACL `@pubsub` and `&<pattern>` enforcement plus automatic socket disconnect cleanup.
- **Pub/Sub Introspection (`PUBSUB`)**:
  - `PUBSUB CHANNELS [pattern]` & `PUBSUB SHARDCHANNELS [pattern]`: List active classic or sharded channels with optional glob filtering.
  - `PUBSUB NUMSUB [channel ...]` & `PUBSUB SHARDNUMSUB [channel ...]`: Return paired subscriber counts per channel (`0` for non-existent channels).
  - `PUBSUB NUMPAT`: Return total active pattern subscriptions across all clients.
  - `PUBSUB HELP`: Return structured subcommand help.
- **Keyspace Event Notifications (`notify-keyspace-events`)**: Real-time reactive emission to `__keyspace@0__:<key>` and `__keyevent@0__:<event>` integrated with `StorageEngine`, passive/active TTL expiration, `maxmemory` eviction, and mutations across collections, Streams, and RedisJSON.
- **Strict Subscribed-Mode Isolation**: Sockets in Pub/Sub mode may only invoke `(P|S)SUBSCRIBE`, `(P|S)UNSUBSCRIBE`, `PING`, `RESET`, or `QUIT`.

### 11. Redis Streams & Append-Only Message Log
- Immutable log keyed by monotonic timestamps (`<msTime>-<seqNumber>`).
- Insertion and ID generation (`XADD key [MAXLEN count] ID field value ...`) with `*` auto-generation and strict ordering validation.
- Inclusive range queries (`XRANGE`, `XREVRANGE`) with `-` / `+` wildcards and `COUNT` pagination.
- Length inspection (`XLEN`), targeted deletion (`XDEL`), explicit trimming (`XTRIM key MAXLEN|MINID [= | ~] threshold`), and stream introspection (`XINFO STREAM key`).
- Asynchronous reactive streaming (`XREAD [COUNT count] [BLOCK ms] STREAMS key id`):
  - Reading events newer than an ID (`$`).
  - Non-blocking TCP socket suspension when no events are available, with immediate reactive dispatch when a producer runs `XADD`.

### 12. Incremental Key Scanning & Cursors
- Non-blocking Event Loop iteration:
  - `SCAN cursor [MATCH pattern] [COUNT count]`: Iterates over the global keyspace without freezing the single-threaded loop (unlike `KEYS *`).
  - `HSCAN key cursor [MATCH pattern] [COUNT count]`: Cursor pagination over Hash fields and values.
  - `SSCAN key cursor [MATCH pattern] [COUNT count]`: Cursor pagination over Set members.
  - `ZSCAN key cursor [MATCH pattern] [COUNT count]`: Cursor pagination over Sorted Set members and scores.
- Returns `[nextCursor, [elements]]` tuples, terminating when the cursor returns `"0"`.

### 13. Latency Telemetry: Slowlog Engine
- In-memory slow query tracker backed by a circular buffer (`slowlog-max-len`).
- Microsecond threshold configuration (`slowlog-log-slower-than`).
- Supported commands:
  - `SLOWLOG GET [count]`: Returns structured entries with sequential ID, UNIX timestamp, execution time in microseconds, command arguments, and client socket IP/port.
  - `SLOWLOG LEN`: Current number of entries in the slowlog.
  - `SLOWLOG RESET`: Clears and resets the circular buffer.

### 14. Bitwise Operations & High-Density Bitmaps
- Big-Endian bit addressing over binary Strings.
- Dynamic buffer expansion on offset writes without disturbing preceding bytes.
- Supported commands:
  - `SETBIT key offset value`: Sets the bit at the given offset ($0 \le offset \le 2^{32}-1$) and returns the previous bit value (0 or 1).
  - `GETBIT key offset`: Reads the bit at the given position in $O(1)$.
  - `BITCOUNT key [start end]`: Popcount algorithm over full or negative byte ranges.
  - `BITPOS key bit [start [end]]`: Efficient search for the first bit set to 0 or 1.
  - `BITOP AND|OR|XOR|NOT destkey srckey [srckey ...]`: Bitwise boolean operations across multiple buffers with automatic zero-padding.
  - `BITFIELD key [GET encoding offset] [SET encoding offset value] [INCRBY encoding offset increment] [OVERFLOW WRAP|SAT|FAIL]`: Arbitrary bit-width integer operations (`i1`–`i64`, `u1`–`u63`, `#index` multiplier offsets, `WRAP`/`SAT`/`FAIL` overflow semantics, TTL preservation, and mutation-gated replication/`WATCH`).
  - `BITFIELD_RO key [GET encoding offset ...]`: Read-only variant of `BITFIELD` restricted strictly to `GET` subcommands.

### 15. HyperLogLog: Probabilistic Cardinality Estimation
- Probabilistic data structure for estimating massive cardinalities in constant space (12 KB per key, 16,384 8-bit registers).
- 64-bit Murmur/SHA-256 hashing with 14-bit register index extraction and leading-zero counting ($1 \le \rho \le 50$).
- Flajolet harmonic mean with Linear Counting bias correction for small cardinalities ($V > 0$).
- Typical theoretical standard error of $\approx 0.81\%$ ($1.04 / \sqrt{m}$).
- Supported commands:
  - `PFADD key element [element ...]`: Adds elements to the HLL register set; returns 1 if any register changed.
  - `PFCOUNT key [key ...]`: Returns estimated cardinality; for multiple keys, computes an in-memory union without mutating source keys.
  - `PFMERGE destkey srckey [srckey ...]`: Merges multiple source HLLs into `destkey` by taking the per-register maximum in $O(m)$.

### 16. Geospatial Indexing & Radius Search (52-bit Geohash)
- 52-bit Morton-interleaved Geohash encoding over Sorted Sets (EPSG:3857) with Haversine great-circle distance calculation.
- 9-quadrant neighbor filtering for spatial queries in $O(\log N + K)$.
- Supported commands:
  - `GEOADD key longitude latitude member [longitude latitude member ...]`: Inserts geospatial locations as sorted set members.
  - `GEOPOS key member [member ...]`: Decodes the 52-bit hash and returns `[lon, lat]` coordinates.
  - `GEODIST key member1 member2 [m|km|ft|mi]`: Computes exact geodesic distance in the requested unit.
  - `GEOSEARCH key FROMLONLAT lon lat BYRADIUS radius m|km|ft|mi`: Searches members within a circular radius.

### 17. Probabilistic Bloom Filters (RedisBloom)
- Compact probabilistic set-membership structure with zero false negatives.
- Kirsch-Mitzenmacher double hashing (FNV-1a + Murmur) over packed bit arrays.
- Supported commands:
  - `BF.RESERVE key error_rate capacity`: Initializes a filter with target false-positive rate and capacity.
  - `BF.ADD key item`: Adds an item; returns 1 if newly added, 0 if already present.
  - `BF.MADD key item [item ...]`: Batch insertion.
  - `BF.EXISTS key item`: Checks whether an item may belong to the filter.
  - `BF.MEXISTS key item [item ...]`: Batch membership check.
  - `BF.INFO key`: Returns capacity, byte size, and insertion count metadata.

### 18. Count-Min Sketch (CMS): Sublinear Probabilistic Frequency Estimation (RedisBloom)
- Sublinear probabilistic structure for event frequency estimation in high-volume streams (heavy hitters & top-K).
- 2D `Uint32Array` counter matrix of dimensions $w \times d$ indexed via Kirsch-Mitzenmacher double hashing:
  - $w = \lceil 2 / \epsilon \rceil$ (row width for overestimation bound $\epsilon \cdot N$).
  - $d = \lceil \ln(1 / \delta) / \ln(2) \rceil$ (row depth for confidence probability $1 - \delta$).
- Formal mathematical guarantee: never underestimates true frequency ($\hat{a}_i \ge a_i$) and overestimation is bounded by $\hat{a}_i \le a_i + \epsilon \cdot N$ with probability $\ge 1 - \delta$.
- Supported commands:
  - `CMS.INITBYDIM key width depth`: Initializes a Count-Min Sketch with explicit width and depth.
  - `CMS.INITBYPROB key error probability`: Initializes the sketch by deriving $w$ and $d$ from error bound and confidence level.
  - `CMS.INCRBY key item increment [item increment ...]`: Batch-increments item counters and returns the updated minimum values.
  - `CMS.QUERY key item [item ...]`: Queries frequency estimates for multiple items in constant $O(d)$ time.
  - `CMS.INFO key`: Returns width, depth, and total event count metadata.
  - `CMS.MERGE destKey numKeys srcKey [srcKey ...] [WEIGHTS weight [weight ...]]`: Merges homogeneous sketches with integer multiplicative weights.

### 19. Probabilistic Cuckoo Filter with Dynamic Deletion (RedisBloom)
- **Cuckoo Hashing**-based probabilistic structure improving upon Bloom Filters by supporting **dynamic item deletion** without rebuilding, while maintaining predictable false-positive rates.
- **Partial-Key Cuckoo Hashing**:
  - Uses compact binary fingerprints and dual-bucket resolution via the involutive property:
    $$i_2 = (i_1 \oplus \text{hash}(fp)) \pmod m$$
  - Stores $b=4$ entries per bucket with cascading kickout eviction chains bounded at 500 hops for amortized $O(1)$ operations.
- Supported commands:
  - `CF.RESERVE key capacity [BUCKETSIZE size] [MAXITERATIONS max] [EXPANSION exp]`: Initializes a Cuckoo Filter with optimal power-of-2 bucket count.
  - `CF.ADD key item`: Inserts an item, recursively displacing existing entries if both candidate buckets are full.
  - `CF.ADDNX key item`: Conditional insert only if the item is not already present.
  - `CF.INSERT key [CAPACITY cap] [NOCREATE] ITEMS item [item ...]`: Batch insertion with optional dynamic creation.
  - `CF.EXISTS key item`: Checks membership across both candidate buckets.
  - `CF.MEXISTS key item [item ...]`: Batch membership check.
  - `CF.DEL key item`: Deletes one fingerprint occurrence in $O(1)$; returns 1 if removed or 0 if not found.
  - `CF.COUNT key item`: Returns the number of stored fingerprint occurrences.
  - `CF.INFO key`: Returns capacity, byte size, bucket count, filters, and insertion/deletion counts.

### 20. Top-K Heavy Hitters (HeavyKeeper + Min-Heap)
- Streaming probabilistic structure to identify the top $k$ most frequent items (*heavy hitters*) in sublinear $O(d \cdot w + k)$ space, combining **HeavyKeeper** with a bounded $k$-element **Min-Heap** and $O(1)$ reverse index.
- **Count-with-Exponential-Decay**:
  - $d \times w$ matrix of `(fingerprint_32bit, count_32bit)` cells backed by `Uint32Array`.
  - On fingerprint collisions, existing counts decay probabilistically by $p = \text{decay}^{\text{count}}$, protecting frequent *elephants* while rapidly shedding low-frequency *mice*.
- Supported commands:
  - `TOPK.RESERVE key topk [width depth decay]`: Initializes a Top-K monitor (defaults: `width=8`, `depth=7`, `decay=0.9`).
  - `TOPK.ADD key item [item ...]`: Increments items by 1 and returns an aligned array of evicted item names (or `nil`).
  - `TOPK.INCRBY key item increment [item increment ...]`: Batch-increments frequencies by positive integers and returns displaced items.
  - `TOPK.QUERY key item [item ...]`: Checks in $O(1)$ whether each item is currently in the Top-K set.
  - `TOPK.COUNT key item [item ...]`: Returns estimated frequency for each item.
  - `TOPK.LIST key [WITHCOUNT]`: Lists Top-K items sorted descending by frequency, with optional counts.
  - `TOPK.INFO key`: Returns configuration parameters (`k`, `width`, `depth`, `decay`).

### 21. T-Digest Streaming Quantile Estimator ($k_1$ Scale / p99 & p99.9)
- Streaming probabilistic structure based on Dunning's **Merging T-Digest** to estimate extreme percentiles (`p95`, `p99`, `p99.9`), ranks, and cumulative distributions in strictly bounded $O(\text{compression})$ memory.
- **$k_1$ (Arcsin) Scale Function & Buffer Flushing**:
  - Uses $k_1(q, \delta) = \frac{\delta}{2\pi} \arcsin(2q - 1)$, concentrating centroid density at the tails ($q \to 0, q \to 1$) while compressing the center ($q \approx 0.5$).
  - Maintains an `unmerged` sample buffer that alternates left-to-right and right-to-left passes during `compress`, preventing quantization drift even on sorted streams, while tracking exact `min`, `max`, `totalWeight`, and `unmergedCount`.
- Supported commands:
  - `TDIGEST.CREATE key [COMPRESSION compression]`: Creates a T-Digest with configurable compression (default `100`).
  - `TDIGEST.ADD key value [value ...]`: Inserts numeric streaming observations into the centroid buffer.
  - `TDIGEST.QUANTILE key quantile [quantile ...]`: Estimates values for quantiles in $[0, 1]$ (e.g., `0.5`, `0.99`, `0.999`).
  - `TDIGEST.CDF key value [value ...]`: Estimates empirical cumulative distribution values.
  - `TDIGEST.MIN key` / `TDIGEST.MAX key`: Returns exact observed minimum and maximum (`nan` if empty).
  - `TDIGEST.RANK key value [value ...]` / `TDIGEST.REVRANK key value [value ...]`: Estimates ascending or descending rank (`-2` if empty, `-1` if out of bounds).
  - `TDIGEST.BYRANK key rank [rank ...]` / `TDIGEST.BYREVRANK key rank [rank ...]`: Estimates values at given non-negative integer ranks.
  - `TDIGEST.TRIMMED_MEAN key low_cut_quantile high_cut_quantile`: Computes trimmed mean excluding tails outside `[low, high]`.
  - `TDIGEST.RESET key`: Resets centroids, buffer, and stats while preserving configured compression.
  - `TDIGEST.INFO key`: Returns full metadata (`Compression`, `Capacity`, `Merged nodes`, `Unmerged nodes`, `Merged weight`, `Unmerged weight`, `Observations`, `Total compressions`, `Memory usage`).
  - `TDIGEST.MERGE destination-key numkeys source-key [source-key ...] [COMPRESSION compression] [OVERRIDE]`: Merges multiple T-Digests while preserving tail accuracy.

### 22. RedisTimeSeries (`TS.*` / `TSDB-TYPE`): In-Memory Time-Series Engine
- Analytical time-series engine storing strictly ordered `(timestamp_ms, float64)` samples with $O(\log N)$ binary search and single-pass $O(K)$ windowed aggregations.
- **Sliding Retention, Duplicate Policies & Secondary Label Index**:
  - Configurable retention window (`RETENTION`) relative to the latest timestamp, automatically pruning expired samples and rejecting out-of-window writes.
  - Six duplicate-timestamp policies: `BLOCK`, `FIRST`, `LAST`, `MIN`, `MAX`, and `SUM` (with per-write override via `ON_DUPLICATE`).
  - Inverted secondary label index (`label -> value -> Set<key>`) kept in sync with `DEL`, `SET`, `FLUSHALL`, TTL expiration, `RESTORE`, and RDB load, supporting `=`, `!=`, existence (`label!=`, `label=`), and set membership (`label=(v1,v2)`, `label!=(v1,v2)`) filters.
  - Compact binary serialization using **Delta-of-Delta + ZigZag LEB128 varint** for timestamps (compressing down to 1 byte per sample on regular cadences) and lossless `float64` for values.
- Supported commands:
  - `TS.CREATE key [RETENTION ms] [DUPLICATE_POLICY policy] [LABELS label value ...]`: Creates a configured time series.
  - `TS.ADD key timestamp value [RETENTION ms] [ON_DUPLICATE policy] [DUPLICATE_POLICY policy] [LABELS label value ...]`: Inserts a sample (`*` uses current epoch ms) with optional auto-creation.
  - `TS.MADD key timestamp value [key timestamp value ...]`: Batch insertion across multiple existing series with per-entry results/errors.
  - `TS.INCRBY key value [TIMESTAMP ts] [RETENTION ms] [LABELS label value ...]` / `TS.DECRBY ...`: Increments or decrements the latest sample (in-place update if timestamp matches).
  - `TS.GET key`: Returns the latest `[timestamp, value]` sample (or empty array if none).
  - `TS.RANGE key from to [COUNT count] [ALIGN align] [AGGREGATION type bucketDuration]` / `TS.REVRANGE ...`: Ascending or descending range queries with bucket aggregations (`avg`, `sum`, `min`, `max`, `count`, `first`, `last`, `range`).
  - `TS.QUERYINDEX filter [filter ...]`: Queries the secondary label index and returns matching keys in sorted order.
  - `TS.MRANGE from to [COUNT count] [ALIGN align] [AGGREGATION type bucketDuration] [WITHLABELS | SELECTED_LABELS label ...] FILTER filter [filter ...]`: Multi-series query by label filters with label projection and aggregations.
  - `TS.INFO key`: Returns full metadata (`totalSamples`, `memoryUsage`, `firstTimestamp`, `lastTimestamp`, `retentionTime`, `duplicatePolicy`, `labels`).

### 23. RedisJSON (`JSON.*` / `ReJSON-RL`): JSON Document Store with JSONPath
- In-memory JSON document engine with **normalized JSONPath (`$`)** navigation supporting dot and bracket notation (`$.user.tags[0]`, `$.items[-1]`, `$.items[0:2]`, `$..price`), prototype-pollution protection (`__proto__`), and atomic rollback on overflow or `OOM` (`maxmemory`).
- **Versioned Binary Serialization & Dual Persistence**:
  - Compact `RJSN` binary encoding (`toBinary`/`fromBinary`) integrated into `TYPE_MODULE_2` (`ReJSON-RL`) for RDB v11 snapshots and `DUMP`/`RESTORE`, plus full AOF replay of `JSON.*` mutations and direct compaction to `JSON.SET key $ <json>` during `BGREWRITEAOF`.
- Supported commands:
  - `JSON.SET key path value [NX | XX]` / `JSON.GET key [INDENT s] [NEWLINE s] [SPACE s] [path ...]` / `JSON.MGET key [key ...] path`: Creation, conditional updates, recursive queries, and formatted JSON output.
  - `JSON.DEL key [path]` (alias `JSON.FORGET`) / `JSON.CLEAR key [path]` / `JSON.TYPE key [path]`: Subpath or root deletion, idempotent container/number clearing, and type inspection (`object`, `array`, `string`, `integer`, `number`, `boolean`, `null`).
  - `JSON.NUMINCRBY key path value` / `JSON.NUMMULTBY key path value` / `JSON.TOGGLE key [path]`: Atomic arithmetic with finiteness checks and boolean inversion.
  - `JSON.STRAPPEND key [path] value` / `JSON.STRLEN key [path]`: JSON string concatenation and length.
  - `JSON.ARRAPPEND key path value ...` / `JSON.ARRINSERT key path index value ...` / `JSON.ARRLEN key [path]` / `JSON.ARRPOP key [path [index]]` / `JSON.ARRINDEX key path value [start [stop]]` / `JSON.ARRTRIM key path start stop`: Full array manipulation with negative indexing and deep structural equality.
  - `JSON.OBJKEYS key [path]` / `JSON.OBJLEN key [path]`: JSON object key listing and cardinality.

### 24. Memory & Encoding Diagnostics
- `MEMORY USAGE key`: Estimates memory in bytes consumed by a key and its internal structure.
- `OBJECT ENCODING key`: Returns the internal memory representation (`embstr`, `raw`, `hashtable`, `skiplist`, `quicklist`, `bloomfilter`, `count-min-sketch`, `cuckoofilter`, `topk`, `tdigest`, `timeseries`, `rejson-rl`, `vectorset`).
- `DBSIZE`: Returns the total number of keys in the database.

### 25. Keyspace Event Notifications (`notify-keyspace-events`) & `CONFIG`
- **`KeyspaceNotifier`** event router coupled to `PubSubHub` and `StorageEngine` for polling-free real-time observation of mutations, expirations, and evictions:
  - **Keyspace Channels (`K`)**: `__keyspace@0__:<key>` receives the event name (`set`, `del`, `expire`, `expired`, `evicted`, `hset`, `lpush`, `json.set`, etc.).
  - **Keyevent Channels (`E`)**: `__keyevent@0__:<event>` receives the affected key name.
- **Supported flags & canonical normalization** (disabled `""` by default):
  - `K` (Keyspace), `E` (Keyevent), `g` (generic commands: `del`, `expire`, `persist`, `restore`), `$` (Strings/Bitmaps/HLL), `l` (Lists), `s` (Sets), `h` (Hashes), `z` (Sorted Sets), `x` (passive/active TTL expirations -> `expired`), `e` (`maxmemory` evictions -> `evicted`), `m` (read misses -> `missed`), and `A` (alias for `g$lshzxe`; excludes `K`, `E`, and `m`).
  - Configuration strings are validated and canonically normalized (e.g. `mAKE` -> `KEAm`, `KEg$lshzxe` -> `KEA`) and suppress events during startup AOF replay and `OOM` rollbacks.
- **Runtime dynamic configuration (`CONFIG`)**:
  - `CONFIG GET pattern [pattern ...]`: Exact and glob pattern matching (`*`, `notify-*`, `maxmemory*`) for `maxmemory`, `maxmemory-policy`, and `notify-keyspace-events`.
  - `CONFIG SET param value [param value ...]`: Atomic multi-parameter live validation without restart (plus `NOTIFY_KEYSPACE_EVENTS` environment variable at startup in `src/index.ts`).

### 26. Vector Similarity Sets (`V*` / `vecset-rl`)
- In-memory vector similarity engine (`vectorset`) supporting strict dimensionality invariants, deterministic dimensionality reduction (`REDUCE`), and per-element JSON attribute metadata.
- **Similarity Metrics & Quantization Codecs**:
  - Distance/similarity metrics: `COSINE` (default), `L2` (Euclidean score $1 / (1 + d)$), and `DOT` (inner product).
  - Vector quantization modes: `NOQUANT` (IEEE 754 `Float32Array`), `Q8` (symmetric `Int8Array` scalar quantization with float64 scale), and `BIN` (1-bit packed `Uint8Array` storing $+1/-1$ embeddings).
- **Safe Compiled `FILTER` Predicate Engine & Versioned `VSET` Persistence**:
  - AST-compiled filter predicates (zero `eval`/`Function`, prototype-pollution guarded) supporting `.field` / nested paths, `==`, `!=`, `<`, `<=`, `>`, `>=`, `in`, `not in`, `and`/`&&`, `or`/`||`, `not`/`!`, and parentheses.
  - Deterministic framed binary codec (`VSET`) integrated into RDB v11 `TYPE_MODULE_2` (`vecset-rl`), `DUMP`/`RESTORE`, AOF replay (`VADD`, `VREM`, `VSETATTR`), `BGREWRITEAOF` compaction, and `OOM` rollback.
- Supported commands:
  - `VADD key [REDUCE dim] (FP32 | VALUES num) vector element [CAS] [NOQUANT | Q8 | BIN] [EF ef] [SETATTR json] [M m] [METRIC COSINE|L2|DOT]`: Inserts or updates a vector element.
  - `VSIM key (ELE element | FP32 blob | VALUES num vector) [WITHSCORES] [WITHATTRIBS] [COUNT num] [EPSILON delta] [EF ef] [FILTER expr] [FILTER-EF ef] [TRUTH] [NOTHREAD]`: Top-$k$ similarity search with optional scoring, JSON attributes, and structured filtering.
  - `VCARD key` / `VDIM key` / `VREM key element`: Cardinality, dimensionality inspection, and element deletion (auto-purging the key when emptied).
  - `VEMB key element [RAW]`: Reconstructs stored embeddings or returns raw quantized bytes, L2 norm, and quantization scale.
  - `VGETATTR key element` / `VSETATTR key element json`: Retrieves, sets, or clears (`""`) per-element JSON metadata.
  - `VINFO key`: Returns `quant-type`, `vector-dim`, `size`, `metric`, `reduce-dim`, `attributes-count`, and `memory-usage`.

### 27. ACL Role-Based Security & Client Connection Tracking
- **Zero-Regression `default` Compatibility**: The built-in `default` user starts enabled with `nopass ~* &* +@all`, allowing unauthenticated connections and legacy clients to operate seamlessly until restricted (`ACL SETUSER default off` or `resetpass >secret`).
- **Timing-Safe Credentials & Pre-Dispatch Enforcement (`src/security/acl.ts`)**:
  - SHA-256 password digests verified via `crypto.timingSafeEqual` (`>pass`, `<pass`, `#<sha256>`, `!<sha256>`, `nopass`, `resetpass`), with full password redaction in `ACL LIST`, `ACL GETUSER`, and `SLOWLOG`.
  - Left-to-right `+/-` command and subcommand (`cmd|sub`) rule precedence across 26 command categories (`@read`, `@write`, `@admin`, `@dangerous`, `@pubsub`, `@stream`, `@json`, `@vectorset`, `@timeseries`, `@bloom`, `@tdigest`, `@scripting`, `@fast`, `@slow`, `@blocking`, `@connection`, `@transaction`, `@keyspace`, and core type categories).
  - Glob pattern enforcement for read/write keys (`~prefix*`, `%R~`, `%W~`, `allkeys`, `resetkeys`) and Pub/Sub channels (`&ch*`, `allchannels`, `resetchannels`) with exact `-NOPERM` diagnostics and `NOAUTH` pre-auth gating.
- **Supported ACL & Auth Commands**:
  - `AUTH [username] password`: Authenticates the connection (defaults to `default` when single argument is supplied; returns `-WRONGPASS` on mismatch or disabled user).
  - `ACL SETUSER username [rule ...]` / `ACL GETUSER username` / `ACL LIST` / `ACL USERS` / `ACL DELUSER username [...]` / `ACL CAT [category]` / `ACL WHOAMI`.
- **Client Connection Tracking (`CLIENT *`)**:
  - Per-socket `ClientSession` registry tracking monotonic connection `id`, `name`, `user`, `addr`, `age`, `idle`, `flags`, Pub/Sub/MULTI counts, and last `cmd`.
  - Supported commands: `CLIENT ID`, `CLIENT SETNAME name` (empty string clears), `CLIENT GETNAME`, and `CLIENT LIST [TYPE normal|pubsub] [ID id ...]`.

### 28. Extended Key Management, List, String & Hash Commands + `TIME`
- **Key Management & Server Clock**:
  - `RENAME source destination` / `RENAMENX source destination`: Atomic key renaming across all 14 data types preserving TTLs and updating secondary TimeSeries label indices, with keyspace notifications (`rename_from`, `rename_to`), AOF replay, and `WATCH` OCC invalidation on both source and destination.
  - `COPY source destination [DB 0] [REPLACE]`: Deep-clones polymorphic structures and TTLs with atomic `OOMError` rollback, `copy_to` keyspace notifications, AOF durability, and destination-only `WATCH` invalidation.
  - `UNLINK key [key ...]`: Non-blocking key deletion with `unlink` keyspace notifications, memory reclamation, and AOF replay.
  - `TOUCH key [key ...]`: Refreshes LRU/LFU access metadata for existing keys without altering TTLs.
  - `RANDOMKEY`: Samples a random non-expired key from the keyspace (lazily purging expired candidates).
  - `TIME`: Returns monotonic microsecond server wall-clock time as `[unixSeconds, microSeconds]`.
- **List Extensions**:
  - `LPOS key element [RANK rank] [COUNT num-matches] [MAXLEN len]`: Binary-safe forward or reverse (`RANK < 0`) element position lookup with comparison budget bounds.
  - `LINSERT key BEFORE|AFTER pivot element`: Inserts relative to the first pivot match (`0` if key missing, `-1` if pivot missing) with atomic `OOMError` rollback.
  - `LPUSHX key element [element ...]` / `RPUSHX key element [element ...]`: Conditional head/tail pushes only when the target list already exists.
  - `LREM key count element`: Removes matching elements from head (`count > 0`), tail (`count < 0`), or all occurrences (`count = 0`), auto-deleting emptied keys.
- **String & Hash Extensions**:
  - `SETNX key value` / `SETEX key seconds value` / `PSETEX key milliseconds value`: Conditional set-if-absent and atomic set-with-TTL primitives.
  - `GETRANGE key start end` / `SETRANGE key offset value`: Binary-safe `Buffer` byte slicing with negative-index clamping, automatic `\0` zero-padding on extension, empty-value no-op semantics, and TTL preservation.
  - `INCRBYFLOAT key increment` / `HINCRBYFLOAT key field increment`: Strict finite floating-point arithmetic with overflow/NaN rejection, precision normalization, and TTL preservation.

---

## 🚀 Quick Start

### Requirements
- **Node.js**: v22.0.0 or higher (with native `--experimental-strip-types` support).

### Installation
No external npm packages required. Clone or navigate to the project directory:

```bash
cd resp-kv-store
```

### Start the Server
```bash
npm start
# Or directly:
node --experimental-strip-types src/index.ts
```

By default, the server listens on `127.0.0.1:6379`. You can configure port, host, and keyspace notifications via environment variables:
```bash
PORT=6380 HOST=0.0.0.0 NOTIFY_KEYSPACE_EVENTS=KEA npm start
```

### Connecting with `redis-cli`
Interact with the engine using the official Redis CLI or any TCP client:

```bash
redis-cli -p 6379 PING
# Output: PONG

redis-cli -p 6379 SET user:100 "Alice" EX 60
# Output: OK

redis-cli -p 6379 GET user:100
# Output: "Alice"

redis-cli -p 6379 XADD events * sensor "thermostat" temp "21.5"
# Output: "1710000000000-0"

redis-cli -p 6379 XRANGE events - +
# Output: 1) 1) "1710000000000-0" 2) 1) "sensor" 2) "thermostat" 3) "temp" 4) "21.5"

redis-cli -p 6379 SCAN 0 MATCH user:* COUNT 10
# Output: 1) "0" 2) 1) "user:100"

redis-cli -p 6379 SLOWLOG LEN
# Output: (integer) 0

# Bitmaps
redis-cli -p 6379 SETBIT user:active:flags 10 1
# Output: (integer) 0
redis-cli -p 6379 GETBIT user:active:flags 10
# Output: (integer) 1
redis-cli -p 6379 BITFIELD user:counters SET u8 #0 200 OVERFLOW SAT INCRBY u8 #0 100 GET u8 #0
# Output: 1) (integer) 0  2) (integer) 255  3) (integer) 255
redis-cli -p 6379 BITCOUNT user:active:flags
# Output: (integer) 1

# HyperLogLog
redis-cli -p 6379 PFADD unique_visitors "192.168.1.1" "192.168.1.2" "192.168.1.1"
# Output: (integer) 1
redis-cli -p 6379 PFCOUNT unique_visitors
# Output: (integer) 2

# Count-Min Sketch (CMS)
redis-cli -p 6379 CMS.INITBYPROB page_views 0.001 0.99
# Output: OK
redis-cli -p 6379 CMS.INCRBY page_views "/docs" 42 "/blog" 15
# Output: 1) (integer) 42  2) (integer) 15
redis-cli -p 6379 CMS.QUERY page_views "/docs" "/blog" "/missing"
# Output: 1) (integer) 42  2) (integer) 15  3) (integer) 0

# Cuckoo Filter
redis-cli -p 6379 CF.RESERVE blacklist 10000
# Output: OK
redis-cli -p 6379 CF.ADD blacklist "bad_ip_192.168.1.1"
# Output: (integer) 1
redis-cli -p 6379 CF.EXISTS blacklist "bad_ip_192.168.1.1"
# Output: (integer) 1
redis-cli -p 6379 CF.DEL blacklist "bad_ip_192.168.1.1"
# Output: (integer) 1
redis-cli -p 6379 CF.EXISTS blacklist "bad_ip_192.168.1.1"
# Output: (integer) 0

# Top-K Heavy Hitters (HeavyKeeper)
redis-cli -p 6379 TOPK.RESERVE trending_endpoints 3 32 5 0.9
# Output: OK
redis-cli -p 6379 TOPK.INCRBY trending_endpoints "/api/auth" 120 "/api/orders" 85 "/api/search" 40
# Output: 1) (nil)  2) (nil)  3) (nil)
redis-cli -p 6379 TOPK.LIST trending_endpoints WITHCOUNT
# Output: 1) "/api/auth" 2) (integer) 120 3) "/api/orders" 4) (integer) 85 5) "/api/search" 6) (integer) 40

# T-Digest Streaming Quantile Estimator (p99 / p99.9)
redis-cli -p 6379 TDIGEST.CREATE api:latency_ms COMPRESSION 100
# Output: OK
redis-cli -p 6379 TDIGEST.ADD api:latency_ms 12.4 18.1 24.0 41.2 185.7 420.5
# Output: OK
redis-cli -p 6379 TDIGEST.QUANTILE api:latency_ms 0.5 0.95 0.99
# Output: 1) "32.6"  2) "373.54"  3) "420.5"
redis-cli -p 6379 TDIGEST.CDF api:latency_ms 25 200
# Output: 1) "0.5174418604651163"  2) "0.8400334448160535"
redis-cli -p 6379 TDIGEST.TRIMMED_MEAN api:latency_ms 0.1 0.9
# Output: "67.25"
redis-cli -p 6379 TDIGEST.INFO api:latency_ms
# Output: Compression 100, Capacity 200, Observations 6, ...

# RedisTimeSeries (TSDB-TYPE)
redis-cli -p 6379 TS.CREATE sensor:temp:1 RETENTION 60000 DUPLICATE_POLICY LAST LABELS metric temp region us-east
# Output: OK
redis-cli -p 6379 TS.ADD sensor:temp:1 1000 21.5
# Output: (integer) 1000
redis-cli -p 6379 TS.ADD sensor:temp:1 1500 23.5
# Output: (integer) 1500
redis-cli -p 6379 TS.RANGE sensor:temp:1 - + AGGREGATION avg 1000
# Output: 1) 1) (integer) 1000  2) "22.5"
redis-cli -p 6379 TS.QUERYINDEX metric=temp region=us-east
# Output: 1) "sensor:temp:1"
redis-cli -p 6379 TS.MRANGE - + WITHLABELS FILTER metric=temp
# Output: 1) 1) "sensor:temp:1"  2) 1) 1) "metric" 2) "temp" ...

# RedisJSON (ReJSON-RL + JSONPath)
redis-cli -p 6379 JSON.SET user:1 $ '{"name":"Ada","tags":["sys","net"],"items":[{"price":10},{"price":25}],"active":true}'
# Output: OK
redis-cli -p 6379 JSON.GET user:1 $.tags[0] $.items[-1].price
# Output: "{\"$.tags[0]\":[\"sys\"],\"$.items[-1].price\":[25]}"
redis-cli -p 6379 JSON.NUMINCRBY user:1 '$..price' 5
# Output: "[15,30]"
redis-cli -p 6379 JSON.ARRAPPEND user:1 $.tags '"resp"'
# Output: 1) (integer) 3
redis-cli -p 6379 JSON.OBJKEYS user:1 $
# Output: 1) 1) "name" 2) "tags" 3) "items" 4) "active"
redis-cli -p 6379 JSON.TOGGLE user:1 $.active
# Output: 1) (integer) 0

# Pub/Sub Introspection & Redis 7 Sharded Pub/Sub
redis-cli -p 6379 SSUBSCRIBE orders:shard:1
redis-cli -p 6379 SPUBLISH orders:shard:1 '{"orderId":42}'
# Output: (integer) 1
redis-cli -p 6379 PUBSUB SHARDCHANNELS 'orders:*'
# Output: 1) "orders:shard:1"
redis-cli -p 6379 PUBSUB SHARDNUMSUB orders:shard:1
# Output: 1) "orders:shard:1"  2) (integer) 1
redis-cli -p 6379 PUBSUB CHANNELS 'news:*'
redis-cli -p 6379 PUBSUB NUMSUB news:tech
redis-cli -p 6379 PUBSUB NUMPAT

# Keyspace Event Notifications & CONFIG
redis-cli -p 6379 CONFIG SET notify-keyspace-events KEA
# Output: OK
redis-cli -p 6379 CONFIG GET notify-keyspace-events
# Output: 1) "notify-keyspace-events"  2) "KEA"
redis-cli -p 6379 PSUBSCRIBE '__keyspace@0__:*' '__keyevent@0__:*'

# Vector Similarity Sets (vecset-rl)
redis-cli -p 6379 VADD catalog VALUES 3 1.0 0.0 0.0 "book:1" NOQUANT METRIC COSINE SETATTR '{"category":"books","price":18}'
# Output: (integer) 1
redis-cli -p 6379 VADD catalog VALUES 3 0.9 0.4 0.0 "book:2" SETATTR '{"category":"books","price":42}'
# Output: (integer) 1
redis-cli -p 6379 VSIM catalog VALUES 3 1.0 0.0 0.0 WITHSCORES WITHATTRIBS FILTER '.category == "books" and .price < 25'
# Output: 1) "book:1"  2) "1"  3) "{\"category\":\"books\",\"price\":18}"
redis-cli -p 6379 VEMB catalog "book:1"
# Output: 1) "1"  2) "0"  3) "0"
redis-cli -p 6379 VINFO catalog
# Output: 1) "quant-type" 2) "noquant" 3) "vector-dim" 4) (integer) 3 ...

# Per-Key Binary Serialization (DUMP / RESTORE) and RDB Snapshot
redis-cli -p 6379 DUMP trending_endpoints
redis-cli -p 6379 RESTORE trending_endpoints_backup 60000 "<binary-payload>" REPLACE

# ACL Security, AUTH & Client Connection Tracking
redis-cli -p 6379 ACL SETUSER reader on '>s3cr3t' '~app:*' '&events:*' -@all +@read +@pubsub +ping
# Output: OK
redis-cli -p 6379 AUTH reader s3cr3t
# Output: OK
redis-cli -p 6379 ACL WHOAMI
# Output: "reader"
redis-cli -p 6379 CLIENT SETNAME analytics-worker
# Output: OK
redis-cli -p 6379 CLIENT LIST
# Output: id=1 addr=127.0.0.1:... name=analytics-worker age=0 idle=0 flags=N db=0 sub=0 psub=0 multi=-1 cmd=client user=reader

# Key Management, List, String & Hash Extensions + TIME
redis-cli -p 6379 SETEX session:1 120 "hello world"
# Output: OK
redis-cli -p 6379 SETRANGE session:1 6 "REDIS"
# Output: (integer) 11
redis-cli -p 6379 GETRANGE session:1 0 10
# Output: "hello REDIS"
redis-cli -p 6379 INCRBYFLOAT metrics:rate 0.25
# Output: "0.25"
redis-cli -p 6379 HINCRBYFLOAT stats:api avg_ms 12.5
# Output: "12.5"
redis-cli -p 6379 RPUSH jobs a b c b
redis-cli -p 6379 LPOS jobs b RANK -1 COUNT 2
# Output: 1) (integer) 3  2) (integer) 1
redis-cli -p 6379 LINSERT jobs BEFORE c mid
# Output: (integer) 5
redis-cli -p 6379 COPY jobs jobs:backup REPLACE
# Output: (integer) 1
redis-cli -p 6379 TIME
# Output: 1) "<unix-seconds>"  2) "<microseconds>"

redis-cli -p 6379 SAVE
redis-cli -p 6379 INFO
```

---

## 🧪 Unit & Integration Tests

The project includes 39 test files (75 suites) with **288 automated tests** covering every subsystem:

```bash
npm test
```

### Test Suite Coverage Breakdown:
1. `tests/resp.test.ts`: Parser, serializer, TCP chunking, pipelining, telnet inline commands, binary strings.
2. `tests/storage.test.ts`: CRUD operations, NX/XX, passive eviction, and active TTL sweeper.
3. `tests/skiplist.test.ts`: Insertion, lexicographical tie-breaking, deletion, and range slicing.
4. `tests/polymorphic.test.ts`: Hashes, Lists, Sets, and Sorted Sets with `-WRONGTYPE` validation.
5. `tests/aof.test.ts`: Sync/async writes, fsync, and atomic background rewrite (`BGREWRITEAOF`).
6. `tests/transactions.test.ts`: `MULTI`, `EXEC`, `DISCARD`, `WATCH`, dirty-flag CAS aborts, and concurrency.
7. `tests/pubsub.test.ts`: Direct channels, glob patterns, multi-subscriber broadcast, and socket cleanup.
8. `tests/replication.test.ts`: Handshake, circular ring buffer, partial vs. full resynchronization, and propagation.
9. `tests/eviction.test.ts`: 16-candidate pool, Morris LFU, time decay, LRU, and volatile-TTL.
10. `tests/blocking.test.ts`: `BLPOP`/`BRPOP`, reactive FIFO delivery to suspended clients, and timeout expiration.
11. `tests/rdb.test.ts`: Binary encoding, CRC64, atomic disk persistence, `SAVE`, and `BGSAVE`.
12. `tests/streams.test.ts`: `XADD`, `XRANGE`, `XREVRANGE`, `XLEN`, and `XREAD` with timeout and reactive blocking.
13. `tests/scan.test.ts`: `SCAN`, `HSCAN`, `SSCAN`, `ZSCAN` with cursor pagination, `MATCH`, and `COUNT`.
14. `tests/slowlog.test.ts`: Circular buffer, microsecond threshold filtering, and `SLOWLOG` commands.
15. `tests/integration.test.ts`: Full end-to-end lifecycle over real TCP sockets.
16. `tests/bitmap.test.ts`: Big-Endian bit addressing, 8-bit popcount, bitpos, and boolean operations (`AND`, `OR`, `XOR`, `NOT`).
17. `tests/hll.test.ts`: HLL probabilistic estimation, linear counting, $< 2\%$ error convergence, union, and register merging.
18. `tests/bloom.test.ts`: Probabilistic Bloom Filters, batch MADD insertions, and false-positive verification.
19. `tests/cms.test.ts`: Count-Min Sketch, frequency convergence, weighted merges, and telemetry.
20. `tests/geo.test.ts`: Geospatial indexing, 52-bit geohashes, and Haversine geodesic radius search.
21. `tests/cuckoo.test.ts`: Partial-key Cuckoo Filter, dynamic deletion, and live RESP commands.
22. `tests/topk.test.ts`: HeavyKeeper Top-K (exponential decay, Min-Heap, `StorageEngine` lifecycle, AOF persistence/compaction, OCC transactions, and live `TOPK.*` commands).
23. `tests/rdb_extended.test.ts`: Deterministic binary codecs, RDB v11 snapshots for `TYPE_STREAM` and `TYPE_MODULE_2` (`BloomFilter`, `CountMinSketch`, `CuckooFilter`, `TopK`), corruption/orphan-opcode detection, `DUMP`/`RESTORE` commands (`REPLACE`, `ABSTTL`, `-BUSYKEY`, OOM rollback, `WATCH` OCC), probabilistic AOF compaction, and live TCP replication.
24. `tests/tdigest.test.ts`: T-Digest Streaming Quantile Estimator ($k_1$ scale, bounded-memory p99/p99.9 tail accuracy, `CDF`/`RANK`/`BYRANK`/`TRIMMED_MEAN`/`MERGE`, binary serialization, `StorageEngine` lifecycle, RDB/DUMP/RESTORE/AOF persistence, and full `TDIGEST.*` suite over live TCP).
25. `tests/timeseries.test.ts`: RedisTimeSeries (`TSDB-TYPE`): retention window, 6 duplicate policies, 8 bucket aggregations and `ALIGN` modes, label filters and secondary index, Delta-of-Delta varint binary serialization, `StorageEngine` lifecycle, RDB/DUMP/RESTORE/AOF persistence, and full `TS.*` suite over live TCP.
26. `tests/json.test.ts`: RedisJSON (`ReJSON-RL`): normalized JSONPath resolution (`$`, dot/bracket notation, negative indices, slices, unions, recursive descent `$..`), operations on numbers/booleans/strings/arrays/objects, `RJSN` binary codec, `StorageEngine` lifecycle with `OOMError` rollback, RDB/DUMP/RESTORE/AOF persistence, and full `JSON.*` suite over live TCP with OCC transactions.
27. `tests/keyspace.test.ts`: Keyspace Event Notifications (`notify-keyspace-events`): flag parser/normalizer (`K`, `E`, `g`, `$`, `l`, `s`, `h`, `z`, `x`, `e`, `m`, `A`), category filtering in `KeyspaceNotifier`, `StorageEngine` emission (strings, collections, Streams, JSON, passive/active TTL `expired`, `evicted`), AOF replay exclusion, and end-to-end TCP tests with `CONFIG GET`/`CONFIG SET` and `PSUBSCRIBE`.
28. `tests/vectorset.test.ts`: Vector Similarity Sets (`vectorset` / `vecset-rl`): Cosine/L2/Dot metrics, `NOQUANT`/`Q8`/`BIN` quantization, `REDUCE` projection, dimensionality invariants, JSON attributes and compiled `FILTER` predicates, `VSET` binary codec, `StorageEngine` lifecycle with `OOMError` rollback and keyspace events, RDB/`DUMP`/`RESTORE`/AOF persistence, and full `V*` suite over live TCP.
29. `tests/bitfield.test.ts`: `BITFIELD` and `BITFIELD_RO` bit-level integer fields (`i1`–`i64`, `u1`–`u63`, `#index` offsets, `WRAP`/`SAT`/`FAIL` overflow modes), TTL preservation, `OOMError` rollback, AOF/RDB/`DUMP`/`RESTORE` persistence, OCC `WATCH`, and live TCP integration.
30. `tests/acl.test.ts`: ACL Role-Based Security (`AclManager` rule parsing, timing-safe SHA-256 hashing, command categories, `+/-` precedence, `~`/`%R~`/`%W~`/`&` globs, `-NOPERM` diagnostics, `AUTH`, `ACL *`, `CLIENT *` tracking, `SLOWLOG` redaction, and `default` user toggle/restore compatibility).
31. `tests/key_management.test.ts`: Key management (`RENAME`, `RENAMENX`, `COPY`, `UNLINK`, `TOUCH`, `RANDOMKEY`) and `TIME` across `StorageEngine`, OOM rollback, TimeSeries label re-indexing, AOF replay/compaction, keyspace notifications, `WATCH` OCC, ACL permissions, and live TCP.
32. `tests/list_ext.test.ts`: List extensions (`LPOS` with `RANK`/`COUNT`/`MAXLEN`, `LINSERT`, `LPUSHX`, `RPUSHX`, `LREM`) covering binary safety, OOM rollback, `WrongTypeError`, keyspace notifications, AOF replay/compaction, `WATCH` OCC, ACL enforcement, and live TCP.
33. `tests/strings_hash_ext.test.ts`: String & Hash extensions (`SETNX`, `SETEX`, `PSETEX`, `GETRANGE`, `SETRANGE`, `INCRBYFLOAT`, `HINCRBYFLOAT`) covering binary Buffer slicing/zero-padding, finite float validation & precision, TTL preservation, keyspace notifications, AOF replay/compaction, `WATCH` OCC, ACL enforcement, and live TCP.
34. `tests/set_zset_ext.test.ts`: Set & Sorted Set extensions (`SINTERCARD`, `ZMSCORE`, `ZINTERCARD`, `ZRANDMEMBER` with `LIMIT` and `WITHSCORES`) covering `StorageEngine` unit behavior, `WrongTypeError`, ACL enforcement, and live TCP integration.
35. `tests/zset_ext.test.ts`: Sorted Set lex/range-delete/algebra extensions (`ZLEXCOUNT`, `ZRANGEBYLEX`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZUNIONSTORE`, `ZINTERSTORE` with `WEIGHTS`/`AGGREGATE`), AOF replay, ACL permissions, and live TCP integration.
36. `tests/stream_ext.test.ts`: Stream extensions (`XDEL`, `XTRIM` with `MAXLEN`/`MINID`, and `XINFO STREAM`), AOF replay, ACL enforcement, and live TCP integration.
37. `tests/pubsub_ext.test.ts`: Pub/Sub introspection (`PUBSUB CHANNELS`, `PUBSUB NUMSUB`, `PUBSUB NUMPAT`, `PUBSUB SHARDCHANNELS`, `PUBSUB SHARDNUMSUB`, `PUBSUB HELP`) and Redis 7 Sharded Pub/Sub (`SSUBSCRIBE`, `SUNSUBSCRIBE`, `SPUBLISH`, isolation from classic Pub/Sub, subscribed-mode `PING`/`RESET`, socket disconnect cleanup, and ACL `&<pattern>` enforcement).

**Test execution result**: `288 pass, 0 fail (100% passing)`.

---

## 📊 Performance Benchmarks

Run the built-in native benchmark harness:

```bash
npm run bench
```

### Benchmark Results (Reference Environment: Node.js 22 on Windows Loopback):

| Operation | Volume Tested | Total Time | Throughput | Average Latency |
| :--- | :--- | :--- | :--- | :--- |
| **PING** | 10,000 commands | 544 ms | **18,383 ops/sec** | ~54 µs / op |
| **GET** | 10,000 commands | 676 ms | **14,784 ops/sec** | ~67 µs / op |
| **SET** | 10,000 commands | 1,023 ms | **9,767 ops/sec** | ~102 µs / op |
| **HSET** | 10,000 commands | 666 ms | **15,011 ops/sec** | ~66 µs / op |
| **PIPELINE (Batch 100)** | 50,000 commands | 1,422 ms | **35,152 ops/sec** | ~28 µs / op |

---

## 📁 Code Structure

```
resp-kv-store/
├── benchmarks/
│   └── bench.ts                 # TCP performance benchmark harness
├── src/
│   ├── index.ts                 # Main entrypoint and CLI server
│   ├── server.ts                # TCP server, command dispatcher, and lifecycle
│   ├── blocking/                # Blocking list operations (BLPOP, BRPOP)
│   │   ├── manager.ts
│   │   └── types.ts
│   ├── eviction/                # Memory governor, LRU/LFU policies, and candidate pool
│   │   ├── governor.ts
│   │   ├── lfu.ts
│   │   ├── pool.ts
│   │   └── types.ts
│   ├── pubsub/                  # Pub/Sub messaging engine, glob patterns & keyspace notifications
│   │   ├── hub.ts
│   │   ├── keyspace.ts          # notify-keyspace-events flag parser and KeyspaceNotifier
│   │   └── types.ts
│   ├── replication/             # Master-Replica replication, circular backlog, and PSYNC2
│   │   ├── backlog.ts
│   │   ├── manager.ts
│   │   └── types.ts
│   ├── resp/                    # Streaming RESP2 protocol parser and serializer
│   │   ├── parser.ts
│   │   ├── serializer.ts
│   │   └── types.ts
│   ├── security/                # ACL role-based access control and ClientSession registry
│   │   └── acl.ts
│   ├── storage/                 # In-memory engine, SkipList, AOF and RDB persistence
│   │   ├── aof.ts
│   │   ├── bitmap.ts            # Bitwise operations, popcount, bitfields, and boolean ops
│   │   ├── bloom.ts             # Probabilistic Bloom Filter (Kirsch-Mitzenmacher)
│   │   ├── cms.ts               # Sublinear probabilistic Count-Min Sketch
│   │   ├── cuckoo.ts            # Probabilistic Cuckoo Filter with dynamic deletion & kickouts
│   │   ├── engine.ts            # Polymorphic storage engine and TTL
│   │   ├── geo.ts               # Geospatial indexing with 52-bit Geohash encoding
│   │   ├── hll.ts               # 16,384-register HyperLogLog with harmonic mean
│   │   ├── json.ts              # RedisJSON (ReJSON-RL) with JSONPath, atomic mutations & binary codec
│   │   ├── rdb.ts               # RDB v11 encoder/decoder (core, TYPE_STREAM, TYPE_MODULE_2) & DUMP/RESTORE
│   │   ├── rdb_types.ts         # Constants, RDB v11 opcodes, and probabilistic module tags
│   │   ├── skiplist.ts
│   │   ├── stream.ts
│   │   ├── tdigest.ts           # T-Digest Streaming Quantile Estimator (k1 arcsin scale)
│   │   ├── timeseries.ts        # RedisTimeSeries (retention, aggregations, labels & Delta-of-Delta)
│   │   ├── topk.ts              # HeavyKeeper Top-K with exponential decay and bounded Min-Heap
│   │   ├── types.ts
│   │   └── vectorset.ts         # Vector Similarity Sets (metrics, quantization, FILTER & VSET codec)
│   ├── telemetry/               # Latency telemetry and Slowlog monitoring
│   │   └── slowlog.ts
│   └── transactions/            # MULTI/EXEC transaction engine and optimistic WATCH locking
│       ├── manager.ts
│       └── types.ts
├── tests/                       # 39 unit and integration test files (288 tests)
├── package.json
└── tsconfig.json
```

---

## 📄 License

MIT
