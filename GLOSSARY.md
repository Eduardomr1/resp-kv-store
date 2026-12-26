# resp-kv-store

Zero-dependency in-memory key-value storage engine speaking the Redis Serialization Protocol (RESP) over TCP with persistence, replication, pub/sub, ACLs, and advanced data structures.

## Language

### Storage & Lifecycle

**Keyspace**:
The in-memory dictionary mapping string keys to typed **Entries** together with their optional **TTL** expiration timestamps and eviction metadata.
_Avoid_: Database map, store table, cache

**Entry**:
A single value stored under a key in the **Keyspace** — String, List, Set, Hash, Sorted Set, Stream, Bitmap, HyperLogLog, Geo, Bloom/Cuckoo/CMS/TopK/T-Digest sketch, TimeSeries, JSON document, or Vector Set.
_Avoid_: Record, item, object, node

**TTL**:
An absolute expiration deadline attached to an **Entry**, enforced both lazily on access and actively via periodic sampling.
_Avoid_: Timeout, lifetime, expiry window

**Eviction Policy**:
The deterministic memory-pressure rule (`noeviction`, `allkeys-lru`, `volatile-lru`, `allkeys-lfu`, `volatile-lfu`, `allkeys-random`, `volatile-ttl`) selecting victim **Entries** when usage exceeds `maxmemory`.
_Avoid_: Cache policy, cleanup mode

### Durability & Replication

**AOF**:
The append-only command log replaying mutating RESP commands on startup to reconstruct the **Keyspace**, compactable via background rewrite.
_Avoid_: WAL, journal, replay log

**RDB Snapshot**:
A compact binary point-in-time serialization of the entire **Keyspace** (also used per-key by `DUMP`/`RESTORE`) protected by a checksum.
_Avoid_: Dump file, backup image

**Replication Backlog**:
A bounded circular byte buffer of recent master write commands allowing reconnecting replicas to perform partial resynchronization (`PSYNC`) instead of a full **RDB Snapshot** transfer.
_Avoid_: Sync queue, delta ring

### Messaging, Transactions & Access Control

**Pub/Sub Channel**:
A fire-and-forget broadcast topic (classic, pattern-matched, or sharded) delivering messages immediately to active subscriber connections without persisting to the **Keyspace**.
_Avoid_: Queue, topic, event bus

**Keyspace Notification**:
An opt-in **Pub/Sub Channel** event emitted automatically when a mutation, **TTL** expiration, or **Eviction Policy** eviction occurs on a key.
_Avoid_: Change hook, DB trigger

**Transaction**:
An atomic queued batch of commands bracketed by `MULTI`/`EXEC` with optimistic concurrency guards via `WATCH` keys.
_Avoid_: Batch, pipeline

**ACL User**:
An authenticated identity holding enabled state, password hashes, allowed/denied command categories, key glob patterns, and **Pub/Sub Channel** permissions enforced before command dispatch.
_Avoid_: Role, account, principal
