/**
 * PubSub Types and Interfaces for RESP Key-Value Store
 * Zero-dependency TypeScript implementation
 */

/**
 * PubSub subscriber interface representing any recipient that can receive RESP push messages.
 * Compatible with Node.js `net.Socket` and custom event sinks/mocks.
 */
export interface Subscriber {
  id?: string;
  write?(data: Buffer | Uint8Array | string): boolean | void;
  send?(data: Buffer): void;
  [key: string]: any;
}

/**
 * Tracks active subscription metrics and state for a subscriber.
 */
export interface SubscriberState {
  channels: Set<string>;
  patterns: Set<string>;
  shardChannels: Set<string>;
  readonly channelCount: number;
  readonly patternCount: number;
  readonly shardChannelCount: number;
  readonly totalSubscriptions: number;
  readonly isPubSubMode: boolean;
}

/**
 * Subscription acknowledgment message action types.
 */
export type SubscriptionAckType =
  | 'subscribe'
  | 'unsubscribe'
  | 'psubscribe'
  | 'punsubscribe'
  | 'ssubscribe'
  | 'sunsubscribe';

/**
 * Structured representation of a subscription acknowledgment frame.
 */
export interface SubscriptionAckMessage {
  type: SubscriptionAckType;
  channelOrPattern: string | null;
  activeCount: number;
}

/**
 * PubSub push notification types.
 */
export type PubSubPushType = 'message' | 'pmessage' | 'smessage';

/**
 * Direct channel push message payload.
 */
export interface ChannelPushMessage {
  type: 'message';
  channel: string;
  message: Buffer | string;
}

/**
 * Pattern-matched push message payload.
 */
export interface PatternPushMessage {
  type: 'pmessage';
  pattern: string;
  channel: string;
  message: Buffer | string;
}

/**
 * Sharded channel push message payload (Redis 7.0+ Sharded Pub/Sub).
 */
export interface ShardChannelPushMessage {
  type: 'smessage';
  channel: string;
  message: Buffer | string;
}

/**
 * Union of all pubsub push message types.
 */
export type PubSubPushMessage = ChannelPushMessage | PatternPushMessage | ShardChannelPushMessage;

/**
 * Internal entry tracking compiled regex pattern and active subscribers.
 */
export interface PatternEntry {
  regex: RegExp;
  subscribers: Set<Subscriber>;
}

/**
 * Logical category of a Redis Keyspace Event Notification.
 */
export type KeyspaceEventCategory =
  | 'generic'
  | 'string'
  | 'list'
  | 'set'
  | 'hash'
  | 'zset'
  | 'expired'
  | 'evicted'
  | 'missed'
  | 'module';

/**
 * Decoded boolean configuration flags for `notify-keyspace-events`.
 */
export interface KeyspaceFlags {
  keyspace: boolean;
  keyevent: boolean;
  generic: boolean;
  string: boolean;
  list: boolean;
  set: boolean;
  hash: boolean;
  zset: boolean;
  expired: boolean;
  evicted: boolean;
  missed: boolean;
}
