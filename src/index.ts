import { PubSubHub } from './pubsub/hub.ts';
import { KeyspaceNotifier } from './pubsub/keyspace.ts';
import { StorageEngine } from './storage/engine.ts';
import { TCPServer } from './server.ts';

const port = process.env.PORT ? parseInt(process.env.PORT, 10) : 6379;
const host = process.env.HOST ?? '127.0.0.1';
const notifyKeyspaceEvents = process.env.NOTIFY_KEYSPACE_EVENTS ?? '';

const pubsub = new PubSubHub();
const keyspaceNotifier = new KeyspaceNotifier(pubsub, notifyKeyspaceEvents);
const engine = new StorageEngine({ keyspaceNotifier });
const server = new TCPServer({ port, host, engine, pubsub, keyspaceNotifier });

async function main() {
  await server.start();
  console.log(`[RESP KV-Store] Server ready. Test using:`);
  console.log(`  redis-cli -p ${port} PING`);
  console.log(`  or via telnet/netcat: telnet ${host} ${port}`);
  console.log(`  Vector Similarity Sets enabled (VADD, VSIM, VCARD, VREM, VDIM, VEMB, VGETATTR, VSETATTR, VINFO)`);

  const shutdown = async (signal: string) => {
    console.log(`\nReceived ${signal}. Shutting down gracefully...`);
    await server.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

main().catch((err) => {
  console.error('Fatal server startup failure:', err);
  process.exit(1);
});
