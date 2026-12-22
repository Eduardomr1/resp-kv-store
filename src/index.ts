import fs from 'node:fs';
import path from 'node:path';
import { pathToFileURL } from 'node:url';
import { PubSubHub } from './pubsub/hub.ts';
import { KeyspaceNotifier } from './pubsub/keyspace.ts';
import { StorageEngine } from './storage/engine.ts';
import {
  AclManager,
  ClientRegistry,
  ACL_CATEGORY_NAMES,
  COMMAND_CATEGORY_MAP,
  CATEGORY_COMMANDS_MAP,
  PARENT_SUBCOMMANDS_MAP,
  hashAclPassword,
  verifyAclPassword,
  validateAclUsername,
  formatAclKeyRule,
  matchAclGlob,
  validateClientName,
  formatClientListLine,
  extractCommandResources,
  type AclCategoryName,
  type AclKeyAccessMode,
  type AclKeyRule,
  type AclKeyAccess,
  type AclChannelAccess,
  type AclCheckResult,
  type AclUserGetResult,
  type AclUserSnapshot,
  type ClientSession,
  type ClientListMeta,
  type CommandResourceAccess,
} from './security/acl.ts';
import { TCPServer, type ServerOptions } from './server.ts';

export {
  TCPServer,
  StorageEngine,
  PubSubHub,
  KeyspaceNotifier,
  AclManager,
  ClientRegistry,
  ACL_CATEGORY_NAMES,
  COMMAND_CATEGORY_MAP,
  CATEGORY_COMMANDS_MAP,
  PARENT_SUBCOMMANDS_MAP,
  hashAclPassword,
  verifyAclPassword,
  validateAclUsername,
  formatAclKeyRule,
  matchAclGlob,
  validateClientName,
  formatClientListLine,
  extractCommandResources,
};

export type {
  ServerOptions,
  AclCategoryName,
  AclKeyAccessMode,
  AclKeyRule,
  AclKeyAccess,
  AclChannelAccess,
  AclCheckResult,
  AclUserGetResult,
  AclUserSnapshot,
  ClientSession,
  ClientListMeta,
  CommandResourceAccess,
};

async function main() {
  const port = process.env.PORT ? parseInt(process.env.PORT, 10) : 6379;
  const host = process.env.HOST ?? '127.0.0.1';
  const notifyKeyspaceEvents = process.env.NOTIFY_KEYSPACE_EVENTS ?? '';

  const pubsub = new PubSubHub();
  const keyspaceNotifier = new KeyspaceNotifier(pubsub, notifyKeyspaceEvents);
  const engine = new StorageEngine({ keyspaceNotifier });
  const acl = new AclManager();
  const server = new TCPServer({ port, host, engine, pubsub, keyspaceNotifier, acl });

  await server.start();
  console.log(`[RESP KV-Store] Server ready. Test using:`);
  console.log(`  redis-cli -p ${port} PING`);
  console.log(`  or via telnet/netcat: telnet ${host} ${port}`);
  console.log(`  Vector Similarity Sets enabled (VADD, VSIM, VCARD, VREM, VDIM, VEMB, VGETATTR, VSETATTR, VINFO)`);
  console.log(`  ACL Role-Based Security & Client Tracking enabled (AUTH, ACL *, CLIENT *)`);

  const shutdown = async (signal: string) => {
    console.log(`\nReceived ${signal}. Shutting down gracefully...`);
    await server.stop();
    process.exit(0);
  };

  process.on('SIGINT', () => shutdown('SIGINT'));
  process.on('SIGTERM', () => shutdown('SIGTERM'));
}

function isMainModule(): boolean {
  if (!process.argv[1]) return false;
  try {
    const resolved = fs.realpathSync(process.argv[1]);
    return import.meta.url === pathToFileURL(resolved).href;
  } catch {
    return import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
  }
}

if (isMainModule()) {
  main().catch((err) => {
    console.error('Fatal server startup failure:', err);
    process.exit(1);
  });
}
