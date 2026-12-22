import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import net from 'node:net';
import {
  AclManager,
  ClientRegistry,
  TCPServer,
  hashAclPassword,
  verifyAclPassword,
  extractCommandResources,
  validateClientName,
  formatClientListLine,
} from '../src/index.ts';
import { RESPParser } from '../src/resp/parser.ts';
import { RESPSerializer } from '../src/resp/serializer.ts';
import { SlowlogManager } from '../src/telemetry/slowlog.ts';
import type { RESPValue } from '../src/resp/types.ts';

describe('ACL Rule Parsing, Categories, Glob Matchers & Precedence Unit Suite', () => {
  it('initializes default user enabled with nopass ~* &* +@all and auto-auth active', () => {
    const acl = new AclManager();
    assert.equal(acl.isDefaultAutoAuth(), true);

    const def = acl.getUser('default');
    assert.ok(def);
    assert.equal(def.username, 'default');
    assert.equal(def.enabled, true);
    assert.equal(def.nopass, true);
    assert.deepEqual(def.keyRules, [{ pattern: '*', read: true, write: true }]);
    assert.deepEqual(def.channelPatterns, ['*']);
    assert.deepEqual(def.commandRules, ['+@all']);

    assert.deepEqual(acl.listUsers(), ['user default on nopass ~* &* +@all']);
    assert.deepEqual(acl.listUsernames(), ['default']);

    const info = acl.getUserInfo('default');
    assert.ok(info);
    assert.deepEqual(info.flags, ['on', 'nopass']);
    assert.deepEqual(info.passwords, []);
    assert.equal(info.commands, '+@all');
    assert.deepEqual(info.keys, ['~*']);
    assert.deepEqual(info.channels, ['&*']);
    assert.equal(acl.getUserInfo('missing'), null);
  });

  it('parses on/off, nopass/>pass/<pass/#hash/!hash/resetpass with timing-safe SHA-256 verification', () => {
    const acl = new AclManager();
    const expectedHash = hashAclPassword('s3cr3t!');
    assert.match(expectedHash, /^[0-9a-f]{64}$/);
    assert.equal(verifyAclPassword('s3cr3t!', new Set([expectedHash])), true);
    assert.equal(verifyAclPassword('wrong', new Set([expectedHash])), false);
    assert.equal(verifyAclPassword('s3cr3t!', new Set()), false);
    assert.equal(verifyAclPassword('s3cr3t!', new Set(['invalid-hash'])), false);

    // Newly created user starts off and cannot authenticate
    acl.setUser('alice');
    assert.equal(acl.authenticate('alice', 'anything'), false);

    // Enable with password
    acl.setUser('alice', 'on', '>s3cr3t!');
    assert.equal(acl.authenticate('alice', 's3cr3t!'), true);
    assert.equal(acl.authenticate('alice', 'wrong'), false);

    // Turn off -> authentication fails even with valid password
    acl.setUser('alice', 'off');
    assert.equal(acl.authenticate('alice', 's3cr3t!'), false);

    // Turn back on, test password removal via <pass and addition via #hash
    const secondHash = hashAclPassword('backup-pass');
    acl.setUser('alice', 'on', '<s3cr3t!', `#${secondHash}`);
    assert.equal(acl.authenticate('alice', 's3cr3t!'), false);
    assert.equal(acl.authenticate('alice', 'backup-pass'), true);

    // Remove via !hash, then test nopass and resetpass
    acl.setUser('alice', `!${secondHash}`);
    assert.equal(acl.authenticate('alice', 'backup-pass'), false);

    acl.setUser('alice', 'nopass');
    assert.equal(acl.authenticate('alice', 'literally-anything'), true);
    assert.deepEqual(acl.getUser('alice')?.passwords, []);

    acl.setUser('alice', 'resetpass', '>finalpass');
    assert.equal(acl.getUser('alice')?.nopass, false);
    assert.equal(acl.authenticate('alice', 'literally-anything'), false);
    assert.equal(acl.authenticate('alice', 'finalpass'), true);

    // reset restores locked-down defaults
    acl.setUser('alice', 'reset');
    const resetSnap = acl.getUser('alice')!;
    assert.equal(resetSnap.enabled, false);
    assert.equal(resetSnap.nopass, false);
    assert.deepEqual(resetSnap.passwords, []);
    assert.deepEqual(resetSnap.keyRules, []);
    assert.deepEqual(resetSnap.channelPatterns, []);
    assert.deepEqual(resetSnap.commandRules, ['-@all']);
  });

  it('sanitizes rules without exposing plaintext passwords and applies atomic validation on errors', () => {
    const acl = new AclManager();
    const secret = 'SuperSensitivePassword99';
    const expectedHash = hashAclPassword(secret);

    const sanitized = acl.sanitizeRules('worker', 'on', `>${secret}`, '~jobs:*', '&events.*', '-@all', '+@read', 'sanitize-payload');
    assert.equal(sanitized.includes(secret), false);
    assert.equal(sanitized.includes(`#${expectedHash}`), true);
    assert.equal(
      sanitized,
      `user worker on #${expectedHash} sanitize-payload ~jobs:* &events.* -@all +@read`
    );

    // Establish valid user state
    acl.setUser('bob', 'on', '>bobpass', 'skip-sanitize-payload', '~bob:*', '-@all', '+get');
    assert.equal(acl.getUser('bob')?.sanitizePayload, false);

    // Invalid modifier in the middle must NOT partially mutate bob
    assert.throws(
      () => acl.setUser('bob', 'off', '~extra:*', '+@nonexistent_category'),
      /unknown category/
    );
    const bobAfter = acl.getUser('bob')!;
    assert.equal(bobAfter.enabled, true);
    assert.deepEqual(bobAfter.keyRules, [{ pattern: 'bob:*', read: true, write: true }]);
    assert.equal(acl.listUsers().some((line) => line.includes('bobpass')), false);

    // Invalid usernames and malformed rules rejected
    assert.throws(() => acl.setUser('', 'on'), /Usernames cannot be empty/);
    assert.throws(() => acl.setUser('bad user', 'on'), /Usernames cannot/);
    assert.throws(() => acl.setUser('bob', '#not-hex'), /invalid SHA-256/);
    assert.throws(() => acl.setUser('bob', '~'), /empty key pattern/);
    assert.throws(() => acl.setUser('bob', '&'), /empty channel pattern/);

    // deleteUser protects default and current caller
    assert.throws(() => acl.deleteUser(['default']), /cannot be removed/);
    assert.throws(() => acl.deleteUser(['bob'], 'bob'), /currently|authenticated/i);
    assert.equal(acl.deleteUser(['bob', 'missing'], 'default'), 1);
    assert.equal(acl.hasUser('bob'), false);
  });

  it('exposes complete command category registry across all subsystems', () => {
    const acl = new AclManager();
    const cats = acl.getCategories();
    for (const required of [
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
      'bitmap',
      'keyspace',
      'connection',
      'transaction',
    ]) {
      assert.equal(cats.includes(required), true, `Expected category ${required}`);
    }

    assert.equal(acl.getCategoryCommands('unknown_cat'), null);
    assert.equal(acl.getCategoryCommands('READ')?.includes('get'), true);
    assert.equal(acl.getCategoryCommands('read')?.includes('bitfield_ro'), true);
    assert.equal(acl.getCategoryCommands('write')?.includes('set'), true);
    assert.equal(acl.getCategoryCommands('write')?.includes('bitfield'), true);
    assert.equal(acl.getCategoryCommands('admin')?.includes('acl|setuser'), true);
    assert.equal(acl.getCategoryCommands('admin')?.includes('client|list'), true);
    assert.equal(acl.getCategoryCommands('dangerous')?.includes('flushall'), true);
    assert.equal(acl.getCategoryCommands('pubsub')?.includes('publish'), true);
    assert.equal(acl.getCategoryCommands('stream')?.includes('xadd'), true);
    assert.equal(acl.getCategoryCommands('json')?.includes('json.set'), true);
    assert.equal(acl.getCategoryCommands('vectorset')?.includes('vsim'), true);
    assert.equal(acl.getCategoryCommands('scripting')?.includes('eval'), true);
    assert.equal(acl.getCategoryCommands('fast')?.includes('ping'), true);
  });

  it('enforces left-to-right +/- command rule precedence and subcommand overrides', () => {
    const acl = new AclManager();

    // -@all +@read -keys
    acl.setUser('reader', 'on', 'nopass', '-@all', '+@read', '-keys', '~*');
    assert.equal(acl.checkPermission('reader', 'GET', undefined, [{ key: 'k1', mode: 'read' }]).allowed, true);
    assert.equal(acl.checkPermission('reader', 'VSIM', undefined, [{ key: 'v1', mode: 'read' }]).allowed, true);
    const keysCheck = acl.checkPermission('reader', 'KEYS');
    assert.equal(keysCheck.allowed, false);
    if (!keysCheck.allowed) {
      assert.equal(keysCheck.reason, 'command');
      assert.match(keysCheck.error, /^NOPERM User reader has no permissions to run the 'keys' command$/);
    }

    // +@all -@write +set
    acl.setUser('setonly', 'on', 'nopass', '+@all', '-@write', '+set', '~*');
    assert.equal(acl.checkPermission('setonly', 'SET', undefined, [{ key: 'k1', mode: 'write' }]).allowed, true);
    assert.equal(acl.checkPermission('setonly', 'GET', undefined, [{ key: 'k1', mode: 'read' }]).allowed, true);
    assert.equal(acl.checkPermission('setonly', 'DEL', undefined, [{ key: 'k1', mode: 'write' }]).allowed, false);

    // +@all -@dangerous blocks flushall/acl|setuser/config|set while allowing acl|whoami
    acl.setUser('app', 'on', 'nopass', '+@all', '-@dangerous', '~*');
    assert.equal(acl.checkPermission('app', 'FLUSHALL').allowed, false);
    assert.equal(acl.checkPermission('app', 'ACL', 'SETUSER').allowed, false);
    assert.equal(acl.checkPermission('app', 'CONFIG', 'SET').allowed, false);
    assert.equal(acl.checkPermission('app', 'ACL', 'WHOAMI').allowed, true);

    // Subcommand override precedence
    acl.setUser('ops', 'on', 'nopass', '+@all', '-client|list', '-acl', '+acl|whoami');
    assert.equal(acl.checkPermission('ops', 'CLIENT', 'ID').allowed, true);
    assert.equal(acl.checkPermission('ops', 'CLIENT', 'SETNAME').allowed, true);
    const clientListCheck = acl.checkPermission('ops', 'CLIENT', 'LIST');
    assert.equal(clientListCheck.allowed, false);
    if (!clientListCheck.allowed) {
      assert.match(clientListCheck.error, /'client\|list'/);
    }
    assert.equal(acl.checkPermission('ops', 'ACL', 'WHOAMI').allowed, true);
    assert.equal(acl.checkPermission('ops', 'ACL', 'LIST').allowed, false);

    // allcommands / nocommands aliases
    acl.setUser('alias', 'on', 'nopass', 'allcommands', 'nocommands', '+ping');
    assert.equal(acl.checkPermission('alias', 'PING').allowed, true);
    assert.equal(acl.checkPermission('alias', 'GET', undefined, [{ key: 'x', mode: 'read' }]).allowed, false);
  });

  it('matches ~pat*, %R~, %W~, resetkeys and &ch* globs and returns exact -NOPERM diagnostics', () => {
    const acl = new AclManager();

    acl.setUser(
      'tenantA',
      'on',
      'nopass',
      '+@all',
      '~tenant:a:*',
      '%R~shared:read:*',
      '%W~inbox:write:*',
      '&tenant:a:ch:*',
      '&alerts.?'
    );

    // Read/write on ~tenant:a:*
    assert.equal(acl.checkPermission('tenantA', 'SET', undefined, [{ key: 'tenant:a:1', mode: 'write' }]).allowed, true);
    assert.equal(acl.checkPermission('tenantA', 'GET', undefined, [{ key: 'tenant:a:1', mode: 'read' }]).allowed, true);

    // Read-only %R~shared:read:*
    assert.equal(acl.checkPermission('tenantA', 'GET', undefined, [{ key: 'shared:read:cfg', mode: 'read' }]).allowed, true);
    const writeOnReadOnly = acl.checkPermission('tenantA', 'SET', undefined, [{ key: 'shared:read:cfg', mode: 'write' }]);
    assert.equal(writeOnReadOnly.allowed, false);
    if (!writeOnReadOnly.allowed) {
      assert.equal(writeOnReadOnly.reason, 'key');
      assert.match(writeOnReadOnly.error, /NOPERM .*shared:read:cfg.*\(write\).*'set'/);
    }

    // Write-only %W~inbox:write:*
    assert.equal(acl.checkPermission('tenantA', 'SET', undefined, [{ key: 'inbox:write:evt', mode: 'write' }]).allowed, true);
    const readOnWriteOnly = acl.checkPermission('tenantA', 'GET', undefined, [{ key: 'inbox:write:evt', mode: 'read' }]);
    assert.equal(readOnWriteOnly.allowed, false);
    if (!readOnWriteOnly.allowed) {
      assert.equal(readOnWriteOnly.reason, 'key');
      assert.match(readOnWriteOnly.error, /NOPERM .*inbox:write:evt.*\(read\).*'get'/);
    }

    // ReadWrite requires both read & write
    assert.equal(
      acl.checkPermission('tenantA', 'INCR', undefined, [{ key: 'inbox:write:evt', mode: 'readwrite' }]).allowed,
      false
    );
    acl.setUser('tenantA', '%R~inbox:write:*');
    assert.equal(
      acl.checkPermission('tenantA', 'INCR', undefined, [{ key: 'inbox:write:evt', mode: 'readwrite' }]).allowed,
      true
    );

    // resetkeys removes prior key access
    acl.setUser('tenantA', 'resetkeys', '~only:*');
    assert.equal(acl.checkPermission('tenantA', 'GET', undefined, [{ key: 'tenant:a:1', mode: 'read' }]).allowed, false);
    assert.equal(acl.checkPermission('tenantA', 'GET', undefined, [{ key: 'only:1', mode: 'read' }]).allowed, true);

    // Channel globs and PSUBSCRIBE safety
    assert.equal(acl.checkPermission('tenantA', 'PUBLISH', undefined, [], [{ channel: 'tenant:a:ch:news' }]).allowed, true);
    assert.equal(acl.checkPermission('tenantA', 'SUBSCRIBE', undefined, [], [{ channel: 'alerts.1' }]).allowed, true);
    assert.equal(acl.checkPermission('tenantA', 'PSUBSCRIBE', undefined, [], [{ channel: 'tenant:a:ch:sub.*', isPattern: true }]).allowed, true);

    const badChan = acl.checkPermission('tenantA', 'PSUBSCRIBE', undefined, [], [{ channel: 'alerts.*', isPattern: true }]);
    assert.equal(badChan.allowed, false);
    if (!badChan.allowed) {
      assert.equal(badChan.reason, 'channel');
      assert.match(badChan.error, /NOPERM .*channel 'alerts\.\*'/);
    }

    // resetchannels revokes all channels
    acl.setUser('tenantA', 'resetchannels');
    assert.equal(acl.checkPermission('tenantA', 'PUBLISH', undefined, [], [{ channel: 'tenant:a:ch:news' }]).allowed, false);

    // Disabled user check
    acl.setUser('tenantA', 'off');
    const disabledRes = acl.checkPermission('tenantA', 'PING');
    assert.equal(disabledRes.allowed, false);
    if (!disabledRes.allowed) {
      assert.equal(disabledRes.reason, 'disabled');
      assert.match(disabledRes.error, /disabled or does not exist/);
    }
  });

  it('extracts keys, modes, subcommands, and channels accurately across command families', () => {
    assert.deepEqual(extractCommandResources('SET', ['SET', 'k1', 'v1', 'EX', '10']), {
      subcommand: undefined,
      keys: [{ key: 'k1', mode: 'write' }],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('SET', ['SET', 'k1', 'v1', 'GET']), {
      subcommand: undefined,
      keys: [{ key: 'k1', mode: 'readwrite' }],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('BITFIELD', ['BITFIELD', 'bf:k', 'GET', 'u8', '0']), {
      subcommand: undefined,
      keys: [{ key: 'bf:k', mode: 'read' }],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('BITFIELD', ['BITFIELD', 'bf:k', 'SET', 'u8', '0', '5']), {
      subcommand: undefined,
      keys: [{ key: 'bf:k', mode: 'readwrite' }],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('MSET', ['MSET', 'a', '1', 'b', '2']), {
      subcommand: undefined,
      keys: [
        { key: 'a', mode: 'write' },
        { key: 'b', mode: 'write' },
      ],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('BITOP', ['BITOP', 'AND', 'dst', 's1', 's2']), {
      subcommand: undefined,
      keys: [
        { key: 'dst', mode: 'write' },
        { key: 's1', mode: 'read' },
        { key: 's2', mode: 'read' },
      ],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('XREAD', ['XREAD', 'COUNT', '5', 'STREAMS', 'st:1', 'st:2', '0-0', '$']), {
      subcommand: undefined,
      keys: [
        { key: 'st:1', mode: 'read' },
        { key: 'st:2', mode: 'read' },
      ],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('JSON.MGET', ['JSON.MGET', 'j:1', 'j:2', '$.name']), {
      subcommand: undefined,
      keys: [
        { key: 'j:1', mode: 'read' },
        { key: 'j:2', mode: 'read' },
      ],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('MEMORY', ['MEMORY', 'USAGE', 'k:mem']), {
      subcommand: 'USAGE',
      keys: [{ key: 'k:mem', mode: 'read' }],
      channels: [],
    });
    assert.deepEqual(extractCommandResources('PSUBSCRIBE', ['PSUBSCRIBE', 'news.*', 'logs.*']), {
      subcommand: undefined,
      keys: [],
      channels: [
        { channel: 'news.*', isPattern: true },
        { channel: 'logs.*', isPattern: true },
      ],
    });
  });

  it('tracks client sessions, validates client names, and formats CLIENT LIST entries', () => {
    const registry = new ClientRegistry<object>();
    const sock1 = {};
    const sock2 = {};

    const s1 = registry.register(sock1, '127.0.0.1:50001', 'default', true, 1000);
    const s2 = registry.register(sock2, '127.0.0.1:50002', 'alice', true, 1000);
    assert.equal(s1.id, 1);
    assert.equal(s2.id, 2);
    assert.equal(registry.count(), 2);

    assert.equal(validateClientName('worker-1'), 'worker-1');
    assert.equal(validateClientName(''), null);
    assert.throws(() => validateClientName('bad name'), /cannot contain spaces/);
    assert.throws(() => validateClientName('bad\nname'), /cannot contain spaces/);

    registry.setName(sock1, 'ingest-01');
    registry.touch(sock1, 'SET', 3500);
    const line = formatClientListLine(s1, { flags: 'N', sub: 0, psub: 0, multi: -1, nowMs: 6500 });
    assert.match(
      line,
      /^id=1 addr=127\.0\.0\.1:50001 name=ingest-01 age=5 idle=3 flags=N db=0 sub=0 psub=0 multi=-1 cmd=set user=default$/
    );

    registry.setName(sock1, '');
    assert.equal(s1.name, null);
    assert.equal(registry.unregister(sock2), true);
    assert.equal(registry.count(), 1);
  });
});

interface TestRespClient {
  socket: net.Socket;
  send: (args: (string | Buffer)[]) => Promise<RESPValue>;
  nextFrame: () => Promise<RESPValue>;
  close: () => void;
}

async function connectRespClient(port: number): Promise<TestRespClient> {
  const socket = net.createConnection({ port, host: '127.0.0.1' });
  await new Promise<void>((resolve, reject) => {
    socket.once('connect', resolve);
    socket.once('error', reject);
  });

  const parser = new RESPParser();
  const frames: RESPValue[] = [];
  const waiters: Array<(val: RESPValue) => void> = [];

  socket.on('data', (chunk) => {
    parser.feed(chunk);
    for (const frame of parser.parse()) {
      const waiter = waiters.shift();
      if (waiter) {
        waiter(frame);
      } else {
        frames.push(frame);
      }
    }
  });

  const nextFrame = (): Promise<RESPValue> => {
    if (frames.length > 0) {
      return Promise.resolve(frames.shift()!);
    }
    return new Promise<RESPValue>((resolve) => {
      waiters.push(resolve);
    });
  };

  const send = (args: (string | Buffer)[]): Promise<RESPValue> => {
    const p = nextFrame();
    socket.write(RESPSerializer.encodeArray(args));
    return p;
  };

  return {
    socket,
    send,
    nextFrame,
    close: () => socket.destroy(),
  };
}

function respToString(val: RESPValue): string {
  if (val.type === 'bulk_string') return val.value.toString('utf8');
  if (val.type === 'simple_string' || val.type === 'error') return val.value;
  if (val.type === 'integer') return val.value.toString();
  return '';
}

describe('Server TCP ACL, AUTH & CLIENT Tracking Integration Suite', () => {
  it('enforces AUTH, -WRONGPASS, ACL management, key/command -NOPERM, and session revocation over TCP', async () => {
    const port = 16510;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const admin = await connectRespClient(port);
    const worker = await connectRespClient(port);
    const ephemeral = await connectRespClient(port);

    try {
      // 1. Default auto-auth compatibility & ACL inspection
      assert.equal(respToString(await admin.send(['ACL', 'WHOAMI'])), 'default');
      const usersRes = await admin.send(['ACL', 'USERS']);
      assert.equal(usersRes.type, 'array');
      assert.deepEqual(usersRes.value.map(respToString), ['default']);

      const catRes = await admin.send(['ACL', 'CAT']);
      assert.equal(catRes.type, 'array');
      const catNames = catRes.value.map(respToString);
      assert.equal(catNames.includes('read'), true);
      assert.equal(catNames.includes('vectorset'), true);
      assert.equal(catNames.includes('scripting'), true);

      const readCatRes = await admin.send(['ACL', 'CAT', 'read']);
      assert.equal(readCatRes.type, 'array');
      assert.equal(readCatRes.value.map(respToString).includes('get'), true);

      // 2. Create restricted user alice + temporary user tempuser
      assert.equal(
        respToString(
          await admin.send([
            'ACL',
            'SETUSER',
            'alice',
            'on',
            '>pass123',
            '~app:*',
            '&chan:app:*',
            '-@all',
            '+@read',
            '+@write',
            '+@pubsub',
            '+ping',
            '-flushall',
            '+acl|whoami',
          ])
        ),
        'OK'
      );
      assert.equal(
        respToString(await admin.send(['ACL', 'SETUSER', 'tempuser', 'on', '>temppass', '+ping'])),
        'OK'
      );

      // Inspect ACL GETUSER & ACL LIST (no plaintext password leakage)
      const getUserRes = await admin.send(['ACL', 'GETUSER', 'alice']);
      assert.equal(getUserRes.type, 'array');
      const fields = getUserRes.value;
      assert.equal(respToString(fields[0]), 'flags');
      assert.equal(fields[1].type, 'array');
      assert.deepEqual(fields[1].value.map(respToString), ['on']);
      assert.equal(respToString(fields[2]), 'passwords');
      assert.equal(fields[3].type, 'array');
      assert.deepEqual(fields[3].value.map(respToString), [hashAclPassword('pass123')]);

      const listRes = await admin.send(['ACL', 'LIST']);
      assert.equal(listRes.type, 'array');
      const listLines = listRes.value.map(respToString);
      assert.equal(listLines.some((l) => l.includes('pass123')), false);
      assert.equal(listLines.some((l) => l.startsWith('user alice on #')), true);

      // 3. AUTH failure leaves session unchanged; valid AUTH switches session user
      const badAuth = await worker.send(['AUTH', 'alice', 'wrong']);
      assert.equal(badAuth.type, 'error');
      assert.match(badAuth.value, /^WRONGPASS/);
      assert.equal(respToString(await worker.send(['ACL', 'WHOAMI'])), 'default');

      const missingAuth = await worker.send(['AUTH', 'ghost', 'pw']);
      assert.equal(missingAuth.type, 'error');
      assert.match(missingAuth.value, /^WRONGPASS/);

      assert.equal(respToString(await worker.send(['AUTH', 'alice', 'pass123'])), 'OK');
      assert.equal(respToString(await worker.send(['ACL', 'WHOAMI'])), 'alice');

      // 4. Allowed operations vs -NOPERM command & key isolation
      assert.equal(respToString(await worker.send(['PING'])), 'PONG');
      assert.equal(respToString(await worker.send(['SET', 'app:item', 'v1'])), 'OK');
      assert.equal(respToString(await worker.send(['GET', 'app:item'])), 'v1');

      const deniedCmd = await worker.send(['FLUSHALL']);
      assert.equal(deniedCmd.type, 'error');
      assert.match(deniedCmd.value, /^NOPERM User alice has no permissions to run the 'flushall' command$/);

      const deniedAdmin = await worker.send(['ACL', 'SETUSER', 'bob', 'on']);
      assert.equal(deniedAdmin.type, 'error');
      assert.match(deniedAdmin.value, /^NOPERM .*'acl\|setuser'/);

      const deniedKeyWrite = await worker.send(['SET', 'other:item', 'v2']);
      assert.equal(deniedKeyWrite.type, 'error');
      assert.match(deniedKeyWrite.value, /^NOPERM .*key 'other:item'/);

      const deniedMultiKey = await worker.send(['MGET', 'app:item', 'other:item']);
      assert.equal(deniedMultiKey.type, 'error');
      assert.match(deniedMultiKey.value, /^NOPERM .*key 'other:item'/);

      // 5. DELUSER protection & active session revocation
      const delDefaultErr = await admin.send(['ACL', 'DELUSER', 'default']);
      assert.equal(delDefaultErr.type, 'error');
      assert.match(delDefaultErr.value, /cannot be removed/);

      assert.equal(respToString(await admin.send(['ACL', 'SETUSER', 'admin2', 'on', '>a2pass', '+@all', '~*', '&*'])), 'OK');
      assert.equal(respToString(await worker.send(['AUTH', 'admin2', 'a2pass'])), 'OK');
      const delSelfErr = await worker.send(['ACL', 'DELUSER', 'admin2']);
      assert.equal(delSelfErr.type, 'error');
      assert.match(delSelfErr.value, /authenticated with/);
      assert.equal((await admin.send(['ACL', 'DELUSER', 'admin2'])).value, 1);

      assert.equal(respToString(await ephemeral.send(['AUTH', 'tempuser', 'temppass'])), 'OK');
      assert.equal(respToString(await ephemeral.send(['PING'])), 'PONG');

      const delCount = await admin.send(['ACL', 'DELUSER', 'tempuser', 'nobody']);
      assert.equal(delCount.type, 'integer');
      assert.equal(delCount.value, 1);

      const revokedPing = await ephemeral.send(['PING']);
      assert.equal(revokedPing.type, 'error');
      assert.match(revokedPing.value, /^NOPERM User 'tempuser' is disabled or does not exist$/);
    } finally {
      admin.close();
      worker.close();
      ephemeral.close();
      await server.stop();
    }
  });

  it('enforces %R~/%W~ isolation, Pub/Sub channel isolation, MULTI/EXEC ACL, CLIENT tracking & SLOWLOG redaction', async () => {
    const port = 16511;
    const slowlog = new SlowlogManager({ logSlowerThanUs: 0, maxLen: 64 });
    const server = new TCPServer({ port, host: '127.0.0.1', slowlog });
    await server.start();

    const admin = await connectRespClient(port);
    const writer = await connectRespClient(port);
    const subClient = await connectRespClient(port);

    try {
      // Configure %W~ writer and &room:public:* Pub/Sub subscriber
      assert.equal(
        respToString(
          await admin.send(['ACL', 'SETUSER', 'writer', 'on', '>wsecret', '%W~inbox:*', '-@all', '+set', '+del', '+multi', '+exec'])
        ),
        'OK'
      );
      assert.equal(
        respToString(
          await admin.send([
            'ACL',
            'SETUSER',
            'subuser',
            'on',
            '>ssecret',
            '~*',
            '&room:public:*',
            '-@all',
            '+subscribe',
            '+psubscribe',
            '+unsubscribe',
            '+publish',
            '+ping',
          ])
        ),
        'OK'
      );

      // 1. %W~ write-only key check & MULTI queue-time ACL rejection
      assert.equal(respToString(await writer.send(['AUTH', 'writer', 'wsecret'])), 'OK');
      assert.equal(respToString(await writer.send(['SET', 'inbox:1', 'ok'])), 'OK');

      const setGetDenied = await writer.send(['SET', 'inbox:1', 'ok2', 'GET']);
      assert.equal(setGetDenied.type, 'error');
      assert.match(setGetDenied.value, /^NOPERM .*'inbox:1'.*\(readwrite\)/);

      assert.equal(respToString(await writer.send(['MULTI'])), 'OK');
      const queuedDenied = await writer.send(['GET', 'inbox:1']);
      assert.equal(queuedDenied.type, 'error');
      assert.match(queuedDenied.value, /^NOPERM/);
      const queuedDeniedKey = await writer.send(['SET', 'secret:1', 'nope']);
      assert.equal(queuedDeniedKey.type, 'error');
      assert.match(queuedDeniedKey.value, /^NOPERM .*'secret:1'/);
      assert.equal(respToString(await writer.send(['SET', 'inbox:2', 'txok'])), 'QUEUED');
      const execRes = await writer.send(['EXEC']);
      assert.equal(execRes.type, 'array');
      assert.equal(respToString(execRes.value[0]), 'OK');

      // 2. Pub/Sub channel isolation over live sockets
      assert.equal(respToString(await subClient.send(['AUTH', 'subuser', 'ssecret'])), 'OK');

      const deniedSub = await subClient.send(['SUBSCRIBE', 'room:private:1']);
      assert.equal(deniedSub.type, 'error');
      assert.match(deniedSub.value, /^NOPERM .*channel 'room:private:1'/);

      const deniedPsub = await subClient.send(['PSUBSCRIBE', '*']);
      assert.equal(deniedPsub.type, 'error');
      assert.match(deniedPsub.value, /^NOPERM .*channel '\*'/);

      const subAck = await subClient.send(['SUBSCRIBE', 'room:public:chat']);
      assert.equal(subAck.type, 'array');
      assert.equal(respToString(subAck.value[0]), 'subscribe');
      assert.equal(respToString(subAck.value[1]), 'room:public:chat');

      const pubCount = await admin.send(['PUBLISH', 'room:public:chat', 'hello-acl']);
      assert.equal(pubCount.type, 'integer');
      assert.equal(pubCount.value, 1);

      const pushMsg = await subClient.nextFrame();
      assert.equal(pushMsg.type, 'array');
      assert.equal(respToString(pushMsg.value[0]), 'message');
      assert.equal(respToString(pushMsg.value[1]), 'room:public:chat');
      assert.equal(respToString(pushMsg.value[2]), 'hello-acl');

      const unsubAck = await subClient.send(['UNSUBSCRIBE', 'room:public:chat']);
      assert.equal(unsubAck.type, 'array');
      assert.equal(respToString(unsubAck.value[0]), 'unsubscribe');

      // 3. CLIENT ID, SETNAME, GETNAME, LIST (including subcommand ACL enforcement)
      const writerDeniedClientId = await writer.send(['CLIENT', 'ID']);
      assert.equal(writerDeniedClientId.type, 'error');
      assert.match(writerDeniedClientId.value, /^NOPERM .*'client\|id'/);

      assert.equal(
        respToString(await admin.send(['ACL', 'SETUSER', 'writer', '+client|id', '+client|setname', '+client|getname'])),
        'OK'
      );
      const writerDeniedClientList = await writer.send(['CLIENT', 'LIST']);
      assert.equal(writerDeniedClientList.type, 'error');
      assert.match(writerDeniedClientList.value, /^NOPERM .*'client\|list'/);

      const idAdmin = await admin.send(['CLIENT', 'ID']);
      const idWriter = await writer.send(['CLIENT', 'ID']);
      assert.equal(idAdmin.type, 'integer');
      assert.equal(idWriter.type, 'integer');
      assert.ok((idWriter.value as number) > (idAdmin.value as number));

      assert.equal((await writer.send(['CLIENT', 'GETNAME'])).type, 'null');
      const badName = await admin.send(['CLIENT', 'SETNAME', 'invalid name']);
      assert.equal(badName.type, 'error');

      assert.equal(respToString(await admin.send(['CLIENT', 'SETNAME', 'control-plane'])), 'OK');
      assert.equal(respToString(await admin.send(['CLIENT', 'GETNAME'])), 'control-plane');
      assert.equal(respToString(await writer.send(['CLIENT', 'SETNAME', 'ingest-worker'])), 'OK');

      const listStr = respToString(await admin.send(['CLIENT', 'LIST']));
      const lines = listStr.trim().split('\n');
      assert.equal(lines.length, 3);
      assert.equal(lines.some((l) => l.includes('name=control-plane') && l.includes('user=default') && l.includes('cmd=client')), true);
      assert.equal(lines.some((l) => l.includes('name=ingest-worker') && l.includes('user=writer') && l.includes('age=')), true);
      assert.equal(lines.some((l) => l.includes('user=subuser')), true);

      const filteredList = respToString(await admin.send(['CLIENT', 'LIST', 'ID', idWriter.value.toString()]));
      assert.equal(filteredList.trim().split('\n').length, 1);
      assert.equal(filteredList.includes('name=ingest-worker'), true);

      assert.equal(respToString(await admin.send(['CLIENT', 'SETNAME', ''])), 'OK');
      assert.equal((await admin.send(['CLIENT', 'GETNAME'])).type, 'null');

      // 4. Verify SLOWLOG redacted secrets from AUTH & ACL SETUSER
      const slowEntries = slowlog.get();
      const serializedSlow = slowEntries.map((e) => e.args.map((a) => (Buffer.isBuffer(a) ? a.toString('utf8') : String(a))).join(' '));
      assert.equal(serializedSlow.some((s) => s.includes('wsecret') || s.includes('ssecret')), false);
      assert.equal(serializedSlow.some((s) => s.includes('(redacted)')), true);
    } finally {
      admin.close();
      writer.close();
      subClient.close();
      await server.stop();
    }
  });
});

describe('Default User Compatibility & Toggle/Restore Suite', () => {
  it('supports zero-auth default user across subsystems and cleanly toggles/restores default access', async () => {
    const port = 16512;
    const server = new TCPServer({ port, host: '127.0.0.1' });
    await server.start();

    const admin = await connectRespClient(port);

    try {
      // 1. Out-of-the-box unauthenticated compatibility across core & module commands
      assert.equal(respToString(await admin.send(['ACL', 'WHOAMI'])), 'default');
      assert.equal(respToString(await admin.send(['PING'])), 'PONG');
      assert.equal(respToString(await admin.send(['SET', 'compat:k', 'v1'])), 'OK');
      assert.equal(respToString(await admin.send(['GET', 'compat:k'])), 'v1');
      assert.equal((await admin.send(['BITFIELD', 'compat:bf', 'SET', 'u8', '0', '42'])).type, 'array');
      assert.equal((await admin.send(['BITFIELD_RO', 'compat:bf', 'GET', 'u8', '0'])).type, 'array');
      assert.equal(respToString(await admin.send(['JSON.SET', 'compat:json', '$', '{"ok":true}'])), 'OK');
      assert.equal((await admin.send(['VADD', 'compat:vec', 'VALUES', '2', '1', '0', 'e1'])).value, 1);
      assert.ok(server.getClients().length >= 1);
      assert.equal(server.getAcl().isDefaultAutoAuth(), true);

      // 2. Provision backup admin, then toggle default user OFF
      assert.equal(
        respToString(await admin.send(['ACL', 'SETUSER', 'superadmin', 'on', '>adminpass', '~*', '&*', '+@all'])),
        'OK'
      );
      assert.equal(respToString(await admin.send(['AUTH', 'superadmin', 'adminpass'])), 'OK');
      assert.equal(respToString(await admin.send(['ACL', 'SETUSER', 'default', 'off'])), 'OK');
      assert.equal(server.getAcl().isDefaultAutoAuth(), false);

      const lockedOut = await connectRespClient(port);
      try {
        const noauthPing = await lockedOut.send(['PING']);
        assert.equal(noauthPing.type, 'error');
        assert.match(noauthPing.value, /^NOAUTH Authentication required/);

        const noauthGet = await lockedOut.send(['GET', 'compat:k']);
        assert.equal(noauthGet.type, 'error');
        assert.match(noauthGet.value, /^NOAUTH Authentication required/);

        const badDefAuth = await lockedOut.send(['AUTH', 'default', '']);
        assert.equal(badDefAuth.type, 'error');
        assert.match(badDefAuth.value, /^WRONGPASS/);

        // Backup admin auth still works while default is off
        assert.equal(respToString(await lockedOut.send(['AUTH', 'superadmin', 'adminpass'])), 'OK');
        assert.equal(respToString(await lockedOut.send(['PING'])), 'PONG');
      } finally {
        lockedOut.close();
      }

      // 3. Restore default user ON with nopass ~* &* +@all -> new unauthenticated connections work
      assert.equal(
        respToString(await admin.send(['ACL', 'SETUSER', 'default', 'on', 'nopass', '~*', '&*', '+@all'])),
        'OK'
      );
      assert.equal(server.getAcl().isDefaultAutoAuth(), true);

      const restoredClient = await connectRespClient(port);
      try {
        assert.equal(respToString(await restoredClient.send(['PING'])), 'PONG');
        assert.equal(respToString(await restoredClient.send(['ACL', 'WHOAMI'])), 'default');
        assert.equal(respToString(await restoredClient.send(['GET', 'compat:k'])), 'v1');
      } finally {
        restoredClient.close();
      }

      // 4. Require password on default via resetpass >masterkey, verify single-arg AUTH, then restore nopass
      assert.equal(
        respToString(await admin.send(['ACL', 'SETUSER', 'default', 'resetpass', '>masterkey'])),
        'OK'
      );
      assert.equal(server.getAcl().isDefaultAutoAuth(), false);

      const passClient = await connectRespClient(port);
      try {
        const preAuth = await passClient.send(['PING']);
        assert.equal(preAuth.type, 'error');
        assert.match(preAuth.value, /^NOAUTH Authentication required/);

        const wrongSingle = await passClient.send(['AUTH', 'wrong']);
        assert.equal(wrongSingle.type, 'error');
        assert.match(wrongSingle.value, /^WRONGPASS/);

        assert.equal(respToString(await passClient.send(['AUTH', 'masterkey'])), 'OK');
        assert.equal(respToString(await passClient.send(['ACL', 'WHOAMI'])), 'default');
        assert.equal(respToString(await passClient.send(['PING'])), 'PONG');
      } finally {
        passClient.close();
      }

      assert.equal(respToString(await admin.send(['ACL', 'SETUSER', 'default', 'nopass'])), 'OK');
      assert.equal(server.getAcl().isDefaultAutoAuth(), true);

      const finalClient = await connectRespClient(port);
      try {
        assert.equal(respToString(await finalClient.send(['PING'])), 'PONG');
        assert.equal(respToString(await finalClient.send(['ACL', 'WHOAMI'])), 'default');
      } finally {
        finalClient.close();
      }
    } finally {
      admin.close();
      await server.stop();
    }
  });
});
