import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  AclManager,
  ClientRegistry,
  hashAclPassword,
  verifyAclPassword,
  extractCommandResources,
  validateClientName,
  formatClientListLine,
} from '../src/security/acl.ts';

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
