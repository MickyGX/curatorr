// Regression tests for GitHub #207: Jellyfin with legacy authorization turned off only reads the
// `Authorization: MediaBrowser …` header.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { readdirSync, readFileSync, statSync } from 'node:fs';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

import { authenticate, verifyConnection } from '../services/media-servers/jellyfin.js';
import {
  buildMediaBrowserAuthorization,
  mediaBrowserAuthHeaders,
  mediaBrowserClientHeaders,
} from '../services/media-servers/mediabrowser-auth.js';

async function withFetch(handler, run) {
  const original = globalThis.fetch;
  globalThis.fetch = handler;
  try { return await run(); } finally { globalThis.fetch = original; }
}

// Accepts a request the way Jellyfin does with EnableLegacyAuthorization=false.
function modernJellyfinToken(headers) {
  const value = new Headers(headers).get('authorization') || '';
  if (!/^MediaBrowser\s/.test(value)) return null;
  for (const field of ['Client', 'Device', 'DeviceId', 'Version']) {
    if (!new RegExp(`${field}="[^"]+"`).test(value)) return null;
  }
  return value.match(/Token="([^"]*)"/)?.[1] ?? '';
}

describe('MediaBrowser authorization headers (#207)', () => {
  it('builds the header Jellyfin reads with legacy authorization off', () => {
    const headers = mediaBrowserAuthHeaders('abc123', { Accept: 'application/json' });
    assert.equal(modernJellyfinToken(headers), 'abc123');
    assert.equal(headers['X-Emby-Token'], 'abc123', 'Emby still reads X-Emby-Token');
    assert.equal(headers.Accept, 'application/json');
  });

  it('identifies the client without a token before signing in', () => {
    const headers = mediaBrowserClientHeaders();
    assert.equal(modernJellyfinToken(headers), '');
    assert.equal(headers['X-Emby-Authorization'], headers.Authorization);
  });

  it('cannot be broken by quotes in a value', () => {
    assert.doesNotMatch(buildMediaBrowserAuthorization('a"b\r\nc'), /a"b|\r|\n/);
  });

  it('signs in and calls the API with the modern header', async () => {
    const seen = [];
    await withFetch(async (input, init = {}) => {
      const url = new URL(String(input));
      const token = modernJellyfinToken(init.headers);
      seen.push({ path: url.pathname, token });
      if (token === null) return new Response('', { status: 401 });
      if (url.pathname === '/Users/AuthenticateByName') {
        return Response.json({ AccessToken: 'session-token', User: { Id: 'user-1' } });
      }
      if (token !== 'api-key') return new Response('', { status: 401 });
      return Response.json({ ServerName: 'Jelly', Id: 'srv-1' });
    }, async () => {
      assert.deepEqual(await authenticate('http://jf.test', 'alice', 'pw'), { token: 'session-token', userId: 'user-1' });
      assert.equal((await verifyConnection('http://jf.test', 'api-key')).serverName, 'Jelly');
    });
    assert.deepEqual(seen.map((entry) => entry.path), ['/Users/AuthenticateByName', '/System/Info']);
  });

  it('leaves no hardcoded legacy-only Jellyfin headers in the source', () => {
    const root = fileURLToPath(new URL('..', import.meta.url));
    const allowed = new Set([
      join(root, 'services/media-servers/mediabrowser-auth.js'),
      join(root, 'services/media-servers/emby.js'), // Emby-only requests
    ]);
    const offenders = [];
    const walk = (dir) => {
      for (const name of readdirSync(dir)) {
        const file = join(dir, name);
        if (name === 'test' || name === 'node_modules') continue;
        if (statSync(file).isDirectory()) walk(file);
        else if (file.endsWith('.js') && !allowed.has(file) && /['"]X-Emby-(?:Token|Authorization)['"]/.test(readFileSync(file, 'utf8'))) {
          offenders.push(file.slice(root.length));
        }
      }
    };
    walk(root);
    assert.deepEqual(offenders, [], 'use mediaBrowserAuthHeaders() instead');
  });
});
