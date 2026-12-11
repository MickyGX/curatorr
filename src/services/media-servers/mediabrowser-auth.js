// Request headers for Jellyfin and Emby (both use the MediaBrowser API).
//
// Jellyfin 10.11+ can turn off "legacy authorization" (EnableLegacyAuthorization=false in
// system.xml), and later versions turn it off by default. It then ignores X-Emby-Token,
// X-Emby-Authorization and the api_key query parameter, and reads only
//   Authorization: MediaBrowser Client="…", Device="…", DeviceId="…", Version="…", Token="…"
// Older Jellyfin also reads that header. Emby reads X-Emby-Token, so both are sent with the
// same token: each server uses the one it understands. See GitHub #207 and
// https://gist.github.com/nielsvanvelzen/ea047d9028f676185832e51ffaf12a6f

import fs from 'node:fs';

const CLIENT_NAME = 'Curatorr';
const DEVICE_NAME = 'Curatorr Server';
const DEVICE_ID = 'curatorr-server';

function loadClientVersion() {
  if (process.env.APP_VERSION) return String(process.env.APP_VERSION);
  try {
    const pkg = JSON.parse(fs.readFileSync(new URL('../../../package.json', import.meta.url), 'utf8'));
    return String(pkg?.version || '1.0.0');
  } catch {
    return '1.0.0';
  }
}

const CLIENT_VERSION = loadClientVersion();

// Values are quoted, so a double quote or line break in them would break the header.
function quoteValue(value) {
  return `"${String(value ?? '').replace(/["\r\n]/g, '')}"`;
}

export function buildMediaBrowserAuthorization(token = '') {
  const parts = [
    `Client=${quoteValue(CLIENT_NAME)}`,
    `Device=${quoteValue(DEVICE_NAME)}`,
    `DeviceId=${quoteValue(DEVICE_ID)}`,
    `Version=${quoteValue(CLIENT_VERSION)}`,
  ];
  const value = String(token || '').trim();
  if (value) parts.push(`Token=${quoteValue(value)}`);
  return `MediaBrowser ${parts.join(', ')}`;
}

// Headers for an authenticated request with an API key or session token.
export function mediaBrowserAuthHeaders(token, extraHeaders = {}) {
  const value = String(token || '').trim();
  return {
    Authorization: buildMediaBrowserAuthorization(value),
    'X-Emby-Token': value,
    ...extraHeaders,
  };
}

// Headers for a request made before signing in (Users/AuthenticateByName), which still has to
// identify the client.
export function mediaBrowserClientHeaders(extraHeaders = {}) {
  const authorization = buildMediaBrowserAuthorization();
  return {
    Authorization: authorization,
    'X-Emby-Authorization': authorization,
    ...extraHeaders,
  };
}
