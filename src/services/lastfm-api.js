// Shared Last.fm API client.
//
// Last.fm reports failures either as an HTTP error or as an HTTP 200 whose body
// is { error, message }. Both become a LastfmError here, so callers never mistake
// an error body for an empty result.
//
// From 1 December 2026 Last.fm API keys need a Last.fm Pro subscription, and keys
// on free accounts stop working. When Last.fm rejects the key we remember that
// for a while and fail further calls straight away, so scheduled jobs and page
// loads don't keep hitting Last.fm with a key it has refused.

export const LASTFM_API_BASE = 'https://ws.audioscrobbler.com/2.0/';

export const LASTFM_KEY_REJECTED_MESSAGE =
  'Last.fm did not accept the API key. Since 1 December 2026 Last.fm API keys need a Last.fm Pro subscription. Check the key in Settings -> Discovery.';

// 10 = invalid API key, 26 = suspended API key.
const KEY_ERROR_CODES = new Set([10, 26]);
// Errors that are about the request or the user, never the key.
// 6 = not found, 7 = invalid resource, 17 = user's history is private, 29 = rate limited.
const NON_KEY_ERROR_CODES = new Set([6, 7, 17, 29]);

const KEY_REJECTION_TTL_MS = 30 * 60 * 1000;
const rejectedKeys = new Map(); // apiKey -> rejectedAt

export class LastfmError extends Error {
  constructor(message, { code = 0, status = 0, keyRejected = false } = {}) {
    super(message);
    this.name = 'LastfmError';
    this.code = code;
    this.status = status;
    this.keyRejected = keyRejected;
  }
}

function looksLikeKeyRejection(code, message) {
  if (KEY_ERROR_CODES.has(code)) return true;
  if (NON_KEY_ERROR_CODES.has(code)) return false;
  // Last.fm hasn't said which code the Pro change will use, so also match on wording.
  return /api key|subscri|\bpro\b/i.test(String(message || ''));
}

export function isLastfmKeyRejected(err) {
  return Boolean(err && err.keyRejected);
}

export function isLastfmNotFound(err) {
  return Boolean(err && err.name === 'LastfmError' && err.code === 6);
}

// The rejection message if this key was refused recently, otherwise ''.
export function getLastfmKeyRejection(apiKey) {
  const key = String(apiKey || '').trim();
  const rejectedAt = rejectedKeys.get(key);
  if (!rejectedAt) return '';
  if (Date.now() - rejectedAt > KEY_REJECTION_TTL_MS) {
    rejectedKeys.delete(key);
    return '';
  }
  return LASTFM_KEY_REJECTED_MESSAGE;
}

export function clearLastfmKeyRejection(apiKey) {
  if (apiKey === undefined) rejectedKeys.clear();
  else rejectedKeys.delete(String(apiKey || '').trim());
}

// Call a Last.fm API method and return the parsed JSON body.
// Throws LastfmError on any Last.fm error; err.keyRejected is set when the key was refused.
export async function lastfmRequest(apiKey, params = {}, { timeoutMs = 15000 } = {}) {
  const key = String(apiKey || '').trim();
  if (getLastfmKeyRejection(key)) {
    throw new LastfmError(LASTFM_KEY_REJECTED_MESSAGE, { keyRejected: true });
  }

  const url = new URL(LASTFM_API_BASE);
  for (const [name, value] of Object.entries(params)) {
    if (value === undefined || value === null || value === '') continue;
    url.searchParams.set(name, String(value));
  }
  url.searchParams.set('api_key', key);
  url.searchParams.set('format', 'json');

  const response = await fetch(url.toString(), {
    headers: { Accept: 'application/json', 'User-Agent': 'Curatorr/1.0' },
    signal: AbortSignal.timeout(timeoutMs),
  });

  let body = null;
  try {
    body = await response.json();
  } catch (_) {
    body = null;
  }

  const code = Number(body?.error || 0);
  if (code || !response.ok) {
    const detail = String(body?.message || '').trim();
    const keyRejected = code ? looksLikeKeyRejection(code, detail) : false;
    if (keyRejected) {
      rejectedKeys.set(key, Date.now());
      throw new LastfmError(LASTFM_KEY_REJECTED_MESSAGE, { code, status: response.status, keyRejected: true });
    }
    const message = code
      ? `Last.fm error ${code}${detail ? `: ${detail}` : ''}`
      : `Last.fm API returned HTTP ${response.status}`;
    throw new LastfmError(message, { code, status: response.status });
  }

  rejectedKeys.delete(key);
  return body;
}
