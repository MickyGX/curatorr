// ListenBrainz-backed discovery data, used when the shared Last.fm key is missing,
// rejected (Last.fm API keys need a Pro subscription from 1 December 2026) or failing.
//
// - Trending artists / tracks: ListenBrainz sitewide stats for the past week.
//   These are worldwide; ListenBrainz has no per-country charts.
// - Similar artists: ListenBrainz Labs similar-artists dataset, keyed by artist MBID.
//   Artist names are resolved to MBIDs through MusicBrainz search, rate limited to
//   one request a second as MusicBrainz asks, and cached.
//
// None of these endpoints need a token.

const LB_API_BASE = 'https://api.listenbrainz.org/1';
const LB_LABS_SIMILAR_URL = 'https://labs.api.listenbrainz.org/similar-artists/json';
// The Labs dataset is selected by algorithm name. This is the one ListenBrainz uses on its own artist pages.
export const LB_SIMILAR_ALGORITHM = 'session_based_days_7500_session_300_contribution_5_threshold_10_limit_100_filter_True_skip_30';
const MB_ARTIST_SEARCH_URL = 'https://musicbrainz.org/ws/2/artist';
const USER_AGENT = 'Curatorr/1.0 (+https://github.com/MickyGX/curatorr)';

const TRENDING_TTL_MS = 6 * 60 * 60 * 1000;
const SIMILAR_TTL_MS = 24 * 60 * 60 * 1000;
const MBID_TTL_MS = 30 * 24 * 60 * 60 * 1000;
const MBID_MISS_TTL_MS = 24 * 60 * 60 * 1000;
let mbMinIntervalMs = 1100;
let mbRetryDelayMs = 2000;
const MB_RETRIES = 2;

const trendingCache = new Map();
const similarCache = new Map();
const mbidCache = new Map();

function getCached(cache, key) {
  const entry = cache.get(key);
  if (!entry) return undefined;
  if (entry.expiresAt <= Date.now()) {
    cache.delete(key);
    return undefined;
  }
  return entry.value;
}

function setCached(cache, key, value, ttlMs) {
  cache.set(key, { value, expiresAt: Date.now() + ttlMs });
}

export function clearListenbrainzDiscoveryCaches() {
  trendingCache.clear();
  similarCache.clear();
  mbidCache.clear();
  mbQueue = Promise.resolve();
  lastMbRequestAt = 0;
}

async function getJson(url, timeoutMs) {
  const response = await fetch(url, {
    headers: { Accept: 'application/json', 'User-Agent': USER_AGENT },
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!response.ok) {
    const service = new URL(url).hostname === 'musicbrainz.org' ? 'MusicBrainz' : 'ListenBrainz';
    throw Object.assign(new Error(`${service} request failed with HTTP ${response.status}`), { status: response.status });
  }
  return response.json();
}

function normalizeName(value) {
  return String(value || '')
    .normalize('NFKD')
    .replace(/[\u0300-\u036f]/g, '')
    .toLowerCase()
    .replace(/^the\s+/, '')
    .replace(/[^\p{L}\p{N}]+/gu, '');
}

// ─── Trending ────────────────────────────────────────────────────────────────

// type: 'artists' | 'tracks'. Returns [{ name, artistName?, listens }].
export async function fetchListenbrainzTrending(type, { count = 20 } = {}) {
  const kind = type === 'tracks' ? 'tracks' : 'artists';
  const cacheKey = `${kind}:${count}`;
  const cached = getCached(trendingCache, cacheKey);
  if (cached) return cached;

  const endpoint = kind === 'artists' ? 'artists' : 'recordings';
  const url = new URL(`${LB_API_BASE}/stats/sitewide/${endpoint}`);
  url.searchParams.set('range', 'week');
  url.searchParams.set('count', String(count));
  const data = await getJson(url.toString(), 20000);
  const payload = data?.payload || {};
  const items = kind === 'artists'
    ? (Array.isArray(payload.artists) ? payload.artists : []).map((a) => ({
      name: String(a?.artist_name || '').trim(),
      listens: Number(a?.listen_count || 0),
    }))
    : (Array.isArray(payload.recordings) ? payload.recordings : []).map((r) => ({
      name: String(r?.track_name || '').trim(),
      artistName: String(r?.artist_name || '').trim(),
      listens: Number(r?.listen_count || 0),
    }));
  const result = items.filter((item) => item.name);
  setCached(trendingCache, cacheKey, result, TRENDING_TTL_MS);
  return result;
}

// ─── Artist MBIDs (MusicBrainz) ──────────────────────────────────────────────

let mbQueue = Promise.resolve();
let lastMbRequestAt = 0;

// Tests only: MusicBrainz asks for at most one request a second.
export function setMusicBrainzMinInterval(ms, retryDelayMs = ms) {
  mbMinIntervalMs = Math.max(0, Number(ms) || 0);
  mbRetryDelayMs = Math.max(0, Number(retryDelayMs) || 0);
}

function runMusicBrainzRequest(task) {
  const run = mbQueue.then(async () => {
    const wait = lastMbRequestAt + mbMinIntervalMs - Date.now();
    if (wait > 0) await new Promise((resolve) => setTimeout(resolve, wait));
    lastMbRequestAt = Date.now();
    return task();
  });
  mbQueue = run.catch(() => {});
  return run;
}

// The MusicBrainz artist MBID for a name, or '' when there is no confident match.
export async function resolveArtistMbid(artistName) {
  const name = String(artistName || '').trim();
  const key = normalizeName(name);
  if (!key) return '';
  const cached = getCached(mbidCache, key);
  if (cached !== undefined) return cached;

  let mbid = '';
  try {
    const url = new URL(MB_ARTIST_SEARCH_URL);
    url.searchParams.set('query', `artist:"${name.replace(/(["\\])/g, '\\$1')}"`);
    url.searchParams.set('fmt', 'json');
    url.searchParams.set('limit', '5');
    // MusicBrainz answers 503 when it is rate limiting (shared per IP) or busy; back off and retry.
    let data;
    for (let attempt = 0; ; attempt += 1) {
      try {
        data = await runMusicBrainzRequest(() => getJson(url.toString(), 15000));
        break;
      } catch (err) {
        if (err?.status !== 503 || attempt >= MB_RETRIES) throw err;
        await new Promise((resolve) => setTimeout(resolve, mbRetryDelayMs * (attempt + 1)));
      }
    }
    const artists = Array.isArray(data?.artists) ? data.artists : [];
    // Only accept an exact name (or alias) match; MusicBrainz search is fuzzy.
    const match = artists.find((a) => normalizeName(a?.name) === key)
      || artists.find((a) => (Array.isArray(a?.aliases) ? a.aliases : []).some((alias) => normalizeName(alias?.name) === key));
    mbid = String(match?.id || '').trim();
  } catch (_err) {
    // Network trouble: don't cache, so the next call tries again.
    return '';
  }
  setCached(mbidCache, key, mbid, mbid ? MBID_TTL_MS : MBID_MISS_TTL_MS);
  return mbid;
}

// ─── Similar artists (ListenBrainz Labs) ─────────────────────────────────────

// Similar artists for one seed, with match scaled 0-1 against the seed's closest artist.
async function fetchSimilarForMbid(mbid, perSeedLimit) {
  const cacheKey = `${mbid}:${perSeedLimit}`;
  const cached = getCached(similarCache, cacheKey);
  if (cached) return cached;
  const url = new URL(LB_LABS_SIMILAR_URL);
  url.searchParams.set('artist_mbids', mbid);
  url.searchParams.set('algorithm', LB_SIMILAR_ALGORITHM);
  const data = await getJson(url.toString(), 20000);
  const rows = (Array.isArray(data) ? data : [])
    .filter((row) => row?.name && Number(row?.score || 0) > 0)
    .sort((a, b) => Number(b.score) - Number(a.score))
    .slice(0, perSeedLimit);
  const top = Number(rows[0]?.score || 0);
  const result = rows.map((row) => ({
    name: String(row.name).trim(),
    mbid: String(row.artist_mbid || '').trim(),
    match: top > 0 ? Number((Number(row.score) / top).toFixed(4)) : 0,
  }));
  setCached(similarCache, cacheKey, result, SIMILAR_TTL_MS);
  return result;
}

// seeds: artist names. Returns [{ seed, items: [{ name, mbid, match }] }] for seeds that
// resolved; seeds that couldn't be matched or fetched are left out. Throws only when
// every seed that resolved failed to fetch, so callers can tell "nothing similar" from
// "ListenBrainz is down".
export async function fetchListenbrainzSimilarArtists(seeds, { perSeedLimit = 20 } = {}) {
  const names = [...new Set((Array.isArray(seeds) ? seeds : []).map((s) => String(s || '').trim()).filter(Boolean))];
  const results = [];
  let attempted = 0;
  let lastError = null;
  for (const seed of names) {
    const mbid = await resolveArtistMbid(seed);
    if (!mbid) continue;
    attempted += 1;
    try {
      results.push({ seed, items: await fetchSimilarForMbid(mbid, perSeedLimit) });
    } catch (err) {
      lastError = err;
    }
  }
  if (attempted > 0 && results.length === 0 && lastError) throw lastError;
  return results;
}

// Whether the ListenBrainz fallback is switched on (default on).
export function isListenbrainzFallbackEnabled(config) {
  return config?.discovery?.listenbrainzFallback !== false;
}
