import { saveArtistTags, getLastfmTagSyncStats } from '../db.js';
import { lastfmRequest, isLastfmKeyRejected, isLastfmNotFound } from './lastfm-api.js';

const MIN_TAG_COUNT = 10;  // Last.fm tags have a count 0-100; ignore tags below this threshold
const MAX_TAGS_PER_ARTIST = 15;
const BATCH_SIZE = 5;      // concurrent API calls
const REQUEST_TIMEOUT_MS = 10000;

// Returns the artist's tags, [] when Last.fm doesn't know the artist, and throws
// on any other Last.fm error so the caller never overwrites stored tags with [].
export async function fetchArtistTags(artistName, apiKey) {
  let json;
  try {
    json = await lastfmRequest(apiKey, { method: 'artist.getTopTags', artist: artistName, autocorrect: '1' }, { timeoutMs: REQUEST_TIMEOUT_MS });
  } catch (err) {
    if (isLastfmNotFound(err)) return [];
    throw err;
  }
  const tags = json?.toptags?.tag || [];
  return tags
    .filter((t) => Number(t.count || 0) >= MIN_TAG_COUNT)
    .slice(0, MAX_TAGS_PER_ARTIST)
    .map((t) => String(t.name || '').toLowerCase().trim())
    .filter(Boolean);
}

export async function syncLastfmTags(ctx) {
  const { db, loadConfig, pushLog, safeMessage } = ctx;
  const config = loadConfig();
  const apiKey = config.discovery?.lastfmApiKey;
  if (!apiKey) {
    pushLog({ level: 'warn', app: 'lastfm', action: 'tag.sync.skip', message: 'Last.fm Tag Sync skipped: no API key configured' });
    return;
  }

  const artists = db.prepare('SELECT DISTINCT artist_name FROM master_tracks ORDER BY artist_name').all().map((r) => r.artist_name).filter(Boolean);
  if (!artists.length) return;

  let synced = 0;
  let failed = 0;
  let keyRejectedError = null;

  for (let i = 0; i < artists.length && !keyRejectedError; i += BATCH_SIZE) {
    await Promise.all(artists.slice(i, i + BATCH_SIZE).map(async (artist) => {
      try {
        const tags = await fetchArtistTags(artist, apiKey);
        saveArtistTags(db, artist, tags);
        synced++;
      } catch (err) {
        if (isLastfmKeyRejected(err)) keyRejectedError = err;
        failed++;
      }
    }));
  }

  if (keyRejectedError) {
    pushLog({
      level: 'error', app: 'lastfm', action: 'tag.sync.key_rejected',
      message: `Last.fm Tag Sync stopped, existing tags kept: ${safeMessage(keyRejectedError)}`,
    });
    return;
  }

  const stats = getLastfmTagSyncStats(db);
  pushLog({
    level: 'info', app: 'lastfm', action: 'tag.sync.complete',
    message: `Last.fm Tag Sync complete: ${synced} artists synced, ${failed} failed, ${stats.withTags}/${stats.total} have tags`,
  });
}
