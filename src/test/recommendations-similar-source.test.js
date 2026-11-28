import { afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { unlinkSync } from 'node:fs';

import { initDb } from '../db.js';
import { createRecommendationService } from '../services/recommendations.js';
import { clearLastfmKeyRejection } from '../services/lastfm-api.js';
import { clearListenbrainzDiscoveryCaches, setMusicBrainzMinInterval } from '../services/listenbrainz-discovery.js';

const realFetch = globalThis.fetch;
const RADIOHEAD = 'a74b1b7f-71a5-4011-9441-d0b5e4122711';
const USER = 'user-1';

function json(body, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

describe('Artist Pipeline similar-artist source', () => {
  let db;
  let dbPath;
  let calls;

  beforeEach(() => {
    clearLastfmKeyRejection();
    clearListenbrainzDiscoveryCaches();
    setMusicBrainzMinInterval(0);
    dbPath = join(tmpdir(), `curatorr-rec-source-${process.pid}-${Date.now()}.db`);
    db = initDb(dbPath);
    db.prepare("INSERT INTO master_tracks (rating_key, artist_name, track_title, genres) VALUES ('1', 'Radiohead', 'Creep', '[\"alternative rock\"]')").run();
    db.prepare("INSERT INTO artist_stats (artist_name, user_plex_id, play_count, ranking_score, last_played_at) VALUES ('Radiohead', ?, 40, 9, ?)").run(USER, Date.now());
    calls = [];
    globalThis.fetch = async (url) => {
      const parsed = new URL(url);
      calls.push(parsed);
      if (parsed.hostname === 'ws.audioscrobbler.com') return json({ error: 10, message: 'Invalid API key' }, 403);
      if (parsed.hostname === 'musicbrainz.org') return json({ artists: [{ id: RADIOHEAD, name: 'Radiohead' }] });
      if (parsed.hostname === 'labs.api.listenbrainz.org') return json([{ name: 'Nirvana', artist_mbid: 'n', score: 1000 }, { name: 'Muse', artist_mbid: 'm', score: 800 }]);
      return json({}, 404);
    };
  });

  afterEach(() => {
    globalThis.fetch = realFetch;
    db.close();
    try { unlinkSync(dbPath); } catch (_) { /* ignore */ }
  });

  const service = (discovery) => createRecommendationService({
    db,
    loadConfig: () => ({ discovery }),
    pushLog: () => {},
  });

  it('uses ListenBrainz similar artists when Last.fm rejects the key, and labels them', async () => {
    const result = await service({ lastfmApiKey: 'free-key' }).rebuildSuggestionsForUser(USER);
    const external = result.cached.artists.filter((a) => a.source === 'lastfm-similar');
    assert.ok(external.length > 0, 'expected ListenBrainz-sourced suggestions');
    assert.ok(external.every((a) => a.reason?.similarSource === 'listenbrainz'));
    assert.ok(external.some((a) => a.artistName === 'Nirvana'));
    assert.ok(calls.some((u) => u.hostname === 'labs.api.listenbrainz.org'));
  });

  it('uses ListenBrainz when no Last.fm key is set', async () => {
    const result = await service({ lastfmApiKey: '' }).rebuildSuggestionsForUser(USER);
    assert.ok(result.cached.artists.some((a) => a.reason?.similarSource === 'listenbrainz'));
    assert.equal(calls.filter((u) => u.hostname === 'ws.audioscrobbler.com').length, 0);
  });

  it('adds no external suggestions when the fallback is off and Last.fm is unavailable', async () => {
    const result = await service({ lastfmApiKey: 'free-key', listenbrainzFallback: false }).rebuildSuggestionsForUser(USER);
    assert.equal(result.cached.artists.filter((a) => a.source === 'lastfm-similar').length, 0);
    assert.equal(calls.filter((u) => u.hostname.endsWith('listenbrainz.org') || u.hostname === 'musicbrainz.org').length, 0);
  });
});
