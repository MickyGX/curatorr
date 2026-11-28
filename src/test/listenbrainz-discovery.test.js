import { afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';

import {
  clearListenbrainzDiscoveryCaches,
  fetchListenbrainzSimilarArtists,
  fetchListenbrainzTrending,
  isListenbrainzFallbackEnabled,
  resolveArtistMbid,
  setMusicBrainzMinInterval,
} from '../services/listenbrainz-discovery.js';

const realFetch = globalThis.fetch;
let calls = [];

const RADIOHEAD = 'a74b1b7f-71a5-4011-9441-d0b5e4122711';
const PORTISHEAD = '8f6bd1e4-fbe1-4f50-aa9b-94c450ec0f11';

function json(body, status = 200) {
  return new Response(JSON.stringify(body), { status, headers: { 'Content-Type': 'application/json' } });
}

function mockFetch(handler) {
  calls = [];
  globalThis.fetch = async (url) => {
    const parsed = new URL(url);
    calls.push(parsed);
    return handler(parsed);
  };
}

function musicBrainz(url) {
  const query = (url.searchParams.get('query') || '').toLowerCase();
  if (query.includes('radiohead')) return json({ artists: [{ id: RADIOHEAD, name: 'Radiohead', score: 100 }] });
  if (query.includes('portishead')) return json({ artists: [{ id: PORTISHEAD, name: 'Portishead', score: 100 }] });
  // Fuzzy search returns a different artist: must not be accepted.
  return json({ artists: [{ id: '11111111-1111-1111-1111-111111111111', name: 'Somebody Else', score: 70 }] });
}

beforeEach(() => {
  clearListenbrainzDiscoveryCaches();
  setMusicBrainzMinInterval(0);
});
afterEach(() => { globalThis.fetch = realFetch; });

describe('fetchListenbrainzTrending', () => {
  it('maps sitewide artists and recordings and caches them', async () => {
    mockFetch((url) => {
      if (url.pathname.endsWith('/stats/sitewide/artists')) {
        return json({ payload: { artists: [{ artist_name: 'Radiohead', listen_count: 1200 }, { artist_name: '', listen_count: 5 }] } });
      }
      return json({ payload: { recordings: [{ track_name: 'Glory Box', artist_name: 'Portishead', listen_count: 300 }] } });
    });
    assert.deepEqual(await fetchListenbrainzTrending('artists'), [{ name: 'Radiohead', listens: 1200 }]);
    assert.deepEqual(await fetchListenbrainzTrending('tracks'), [{ name: 'Glory Box', artistName: 'Portishead', listens: 300 }]);
    assert.equal(calls[0].searchParams.get('range'), 'week');
    await fetchListenbrainzTrending('artists');
    assert.equal(calls.length, 2, 'second artists call is cached');
  });

  it('throws when ListenBrainz fails', async () => {
    mockFetch(() => json({ error: 'down' }, 503));
    await assert.rejects(fetchListenbrainzTrending('artists'), /HTTP 503/);
  });
});

describe('resolveArtistMbid', () => {
  it('accepts exact name matches only and caches both hits and misses', async () => {
    mockFetch(musicBrainz);
    assert.equal(await resolveArtistMbid('radiohead'), RADIOHEAD);
    assert.equal(await resolveArtistMbid('Unknown Band'), '');
    assert.equal(await resolveArtistMbid('Radiohead'), RADIOHEAD);
    assert.equal(await resolveArtistMbid('Unknown Band'), '');
    assert.equal(calls.length, 2);
  });

  it('retries when MusicBrainz is rate limiting', async () => {
    let attempts = 0;
    mockFetch((url) => {
      attempts += 1;
      return attempts === 1 ? json({}, 503) : musicBrainz(url);
    });
    assert.equal(await resolveArtistMbid('Radiohead'), RADIOHEAD);
    assert.equal(attempts, 2);
  });

  it('does not cache network failures', async () => {
    mockFetch(() => json({}, 503));
    assert.equal(await resolveArtistMbid('Radiohead'), '');
    mockFetch(musicBrainz);
    assert.equal(await resolveArtistMbid('Radiohead'), RADIOHEAD);
  });
});

describe('fetchListenbrainzSimilarArtists', () => {
  it('resolves seeds and scales match against the closest artist', async () => {
    mockFetch((url) => {
      if (url.hostname === 'musicbrainz.org') return musicBrainz(url);
      assert.equal(url.searchParams.get('artist_mbids'), RADIOHEAD);
      return json([
        { name: 'Muse', artist_mbid: 'm', score: 500 },
        { name: 'Nirvana', artist_mbid: 'n', score: 1000 },
        { name: 'Zero', artist_mbid: 'z', score: 0 },
      ]);
    });
    const results = await fetchListenbrainzSimilarArtists(['Radiohead', 'Unknown Band']);
    assert.deepEqual(results, [{
      seed: 'Radiohead',
      items: [
        { name: 'Nirvana', mbid: 'n', match: 1 },
        { name: 'Muse', mbid: 'm', match: 0.5 },
      ],
    }]);
  });

  it('throws when every resolved seed fails to fetch', async () => {
    mockFetch((url) => (url.hostname === 'musicbrainz.org' ? musicBrainz(url) : json({}, 502)));
    await assert.rejects(fetchListenbrainzSimilarArtists(['Radiohead', 'Portishead']), /HTTP 502/);
  });

  it('returns nothing, without throwing, when no seed resolves', async () => {
    mockFetch(musicBrainz);
    assert.deepEqual(await fetchListenbrainzSimilarArtists(['Unknown Band']), []);
  });
});

describe('isListenbrainzFallbackEnabled', () => {
  it('defaults to on and can be turned off', () => {
    assert.equal(isListenbrainzFallbackEnabled({}), true);
    assert.equal(isListenbrainzFallbackEnabled({ discovery: {} }), true);
    assert.equal(isListenbrainzFallbackEnabled({ discovery: { listenbrainzFallback: false } }), false);
  });
});
