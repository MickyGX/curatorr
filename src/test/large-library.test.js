// Regression tests for GitHub #208: large Plex libraries and big library changes.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { unlinkSync } from 'node:fs';

import { getMasterTracks, initDb, pruneStaleMasterTracks } from '../db.js';
import { buildSpotifyTrackLookups } from '../services/import-matching.js';
import {
  buildM3uPathLookups,
  m3uPathContextAgrees,
  parseM3uPlaylist,
  pickM3uPathMatch,
  pickM3uTrackMatch,
} from '../services/m3u-import.js';
import { getLibraryTracks, PLEX_TRACK_PAGE_SIZE } from '../services/media-servers/plex.js';
import { buildTrackIdentityLookups, resolveTrackIdentity } from '../services/track-identity.js';

function makeTestDb() {
  const dbPath = join(tmpdir(), `curatorr-large-lib-test-${Date.now()}-${Math.random().toString(36).slice(2)}.db`);
  const db = initDb(dbPath);
  db._testPath = dbPath;
  return db;
}

function closeTestDb(db) {
  try { db.close(); } catch (_) {}
  for (const suffix of ['', '-wal', '-shm']) {
    try { unlinkSync(`${db._testPath}${suffix}`); } catch (_) {}
  }
}

const peggyLee = {
  ratingKey: 'peggy',
  artistName: 'Peggy Lee',
  trackTitle: 'Amazing',
  albumName: 'Mirrors',
  filePath: '/data/music/Peggy Lee/Mirrors/11 - Amazing.flac',
  durationMs: 200000,
};
const sealPath = '/data/music/Seal/System/11 - Amazing.flac';

describe('M3U matching after a file leaves the library (#208)', () => {
  it('does not match a same-named file by a different artist', () => {
    const lookups = buildM3uPathLookups([peggyLee]);
    const result = pickM3uPathMatch(lookups, { filePath: sealPath });
    assert.equal(result.method, 'unmatched');
    assert.equal(result.match, null);
  });

  it('does not fall back to a title-only match by a different artist', () => {
    const tracks = [peggyLee];
    const [item] = parseM3uPlaylist(sealPath);
    assert.equal(item.title, 'Amazing');
    const result = pickM3uTrackMatch(buildM3uPathLookups(tracks), buildSpotifyTrackLookups(tracks), item);
    assert.equal(result.match, null);
  });

  it('still matches a same-named file in the same album folder under another root', () => {
    const seal = { ...peggyLee, ratingKey: 'seal', artistName: 'Seal', albumName: 'System', filePath: '/music/Seal/System/11 - Amazing.flac' };
    const lookups = buildM3uPathLookups([peggyLee, seal]);
    const result = pickM3uPathMatch(lookups, { filePath: sealPath });
    assert.equal(result.method, 'filename');
    assert.equal(result.match.ratingKey, 'seal');
  });

  it('accepts a title-only match whose artist is one of the entry folders', () => {
    const seal = { ...peggyLee, ratingKey: 'seal', artistName: 'Seal', albumName: 'System (Deluxe)', filePath: '/music/Seal/System Deluxe/03 Amazing.flac' };
    const tracks = [peggyLee, seal];
    const [item] = parseM3uPlaylist(sealPath);
    const result = pickM3uTrackMatch(buildM3uPathLookups(tracks), buildSpotifyTrackLookups(tracks), item);
    assert.equal(result.match?.ratingKey, 'seal');
  });

  it('keeps the old behaviour for entries with no folders', () => {
    assert.equal(m3uPathContextAgrees('11 - Amazing.flac', peggyLee), true);
  });

  it('with strictPaths matches only the exact path', () => {
    const seal = { ...peggyLee, ratingKey: 'seal', artistName: 'Seal', albumName: 'System', filePath: '/music/Seal/System/11 - Amazing.flac' };
    const tracks = [seal];
    const [item] = parseM3uPlaylist(sealPath);
    const lookups = [buildM3uPathLookups(tracks), buildSpotifyTrackLookups(tracks)];
    assert.equal(pickM3uTrackMatch(...lookups, item).match?.ratingKey, 'seal');
    assert.equal(pickM3uTrackMatch(...lookups, item, { strictPaths: true }).match, null);
    const [exact] = parseM3uPlaylist(seal.filePath);
    assert.equal(pickM3uTrackMatch(...lookups, exact, { strictPaths: true }).match?.ratingKey, 'seal');
  });

  it('does not re-point a playlist row to a same-named file by another artist', () => {
    const lookups = buildTrackIdentityLookups([peggyLee]);
    const result = resolveTrackIdentity(lookups, {
      title: 'Amazing', artistName: 'Seal', albumName: 'System', filePath: sealPath, durationMs: 200000,
    });
    assert.equal(result.match, null);
  });

  it('strips track numbers from file names without touching numeric titles', () => {
    const titles = parseM3uPlaylist([
      '/m/a/b/11 - Amazing.flac',
      '/m/a/b/01. Dot.flac',
      '/m/a/b/1-03 - Disc Song.flac',
      '/m/a/b/07 Padded.mp3',
      '/m/a/b/99 Problems.mp3',
      '/m/a/b/1979.mp3',
    ].join('\n')).map((entry) => entry.title);
    assert.deepEqual(titles, ['Amazing', 'Dot', 'Disc Song', 'Padded', '99 Problems', '1979']);
  });
});

describe('pruneStaleMasterTracks with a very large stale set (#208)', () => {
  it('prunes more stale tracks than SQLite accepts as bound parameters', () => {
    const db = makeTestDb();
    try {
      const cutoff = Date.now();
      const total = 40_000;
      const insert = db.prepare(`
        INSERT INTO master_tracks
          (rating_key, artist_name, track_title, album_name, genres, moods, album_genres, album_styles, album_moods, library_key, file_path, duration_ms, rating_count, view_count, updated_at)
        VALUES (?, 'Artist', ?, 'Album', '[]', '[]', '[]', '[]', '[]', '1', ?, 180000, 0, 0, ?)
      `);
      db.transaction(() => {
        for (let i = 0; i < total; i += 1) insert.run(`stale-${i}`, `Track ${i}`, `/music/${i}.flac`, cutoff - 10);
        insert.run('live-1', 'Live', '/music/live.flac', cutoff + 10);
      })();
      db.prepare(`
        INSERT INTO playlist_tracks (playlist_key, user_plex_id, rating_key, artist_name, added_at)
        VALUES ('personal:test', 'alice', 'stale-5', 'Artist', ?)
      `).run(cutoff);

      const removed = pruneStaleMasterTracks(db, ['1'], cutoff);

      assert.equal(removed, total);
      assert.deepEqual(getMasterTracks(db).map((track) => track.ratingKey), ['live-1']);
    } finally {
      closeTestDb(db);
    }
  });
});

describe('Plex track cache paging (#208)', () => {
  function plexTrack(i) {
    return { ratingKey: String(i), title: `Track ${i}`, grandparentTitle: 'Artist', parentTitle: 'Album', Media: [{ Part: [{ file: `/m/${i}.flac` }] }] };
  }

  async function withFetch(handler, run) {
    const original = globalThis.fetch;
    globalThis.fetch = handler;
    try { return await run(); } finally { globalThis.fetch = original; }
  }

  it('requests pages of at most 1,000 and retries a failed page', async () => {
    const total = 2500;
    const sizes = [];
    let failedOnce = false;
    const tracks = await withFetch(async (input) => {
      const url = new URL(String(input));
      if (!url.pathname.endsWith('/all') || url.searchParams.get('mood')) {
        return new Response(JSON.stringify({ MediaContainer: {} }), { status: 200 });
      }
      const start = Number(url.searchParams.get('X-Plex-Container-Start'));
      const size = Number(url.searchParams.get('X-Plex-Container-Size'));
      sizes.push(size);
      if (start === 1000 && !failedOnce) {
        failedOnce = true;
        return new Response('busy', { status: 503 });
      }
      const metadata = [];
      for (let i = start; i < Math.min(total, start + size); i += 1) metadata.push(plexTrack(i));
      return new Response(JSON.stringify({ MediaContainer: { totalSize: total, size: metadata.length, Metadata: metadata } }), { status: 200 });
    }, () => getLibraryTracks('http://plex.test', 'token', ['1'], { pageRetry: { retryDelayMs: 1 } }));

    assert.equal(PLEX_TRACK_PAGE_SIZE, 1000);
    assert.ok(sizes.every((size) => size <= 1000));
    assert.equal(failedOnce, true);
    assert.equal(tracks.length, total);
    assert.equal(new Set(tracks.map((track) => track.ratingKey)).size, total);
  });
});
