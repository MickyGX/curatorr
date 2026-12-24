// YouTube imports send missing tracks to Lidarr under a real artist, not the channel name.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';

import { initDb, listImportedPlaylistUnmatched, saveUserGeneratedPlaylist, setImportedPlaylistUnmatched } from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';
import { createLidarrService } from '../services/lidarr.js';
import { cleanYouTubeChannelName, cleanYouTubeVideoTitle, resolveYouTubeTrackIdentity } from '../services/youtube.js';

describe('YouTube artist and title parsing', () => {
  const cases = [
    // [video title, channel, expected artist, expected title]
    ['Seal - Kiss From A Rose (Official Music Video)', 'SealVEVO', 'Seal', 'Kiss From A Rose'],
    ['Kiss From A Rose', 'Seal - Topic', 'Seal', 'Kiss From A Rose'],
    ['Bohemian Rhapsody - Remastered 2011', 'Queen - Topic', 'Queen', 'Bohemian Rhapsody'],
    ['Uprising', 'MuseVEVO', 'Muse', 'Uprising'],
    ['Song', 'TaylorSwiftVEVO', 'Taylor Swift', 'Song'],
    ['ODESZA - A Moment Apart', 'Majestic Casual', 'ODESZA', 'A Moment Apart'],
    ['Get Lucky - Live at the Grammys', 'Daft Punk', 'Daft Punk', 'Get Lucky'],
    ['Jay-Z feat. Alicia Keys - Empire State of Mind', 'Roc Nation', 'Jay-Z', 'Empire State of Mind'],
    ['Tame Impala - The Less I Know The Better [Official Audio]', 'Tame Impala Official', 'Tame Impala', 'The Less I Know The Better'],
    ['Rick Astley - Never Gonna Give You Up (Official Video) (4K Remaster)', 'Rick Astley', 'Rick Astley', 'Never Gonna Give You Up'],
  ];
  for (const [title, channelName, artist, track] of cases) {
    it(`"${title}" on "${channelName}"`, () => {
      const identity = resolveYouTubeTrackIdentity({ title, channelName });
      assert.equal(identity.artistName, artist);
      assert.equal(identity.title, track);
    });
  }

  it('cleans channel names', () => {
    assert.deepEqual(cleanYouTubeChannelName('Adele - Topic'), { name: 'Adele', topic: true });
    assert.equal(cleanYouTubeChannelName('Vevo').name, 'Vevo');
    assert.equal(cleanYouTubeChannelName('Coldplay').name, 'Coldplay');
  });

  it('keeps meaningful brackets in titles', () => {
    assert.equal(cleanYouTubeVideoTitle('Song (Acoustic) (Official Video)'), 'Song (Acoustic)');
  });
});

describe('Lidarr artist lookup matching', () => {
  const service = createLidarrService({ db: null, loadConfig: () => ({}), pushLog() {}, safeMessage: (e) => String(e?.message || e) });

  it('does not take an unrelated first result for an unknown name', () => {
    const results = [{ artistName: 'Vevo Kids Band' }, { artistName: 'Someone Else' }];
    assert.equal(service.pickLookupArtist(results, 'SealVEVO'), null);
  });

  it('matches across case, accents, punctuation and a leading The', () => {
    assert.equal(service.pickLookupArtist([{ artistName: 'Other' }, { artistName: 'Beyoncé' }], 'Beyonce')?.artistName, 'Beyoncé');
    assert.equal(service.pickLookupArtist([{ artistName: 'Guns N’ Roses' }], 'Guns N Roses')?.artistName, 'Guns N’ Roses');
    assert.equal(service.pickLookupArtist([{ artistName: 'Beatles', sortName: 'Beatles, The' }], 'The Beatles')?.sortName, 'Beatles, The');
    assert.equal(service.pickLookupArtist([{ artistName: 'Simon & Garfunkel' }], 'Simon and Garfunkel')?.artistName, 'Simon & Garfunkel');
  });

  it('still prefers a foreign id match', () => {
    const results = [{ artistName: 'Seal', foreignArtistId: 'a' }, { artistName: 'Seal', foreignArtistId: 'b' }];
    assert.equal(service.pickLookupArtist(results, 'Seal', { foreignArtistId: 'b' }).foreignArtistId, 'b');
  });
});

describe('Queueing missing YouTube tracks for Lidarr', () => {
  it('re-reads artists saved by older imports and reports rows it cannot send', async () => {
    const db = initDb(':memory:');
    const userId = 'yt-user';
    const playlistKey = 'custom-import-yt';
    saveUserGeneratedPlaylist(db, userId, {
      playlistKey,
      playlistTitle: 'YouTube Mix',
      playlistType: 'custom',
      sourceType: 'youtube-playlist',
      sourceRef: 'PL123',
    });
    // Rows as v0.1.116 saved them: raw video title, channel name as the artist.
    setImportedPlaylistUnmatched(db, userId, playlistKey, [
      { sourceTrackId: 'v1', position: 1, title: 'Seal - Kiss From A Rose (Official Music Video)', artistName: 'SealVEVO', artists: ['SealVEVO'] },
      { sourceTrackId: 'v2', position: 2, title: 'Crazy (Official Video)', artistName: 'Seal - Topic', artists: ['Seal - Topic'] },
      { sourceTrackId: 'v3', position: 3, title: 'ODESZA - A Moment Apart', artistName: 'Majestic Casual', artists: ['Majestic Casual'] },
      { sourceTrackId: 'v4', position: 4, title: 'Untitled', artistName: '', artists: [] },
      // Newly parsed imports store the song title separately from its artist.
      { sourceTrackId: 'v5', position: 5, title: 'Missing: Song', artistName: 'Robin Dial', artists: ['Robin Dial'] },
    ]);

    const queued = [];
    let processed = 0;
    const ctx = {
      db,
      requireUser(req, _res, next) {
        req.session = { user: { username: userId, role: 'user', source: 'plex' } };
        next();
      },
      requireAdmin(_req, res) { res.status(403).end(); },
      loadConfig: () => ({ mediaServer: { type: 'plex' }, plex: {}, smartPlaylist: {} }),
      saveConfig() {},
      pushLog() {},
      safeMessage: (err) => String(err?.message || err || ''),
      getPreviewUserId: () => '',
      resolveUserPlexServerToken: () => '',
      canUserAccessLidarrAutomation: () => true,
      lidarrService: {
        isConfigured: () => true,
        async queueArtistAlbumRequest(options) {
          queued.push(options.artistName);
          return { id: queued.length };
        },
        async processQueuedRequests() { processed += 1; return []; },
      },
      playlistService: {},
      resolveLocalUsers: () => [],
      normalizeStoredAvatarPath: (value) => String(value || ''),
    };
    const app = express();
    app.use(express.json());
    registerApiMusic(app, ctx);

    const res = await request(app)
      .post('/api/music/playlists/imported-unmatched/lidarr-queue')
      .send({ playlistKey });

    assert.equal(res.status, 200, JSON.stringify(res.body));
    assert.deepEqual(queued.sort(), ['ODESZA', 'Robin Dial', 'Seal']);
    assert.equal(res.body.skippedNoArtist, 1);
    assert.match(res.body.message, /1 track was skipped/);
    assert.match(res.body.message, /Lidarr Requests/);
    assert.equal(processed, 1, 'new requests are handed to Lidarr straight away');
    const rows = listImportedPlaylistUnmatched(db, userId, playlistKey);
    assert.deepEqual(rows.filter((row) => row.selected).map((row) => row.title), ['Untitled']);
    db.close();
  });
});
