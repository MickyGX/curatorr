import { afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import {
  getPlaylistTracks, initDb, listImportedPlaylistUnmatched,
  listUserGeneratedPlaylists, refreshMasterTracks, saveUserGeneratedPlaylist, setPlaylistTracks,
} from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';
import { parseYouTubePlaylistReference } from '../services/youtube.js';

const USER = 'youtube-221-test';
const PLAYLIST = 'PL221regression';
const library = [
  ['exit', 'Black Atlass', 'Exit'],
  ['suzuki', 'Tosca', 'Suzuki'],
  ['picture', 'Methrone', 'Picture Me'],
  ['seal', 'Seal', 'Kiss From A Rose'],
  ['featured', 'The Weeknd feat. Daft Punk', 'Starboy'],
  ['joint', 'Simon and Garfunkel', 'The Boxer'],
  ['collab', 'Jacob Collier, Shawn Mendes', 'Witness Me'],
].map(([id, artistName, trackTitle]) => ({
  ratingKey: `yt221-${id}`, artistName, trackTitle, albumName: 'Regression', libraryKey: '1',
}));

function video(title, artist = '', index = 1) {
  return { id: `video-${index}`, position: index, title, artists: artist ? [{ name: artist }] : [] };
}

describe('YouTube import artist matching (#221)', () => {
  let db;
  let app;
  let items;
  let syncs;
  let ctx;

  beforeEach(() => {
    db = initDb(':memory:');
    refreshMasterTracks(db, library);
    items = [];
    syncs = [];
    ctx = {
      db,
      requireUser(req, _res, next) {
        req.session = { user: { username: USER, role: 'user', source: 'plex' } };
        next();
      },
      requireAdmin(_req, res) { res.status(403).end(); },
      loadConfig: () => ({ mediaServer: { type: 'plex' }, plex: {}, smartPlaylist: {} }),
      saveConfig() {}, pushLog() {},
      safeMessage: (err) => String(err?.message || err),
      getPreviewUserId: () => '', resolveUserPlexServerToken: () => '',
      resolveLocalUsers: () => [], normalizeStoredAvatarPath: (value) => String(value || ''),
      youtubeService: {
        isConfigured: () => true,
        parsePlaylistReference: parseYouTubePlaylistReference,
        async getPlaylist() { return { id: PLAYLIST, name: 'YouTube regression', trackCount: items.length }; },
        async getPlaylistItems() { return { total: items.length, items }; },
      },
      playlistService: {
        async setGeneratedActive(userId, key, active) {
          const playlist = listUserGeneratedPlaylists(db, userId, { activeOnly: false }).find((p) => p.playlistKey === key);
          saveUserGeneratedPlaylist(db, userId, { ...playlist, active });
          return this.syncCustomPlaylist(userId, { ...playlist, active });
        },
        async syncCustomPlaylist(userId, playlist) {
          syncs.push(getPlaylistTracks(db, userId, playlist.playlistKey).map((row) => row.ratingKey));
          return playlist;
        },
      },
    };
    app = express();
    app.use(express.json());
    registerApiMusic(app, ctx);
  });
  afterEach(() => db.close());

  async function preview() {
    return request(app).get('/api/music/import/youtube/preview').query({ playlistId: PLAYLIST }).expect(200);
  }

  it('leaves all three reported same-title/wrong-artist examples unmatched', async () => {
    items = [
      video('YoungBoy Never Broke Again - Exit (Official Video)', 'YoungBoy Never Broke Again', 1),
      video('Fuerza Regida - Suzuki', 'Fuerza Regida', 2),
      video('Kodak Black - Picture Me', 'Kodak Black', 3),
      video('The Boxer', 'Someone Else feat. Another Artist', 4),
    ];
    const { body } = await preview();
    assert.equal(body.matchedCount, 0);
    assert.equal(body.unmatchedCount, 4);
    assert.equal(body.duplicateCount, 0);
  });

  it('recognises featured and joint credits without losing their original spelling', async () => {
    items = [
      video('Starboy', 'Weeknd - Topic', 1),
      video('Starboy', 'The Weeknd ft. Daft Punk', 2),
      video('The Boxer', 'Simon & Garfunkel - Topic', 3),
      video('Shawn Mendes - Witness Me (Official Audio)', 'Music channel', 4),
    ];
    const { body } = await preview();
    assert.deepEqual(body.matched.map((row) => row.ratingKey), ['yt221-featured', 'yt221-joint', 'yt221-collab']);
    assert.equal(body.duplicateCount, 1);
    assert.equal(body.unmatchedCount, 0);
  });

  it('keeps Topic/VEVO and title-derived artists and title-only items working', async () => {
    items = [
      video('Kiss From A Rose (Official Video)', 'SealVEVO', 1),
      video('Seal - Kiss From A Rose', 'Music channel', 2),
      video('Exit', '', 3),
    ];
    const { body } = await preview();
    assert.deepEqual(body.matched.map((row) => row.ratingKey), ['yt221-seal', 'yt221-exit']);
    assert.equal(body.duplicateCount, 1);
    assert.equal(body.unmatchedCount, 0);
  });

  it('selects the correct artist when an unrelated same-titled song comes first', async () => {
    refreshMasterTracks(db, [{ ratingKey: 'yt221-right-exit', artistName: 'YoungBoy Never Broke Again', trackTitle: 'Exit', albumName: 'Regression', libraryKey: '1' }]);
    items = [video('YoungBoy Never Broke Again - Exit', 'YoungBoy Never Broke Again')];
    const { body } = await preview();
    assert.deepEqual(body.matched.map((row) => row.ratingKey), ['yt221-right-exit']);
    assert.equal(body.unmatchedCount, 0);
  });

  it('imports and refreshes without saving wrong matches and keeps missing tracks requestable', async () => {
    items = [video('Seal - Kiss From A Rose', 'SealVEVO'), video('YoungBoy Never Broke Again - Exit', 'YoungBoy Never Broke Again', 2)];
    const imported = await request(app).post('/api/music/import/youtube').send({ playlistId: PLAYLIST });
    assert.equal(imported.status, 200, JSON.stringify(imported.body));
    assert.equal(imported.body.importedTrackCount, 1);
    assert.equal(imported.body.unmatchedCount, 1);
    const key = imported.body.playlist.playlistKey;
    assert.deepEqual(getPlaylistTracks(db, USER, key).map((row) => row.ratingKey), ['yt221-seal']);
    let missing = listImportedPlaylistUnmatched(db, USER, key);
    assert.equal(missing[0].artistName, 'YoungBoy Never Broke Again');
    assert.equal(missing[0].title, 'Exit');
    // Simulate a playlist saved by the old matcher. Refresh must also remove
    // that stale wrong-artist reference, not just protect fresh imports.
    setPlaylistTracks(db, USER, key, [library[3], library[1]]);
    items = [video('Seal - Kiss From A Rose', 'SealVEVO'), video('Fuerza Regida - Suzuki', 'Fuerza Regida', 2)];
    await request(app).post('/api/music/playlists/imported-refresh').send({ playlistKey: key }).expect(200);
    assert.deepEqual(getPlaylistTracks(db, USER, key).map((row) => row.ratingKey), ['yt221-seal']);
    missing = listImportedPlaylistUnmatched(db, USER, key);
    assert.equal(missing.length, 1);
    assert.equal(missing[0].artistName, 'Fuerza Regida');
    assert.equal(missing[0].title, 'Suzuki');
    assert.equal(listUserGeneratedPlaylists(db, USER, { activeOnly: false }).find((p) => p.playlistKey === key).missingCount, 1);
    assert.ok(syncs.every((keys) => keys.length === 1 && keys[0] === 'yt221-seal'));
    const queued = [];
    ctx.canUserAccessLidarrAutomation = () => true;
    ctx.lidarrService = {
      isConfigured: () => true,
      async queueArtistAlbumRequest(options) { queued.push(options.artistName); return { id: 1 }; },
      async processQueuedRequests() { return []; },
    };
    // Register a fresh router so its injected services include the request stub.
    const queueApp = express(); queueApp.use(express.json()); registerApiMusic(queueApp, ctx);
    await request(queueApp).post('/api/music/playlists/imported-unmatched/lidarr-queue').send({ playlistKey: key }).expect(200);
    assert.deepEqual(queued, ['Fuerza Regida']);
  });
});
