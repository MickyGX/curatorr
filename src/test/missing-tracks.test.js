// Missing tracks with Lidarr status, the Missing Tracks routes and bulk Lidarr request actions.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';

import {
  enqueueLidarrRequest,
  getLidarrRequest,
  initDb,
  getPlaylistTracks,
  listImportedPlaylistUnmatched,
  refreshMasterTracks,
  saveUserGeneratedPlaylist,
  setImportedPlaylistUnmatched,
  updateLidarrRequest,
} from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';
import {
  attachMissingTrackStatus,
  buildLidarrRequestIndex,
  describeLidarrRequestState,
  findRequestForMissingTrack,
  summarizeMissingTrackStates,
} from '../services/missing-tracks.js';

describe('Lidarr request state', () => {
  it('describes each request status and the actions it allows', () => {
    assert.equal(describeLidarrRequestState(null).state, 'not_requested');
    assert.equal(describeLidarrRequestState(null).canQueue, true);

    const queued = describeLidarrRequestState({ id: 1, status: 'queued', detail: {} });
    assert.equal(queued.state, 'queued');
    assert.equal(queued.canRemove, true);

    const quota = describeLidarrRequestState({ id: 1, status: 'queued', detail: { lastErrorCode: 'ALBUM_QUOTA_REACHED', lastError: 'Weekly album limit reached.' } });
    assert.equal(quota.state, 'waiting_quota');
    assert.equal(quota.detail, 'Weekly album limit reached.');

    const failed = describeLidarrRequestState({ id: 2, status: 'failed', detail: { lastError: 'No Lidarr match found for SealVEVO.' } });
    assert.equal(failed.state, 'failed');
    assert.equal(failed.detail, 'No Lidarr match found for SealVEVO.');
    assert.equal(failed.canRetry, true);
    assert.equal(failed.canForceSearch, false);

    const searching = describeLidarrRequestState({ id: 3, status: 'completed', lidarrAlbumId: 99, detail: {} });
    assert.equal(searching.state, 'searching');
    assert.equal(searching.canForceSearch, true);

    assert.equal(describeLidarrRequestState({ id: 4, status: 'completed', detail: {} }).state, 'artist_added');
    const downloaded = describeLidarrRequestState({ id: 5, status: 'completed', lidarrAlbumId: 99, inLibrary: true, detail: {} });
    assert.equal(downloaded.state, 'downloaded');
    assert.equal(downloaded.canForceSearch, false);
  });

  it('matches a track to the same artist and album first, then the artist', () => {
    const index = buildLidarrRequestIndex([
      { id: 1, artistName: 'Seal', albumTitle: 'Seal II', status: 'completed', updatedAt: 10 },
      { id: 2, artistName: 'Seal', albumTitle: 'System', status: 'failed', updatedAt: 5 },
      { id: 3, artistName: 'Seal', albumTitle: 'Old', status: 'removed', updatedAt: 50 },
    ]);
    assert.equal(findRequestForMissingTrack(index, 'seal', 'System (Deluxe)').id, 2);
    assert.equal(findRequestForMissingTrack(index, 'Seal', '').id, 1);
    assert.equal(findRequestForMissingTrack(index, 'Muse', ''), null);
  });

  it('marks rows with no known artist as not queueable and counts states', () => {
    const rows = attachMissingTrackStatus([{ id: 1, artistName: '' }, { id: 2, artistName: 'Seal' }], { index: buildLidarrRequestIndex([]) });
    assert.equal(rows[0].lidarr.canQueue, false);
    assert.equal(rows[1].lidarr.canQueue, true);
    assert.equal(summarizeMissingTrackStates(rows).not_requested, 2);
  });
});

function setupApp({ lidarr = {} } = {}) {
  const db = initDb(':memory:');
  const userId = 'mt-user';
  const calls = { queued: [], processed: 0, searched: [], synced: [] };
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
        calls.queued.push(options.artistName);
        return enqueueLidarrRequest(db, options.userPlexId, { artistName: options.artistName, albumTitle: options.preferredAlbumTitle || '', status: 'queued' });
      },
      async processQueuedRequests() { calls.processed += 1; return []; },
      async getAlbum(id) { return { id, monitored: true, statistics: { trackFileCount: id === 77 ? 10 : 0 } }; },
      async setAlbumMonitoredAndVerify() { return { monitored: true }; },
      async triggerAlbumSearch(ids) { calls.searched.push(...ids); return { id: 500 }; },
      ...lidarr,
    },
    playlistService: { async syncCustomPlaylist(_user, playlist) { calls.synced.push(playlist.playlistKey); return null; } },
    resolveLocalUsers: () => [],
    normalizeStoredAvatarPath: (value) => String(value || ''),
  };
  const app = express();
  app.use(express.json());
  registerApiMusic(app, ctx);

  const playlist = (key, title) => saveUserGeneratedPlaylist(db, userId, {
    playlistKey: key, playlistTitle: title, playlistType: 'custom', sourceType: 'spotify-playlist', sourceRef: key,
  });
  playlist('custom-import-a', 'Road Trip');
  playlist('custom-import-b', 'Chill');
  setImportedPlaylistUnmatched(db, userId, 'custom-import-a', [
    { sourceTrackId: 'a1', position: 1, title: 'Crazy', artistName: 'Seal', albumTitle: 'Seal' },
    { sourceTrackId: 'a2', position: 2, title: 'Uprising', artistName: 'Muse', albumTitle: 'The Resistance' },
  ]);
  setImportedPlaylistUnmatched(db, userId, 'custom-import-b', [
    { sourceTrackId: 'b1', position: 1, title: 'Teardrop', artistName: 'Massive Attack', albumTitle: 'Mezzanine' },
    { sourceTrackId: 'b2', position: 2, title: 'Angel', artistName: 'Massive Attack', albumTitle: 'Mezzanine' },
  ]);
  return { app, db, userId, calls };
}

describe('Missing tracks routes', () => {
  it('lists every playlist’s missing tracks with their Lidarr state', async () => {
    const { app, db, userId } = setupApp();
    const failed = enqueueLidarrRequest(db, userId, { artistName: 'Seal', albumTitle: 'Seal', status: 'queued' });
    updateLidarrRequest(db, failed.id, { status: 'failed', detail: { lastError: 'No Lidarr match found for Seal.' } }, userId);
    const downloaded = enqueueLidarrRequest(db, userId, { artistName: 'Massive Attack', albumTitle: 'Mezzanine', status: 'queued' });
    updateLidarrRequest(db, downloaded.id, { status: 'completed', lidarrAlbumId: 77 }, userId);

    const res = await request(app).get('/api/music/missing-tracks');
    assert.equal(res.status, 200, JSON.stringify(res.body));
    assert.equal(res.body.lidarrEnabled, true);
    assert.equal(res.body.playlists.length, 2);
    const byTitle = Object.fromEntries(res.body.rows.map((row) => [row.title, row]));
    assert.equal(byTitle.Crazy.lidarr.state, 'failed');
    assert.equal(byTitle.Crazy.lidarr.detail, 'No Lidarr match found for Seal.');
    assert.equal(byTitle.Crazy.playlistTitle, 'Road Trip');
    assert.equal(byTitle.Uprising.lidarr.state, 'not_requested');
    assert.equal(byTitle.Teardrop.lidarr.state, 'downloaded', 'Lidarr reports files for album 77');
    assert.equal(res.body.counts.downloaded, 2);
    db.close();
  });

  it('includes Lidarr state on one playlist’s missing tracks', async () => {
    const { app, db, userId } = setupApp();
    enqueueLidarrRequest(db, userId, { artistName: 'Muse', albumTitle: 'The Resistance', status: 'queued' });
    const res = await request(app).get('/api/music/playlists/imported-unmatched').query({ playlistKey: 'custom-import-a' });
    assert.equal(res.status, 200);
    assert.equal(res.body.rows.find((row) => row.title === 'Uprising').lidarr.state, 'queued');
    db.close();
  });

  it('queues missing tracks from several playlists at once', async () => {
    const { app, db, userId, calls } = setupApp();
    const rows = [
      ...listImportedPlaylistUnmatched(db, userId, 'custom-import-a'),
      ...listImportedPlaylistUnmatched(db, userId, 'custom-import-b'),
    ];
    const pick = rows.filter((row) => ['Uprising', 'Teardrop', 'Angel'].includes(row.title)).map((row) => row.id);
    const res = await request(app).post('/api/music/missing-tracks/lidarr-queue').send({ rowIds: pick });
    assert.equal(res.status, 200, JSON.stringify(res.body));
    assert.deepEqual(calls.queued.sort(), ['Massive Attack', 'Muse']);
    assert.equal(calls.processed, 1);
    assert.match(res.body.message, /Added 2 album requests/);
    db.close();
  });
});

describe('Rematching missing tracks', () => {
  it('puts tracks the library now has back and syncs only those playlists', async () => {
    const { app, db, userId, calls } = setupApp();
    refreshMasterTracks(db, [{ ratingKey: 'rk-uprising', artistName: 'Muse', trackTitle: 'Uprising', albumName: 'The Resistance', libraryKey: '1' }]);
    const res = await request(app).post('/api/music/missing-tracks/rematch').send({});
    assert.equal(res.status, 200, JSON.stringify(res.body));
    assert.equal(res.body.restored, 1);
    assert.equal(res.body.checked, 2);
    assert.deepEqual(calls.synced, ['custom-import-a']);
    assert.deepEqual(getPlaylistTracks(db, userId, 'custom-import-a').map((track) => track.ratingKey), ['rk-uprising']);
    assert.deepEqual(listImportedPlaylistUnmatched(db, userId, 'custom-import-a').map((row) => row.title), ['Crazy']);
    db.close();
  });
});

describe('Bulk Lidarr request actions', () => {
  it('retries failed requests and force-searches searching ones', async () => {
    const { app, db, userId, calls } = setupApp();
    const failed = enqueueLidarrRequest(db, userId, { artistName: 'Seal', albumTitle: 'Seal', status: 'queued' });
    updateLidarrRequest(db, failed.id, { status: 'failed', detail: { lastError: 'boom' } }, userId);
    const searching = enqueueLidarrRequest(db, userId, { artistName: 'Muse', albumTitle: 'Drones', status: 'queued' });
    updateLidarrRequest(db, searching.id, { status: 'completed', lidarrAlbumId: 12 }, userId);

    let res = await request(app).post('/api/music/lidarr/requests/bulk').send({ action: 'retry', ids: [failed.id, searching.id, 9999] });
    assert.equal(res.status, 200);
    assert.equal(res.body.done, 2);
    assert.equal(res.body.failed, 1);
    assert.equal(getLidarrRequest(db, failed.id, userId).status, 'queued');
    assert.equal(getLidarrRequest(db, failed.id, userId).detail.lastError, '');

    updateLidarrRequest(db, searching.id, { status: 'completed', lidarrAlbumId: 12 }, userId);
    res = await request(app).post('/api/music/lidarr/requests/bulk').send({ action: 'force-search', ids: [searching.id] });
    assert.equal(res.body.done, 1);
    assert.deepEqual(calls.searched, [12]);

    res = await request(app).post('/api/music/lidarr/requests/bulk').send({ action: 'remove', ids: [failed.id] });
    assert.equal(res.body.done, 1);
    assert.equal(getLidarrRequest(db, failed.id, userId).status, 'removed');

    res = await request(app).post('/api/music/lidarr/requests/bulk').send({ action: 'explode', ids: [1] });
    assert.equal(res.status, 400);
    db.close();
  });

  it('adds a state to each request in the Discover list', async () => {
    const { app, db, userId } = setupApp();
    const failed = enqueueLidarrRequest(db, userId, { artistName: 'Seal', albumTitle: 'Seal', status: 'queued' });
    updateLidarrRequest(db, failed.id, { status: 'failed', detail: { lastError: 'boom' } }, userId);
    const res = await request(app).get('/api/music/lidarr/requests');
    assert.equal(res.status, 200);
    const item = res.body.queued.find((entry) => entry.id === failed.id);
    assert.equal(item.lidarr.state, 'failed');
    assert.equal(item.lidarr.canRetry, true);
    db.close();
  });
});
