import { afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import {
  getPlaylistTracks, initDb, listUserGeneratedPlaylists, refreshMasterTracks,
  saveUserGeneratedPlaylist, saveUserPreferences, setPlaylistTracks,
} from '../db.js';
import { registerApiMusic } from '../routes/api-music.js';
import { createPlaylistService } from '../services/playlists.js';

const OWNER = 'global-owner';
const USERS = [OWNER, 'global-alice', 'global-bob'];
const KEY = 'custom-import-global-regression';
const tracks = ['old', 'new'].map((id) => ({
  ratingKey: `global-${id}`, artistName: 'Example Artist', trackTitle: id,
  albumName: 'Example Album', libraryKey: '1',
}));

describe('global imported playlist refresh and identity (#222, #223)', () => {
  let db, ctx, service, remote, requests, logs, items, originalFetch, failUser;
  const record = (user) => listUserGeneratedPlaylists(db, user, { activeOnly: false })
    .find((p) => p.playlistKey === KEY);
  const keys = (user) => getPlaylistTracks(db, user, KEY).map((t) => t.ratingKey);

  beforeEach(() => {
    db = initDb(':memory:');
    refreshMasterTracks(db, tracks);
    remote = new Map();
    requests = [];
    logs = [];
    failUser = '';
    items = [];
    for (const [i, user] of USERS.entries()) {
      saveUserPreferences(db, user, { userWizardCompleted: true });
      saveUserGeneratedPlaylist(db, user, {
        playlistKey: KEY, playlistType: 'custom', playlistTitle: 'Original chart',
        plexPlaylistId: String(100 + i), sourceType: 'youtube-playlist',
        sourceRef: 'PLglobalregression', audience: 'global',
        importedSyncPeriod: user === OWNER ? 'weekly' : 'disabled', active: true, lastBuiltAt: 1,
      });
      setPlaylistTracks(db, user, KEY, [tracks[0]]);
      remote.set(user, [{ id: String(100 + i), title: 'Original chart', keys: ['global-old'] }]);
    }
    const config = {
      mediaServer: { type: 'plex' },
      plex: { url: 'http://plex.invalid', machineId: 'fixture-machine' },
      smartPlaylist: {},
    };
    ctx = {
      db,
      loadConfig: () => config,
      saveConfig() {},
      pushLog: (entry) => logs.push(entry),
      safeMessage: (err) => String(err?.message || err),
      resolveUserPlexServerToken: (_config, user) => user,
      userHasOwnPlexToken: () => true,
      buildPlexAuthHeaders: (token, extra = {}) => ({ ...extra, 'X-Plex-Token': token }),
      requireUser(req, _res, next) {
        req.session = { user: { username: OWNER, role: 'admin', source: 'plex' } };
        next();
      },
      requireAdmin(_req, _res, next) { next(); },
      getPreviewUserId: () => '',
      resolveLocalUsers: () => [],
      normalizeStoredAvatarPath: (v) => v,
      youtubeService: {
        isConfigured: () => true,
        async getPlaylist() { return { name: 'Updated chart' }; },
        async getPlaylistItems() { return { items, total: items.length }; },
      },
    };
    service = createPlaylistService(ctx);
    ctx.playlistService = service;
    const app = express();
    app.use(express.json());
    registerApiMusic(app, ctx);
    originalFetch = global.fetch;
    global.fetch = async (input, options = {}) => {
      const url = new URL(input);
      const method = options.method || 'GET';
      const user = options.headers?.['X-Plex-Token'];
      requests.push({ user, method, path: url.pathname });
      assert.equal(url.hostname, 'plex.invalid', 'tests must never contact a live provider');
      const reply = (payload, status = 200) => new Response(JSON.stringify(payload), {
        status, headers: { 'Content-Type': 'application/json' },
      });
      if (user === failUser) return reply({}, 503);
      if (!remote.has(user)) remote.set(user, []);
      const playlists = remote.get(user);
      if (url.pathname === '/playlists' && method === 'GET') {
        return reply({
          MediaContainer: {
            Metadata: playlists.map(p => ({ ratingKey: p.id, title: p.title, playlistType: 'audio' })),
          },
        });
      }
      if (url.pathname === '/playlists' && method === 'POST') {
        const p = { id: String(1000 + requests.length), title: url.searchParams.get('title'), keys: [] };
        playlists.push(p);
        return reply({ MediaContainer: { Metadata: [{ ratingKey: p.id, title: p.title }] } });
      }
      const match = url.pathname.match(/^\/playlists\/(\d+)(\/items)?$/);
      assert.ok(match, `Unexpected provider request ${method} ${url.pathname}`);
      const p = playlists.find(p => p.id === match[1]);
      if (!p) return reply({}, 404);
      if (!match[2]) {
        if (method === 'PUT') p.title = url.searchParams.get('title');
        return reply({ MediaContainer: { Metadata: [{ ratingKey: p.id, title: p.title }] } });
      }
      if (method === 'DELETE') p.keys = [];
      if (method === 'PUT') p.keys.push(...url.searchParams.get('uri').split('/library/metadata/')[1].split(','));
      return reply({
        MediaContainer: {
          Metadata: p.keys.map(ratingKey => ({ ratingKey, type: 'track' })),
          size: p.keys.length,
        },
      });
    };
  });
  afterEach(() => {
    global.fetch = originalFetch;
    db.close();
  });

  it('refreshes every global copy on schedule without changing each user playlist id', async () => {
    items = [{ id: 'new-video', title: 'Example Artist - new', artists: [{ name: 'Example Artist' }] }];
    const result = await ctx.refreshScheduledImportedPlaylistsForUser(OWNER);
    assert.equal(result.refreshed, 1);
    for (const [i, user] of USERS.entries()) {
      assert.deepEqual(keys(user), ['global-new']);
      assert.equal(record(user).plexPlaylistId, String(100 + i));
      assert.deepEqual(remote.get(user)[0].keys, ['global-new']);
      assert.equal(record(user).importedSyncPeriod, user === OWNER ? 'weekly' : 'disabled');
    }
    assert.equal(requests.filter(r => USERS.includes(r.user) && r.method === 'POST').length, 0);
    for (const user of USERS) {
      assert.equal(requests.filter(r => r.user === user && r.method === 'DELETE').length, 1);
    }
    const recipient = await ctx.refreshScheduledImportedPlaylistsForUser(USERS[1]);
    assert.equal(recipient.refreshed, 0);
  });

  it('renames and re-shares the existing Plex copies instead of creating duplicates', async () => {
    const renamed = { ...record(OWNER), playlistTitle: 'Renamed chart' };
    await service.syncGlobalCustomPlaylist(OWNER, renamed);
    await service.syncGlobalCustomPlaylist(OWNER, renamed);
    for (const [i, user] of USERS.entries()) {
      assert.equal(record(user).plexPlaylistId, String(100 + i));
      assert.deepEqual(remote.get(user).map(p => [p.id, p.title]), [[String(100 + i), 'Renamed chart']]);
    }
    assert.equal(requests.filter(r => r.method === 'POST').length, 0);
  });

  it('creates an independent playlist for a new eligible recipient', async () => {
    saveUserPreferences(db, 'global-new-user', { userWizardCompleted: true });
    saveUserPreferences(db, 'global-incomplete', { userWizardCompleted: false });
    await service.syncGlobalCustomPlaylist(OWNER, record(OWNER));
    assert.ok(record('global-new-user').plexPlaylistId);
    assert.notEqual(record('global-new-user').plexPlaylistId, record(OWNER).plexPlaylistId);
    assert.deepEqual(keys('global-new-user'), ['global-old']);
    assert.equal(record('global-incomplete'), undefined);
  });

  it('propagates an empty refreshed global playlist to remove stale tracks', async () => {
    const result = await ctx.refreshScheduledImportedPlaylistsForUser(OWNER);
    assert.equal(result.refreshed, 1);
    for (const user of USERS) {
      assert.deepEqual(keys(user), []);
      assert.deepEqual(remote.get(user)[0].keys, []);
    }
  });

  it('does not propagate a personal playlist refresh', async () => {
    saveUserGeneratedPlaylist(db, OWNER, { ...record(OWNER), audience: 'personal' });
    items = [{ title: 'Example Artist - new', artists: [{ name: 'Example Artist' }] }];
    await ctx.refreshScheduledImportedPlaylistsForUser(OWNER);
    assert.deepEqual(keys(OWNER), ['global-new']);
    assert.deepEqual(keys(USERS[1]), ['global-old']);
    assert.ok(requests.every(r => r.user === OWNER));
  });

  it('does not change any remote copy if fetching the source fails', async () => {
    ctx.youtubeService.getPlaylistItems = async () => { throw new Error('Source unavailable'); };
    const result = await ctx.refreshScheduledImportedPlaylistsForUser(OWNER);
    assert.equal(result.failed, 1);
    assert.deepEqual(requests, []);
    for (const user of USERS) assert.deepEqual(keys(user), ['global-old']);
  });

  it('keeps a backup-only refresh off Plex and does not overwrite recipients', async () => {
    saveUserGeneratedPlaylist(db, OWNER, { ...record(OWNER), active: false, backupOnly: true });
    items = [{ title: 'Example Artist - new', artists: [{ name: 'Example Artist' }] }];
    const result = await ctx.refreshScheduledImportedPlaylistsForUser(OWNER);
    assert.equal(result.refreshed, 1);
    assert.deepEqual(keys(OWNER), ['global-new']);
    assert.deepEqual(keys(USERS[1]), ['global-old']);
    assert.deepEqual(requests, []);
  });

  it('keeps other recipients syncing and records a recipient failure', async () => {
    failUser = USERS[1];
    await service.syncGlobalCustomPlaylist(OWNER, { ...record(OWNER), playlistTitle: 'Renamed chart' });
    assert.equal(record(USERS[1]).plexPlaylistId, '101');
    assert.equal(remote.get(USERS[2])[0].title, 'Renamed chart');
    assert.ok(logs.some(l => l.action === 'import.global.sync-user' && l.message.includes(USERS[1])));
  });
});
