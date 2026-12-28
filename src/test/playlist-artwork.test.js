import { after, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const testDir = fs.mkdtempSync(path.join(os.tmpdir(), 'curatorr-playlist-artwork-'));
process.env.DATA_DIR = testDir;
process.env.BASE_URL = 'http://curatorr.local';

const { initDb, saveUserGeneratedPlaylist, refreshMasterTracks } = await import('../db.js');
const { savePlaylistArtworkBuffer } = await import('../services/playlist-artwork.js');
const { createPlaylistService } = await import('../services/playlists.js');

function buildAppApiUrl(base, relativePath) {
  return new URL(String(relativePath || '').replace(/^\/+/, '/'), `${String(base || '').replace(/\/+$/, '')}/`);
}

function createPngFixture() {
  return Buffer.from([
    0x89, 0x50, 0x4e, 0x47,
    0x0d, 0x0a, 0x1a, 0x0a,
    0x00, 0x00, 0x00, 0x0d,
  ]);
}

function createTestContext(db, configOverride = null) {
  return {
    db,
    loadConfig() {
      if (configOverride) return configOverride;
      return {
        mediaServer: { type: 'plex' },
        plex: { url: 'http://plex.local' },
      };
    },
    resolveUserPlexServerToken() {
      return 'plex-token';
    },
    buildPlexAuthHeaders(token, extraHeaders = {}) {
      return {
        'X-Plex-Token': String(token || ''),
        ...extraHeaders,
      };
    },
    buildAppApiUrl,
    pushLog() {},
    userHasOwnPlexToken() {
      return true;
    },
  };
}

describe('playlist artwork sync', () => {
  const originalFetch = global.fetch;
  let db;

  beforeEach(() => {
    if (db) db.close();
    const dbPath = path.join(testDir, `playlist-artwork-${Date.now()}-${Math.random().toString(36).slice(2)}.db`);
    db = initDb(dbPath);
  });

  after(() => {
    global.fetch = originalFetch;
    if (db) db.close();
    fs.rmSync(testDir, { recursive: true, force: true });
  });

  it('uploads stored playlist artwork to Plex as binary data before falling back to a URL', async () => {
    const assetName = savePlaylistArtworkBuffer(createPngFixture(), 'png', 'direct-upload', 'test');
    assert.ok(assetName);

    saveUserGeneratedPlaylist(db, 'alice', {
      playlistType: 'custom',
      playlistKey: 'custom:direct-upload',
      plexPlaylistId: 'playlist-1',
      playlistTitle: 'Direct Upload',
      artworkMode: 'auto',
      customArtworkAsset: '',
      preservedArtworkAsset: '',
      active: true,
    });

    const requests = [];
    global.fetch = async (url, options = {}) => {
      requests.push({ url: String(url || ''), options });
      return new Response('', { status: 200 });
    };

    const playlistService = createPlaylistService(createTestContext(db));
    await playlistService.updateGeneratedPlaylistArtwork('alice', 'custom:direct-upload', {
      mode: 'custom',
      customArtworkAsset: assetName,
    });

    assert.equal(requests.length, 1);
    assert.equal(requests[0].url, 'http://plex.local/library/metadata/playlist-1/posters');
    assert.equal(requests[0].options.method, 'POST');
    assert.equal(requests[0].options.headers['Content-Type'], 'image/png');
    assert.ok(Buffer.isBuffer(requests[0].options.body));
    assert.ok(requests[0].options.body.length > 0);
  });

  it('falls back to Plex url-based artwork updates when binary upload fails', async () => {
    const assetName = savePlaylistArtworkBuffer(createPngFixture(), 'png', 'fallback-upload', 'test');
    assert.ok(assetName);

    saveUserGeneratedPlaylist(db, 'alice', {
      playlistType: 'custom',
      playlistKey: 'custom:fallback-upload',
      plexPlaylistId: 'playlist-2',
      playlistTitle: 'Fallback Upload',
      artworkMode: 'auto',
      customArtworkAsset: '',
      preservedArtworkAsset: '',
      active: true,
    });

    const requests = [];
    global.fetch = async (url, options = {}) => {
      requests.push({ url: String(url || ''), options });
      if (options.method === 'POST') return new Response('', { status: 500 });
      return new Response('', { status: 200 });
    };

    const playlistService = createPlaylistService(createTestContext(db));
    await playlistService.updateGeneratedPlaylistArtwork('alice', 'custom:fallback-upload', {
      mode: 'custom',
      customArtworkAsset: assetName,
    });

    assert.equal(requests.length, 2);
    assert.equal(requests[0].url, 'http://plex.local/library/metadata/playlist-2/posters');
    assert.equal(requests[0].options.method, 'POST');
    assert.equal(requests[1].options.method, 'PUT');
    const fallbackUrl = new URL(requests[1].url);
    assert.equal(fallbackUrl.origin + fallbackUrl.pathname, 'http://plex.local/library/metadata/playlist-2/thumb');
    assert.match(fallbackUrl.searchParams.get('url') || '', /^http:\/\/curatorr\.local\/api\/music\/playlists\/artwork\//);
  });

  it('inherits changing system defaults without turning them into personal overrides', async () => {
    const firstBytes = createPngFixture();
    const secondBytes = Buffer.concat([firstBytes, Buffer.from([1])]);
    const ownBytes = Buffer.concat([firstBytes, Buffer.from([2])]);
    const first = savePlaylistArtworkBuffer(firstBytes, 'png', 'first', 'default');
    const second = savePlaylistArtworkBuffer(secondBytes, 'png', 'second', 'default');
    const own = savePlaylistArtworkBuffer(ownBytes, 'png', 'own', 'custom');
    const config = { mediaServer: { type: 'plex' }, plex: { url: 'http://plex.local' }, smartPlaylist: { defaultArtwork: { 'daily-mix': first } } };
    const service = createPlaylistService(createTestContext(db, config));
    for (const user of ['existing', 'new']) {
      saveUserGeneratedPlaylist(db, user, { playlistType: 'daily-mix', playlistKey: 'daily-mix', plexPlaylistId: user, artworkMode: 'auto', active: true });
    }
    const uploads = [];
    global.fetch = async (_, options = {}) => { uploads.push(options.body); return new Response('', { status: 200 }); };
    for (const user of ['existing', 'new']) {
      const updated = await service.updateGeneratedPlaylistArtwork(user, 'daily-mix', { mode: 'auto' });
      assert.equal(updated.artworkMode, 'auto');
      assert.equal(updated.customArtworkAsset, '');
    }
    assert.equal(uploads.length, 2);
    assert.deepEqual(uploads[0], firstBytes);
    assert.deepEqual(uploads[1], firstBytes);
    config.smartPlaylist.defaultArtwork['daily-mix'] = second;
    await service.updateGeneratedPlaylistArtwork('existing', 'daily-mix', { mode: 'auto' });
    assert.equal(uploads.length, 3);
    assert.deepEqual(uploads[2], secondBytes);
    await service.updateGeneratedPlaylistArtwork('existing', 'daily-mix', { mode: 'custom', customArtworkAsset: own });
    assert.equal(service.listGenerated('existing')[0].customArtworkAsset, own);
    assert.deepEqual(uploads[3], ownBytes);
    delete config.smartPlaylist.defaultArtwork['daily-mix'];
    await service.updateGeneratedPlaylistArtwork('new', 'daily-mix', { mode: 'auto' });
    assert.equal(uploads.length, 4, 'cleared defaults cause no further upload');
  });

  it('applies defaults through all four system sync paths for existing and new users', async () => {
    refreshMasterTracks(db, [{ ratingKey: 'rk-1', artistName: 'Artist A', trackTitle: 'Track A', albumName: 'Album A', libraryKey: '1', ratingCount: 30, addedAt: Date.now() }]);
    const bytes = createPngFixture();
    const asset = savePlaylistArtworkBuffer(bytes, 'png', 'all-systems', 'default');
    const methods = [['daily-mix', 'syncDailyMix'], ['curatorr', 'syncCuratorr'], ['crescive', 'syncCrescive'], ['curative', 'syncCurative']];
    const config = {
      mediaServer: { type: 'plex' },
      plex: { url: 'http://plex.local', machineId: 'machine-1' },
      smartPlaylist: { defaultArtwork: Object.fromEntries(methods.map(([type]) => [type, asset])) },
    };
    const uploads = [];
    let created = 0;
    global.fetch = async (url, options = {}) => {
      const target = new URL(url);
      const method = options.method || 'GET';
      if (target.pathname.endsWith('/posters') && method === 'POST') {
        uploads.push({ url: target.pathname, bytes: options.body });
        return new Response('', { status: 200 });
      }
      if (target.pathname === '/playlists' && method === 'GET') return Response.json({ MediaContainer: { Metadata: [], size: 0, totalSize: 0 } });
      if (target.pathname === '/playlists' && method === 'POST') return Response.json({ MediaContainer: { Metadata: [{ ratingKey: `created-${++created}` }] } });
      if (/^\/playlists\/[^/]+\/items$/.test(target.pathname) && method === 'GET') return Response.json({ MediaContainer: { Metadata: [{ ratingKey: 'rk-1' }], size: 1, totalSize: 1 } });
      if (/^\/playlists\/[^/]+$/.test(target.pathname) && method === 'GET') return Response.json({ MediaContainer: { Metadata: [{ ratingKey: target.pathname.split('/').pop() }] } });
      if (/^\/playlists\/[^/]+(?:\/items)?$/.test(target.pathname) && ['PUT', 'DELETE'].includes(method)) return new Response('', { status: 200 });
      throw new Error(`Unexpected fetch: ${method} ${url}`);
    };
    const service = createPlaylistService(createTestContext(db, config));
    for (const [type, method] of methods) {
      saveUserGeneratedPlaylist(db, 'existing', { playlistType: type, playlistKey: type, plexPlaylistId: `existing-${type}`, artworkMode: 'auto', active: true });
      for (const user of ['existing', 'new']) {
        await service[method](user);
        const row = service.listGenerated(user).find(entry => entry.playlistKey === type);
        assert.ok(row?.plexPlaylistId, `${user}/${type} synced`);
        assert.equal(row.artworkMode, 'auto');
        assert.equal(row.customArtworkAsset, '');
        assert.ok(uploads.some(entry => entry.url === `/library/metadata/${row.plexPlaylistId}/posters`), `${user}/${type} uploaded its default`);
      }
    }
    assert.equal(created, 4);
    assert.equal(uploads.length, 8);
    for (const upload of uploads) assert.deepEqual(upload.bytes, bytes);
  });
});
