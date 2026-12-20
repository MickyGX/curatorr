import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import * as adapter from '../services/media-servers/navidrome.js';
import { getAdapter, getConfiguredCredential, getConfiguredUrl, getConfiguredLibraryKeys } from '../services/media-servers/index.js';
const originalFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = originalFetch; });
const auth = username => JSON.stringify({ username, salt: 'salt', token: 'token-' + username });
const ok = data => Response.json({ 'subsonic-response': { status: 'ok', version: '1.16.1', ...data } });

test('Navidrome is registered and resolves only its own configuration', () => {
  const config = { mediaServer: { type: 'navidrome' }, navidrome: { url: 'http://nd.test', apiKey: auth('admin'), libraries: ['2'] }, plex: { token: 'wrong' } };
  assert.equal(getAdapter('navidrome'), adapter);
  assert.equal(getConfiguredCredential(config), config.navidrome.apiKey);
  assert.equal(getConfiguredUrl(config), 'http://nd.test');
  assert.deepEqual(getConfiguredLibraryKeys(config), ['2']);
});

test('Navidrome signs in using a salted token and never transmits the raw password', async () => {
  globalThis.fetch = async (url, options) => {
    assert.equal(String(url), 'https://nd.test/music/rest/getUser.view');
    const p = options.body;
    assert.equal(options.method, 'POST');
    assert.equal(p.get('u'), 'alice');
    assert.equal(p.has('p'), false);
    assert.equal(p.get('t'), createHash('md5').update('secret' + p.get('s')).digest('hex'));
    assert.ok(!String(options.body).includes('secret'));
    return ok({ user: { username: 'alice', adminRole: false } });
  };
  const result = await adapter.authenticate('https://nd.test/music', 'alice', 'secret');
  assert.equal(result.userId, 'alice');
  assert.equal(result.isAdmin, false);
  assert.ok(!result.token.includes('secret'));
});

test('Navidrome rejects HTTP-200 API errors and redacts upstream credential-bearing errors', async () => {
  globalThis.fetch = async () => Response.json({ 'subsonic-response': { status: 'failed', error: { code: 40, message: 'secret-token' } } });
  await assert.rejects(adapter.verifyConnection('http://nd.test', auth('admin')), err => /code 40/.test(err.message) && !err.message.includes('secret-token'));
});

test('Navidrome scans each selected folder across pages and normalises tracks', async () => {
  const offsets = [];
  globalThis.fetch = async (_url, { body }) => {
    const offset = Number(body.get('songOffset'));
    offsets.push([body.get('musicFolderId'), offset]);
    const count = offset === 0 ? 500 : 1;
    return ok({ searchResult3: { song: Array.from({ length: count }, (_, n) => ({ id: String(offset + n), title: 'Song', artist: 'Artist', album: 'Album', duration: 42, path: '/music/song.flac', musicBrainzId: 'mbid' })) } });
  };
  const tracks = await adapter.getLibraryTracks('http://nd.test', auth('admin'), ['2']);
  assert.equal(tracks.length, 501);
  assert.deepEqual(offsets, [['2', 0], ['2', 500]]);
  assert.equal(tracks[500].ratingKey, '500');
  assert.equal(tracks[0].durationMs, 42000);
  assert.equal(tracks[0].libraryKey, '2');
});

test('Navidrome playlist writes use the actual user credential, never admin impersonation', async () => {
  const bundle = adapter.saveUserCredential(auth('admin'), auth('alice'));
  const calls = [];
  globalThis.fetch = async (url, { body }) => {
    calls.push(new URL(url).pathname);
    assert.equal(body.get('u'), 'alice');
    if (String(url).includes('getPlaylists')) return ok({ playlists: { playlist: [{ id: 'other', name: 'Mix', owner: 'bob' }] } });
    if (String(url).includes('getPlaylist.')) return ok({ playlist: { id: 'mine', owner: 'alice' } });
    if (body.has('playlistId')) assert.deepEqual(body.getAll('songId'), ['a', 'b', 'a']);
    return ok({ playlist: { id: 'mine', owner: 'alice' } });
  };
  assert.deepEqual(await adapter.ensurePlaylist('http://nd.test', bundle, 'alice', 'Mix'), { playlistId: 'mine', created: true });
  await adapter.replacePlaylistItems('http://nd.test', bundle, 'mine', ['a', 'b', 'a'], 'alice');
  assert.equal(calls.filter(p => p.includes('createPlaylist')).length, 2);
  await assert.rejects(adapter.ensurePlaylist('http://nd.test', bundle, 'bob', 'Mix'), /Sign in/);
});

test('Navidrome refuses to change another users playlist', async () => {
  let calls = 0;
  globalThis.fetch = async () => { calls++; return ok({ playlist: { owner: 'bob' } }); };
  await assert.rejects(adapter.replacePlaylistItems('http://nd.test', auth('alice'), 'other', [], 'alice'), /another/);
  assert.equal(calls, 1);
});

test('Navidrome normalises now-playing entries for the session poller', async () => {
  globalThis.fetch = async () => ok({ nowPlaying: { entry: [{ id: 'song', username: 'alice', title: 'Song', artist: 'Artist', duration: 60, playerId: 3 }] } });
  const [session] = await adapter.getActiveSessions('http://nd.test', auth('admin'));
  assert.equal(session.username, 'alice');
  assert.equal(session.itemId, 'song');
  assert.equal(session.durationMs, 60000);
});


test('Navidrome personal playlist sync uses the adapter through the real playlist service', async () => {
  const fs = await import('node:fs');
  const os = await import('node:os');
  const path = await import('node:path');
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'curatorr-navidrome-'));
  const oldDataDir = process.env.DATA_DIR;
  process.env.DATA_DIR = dir;
  const { initDb, refreshMasterTracks } = await import('../db.js');
  const { createPlaylistService } = await import('../services/playlists.js');
  const db = initDb(':memory:');
  try {
    refreshMasterTracks(db, [{ ratingKey: 'a', artistName: 'Artist', trackTitle: 'Song', albumName: 'Album', libraryKey: '1', durationMs: 60000 }]);
    const bundle = adapter.saveUserCredential(auth('admin'), auth('alice'));
    const config = { mediaServer: { type: 'navidrome' }, navidrome: { url: 'http://nd.test', apiKey: bundle }, smartPlaylist: {} };
    let written = [];
    globalThis.fetch = async (url, { body }) => {
      if (String(url).includes('getUsers')) return ok({ users: { user: [{ username: 'alice' }] } });
      assert.equal(body.get('u'), 'alice');
      if (String(url).includes('getPlaylists')) return ok({ playlists: { playlist: [] } });
      if (String(url).includes('getPlaylist.')) return ok({ playlist: { id: 'mine', owner: 'alice' } });
      if (body.has('playlistId')) written = body.getAll('songId');
      return ok({ playlist: { id: 'mine', owner: 'alice' } });
    };
    const service = createPlaylistService({ db, loadConfig: () => config, pushLog() {} });
    const result = await service.syncPersonalPlaylist('alice', { id: 'mix', name: 'Mix', rules: { maxTracks: 2 } });
    assert.equal(result.trackCount, 1);
    assert.deepEqual(written, ['a']);
  } finally {
    db.close();
    if (oldDataDir === undefined) delete process.env.DATA_DIR; else process.env.DATA_DIR = oldDataDir;
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('Navidrome administrator replacement uses the new account and preserves user credentials', async () => {
  const prior = adapter.saveUserCredential(auth('old-admin'), auth('alice'));
  const replacement = adapter.replaceAdminCredential(prior, auth('new-admin'));
  globalThis.fetch = async (_url, { body }) => {
    assert.equal(body.get('u'), 'new-admin');
    return ok({ musicFolders: { musicFolder: [{ id: 1, name: 'Music' }] } });
  };
  assert.equal((await adapter.getLibraries('http://nd.test', replacement))[0].key, '1');
  const parsed = JSON.parse(replacement);
  assert.equal(parsed.username, 'new-admin');
  assert.equal(parsed.users.alice.username, 'alice');
});

test('Navidrome empty replacement removes all entry indices in descending batches', async () => {
  const removed = [];
  globalThis.fetch = async (url, { body }) => {
    if (String(url).includes('getPlaylist.')) return ok({ playlist: { owner: 'alice', entry: Array.from({ length: 205 }, (_, id) => ({ id: 'song-' + id })) } });
    assert.ok(String(url).includes('updatePlaylist'));
    assert.equal(body.get('playlistId'), 'mine');
    removed.push(body.getAll('songIndexToRemove').map(Number));
    return ok({});
  };
  await adapter.replacePlaylistItems('http://nd.test', auth('alice'), 'mine', [], 'alice');
  assert.deepEqual(removed.map(batch => batch.length), [100, 100, 5]);
  assert.deepEqual(removed.flat(), Array.from({ length: 205 }, (_, i) => 204 - i));
});
