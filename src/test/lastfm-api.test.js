import { afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { unlinkSync } from 'node:fs';

import { initDb, saveArtistTags, getArtistTagMap } from '../db.js';
import {
  LASTFM_KEY_REJECTED_MESSAGE,
  clearLastfmKeyRejection,
  getLastfmKeyRejection,
  isLastfmKeyRejected,
  lastfmRequest,
} from '../services/lastfm-api.js';
import { syncLastfmTags } from '../services/lastfm-tags.js';

const realFetch = globalThis.fetch;
let calls = [];

function mockFetch(handler) {
  calls = [];
  globalThis.fetch = async (url) => {
    const parsed = new URL(url);
    calls.push(parsed);
    const { status = 200, body } = handler(parsed);
    return new Response(typeof body === 'string' ? body : JSON.stringify(body), {
      status,
      headers: { 'Content-Type': 'application/json' },
    });
  };
}

beforeEach(() => clearLastfmKeyRejection());
afterEach(() => { globalThis.fetch = realFetch; });

describe('lastfmRequest', () => {
  it('returns the body and sends key, format and params', async () => {
    mockFetch(() => ({ body: { toptags: { tag: [] } } }));
    const body = await lastfmRequest('k1', { method: 'artist.getTopTags', artist: 'Low', from: undefined });
    assert.deepEqual(body, { toptags: { tag: [] } });
    assert.equal(calls[0].searchParams.get('api_key'), 'k1');
    assert.equal(calls[0].searchParams.get('format'), 'json');
    assert.equal(calls[0].searchParams.get('artist'), 'Low');
    assert.equal(calls[0].searchParams.has('from'), false);
  });

  it('treats an error body on HTTP 200 as an error', async () => {
    mockFetch(() => ({ body: { error: 6, message: 'The artist you supplied could not be found' } }));
    await assert.rejects(lastfmRequest('k1', { method: 'artist.getTopTags' }), (err) => {
      assert.equal(err.code, 6);
      assert.equal(isLastfmKeyRejected(err), false);
      return true;
    });
    assert.equal(getLastfmKeyRejection('k1'), '');
  });

  for (const [code, message] of [[10, 'Invalid API key - You must be granted a valid key by last.fm'], [26, 'Suspended API key']]) {
    it(`flags error ${code} as a rejected key and stops calling Last.fm`, async () => {
      mockFetch(() => ({ status: 403, body: { error: code, message } }));
      await assert.rejects(lastfmRequest('k1', {}), (err) => isLastfmKeyRejected(err) && err.message === LASTFM_KEY_REJECTED_MESSAGE);
      assert.equal(getLastfmKeyRejection('k1'), LASTFM_KEY_REJECTED_MESSAGE);
      await assert.rejects(lastfmRequest('k1', {}), (err) => isLastfmKeyRejected(err));
      assert.equal(calls.length, 1, 'second call is answered from the rejection cache');
      assert.equal(getLastfmKeyRejection('other-key'), '');
    });
  }

  it('flags an unknown code whose message mentions Pro', async () => {
    mockFetch(() => ({ status: 403, body: { error: 30, message: 'API access requires a Last.fm Pro subscription' } }));
    await assert.rejects(lastfmRequest('k1', {}), (err) => isLastfmKeyRejected(err));
  });

  it('does not flag a private-history error as a key problem', async () => {
    mockFetch(() => ({ status: 403, body: { error: 17, message: 'Login: User required to be logged in' } }));
    await assert.rejects(lastfmRequest('k1', {}), (err) => !isLastfmKeyRejected(err));
    assert.equal(getLastfmKeyRejection('k1'), '');
  });

  it('reports a plain HTTP failure without flagging the key', async () => {
    mockFetch(() => ({ status: 503, body: '<html>down</html>' }));
    await assert.rejects(lastfmRequest('k1', {}), /HTTP 503/);
    assert.equal(getLastfmKeyRejection('k1'), '');
  });

  it('tries again after the rejection is cleared', async () => {
    mockFetch(() => ({ status: 403, body: { error: 10, message: 'Invalid API key' } }));
    await assert.rejects(lastfmRequest('k1', {}));
    clearLastfmKeyRejection();
    mockFetch(() => ({ body: { ok: 1 } }));
    assert.deepEqual(await lastfmRequest('k1', {}), { ok: 1 });
  });
});

describe('syncLastfmTags', () => {
  let db;
  let dbPath;
  let logs;

  beforeEach(() => {
    dbPath = join(tmpdir(), `curatorr-lastfm-tags-${process.pid}-${Date.now()}.db`);
    db = initDb(dbPath);
    for (const [key, artist] of [['1', 'Alpha'], ['2', 'Beta'], ['3', 'Gamma']]) {
      db.prepare('INSERT INTO master_tracks (rating_key, artist_name, track_title) VALUES (?, ?, ?)').run(key, artist, `Song ${key}`);
    }
    saveArtistTags(db, 'Alpha', ['shoegaze']);
    saveArtistTags(db, 'Beta', ['dream pop']);
    logs = [];
  });

  afterEach(() => {
    db.close();
    try { unlinkSync(dbPath); } catch (_) { /* ignore */ }
  });

  const ctx = () => ({
    db,
    loadConfig: () => ({ discovery: { lastfmApiKey: 'k1' } }),
    pushLog: (entry) => logs.push(entry),
    safeMessage: (err) => String(err?.message || err),
  });

  it('keeps existing tags when Last.fm rejects the key', async () => {
    mockFetch(() => ({ status: 403, body: { error: 10, message: 'Invalid API key' } }));
    await syncLastfmTags(ctx());
    const tags = getArtistTagMap(db);
    assert.deepEqual(tags.get('alpha'), ['shoegaze']);
    assert.deepEqual(tags.get('beta'), ['dream pop']);
    assert.ok(logs.some((l) => l.action === 'tag.sync.key_rejected' && l.message.includes('Pro')));
  });

  it('keeps existing tags on other Last.fm errors', async () => {
    mockFetch(() => ({ body: { error: 29, message: 'Rate limit exceeded' } }));
    await syncLastfmTags(ctx());
    assert.deepEqual(getArtistTagMap(db).get('alpha'), ['shoegaze']);
  });

  it('saves tags, and clears them for artists Last.fm does not know', async () => {
    mockFetch((url) => (url.searchParams.get('artist') === 'Beta'
      ? { body: { error: 6, message: 'The artist you supplied could not be found' } }
      : { body: { toptags: { tag: [{ name: 'Post-Rock', count: 100 }, { name: 'rare', count: 2 }] } } }));
    await syncLastfmTags(ctx());
    const tags = getArtistTagMap(db);
    assert.deepEqual(tags.get('alpha'), ['post-rock']);
    assert.deepEqual(tags.get('beta'), []);
    assert.deepEqual(tags.get('gamma'), ['post-rock']);
  });
});
