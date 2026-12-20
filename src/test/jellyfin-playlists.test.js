import { afterEach, test } from 'node:test';
import assert from 'node:assert/strict';
import { replacePlaylistItems } from '../services/media-servers/jellyfin.js';

const originalFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = originalFetch; });

function server({ readStatus = 200, deleteStatus = 204, missingEntryId = false, initialTracks = ['a', 'a', 'b'], failReadAt = Infinity, failDeleteAt = Infinity } = {}) {
  let entries = initialTracks.map((Id, n) => ({ Id, PlaylistItemId: 'entry-' + n }));
  let sequence = entries.length;
  let deleteCount = 0;
  const calls = [];
  globalThis.fetch = async (input, options = {}) => {
    const url = new URL(input);
    const method = options.method || 'GET';
    calls.push({ method, url });
    assert.equal(url.pathname, '/Playlists/playlist/Items');
    if (method === 'GET') {
      if (readStatus !== 200) return new Response(null, { status: readStatus });
      // A server-side page cap also exercises collecting before deleting.
      const start = Number(url.searchParams.get('StartIndex') || 0);
      if (start >= failReadAt) return new Response(null, { status: 500 });
      const page = entries.slice(start, start + 2);
      return Response.json({ Items: missingEntryId ? page.map(({ Id }) => ({ Id })) : page, TotalRecordCount: entries.length });
    }
    if (method === 'DELETE') {
      if (++deleteCount === failDeleteAt) return new Response(null, { status: 500 });
      if (deleteStatus !== 204) return new Response(null, { status: deleteStatus });
      const ids = url.searchParams.get('EntryIds').split(',');
      assert.ok(ids.every(id => id.startsWith('entry-')), 'delete playlist entry IDs, not track IDs');
      entries = entries.filter(item => !ids.includes(item.PlaylistItemId));
      return new Response(null, { status: 204 });
    }
    assert.equal(method, 'POST');
    assert.equal(url.searchParams.get('UserId'), 'user');
    entries.push(...url.searchParams.get('Ids').split(',').map(Id => ({ Id, PlaylistItemId: 'entry-' + sequence++ })));
    return new Response(null, { status: 204 });
  };
  return { calls, tracks: () => entries.map(item => item.Id) };
}

test('Jellyfin repeated replacement removes existing duplicates and preserves requested order', async () => {
  const state = server();
  for (let n = 0; n < 3; n++) {
    await replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['b', 'a'], 'user');
    assert.deepEqual(state.tracks(), ['b', 'a']);
  }
  assert.ok(state.calls.filter(call => call.method === 'GET').every(call => call.url.searchParams.get('UserId') === 'user'));
});

for (const readStatus of [401, 500]) {
  test('Jellyfin does not append when reading existing entries fails: ' + readStatus, async () => {
    const state = server({ readStatus });
    await assert.rejects(replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['a'], 'user'), /read.*HTTP/i);
    assert.deepEqual(state.calls.map(call => call.method), ['GET']);
  });
}

test('Jellyfin does not append after a failed clear', async () => {
  const state = server({ deleteStatus: 403 });
  await assert.rejects(replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['a'], 'user'), /clear.*HTTP/i);
  assert.ok(!state.calls.some(call => call.method === 'POST'));
  assert.deepEqual(state.tracks(), ['a', 'a', 'b']);
});

test('Jellyfin refuses track IDs as a substitute for playlist entry IDs', async () => {
  const state = server({ missingEntryId: true });
  await assert.rejects(replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['a'], 'user'), /entry ID/i);
  assert.ok(state.calls.every(call => call.method === 'GET'));
});

test('Jellyfin can clear a playlist without adding tracks', async () => {
  const state = server();
  await replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', [], 'user');
  assert.deepEqual(state.tracks(), []);
  assert.ok(!state.calls.some(call => call.method === 'POST'));
});

test('Jellyfin leaves all entries untouched if a later read page fails', async () => {
  const state = server({ failReadAt: 2 });
  await assert.rejects(replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['a'], 'user'), /read.*HTTP/i);
  assert.deepEqual(state.tracks(), ['a', 'a', 'b']);
  assert.ok(state.calls.every(call => call.method === 'GET'));
});

test('Jellyfin stops before appending if a later delete batch fails', async () => {
  const state = server({ initialTracks: Array(205).fill('a'), failDeleteAt: 2 });
  await assert.rejects(replacePlaylistItems('http://jellyfin.test', 'key', 'playlist', ['b'], 'user'), /clear.*HTTP/i);
  const deletes = state.calls.filter(call => call.method === 'DELETE');
  assert.equal(deletes.length, 2);
  assert.ok(deletes.every(call => call.url.searchParams.get('EntryIds').split(',').length === 100));
  assert.equal(state.tracks().length, 105);
  assert.ok(!state.calls.some(call => call.method === 'POST'));
});
