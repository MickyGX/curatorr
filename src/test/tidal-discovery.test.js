import { test, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';
import { createTidalService } from '../services/tidal.js';
const originalFetch = globalThis.fetch;
afterEach(() => { globalThis.fetch = originalFetch; });
const owned = { id: 'owned', type: 'playlists', attributes: { name: 'My playlist' } };
const saved = { id: 'saved', type: 'playlists', attributes: { name: 'Christmas Music' } };

test('TIDAL merges paginated saved playlists with owned playlists without duplicates or false ownership', async () => {
  globalThis.fetch = async input => {
    const url = new URL(input);
    assert.equal(url.searchParams.get('countryCode'), 'GB');
    if (url.pathname === '/v2/playlists') return Response.json({ data: [owned] });
    assert.equal(url.pathname, '/v2/userCollectionPlaylists/me/relationships/items');
    assert.equal(url.searchParams.get('include'), 'items');
    if (!url.searchParams.has('page[cursor]')) return Response.json({ data: [{ id: 'owned', type: 'playlists' }], links: { next: { href: '/v2/userCollectionPlaylists/me/relationships/items?page%5Bcursor%5D=two' } } });
    return Response.json({ data: [{ id: 'saved', type: 'playlists' }], included: [saved] });
  };
  const result = await createTidalService().listCurrentUserPlaylists('token', { countryCode: 'GB', ownerName: 'Me' });
  assert.deepEqual(result.map(p => [p.id, p.name, p.ownerName]), [['owned', 'My playlist', 'Me'], ['saved', 'Christmas Music', '']]);
  assert.equal(result.collectionWarning, '');
});

test('TIDAL resolves saved relationship references when included metadata is absent and fetches afresh', async () => {
  let generation = 0;
  globalThis.fetch = async input => {
    const url = new URL(input);
    if (url.pathname === '/v2/playlists') { generation++; return Response.json({ data: [] }); }
    if (url.pathname.includes('userCollectionPlaylists')) return Response.json({ data: [{ id: 'saved', type: 'playlists' }] });
    assert.equal(url.pathname, '/v2/playlists/saved');
    return Response.json({ data: { ...saved, attributes: { name: 'Saved ' + generation } } });
  };
  const service = createTidalService();
  assert.equal((await service.listCurrentUserPlaylists('token'))[0].name, 'Saved 1');
  assert.equal((await service.listCurrentUserPlaylists('token'))[0].name, 'Saved 2');
});

test('TIDAL preserves owned playlists and explains denied saved-playlist access', async () => {
  globalThis.fetch = async input => new URL(input).pathname === '/v2/playlists'
    ? Response.json({ data: [owned] }) : Response.json({ errors: [{ detail: 'Forbidden' }] }, { status: 403 });
  const result = await createTidalService().listCurrentUserPlaylists('token');
  assert.deepEqual(result.map(p => p.id), ['owned']);
  assert.match(result.collectionWarning, /Showing owned playlists only/);
});

test('TIDAL surfaces collection authentication and server errors rather than claiming a complete list', async () => {
  for (const status of [401, 500]) {
    globalThis.fetch = async input => new URL(input).pathname === '/v2/playlists'
      ? Response.json({ data: [owned] }) : Response.json({ errors: [{ detail: 'Unavailable' }] }, { status });
    await assert.rejects(createTidalService().listCurrentUserPlaylists('token'), err => err.status === status);
  }
});

function browserContext(fetch) {
  const source = fs.readFileSync(new URL('../views/playlists.ejs', import.meta.url), 'utf8');
  const start = source.indexOf('    function loadImportTidalSources()');
  const end = source.indexOf('    function renderImportTidalSources()', start);
  const elements = { importTidalRefresh: { disabled: false }, importTidalWarning: {}, importSpotifyStatus: {} };
  let renders = 0;
  const ctx = vm.createContext({ fetch, document: { getElementById: id => elements[id] }, _importSourceTab: 'tidal', _importTidalSources: [], renderImportTidalSources: () => { renders++; } });
  vm.runInContext(source.slice(start, end), ctx);
  return { ctx, elements, renders: () => renders };
}

test('manual TIDAL refresh fetches again, updates the list and disables overlapping requests', async () => {
  let resolve;
  let calls = 0;
  const { ctx, elements, renders } = browserContext((url, options) => {
    assert.equal(url, '/api/music/import/tidal/playlists');
    assert.equal(options.cache, 'no-store');
    calls++;
    return new Promise(done => { resolve = () => done(Response.json({ ok: true, playlists: [{ id: String(calls), name: 'New playlist' }], warning: 'Collection warning' })); });
  });
  const first = ctx.loadImportTidalSources();
  assert.equal(elements.importTidalRefresh.disabled, true);
  ctx.loadImportTidalSources();
  assert.equal(calls, 1);
  resolve(); await first;
  assert.equal(elements.importTidalRefresh.disabled, false);
  assert.equal(elements.importTidalWarning.textContent, 'Collection warning');
  const second = ctx.loadImportTidalSources(); resolve(); await second;
  assert.equal(calls, 2);
  assert.equal(ctx._importTidalSources[0].id, '2');
  assert.equal(renders(), 2);
});

test('manual TIDAL refresh reports errors and restores the button for retry', async () => {
  const { ctx, elements } = browserContext(async () => { throw new Error('Network failed'); });
  await ctx.loadImportTidalSources();
  assert.match(elements.importSpotifyStatus.textContent, /Network failed/);
  assert.equal(elements.importTidalRefresh.disabled, false);
  assert.equal(elements.importTidalRefresh.textContent, 'Refresh TIDAL Playlists');
});
