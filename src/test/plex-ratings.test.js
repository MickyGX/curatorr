import { after, afterEach, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { unlinkSync } from 'node:fs';

import {
  getMasterTracks,
  getUserTrackRatingMap,
  initDb,
  previewGlobalPlaylist,
  refreshMasterTracks,
  replaceUserTrackRatings,
  setUserTrackRating,
  trackRatingFilterValue,
} from '../db.js';
import { buildPlaylistRatingKeysFromRules } from '../services/playlists.js';
import { groupTokensByUser, resolveAccountName, runPlexRatingSync } from '../services/plex-rating-sync.js';

const realFetch = globalThis.fetch;

function track(ratingKey) {
  return { ratingKey, artistName: `Artist ${ratingKey}`, trackTitle: `Song ${ratingKey}`, albumName: 'Album', libraryKey: '3', ratingCount: 10 };
}

function openDb(label) {
  const dbPath = join(tmpdir(), `curatorr-ratings-${label}-${process.pid}-${Date.now()}.db`);
  return { db: initDb(dbPath), dbPath };
}

function closeDb({ db, dbPath }) {
  db.close();
  try { unlinkSync(dbPath); } catch (_) { /* ignore */ }
}

describe('track rating helpers', () => {
  it('maps Plex 0-10 ratings to star values', () => {
    assert.equal(trackRatingFilterValue(undefined), 'unrated');
    assert.equal(trackRatingFilterValue(0), 'unrated');
    assert.equal(trackRatingFilterValue(1), '1');
    assert.equal(trackRatingFilterValue(2), '1');
    assert.equal(trackRatingFilterValue(3), '2');
    assert.equal(trackRatingFilterValue(8), '4');
    assert.equal(trackRatingFilterValue(10), '5');
  });

  it('replaces a user\'s ratings and applies single changes', () => {
    const handle = openDb('helpers');
    try {
      const { db } = handle;
      replaceUserTrackRatings(db, 'alice', [{ ratingKey: 'a', rating: 10 }, { ratingKey: 'b', rating: 2 }, { ratingKey: 'c', rating: 0 }]);
      assert.deepEqual([...getUserTrackRatingMap(db, 'alice')].sort(), [['a', 10], ['b', 2]]);
      replaceUserTrackRatings(db, 'alice', [{ ratingKey: 'a', rating: 8 }]);
      assert.deepEqual([...getUserTrackRatingMap(db, 'alice')], [['a', 8]], 'tracks no longer rated become unrated');
      setUserTrackRating(db, 'alice', 'b', 4);
      setUserTrackRating(db, 'alice', 'a', -1);
      assert.deepEqual([...getUserTrackRatingMap(db, 'alice')], [['b', 4]]);
    } finally {
      closeDb(handle);
    }
  });
});

describe('userRatings playlist rule', () => {
  let handle;
  const keys = (rules, userId = 'alice') => buildPlaylistRatingKeysFromRules(handle.db, userId, { rules }, { smartPlaylist: {} }).sort();
  const previewCount = (rules) => {
    const result = previewGlobalPlaylist(handle.db, rules, 'alice', {}, getMasterTracks(handle.db));
    return (result.forUser || result.average).eligibleTrackCount;
  };

  before(() => {
    handle = openDb('rule');
    refreshMasterTracks(handle.db, ['loved', 'good', 'disliked', 'meh', 'none'].map(track));
    replaceUserTrackRatings(handle.db, 'alice', [
      { ratingKey: 'loved', rating: 10 },
      { ratingKey: 'good', rating: 8 },
      { ratingKey: 'disliked', rating: 2 },
      { ratingKey: 'meh', rating: 4 },
    ]);
    replaceUserTrackRatings(handle.db, 'bob', [{ ratingKey: 'none', rating: 2 }]);
  });

  after(() => closeDb(handle));

  it('excluding low ratings keeps unrated tracks', () => {
    const rules = { userRatings: { include: [], exclude: ['1', '2'] } };
    assert.deepEqual(keys(rules), ['good', 'loved', 'none']);
    assert.equal(previewCount(rules), 3);
  });

  it('can include only liked tracks, or only unrated ones', () => {
    assert.deepEqual(keys({ userRatings: { include: ['5'], exclude: [] } }), ['loved']);
    assert.deepEqual(keys({ userRatings: { include: ['unrated'], exclude: [] } }), ['none']);
    assert.equal(previewCount({ userRatings: { include: ['4', '5'], exclude: [] } }), 2);
  });

  it('uses each user\'s own ratings', () => {
    assert.deepEqual(keys({ userRatings: { include: [], exclude: ['1'] } }, 'bob'), ['disliked', 'good', 'loved', 'meh']);
  });

  it('average blends use the mean rating of the users who rated a track', () => {
    const rules = { userRatings: { include: [], exclude: ['1'] }, blendUsers: ['alice', 'bob'], blendMode: 'average' };
    // disliked: alice 2 (1 star); none: bob 2 (1 star). Both excluded.
    assert.deepEqual(keys(rules), ['good', 'loved', 'meh']);
  });
});

describe('Plex Rating Sync', () => {
  afterEach(() => { globalThis.fetch = realFetch; });

  it('groups stored identifiers by token and matches them to Plex accounts', () => {
    const groups = groupTokensByUser({ alice: 't1', 'alice@example.test': 't1', 111: 't1', bob: 't2', '': 't3', carol: '' });
    assert.deepEqual([...groups.keys()], ['t1', 't2']);
    const accounts = [{ id: '1', name: 'Owner' }, { id: '111', name: 'Alice' }, { id: '222', name: 'bob' }];
    assert.equal(resolveAccountName(groups.get('t1'), accounts), 'Alice');
    assert.equal(resolveAccountName(groups.get('t2'), accounts), 'bob');
    assert.equal(resolveAccountName(new Set(['someone']), accounts), '');
    assert.equal(resolveAccountName(new Set(), accounts, { isOwner: true }), 'Owner');
  });

  it('stores each user\'s ratings under their Plex account name, using their own token', async () => {
    const handle = openDb('sync');
    const logs = [];
    try {
      const { db } = handle;
      replaceUserTrackRatings(db, 'bob', [{ ratingKey: 'old', rating: 6 }]);
      const ratingsByToken = {
        admin: [{ ratingKey: 'o1', userRating: 10, lastRatedAt: 1700000000 }],
        alice: [{ ratingKey: 'a1', userRating: 8 }, { ratingKey: 'a2', userRating: 2 }],
      };
      const requests = [];
      globalThis.fetch = async (url, options) => {
        const parsed = new URL(url);
        const token = options.headers['X-Plex-Token'];
        requests.push({ path: parsed.pathname, token, search: String(url) });
        if (parsed.pathname === '/accounts') {
          return Response.json({ MediaContainer: { Account: [{ id: 1, name: 'Owner' }, { id: 111, name: 'Alice' }, { id: 222, name: 'bob' }] } });
        }
        if (token === 'bob-expired') return new Response('', { status: 401 });
        return Response.json({ MediaContainer: { Metadata: ratingsByToken[token] || [] } });
      };
      const result = await runPlexRatingSync({
        db,
        loadConfig: () => ({
          mediaServer: { type: 'plex' },
          plex: {
            url: 'http://plex.local:32400',
            token: 'admin',
            libraries: ['3'],
            userServerTokens: { owner: 'admin', alice: 'alice', 111: 'alice', bob: 'bob-expired' },
          },
        }),
        pushLog: (entry) => logs.push(entry),
        safeMessage: (err) => String(err?.message || err),
      });
      assert.equal(result.users, 2);
      assert.equal(result.failed, 1);
      assert.deepEqual([...getUserTrackRatingMap(db, 'Owner')], [['o1', 10]]);
      assert.deepEqual([...getUserTrackRatingMap(db, 'Alice')].sort(), [['a1', 8], ['a2', 2]]);
      assert.deepEqual([...getUserTrackRatingMap(db, 'bob')], [['old', 6]], 'a failed user keeps stored ratings');
      const libraryCalls = requests.filter((r) => r.path === '/library/sections/3/all');
      assert.ok(libraryCalls.every((r) => r.search.includes('userRating>>=0')));
      assert.ok(libraryCalls.some((r) => r.token === 'alice'), 'reads with the user\'s own token');
    } finally {
      closeDb(handle);
    }
  });

  it('skips when the media server is not Plex', async () => {
    const result = await runPlexRatingSync({
      db: null,
      loadConfig: () => ({ mediaServer: { type: 'jellyfin' } }),
      pushLog: () => {},
      safeMessage: String,
    });
    assert.equal(result.users, 0);
    assert.match(result.message, /not configured/);
  });
});
