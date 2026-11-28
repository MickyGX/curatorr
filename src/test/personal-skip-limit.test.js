import { after, before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { unlinkSync } from 'node:fs';

import { initDb, previewGlobalPlaylist, refreshMasterTracks, getMasterTracks } from '../db.js';
import { buildPlaylistRatingKeysFromRules } from '../services/playlists.js';

const USER = 'skip-user';
const OTHER = 'skip-other';

function track(ratingKey) {
  return { ratingKey, artistName: `Artist ${ratingKey}`, trackTitle: `Song ${ratingKey}`, albumName: 'Album', libraryKey: '1', ratingCount: 10 };
}

// tier = how the last play was classified; excluded/included = skip-limit and manual flags.
function stat(db, userId, ratingKey, { tier = 'decent', excluded = 0, included = 0, manual = 0 } = {}) {
  db.prepare(`
    INSERT INTO track_stats (plex_rating_key, user_plex_id, artist_name, track_title, play_count, skip_count,
      consecutive_skips, excluded_from_smart, manually_excluded, manually_included, tier, tier_weight, last_played_at)
    VALUES (?, ?, ?, ?, 3, 1, 0, ?, ?, ?, ?, 1, ?)
  `).run(ratingKey, userId, `Artist ${ratingKey}`, `Song ${ratingKey}`, excluded, manual, included, tier, Date.now());
}

describe('excludeSkipLimited playlist rule', () => {
  let db;
  let dbPath;
  const config = { smartPlaylist: {} };
  const keys = (rules) => buildPlaylistRatingKeysFromRules(db, USER, { rules }, config).sort();
  const previewCount = (rules) => {
    const result = previewGlobalPlaylist(db, rules, USER, {}, getMasterTracks(db));
    return (result.forUser || result.average).eligibleTrackCount;
  };

  before(() => {
    dbPath = join(tmpdir(), `curatorr-skip-limit-${process.pid}-${Date.now()}.db`);
    db = initDb(dbPath);
    refreshMasterTracks(db, ['once', 'often', 'manual', 'rescued', 'fine', 'unplayed'].map(track));
    stat(db, USER, 'once', { tier: 'skip' });                              // skipped last time, under the limit
    stat(db, USER, 'often', { tier: 'skip', excluded: 1 });               // reached the skip limit
    stat(db, USER, 'manual', { excluded: 1, manual: 1 });                 // excluded on the Tracks page
    stat(db, USER, 'rescued', { tier: 'skip', excluded: 1, included: 1 }); // manually included again
    stat(db, USER, 'fine');
    stat(db, OTHER, 'fine', { excluded: 1 });
  });

  after(() => {
    db.close();
    try { unlinkSync(dbPath); } catch (_) { /* ignore */ }
  });

  it('keeps everything when the rule is off', () => {
    assert.deepEqual(keys({}), ['fine', 'manual', 'often', 'once', 'rescued', 'unplayed']);
    assert.equal(previewCount({}), 6);
  });

  it('leaves out skip-limited and hand-excluded tracks but keeps a single skip', () => {
    assert.deepEqual(keys({ excludeSkipLimited: true }), ['fine', 'once', 'rescued', 'unplayed']);
    assert.equal(previewCount({ excludeSkipLimited: true }), 4);
  });

  it('works alongside the Skip tier filter', () => {
    const rules = { excludeSkipLimited: true, trackTiers: { include: [], exclude: ['skip'] } };
    assert.deepEqual(keys(rules), ['fine', 'unplayed']);
  });

  it('average blend: any blend user who keeps skipping a track rules it out', () => {
    const rules = { excludeSkipLimited: true, blendUsers: [USER, OTHER], blendMode: 'average' };
    assert.ok(!keys(rules).includes('fine'));
    assert.ok(!keys(rules).includes('often'));
    assert.ok(keys(rules).includes('once'));
  });

  it('veto blend: vetoes repeated skips instead of a single skip when the rule is on', () => {
    const vetoOff = keys({ blendUsers: [USER, OTHER], blendMode: 'veto' });
    assert.ok(!vetoOff.includes('once'), 'without the rule a single skip still vetoes');
    const vetoOn = keys({ excludeSkipLimited: true, blendUsers: [USER, OTHER], blendMode: 'veto' });
    assert.ok(vetoOn.includes('once'));
    assert.ok(!vetoOn.includes('often'));
    assert.ok(!vetoOn.includes('fine'), "the other user's repeated skips veto too");
  });
});
