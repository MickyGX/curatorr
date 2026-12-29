import test from 'node:test';
import assert from 'node:assert/strict';
import {initDb} from '../db.js';
import {getPlaylistInsights} from '../services/playlist-insights.js';

test('playlist ratings include behavioural tiers while preserving explicit ratings and listener scope', () => {
  const db = initDb(':memory:');
  try {
    db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key) VALUES (?,?)').run('owner','mix');
    const track = db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key) VALUES (?,?,?)');
    const stats = db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,tier,play_count,skip_count,excluded_from_smart) VALUES (?,?,?,?,?,?)');
    for (const [key,tier,plays,skips,excluded] of [
      ['played','curatorr',3,0,0], ['skipped','curatorr',3,1,0],
      ['explicit','belter',0,4,0], ['excluded','belter',9,0,1], ['new','curatorr',0,0,0],
    ]) {
      track.run('owner','mix',key);
      stats.run(key,'listener',tier,plays,skips,excluded);
    }
    stats.run('new','other','belter',99,0,0);
    const data = getPlaylistInsights(db,'owner','mix','listener');
    assert.deepEqual(data.tiers, {belter:1,decent:1,'half-decent':1,skip:1,unranked:1});
    assert.equal(data.rated,4);
    assert.equal(data.blendedRating,5);
  } finally { db.close(); }
});
test('playlist insights enforce ownership and count non-skipped listening per selected listener',()=>{
 const db=initDb(':memory:');try{
 db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key,playlist_title) VALUES (?,?,?)').run('owner','mix','A mix');
 db.prepare('INSERT INTO master_tracks(rating_key,artist_name,duration_ms) VALUES (?,?,?)').run('one','Artist',180000);
 for(const [key,duration] of [['one',0],['two',120000],['unknown',0]])db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key,artist_name,duration_ms) VALUES (?,?,?,?,?)').run('owner','mix',key,key==='unknown'?'':'Artist',duration);
 db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,tier,manually_included) VALUES (?,?,?,?)').run('one','listener','belter',1);
 db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,tier,excluded_from_smart) VALUES (?,?,?,?)').run('two','listener','decent',1);
 const play=db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,started_at,is_skip) VALUES (?,?,?,?)');play.run('listener','one',1,0);play.run('listener','one',2,0);play.run('listener','two',3,1);play.run('other','unknown',3,0);
 const data=getPlaylistInsights(db,'owner','mix','listener');assert.equal(data.tracks,3);assert.equal(data.heard,1);assert.equal(data.heardPercent,33);assert.equal(data.duration,300000);assert.equal(data.durationCoverage,2);assert.equal(data.artists,1);assert.equal(data.pinned,1);assert.equal(data.excluded,1);assert.deepEqual(data.tiers,{belter:1,decent:0,'half-decent':0,skip:1,unranked:1});
 assert.equal(data.blendedRating,5);assert.equal(data.rated,2);assert.equal(getPlaylistInsights(db,'other','mix','listener'),null);
 }finally{db.close();}
});
test('empty stored playlist reports missing coverage without inventing percentages',()=>{
 const db=initDb(':memory:');try{db.prepare('INSERT INTO user_generated_playlists(user_plex_id,playlist_key) VALUES (?,?)').run('owner','empty');const data=getPlaylistInsights(db,'owner','empty');assert.equal(data.tracks,0);assert.equal(data.heardPercent,null);assert.equal(data.durationCoverage,0);assert.equal(data.blendedRating,null);}finally{db.close();}
});
