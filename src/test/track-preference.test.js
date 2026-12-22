import test from 'node:test';
import assert from 'node:assert/strict';
import {initDb,setTrackPreference} from '../db.js';
test('all three-way track preference transitions are exclusive, listener scoped and preserve listening evidence',()=>{
 const db=initDb(':memory:');try{
  db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count,skip_count,consecutive_skips) VALUES (?,?,?,?,?)').run('alice','one',7,2,3);
  db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count,manually_included) VALUES (?,?,?,?)').run('bob','one',999,1);
  for(const from of ['pinned','neutral','excluded'])for(const to of ['pinned','neutral','excluded']){
   setTrackPreference(db,'alice','one',from);setTrackPreference(db,'alice','one',to);const row=db.prepare('SELECT * FROM track_stats WHERE user_plex_id=? AND plex_rating_key=?').get('alice','one');
   assert.equal(row.manually_included,to==='pinned'?1:0);assert.equal(row.manually_excluded,to==='excluded'?1:0);assert.equal(row.excluded_from_smart,to==='excluded'?1:0);assert.equal(row.play_count,7);assert.equal(row.skip_count,2);assert.equal(row.consecutive_skips,3);
  }
  const other=db.prepare('SELECT * FROM track_stats WHERE user_plex_id=?').get('bob');assert.equal(other.play_count,999);assert.equal(other.manually_included,1);
 }finally{db.close();}
});
test('Neither clears manual overrides while preserving automatic exclusion, and invalid states do not write',()=>{
 const db=initDb(':memory:');try{
  db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,excluded_from_smart) VALUES (?,?,?)').run('alice','auto',1);setTrackPreference(db,'alice','auto','neutral');assert.equal(db.prepare('SELECT excluded_from_smart n FROM track_stats').get().n,1);
  assert.throws(()=>setTrackPreference(db,'alice','bad','unknown'),RangeError);assert.equal(db.prepare('SELECT COUNT(*) n FROM track_stats').get().n,1);
  setTrackPreference(db,'alice','new','neutral');const row=db.prepare('SELECT manually_included i,manually_excluded e FROM track_stats WHERE plex_rating_key=?').get('new');assert.deepEqual(row,{i:0,e:0});
 }finally{db.close();}
});
