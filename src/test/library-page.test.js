import test from 'node:test';
import assert from 'node:assert/strict';
import { initDb } from '../db.js';
import { getLibraryPage } from '../services/library-page.js';

test('status sorting uses the same exclusions and behavioural tiers as filtering', () => {
  const db = initDb(':memory:');
  try {
    const track = db.prepare('INSERT INTO master_tracks(rating_key,track_title) VALUES (?,?)');
    const stats = db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,tier,play_count,skip_count,excluded_from_smart) VALUES (?,?,?,?,?,?)');
    for (const [key,tier,plays,skips,excluded] of [
      ['excluded','belter',10,0,1], ['played','curatorr',3,0,0],
      ['skipped','curatorr',3,1,0], ['belter','belter',0,4,0], ['new','curatorr',0,0,0],
    ]) {
      track.run(key,key);
      stats.run(key,'alice',tier,plays,skips,excluded);
    }
    stats.run('new','bob','belter',99,0,0);
    const keys = direction => getLibraryPage(db,'alice',{sort:'status',direction}).rows.map(row => row.rating_key);
    assert.deepEqual(keys('desc'), ['belter','new','played','skipped','excluded']);
    assert.deepEqual(keys('asc'), ['excluded','skipped','played','new','belter']);
    for (const [tier,key] of [['skip','excluded'],['half-decent','skipped'],['decent','played'],['curatorr','new'],['belter','belter']]) {
      assert.deepEqual(getLibraryPage(db,'alice',{tier}).rows.map(row => row.rating_key), [key]);
    }
  } finally { db.close(); }
});
test('full library searches beyond the first page and isolates listener counters',()=>{
 const db=initDb(':memory:');try{
 const insert=db.prepare('INSERT INTO master_tracks(rating_key,artist_name,track_title,album_name) VALUES (?,?,?,?)');for(let n=0;n<65;n++)insert.run(String(n),'Artist',n===64?'A literal 100% find':'Track '+String(n).padStart(2,'0'),'Album');
 db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,play_count) VALUES (?,?,?)').run('0','alice',3);db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,play_count) VALUES (?,?,?)').run('0','bob',999);
 db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,started_at) VALUES (?,?,?)').run('alice','0',1);
 const first=getLibraryPage(db,'alice');assert.equal(first.total,65);assert.equal(first.rows.length,20);assert.equal(first.rows[0].total_plays,3);
 const second=getLibraryPage(db,'alice',{page:2});assert.equal(second.rows.length,20);assert(!second.rows.some(row=>first.rows.some(a=>a.rating_key===row.rating_key)));
 const search=getLibraryPage(db,'alice',{q:'100%'});assert.equal(search.total,1);assert.equal(search.rows[0].rating_key,'64');
 assert.equal(getLibraryPage(db,'alice',{sort:'track',direction:'asc'}).rows[0].rating_key,'64');assert.equal(getLibraryPage(db,'alice',{sort:'track',direction:'desc'}).rows[0].rating_key,'63');
 assert.equal(getLibraryPage(db,'alice',{scope:'heard'}).total,1);assert.equal(getLibraryPage(db,'alice',{scope:'unplayed'}).total,64);assert.equal(getLibraryPage(db,'bob',{scope:'heard'}).total,0);
 assert.equal(getLibraryPage(db,'alice',{q:"' OR 1=1 --",sort:'unsafe',page:-1}).total,0);
 }finally{db.close();}
});

test('B library pages use twenty tracks and audio/recent sorts use stored analysis and this listener',()=>{
 const db=initDb(':memory:');try{
 const add=db.prepare('INSERT INTO master_tracks(rating_key,track_title,artist_name) VALUES (?,?,?)');for(let i=0;i<45;i++)add.run(String(i),'Track '+String(i).padStart(2,'0'),'Artist');
 db.prepare('INSERT INTO track_enrichment(rating_key,bpm,camelot_key) VALUES (?,?,?)').run('42',180,'8A');
 const stats=db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,last_played_at) VALUES (?,?,?)');stats.run('41','alice',200);stats.run('0','bob',9999);
 const audio=getLibraryPage(db,'alice',{sort:'bpm'});assert.equal(audio.rows.length,20);assert.equal(audio.pages,3);assert.equal(audio.rows[0].rating_key,'42');assert.equal(audio.rows[0].camelot_key,'8A');
 assert.equal(getLibraryPage(db,'alice',{sort:'recent'}).rows[0].rating_key,'41');assert.equal(getLibraryPage(db,'bob',{sort:'recent'}).rows[0].rating_key,'0');
 const last=getLibraryPage(db,'alice',{page:'999'});assert.equal(last.page,3);assert.equal(last.rows.length,5);assert.equal(getLibraryPage(db,undefined).rows[0].total_plays,0);
 }finally{db.close();}
});
