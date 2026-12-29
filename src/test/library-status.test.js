import test from 'node:test';
import assert from 'node:assert/strict';
import { initDb } from '../db.js';
import { getLibraryPage } from '../services/library-page.js';
test('status filters use the selected listener and include unranked library tracks',()=>{
 const db=initDb(':memory:');try{
 db.exec("INSERT INTO master_tracks(rating_key,artist_name,track_title) VALUES ('one','Artist','One'),('two','Artist','Two')");
 const insert=db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,tier) VALUES (?,?,?)');insert.run('one','alice','belter');insert.run('one','bob','skip');
 assert.deepEqual(getLibraryPage(db,'alice',{tier:'belter'}).rows.map(t=>t.rating_key),['one']);
 assert.equal(getLibraryPage(db,'alice',{tier:'skip'}).total,0);
 assert.deepEqual(getLibraryPage(db,'alice',{tier:'curatorr'}).rows.map(t=>t.rating_key),['two']);
 assert.equal(getLibraryPage(db,'bob',{tier:'skip'}).total,1);assert.equal(getLibraryPage(db,'alice',{tier:'invalid'}).total,2);
 }finally{db.close();}
});

test('listening filters agree with displayed behavioural tiers and manual exclusions',()=>{
 const db=initDb(':memory:');try{
 db.exec("INSERT INTO master_tracks(rating_key,track_title,artist_name) VALUES ('heard','Heard','Artist'),('skipped','Skipped','Artist'),('blocked','Blocked','Artist'),('new','New','Artist')");
 const add=db.prepare('INSERT INTO track_stats(plex_rating_key,user_plex_id,play_count,skip_count,tier,excluded_from_smart) VALUES (?,?,?,?,?,?)');add.run('heard','alice',3,0,'curatorr',0);add.run('skipped','alice',2,1,'curatorr',0);add.run('blocked','alice',9,0,'belter',1);
 assert.deepEqual(getLibraryPage(db,'alice',{tier:'decent'}).rows.map(t=>t.rating_key),['heard']);assert.deepEqual(getLibraryPage(db,'alice',{tier:'half-decent'}).rows.map(t=>t.rating_key),['skipped']);
 assert.deepEqual(getLibraryPage(db,'alice',{tier:'skip'}).rows.map(t=>t.rating_key),['blocked']);assert.equal(getLibraryPage(db,'alice',{tier:'belter'}).total,0);assert.deepEqual(getLibraryPage(db,'alice',{tier:'curatorr'}).rows.map(t=>t.rating_key),['new']);
 assert.equal(getLibraryPage(db,'bob',{tier:'curatorr'}).total,4);
 }finally{db.close();}
});
