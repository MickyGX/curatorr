import test from 'node:test';
import assert from 'node:assert/strict';
import Database from 'better-sqlite3';
import { buildListeningEditorial } from '../services/listening-editorial.js';
const now=Date.UTC(2026,11,21,12),DAY=86400000;
function fixture(){const db=new Database(':memory:');db.exec(`CREATE TABLE play_events(user_plex_id TEXT,plex_rating_key TEXT,artist_name TEXT,album_name TEXT,started_at INTEGER,duration_ms INTEGER,is_skip INTEGER,event_source TEXT);
CREATE TABLE master_tracks(rating_key TEXT,track_title TEXT,artist_name TEXT,album_name TEXT,library_added_at INTEGER);
CREATE TABLE track_stats(plex_rating_key TEXT,user_plex_id TEXT,play_count INTEGER,last_played_at INTEGER,manually_excluded INTEGER);`);return db;}
test('editorial metrics and artwork rankings share listener, time bounds and event definitions',()=>{
 const db=fixture();try{
 db.exec("INSERT INTO master_tracks VALUES ('one','One','Artist','Album',1),('two','Two','Other','Unheard',2)");
 const insert=db.prepare('INSERT INTO play_events VALUES (?,?,?,?,?,?,?,?)');
 insert.run('alice','one','Artist','Album',now-DAY,60000,0,'plex');insert.run('alice','one','Artist','Album',now-2*DAY,1000,1,'import');
 insert.run('alice','one','Artist','Album',now-10*DAY,30000,0,'plex');insert.run('bob','two','Other','Unheard',now-DAY,900000,0,'plex');insert.run('alice','two','Other','Unheard',now+DAY,900000,0,'plex');
 const data=buildListeningEditorial(db,'alice',now,{discovery:true}),week=data.periods['7d'];
 assert.equal(week.total,2);assert.equal(week.previousTotal,1);assert.equal(week.duration,61000);assert.equal(week.skips,1);assert.equal(week.artistCount,1);assert.equal(week.tracks,1);
 assert.equal(week.daily.reduce((s,b)=>s+b.plays,0),2);assert(week.daily.some(b=>b.plays===0));assert.equal(week.artists[0].artist,'Artist');assert.equal(week.trends[0].previous,1);
 assert.equal(data.library,2);assert.equal(data.heard,1);assert.deepEqual(data.fresh.map(a=>a.album),['Unheard']);assert.equal(week.sources.reduce((s,r)=>s+r.plays,0),2);
 }finally{db.close();}
});
test('empty listener has honest empty states and rediscovery excludes opted-out tracks',()=>{
 const db=fixture();try{
 db.exec("INSERT INTO master_tracks VALUES ('one','One','Artist','Album',1),('two','Two','Other','Album 2',2)");
 db.prepare('INSERT INTO track_stats VALUES (?,?,?,?,?)').run('one','alice',4,now-100*DAY,0);db.prepare('INSERT INTO track_stats VALUES (?,?,?,?,?)').run('two','alice',8,now-100*DAY,1);
 assert.deepEqual(buildListeningEditorial(db,'alice',now).rediscovery.map(t=>t.key),['one']);
 const empty=buildListeningEditorial(db,'',now);assert.equal(empty.heard,0);assert.equal(empty.periods['30d'].total,0);assert.equal(empty.periods['30d'].peakHour,null);assert.deepEqual(empty.periods.all.trends,[]);
 }finally{db.close();}
});

test('artwork candidates extend the unheard pool while retaining listener scope and the original eight-album list',()=>{
 const db=fixture();try{
  const add=db.prepare('INSERT INTO master_tracks VALUES (?,?,?,?,?)');
  for(let i=0;i<30;i++)add.run(String(i),'Track','Artist','Album '+i,100-i);
  db.prepare('INSERT INTO play_events VALUES (?,?,?,?,?,?,?,?)').run('alice','0','Artist','Album 0',now-1,1000,0,'plex');
  const data=buildListeningEditorial(db,'alice',now,{discovery:true});
  assert.equal(data.freshArtworkCandidates.length,24);
  assert.equal(data.fresh.length,8);
  assert.equal(data.freshArtworkCandidates[0].album,'Album 1');
  assert.deepEqual(data.fresh,data.freshArtworkCandidates.slice(0,8));
  assert.equal(buildListeningEditorial(db,'bob',now,{discovery:true}).freshArtworkCandidates[0].album,'Album 0');
  assert.deepEqual(buildListeningEditorial(db,'alice',now).freshArtworkCandidates,[]);
 }finally{db.close();}
});

test('rediscovery artwork pool keeps play, date, exclusion and listener rules with original four-track consumers intact',()=>{
 const db=fixture();try{
  const track=db.prepare('INSERT INTO master_tracks VALUES (?,?,?,?,?)'),stat=db.prepare('INSERT INTO track_stats VALUES (?,?,?,?,?)');
  for(let i=0;i<30;i++){
   track.run(String(i),'Track '+i,'Artist','Album '+i,i);
   stat.run(String(i),'alice',100-i,now-100*DAY,0);
  }
  track.run('recent','Recent','Artist','Recent',0);stat.run('recent','alice',999,now-DAY,0);
  track.run('excluded','Excluded','Artist','Excluded',0);stat.run('excluded','alice',999,now-100*DAY,1);
  track.run('twice','Twice','Artist','Twice',0);stat.run('twice','alice',2,now-100*DAY,0);
  stat.run('0','bob',999,now-100*DAY,0);
  const result=buildListeningEditorial(db,'alice',now,{discovery:true});
  assert.equal(result.rediscoveryArtworkCandidates.length,24);
  assert.deepEqual(result.rediscoveryArtworkCandidates.map(t=>t.key),Array.from({length:24},(_,i)=>String(i)));
  assert.deepEqual(result.rediscovery,result.rediscoveryArtworkCandidates.slice(0,4));
  assert.equal(buildListeningEditorial(db,'alice',now).rediscoveryArtworkCandidates.length,4);
  assert.deepEqual(buildListeningEditorial(db,'',now,{discovery:true}).rediscoveryArtworkCandidates,[]);
  assert.equal(buildListeningEditorial(db,'bob',now,{discovery:true}).rediscoveryArtworkCandidates.length,1);
 }finally{db.close();}
});
