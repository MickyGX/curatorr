import test from 'node:test';
import assert from 'node:assert/strict';
import {initDb} from '../db.js';
import {buildListeningEditorial} from '../services/listening-editorial.js';
import {buildReportPatterns} from '../services/report-patterns.js';
const DAY=86400000,now=Date.UTC(2026,11,21,12),options={periodDefinitions:{'7d':7,'30d':30,'90d':90},alignDays:true};
test('B report keeps summary, daily bars, clock and audio coverage on the same UTC dates',()=>{
 const db=initDb(':memory:');try{
 db.prepare('INSERT INTO master_tracks(rating_key,artist_name,track_title,album_name,genres) VALUES (?,?,?,?,?)').run('one','Artist','One','Album','["Rock"]');
 const insert=db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,artist_name,album_name,started_at,duration_ms,is_skip) VALUES (?,?,?,?,?,?,?)');
 for(const at of [now,now-DAY,Date.UTC(2026,11,15),Date.UTC(2026,11,14,23,59)])insert.run('alice','one','Artist','Album',at,60000,0);
 insert.run('bob','one','Other','Other',now,900000,0);insert.run('alice','one','Artist','Album',now+1,900000,0);
 const editorial=buildListeningEditorial(db,'alice',now,options).periods,patterns=buildReportPatterns(db,'alice',now,options);
 assert.equal(editorial['7d'].total,3);assert.equal(editorial['7d'].previousTotal,1);assert.equal(editorial['7d'].albumCount,1);
 for(const key of Object.keys(options.periodDefinitions)){const d=editorial[key],v=patterns[key];assert.equal(d.total,v.total);assert.equal(d.since,v.since);assert.equal(d.previousTotal,v.previousTotal);assert.equal(d.daily.length,options.periodDefinitions[key]);assert.equal(d.daily.reduce((sum,day)=>sum+day.plays,0),d.total);assert.equal(v.rhythm.reduce((sum,count)=>sum+count,0),d.total);assert.equal(v.calendar.length,364);}
 assert.deepEqual(patterns['7d'].calendar,patterns['90d'].calendar);
 }finally{db.close();}
});
test('B report uses exactly 90 UTC days and has honest empty states',()=>{
 const db=initDb(':memory:');try{
 db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,started_at) VALUES (?,?,?)').run('alice','old',now-90.5*DAY);
 assert.equal(buildListeningEditorial(db,'alice',now,options).periods['90d'].total,0);
 const data=buildListeningEditorial(db,'empty',now,options).periods['30d'],visual=buildReportPatterns(db,'empty',now,options)['30d'];assert.equal(data.total,0);assert.equal(data.albumCount,0);assert.equal(data.peakHour,null);assert.equal(data.daily.length,30);assert.equal(visual.total,0);assert(visual.profile.every(row=>row.current.value===null));
 assert.equal(buildReportPatterns(db,undefined,now,options)['30d'].total,0);
 }finally{db.close();}
});

test('Report artwork pools extend ranked albums and rotation artists without changing totals or existing lists',()=>{
 const db=initDb(':memory:');try{
  const add=db.prepare('INSERT INTO play_events(user_plex_id,plex_rating_key,artist_name,album_name,started_at) VALUES (?,?,?,?,?)');
  for(let i=0;i<30;i++)for(let j=0;j<30-i;j++)add.run('alice',String(i),'Artist '+i,'Album '+i,now-j*1000);
  add.run('bob','private','Private','Private',now);add.run('alice','future','Future','Future',now+1);
  const d=buildListeningEditorial(db,'alice',now,options).periods['30d'];
  assert.equal(d.albumArtworkCandidates.length,24);assert.equal(d.trendArtworkCandidates.length,24);
  assert.deepEqual(d.albums,d.albumArtworkCandidates.slice(0,6));assert.deepEqual(d.trends,d.trendArtworkCandidates.slice(0,5));
  assert.equal(d.total,465);assert.equal(d.albumCount,30);assert.equal(d.artistCount,30);
  assert.deepEqual(d.albumArtworkCandidates.map(a=>a.artist),Array.from({length:24},(_,i)=>'Artist '+i));
 }finally{db.close();}
});
