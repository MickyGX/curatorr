import test from 'node:test';
import assert from 'node:assert/strict';
import Database from 'better-sqlite3';
import { buildReportPatterns } from '../services/report-patterns.js';

const DAY=86400000, now=Date.UTC(2026,11,21,12);
function fixture(){const db=new Database(':memory:');db.exec(`CREATE TABLE play_events(user_plex_id TEXT,plex_rating_key TEXT,started_at INTEGER,is_skip INTEGER);CREATE TABLE master_tracks(rating_key TEXT PRIMARY KEY,genres TEXT);CREATE TABLE track_enrichment(rating_key TEXT PRIMARY KEY,energy REAL,danceability REAL,bpm REAL,track_year INTEGER);`);return db;}
test('report patterns isolate listeners and include skips without counting future events',()=>{
 const db=fixture();try{
 db.prepare('INSERT INTO master_tracks VALUES (?,?)').run('one','["Rock","Rock","Pop"]');
 db.prepare('INSERT INTO track_enrichment VALUES (?,?,?,?,?)').run('one',.8,.4,120,1994);
 const insert=db.prepare('INSERT INTO play_events VALUES (?,?,?,?)');
 insert.run('alice','one',now-DAY,0);insert.run('alice','one',now-2*DAY,1);insert.run('bob','one',now-DAY,0);insert.run('alice','one',now+DAY,0);insert.run('alice','one',now-10*DAY,0);
 const data=buildReportPatterns(db,'alice',now)['7d'];
 assert.equal(data.calendar.length,364);assert.equal(data.calendar.reduce((sum,day)=>sum+day.count,0),3);assert.equal(data.total,2);assert.equal(data.previousTotal,1);assert.equal(data.rhythm.reduce((a,b)=>a+b,0),2);assert.equal(data.rhythm[5*24+12],1); // Saturday noon UTC
 assert.deepEqual(data.tags,[['Rock',2],['Pop',2]]);assert.deepEqual(data.decades,[[1990,2]]);assert.equal(data.profile[0].current.value,.8);assert.equal(data.profile[0].current.count,2);
 assert.deepEqual(buildReportPatterns(db,'',now),{});
 }finally{db.close();}
});
test('missing and malformed metadata have explicit coverage and empty periods stay empty',()=>{
 const db=fixture();try{
 db.prepare('INSERT INTO master_tracks VALUES (?,?)').run('bad','not json');db.prepare('INSERT INTO track_enrichment VALUES (?,?,?,?,?)').run('bad',2,null,-1,4000);
 db.prepare('INSERT INTO play_events VALUES (?,?,?,?)').run('alice','bad',now,0);
 const data=buildReportPatterns(db,'alice',now)['30d'];assert.equal(data.total,1);assert.equal(data.tagged,0);assert.equal(data.dated,0);assert(data.profile.every(row=>row.current.value===null&&row.current.count===0));
 const empty=buildReportPatterns(db,'bob',now)['30d'];assert.equal(empty.total,0);assert(empty.rhythm.every(n=>n===0));assert.deepEqual(empty.tags,[]);
 }finally{db.close();}
});
