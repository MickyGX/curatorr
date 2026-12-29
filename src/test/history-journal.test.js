import test from 'node:test';
import assert from 'node:assert/strict';
import Database from 'better-sqlite3';
import { buildHistoryJournal } from '../services/history-journal.js';
test('journal search and outcomes scope the entire paginated collection and metrics to the listener',()=>{
 const db=new Database(':memory:'),now=Date.UTC(2026,11,21);
 try{db.exec('CREATE TABLE play_events(id INTEGER PRIMARY KEY,user_plex_id TEXT,plex_rating_key TEXT,track_title TEXT,artist_name TEXT,album_name TEXT,started_at INTEGER,duration_ms INTEGER,is_skip INTEGER,event_source TEXT)');
 const insert=db.prepare('INSERT INTO play_events VALUES (?,?,?,?,?,?,?,?,?,?)');
 for(let i=1;i<=75;i++)insert.run(i,'alice',String(i),i===75?'100% match':'Song '+i,'Artist','Album',now-i*1000,60000,i%2,'plex');
 insert.run(76,'bob','76','Song','Other','Other',now,900000,0,'plex');insert.run(77,'alice','77','Future','Artist','Album',now+1000,900000,0,'plex');
 const first=buildHistoryJournal(db,'alice',{},now);assert.equal(first.stats.total,75);assert.equal(first.stats.duration,75*60000);assert.equal(first.rows.length,30);assert.equal(first.pages,3);
 const second=buildHistoryJournal(db,'alice',{page:999},now);assert.equal(second.page,3);assert.equal(second.rows.length,15);
 const skipped=buildHistoryJournal(db,'alice',{outcome:'skipped'},now);assert.equal(skipped.stats.total,38);assert(skipped.rows.every(r=>r.skip));
 const literal=buildHistoryJournal(db,'alice',{q:'%'},now);assert.equal(literal.stats.total,1);assert.equal(literal.rows[0].title,'100% match');
 assert.equal(buildHistoryJournal(db,'',{},now).stats.total,0);
 }finally{db.close();}
});

test('journal keeps tied events stable across pages and applies literal album searches and date limits',()=>{
 const db=new Database(':memory:'),now=Date.UTC(2026,11,21,12),DAY=86400000;
 try{db.exec('CREATE TABLE play_events(id INTEGER PRIMARY KEY,user_plex_id TEXT,plex_rating_key TEXT,track_title TEXT,artist_name TEXT,album_name TEXT,started_at INTEGER,duration_ms INTEGER,is_skip INTEGER,event_source TEXT)');
 const insert=db.prepare('INSERT INTO play_events VALUES (?,?,?,?,?,?,?,?,?,?)');
 for(let i=1;i<=31;i++)insert.run(i,'alice',String(i),'Track','Artist','Album_1',now-DAY,null,null,null);
 insert.run(32,'alice','32','Old','Artist','Album_1',now-8*DAY,900000,1,'import');
 const first=buildHistoryJournal(db,'alice',{days:'7',q:'Album_1',outcome:'played'},now),second=buildHistoryJournal(db,'alice',{days:'7',q:'Album_1',outcome:'played',page:'2'},now);
 assert.equal(first.stats.total,31);assert.equal(first.stats.duration,0);assert.equal(first.stats.skips,0);assert.equal(first.pages,2);
 assert.equal(first.rows[0].id,31);assert.equal(first.rows.at(-1).id,2);assert.equal(second.rows.length,1);assert.equal(second.rows[0].id,1);
 assert.equal(buildHistoryJournal(db,'alice',{days:'7',q:'missing',page:'-3'},now).page,1);
 const invalid=buildHistoryJournal(db,'alice',{days:'invalid',outcome:'invalid',page:'0'},now);assert.equal(invalid.days,30);assert.equal(invalid.outcome,'all');assert.equal(invalid.page,1);
 }finally{db.close();}
});
