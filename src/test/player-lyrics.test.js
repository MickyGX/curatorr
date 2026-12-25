import test from 'node:test';import assert from 'node:assert/strict';import {lyricStream,parseLyrics,readLyricText} from '../services/player-lyrics.js';
import express from 'express';import request from 'supertest';import {initDb} from '../db.js';import {registerPlayer} from '../routes/api-player.js';
test('lyrics accept only exact same-server lyric stream identities and plain or LRC content',async()=>{
 const track=key=>({Media:[{Part:[{Stream:[{streamType:4,key,format:'lrc',provider:'Plex'}]}]}]});assert.equal(lyricStream(track('/library/streams/42')).path,'/library/streams/42');
 for(const key of ['https://elsewhere/42','//other/42','/library/streams/42?token=a','/library/streams/../42','/library/streams/42/file'])assert.equal(lyricStream(track(key)),null);
 const parsed=parseLyrics('[ar:Fixture]\n[offset:500]\n[00:02.25][00:04.1]Example\n[00:01.000]Start');assert.equal(parsed.timed,true);assert.deepEqual(parsed.lines,[{time:1.5,text:'Start'},{time:2.75,text:'Example'},{time:4.6,text:'Example'}]);
 assert.deepEqual(parseLyrics('\uFEFFFirst\r\nSecond').lines,[{time:null,text:'First'},{time:null,text:'Second'}]);assert.throws(()=>parseLyrics('a'.repeat(131073)));assert.throws(()=>parseLyrics('\n'.repeat(2001)));
 assert.equal(await readLyricText(new Response('Plain',{headers:{'content-type':'text/plain'}})),'Plain');await assert.rejects(()=>readLyricText(new Response('<script>bad</script>',{headers:{'content-type':'text/html'}})));
 await assert.rejects(()=>readLyricText(new Response('x'.repeat(131073),{headers:{'content-type':'text/plain'}})));
});
test('lyrics route uses listener token and configured library, never accepts an arbitrary stream or borrows admin credentials',async()=>{
 const db=initDb(':memory:'),original=globalThis.fetch;let allowed=true,stream='/library/streams/42',requests=[];
 try{db.prepare('INSERT INTO master_tracks(rating_key,track_title,artist_name)VALUES(?,?,?)').run('1','Fixture','Artist');
 globalThis.fetch=async(url,options)=>{requests.push({url:String(url),options});return String(url).endsWith('/library/streams/42')?new Response('[00:01]Fixture line',{headers:{'content-type':'text/plain'}}):Response.json({MediaContainer:{Metadata:[{type:'track',ratingKey:'1',librarySectionID:allowed?'3':'9',Media:[{Part:[{Stream:[{streamType:4,key:stream,format:'lrc'}]}]}]}]}});};
 const app=express();app.use((req,res,next)=>{req.session={user:{username:'alice',source:req.get('X-Source')||'plex'},plexServerToken:'alice-token',previewUserId:req.get('X-Preview')};next();});registerPlayer(app,{db,requireUser:(req,res,next)=>next(),loadConfig:()=>({plex:{url:'http://plex.test',libraries:['3']}}),buildAppApiUrl:(base,p)=>new URL(p,base+'/'),buildPlexAuthHeaders:token=>({'X-Plex-Token':token})});
 assert.equal((await request(app).get('/api/player/lyrics/1').set('X-Source','local')).status,403);assert.equal((await request(app).get('/api/player/lyrics/1').set('X-Preview','bob')).status,403);assert.equal(requests.length,0);
 const result=await request(app).get('/api/player/lyrics/1');assert.equal(result.status,200);assert.equal(result.body.lines[0].text,'Fixture line');assert.equal(result.body.timed,true);assert(requests.every(r=>r.options.headers['X-Plex-Token']==='alice-token'&&r.options.redirect==='error'));
 requests=[];allowed=false;assert.equal((await request(app).get('/api/player/lyrics/1')).status,502);assert.equal(requests.length,1);allowed=true;stream='https://foreign/lyrics';requests=[];assert.equal((await request(app).get('/api/player/lyrics/1')).body.available,false);assert.equal(requests.length,1);assert.equal((await request(app).get('/api/player/lyrics/999')).status,404);
 }finally{globalThis.fetch=original;db.close();}
});
