import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import {initDb} from '../db.js';
import {registerPlayer} from '../routes/api-player.js';
import {getRoomTracks,validPartPath,validRange,audioMime} from '../services/listening-room.js';

test('Listening Room queues keep listener stats and playlist contents isolated, search escapes wildcards',()=>{
 const db=initDb(':memory:');try{
  const add=db.prepare('INSERT INTO master_tracks(rating_key,track_title,artist_name,album_name,duration_ms) VALUES(?,?,?,?,?)');add.run('1','One','A','First',120000);add.run('2','100%','B','Second',180000);add.run('3','Third','C','Third',90000);
  db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count,last_played_at) VALUES(?,?,?,?)').run('alice','1',3,1000);db.prepare('INSERT INTO track_stats(user_plex_id,plex_rating_key,play_count,last_played_at) VALUES(?,?,?,?)').run('bob','2',999,2000);
  const put=db.prepare('INSERT INTO playlist_tracks(user_plex_id,playlist_key,rating_key,source_position) VALUES(?,?,?,?)');put.run('alice','mix','3',0);put.run('alice','mix','1',1);put.run('bob','private','2',0);
  assert.deepEqual(getRoomTracks(db,'alice').map(t=>t.key),['1']);assert.deepEqual(getRoomTracks(db,'alice',{source:'favourites'}).map(t=>t.plays),[3]);assert.deepEqual(getRoomTracks(db,'alice',{source:'unheard'}).map(t=>t.key),['2','3']);assert.deepEqual(getRoomTracks(db,'alice',{source:'all',query:'%'}).map(t=>t.key),['2']);assert.deepEqual(getRoomTracks(db,'alice',{playlist:'mix'}).map(t=>t.key),['3','1']);assert.deepEqual(getRoomTracks(db,'alice',{playlist:'private'}),[]);assert.deepEqual(getRoomTracks(db,'',{source:'all'}),[]);
 }finally{db.close();}
});

test('stream path and range validation reject arbitrary provider URLs and multipart ranges',()=>{
 for(const path of ['/library/parts/1/123/file.mp3','/library/parts/99/0/file.flac'])assert(validPartPath(path));
 for(const path of ['https://evil.test/audio.mp3','//evil.test/a','/library/parts/1/2/../file.mp3','/library/parts/1/2/file.mp3?token=bad','/library/metadata/1'])assert(!validPartPath(path));
 assert.equal(audioMime({key:'/library/parts/1/2/file.m3u8'},{}),null);
 for(const range of [undefined,'bytes=0-100','bytes=100-','bytes=-500'])assert(validRange(range));for(const range of ['bytes=-','bytes=1-2,4-5','bad','bytes=one-two'])assert(!validRange(range));
});

test('player requires sign-in, never borrows admin credentials, validates provider permissions and supports streamed byte ranges',async()=>{
 const db=initDb(':memory:'),nativeFetch=globalThis.fetch;let calls=[],denied=false,foreign=false,unsafe=false;
 db.prepare('INSERT INTO master_tracks(rating_key,track_title) VALUES (?,?)').run('1','One');
 globalThis.fetch=async(input,options)=>{const url=String(input);calls.push({url,options});if(url.includes('/metadata/')){if(denied)return new Response('',{status:403});return Response.json({MediaContainer:{Metadata:[{type:'track',ratingKey:'1',librarySectionID:foreign?'99':'3',Media:[{container:'mp3',Part:[{key:unsafe?'https://evil.test/file.mp3':'/library/parts/5/100/file.mp3'}]}]}]}});}return new Response(new Uint8Array([1,2,3]),{status:206,headers:{'Content-Range':'bytes 0-2/999','Content-Length':'3','Accept-Ranges':'bytes'}});};
 try{
 const app=express();app.use((req,res,next)=>{req.session={user:req.get('X-User')?{username:req.get('X-User'),source:req.get('X-Source')||'plex'}:null,plexServerToken:req.get('X-Token')||'',previewUserId:req.get('X-Preview')};next();});
 registerPlayer(app,{db,requireUser:(req,res,next)=>req.session.user?next():res.sendStatus(401),loadConfig:()=>({mediaServer:{type:'plex'},plex:{url:'http://plex.test',token:'never-use-admin',libraries:['3']}}),buildAppApiUrl:(base,path)=>new URL(path,base+'/'),buildPlexAuthHeaders:(token,extra)=>({...extra,'X-Plex-Token':token})});
 assert.equal((await request(app).get('/api/player/queue')).status,401);assert.equal((await request(app).get('/api/player/stream/1')).status,401);
 assert.equal((await request(app).get('/api/player/stream/1').set('X-User','alice')).status,403);
 assert.equal((await request(app).get('/api/player/stream/1').set({'X-User':'admin','X-Source':'local','X-Token':'own'})).status,403);
 assert.equal((await request(app).get('/api/player/stream/1').set({'X-User':'alice','X-Preview':'bob','X-Token':'own'})).status,403);assert.equal(calls.length,0);
 const headers={'X-User':'alice','X-Token':'own'};
 assert.equal((await request(app).get('/api/player/stream/999').set(headers)).status,404);assert.equal((await request(app).get('/api/player/stream/1').set({...headers,Range:'bytes=1-2,4-5'})).status,416);
 denied=true;assert.equal((await request(app).get('/api/player/stream/1').set(headers)).status,403);denied=false;foreign=true;assert.equal((await request(app).get('/api/player/stream/1').set(headers)).status,403);foreign=false;unsafe=true;assert.equal((await request(app).get('/api/player/stream/1').set(headers)).status,415);unsafe=false;
 const stream=await request(app).get('/api/player/stream/1').set({...headers,Range:'bytes=0-2'});assert.equal(stream.status,206);assert.equal(stream.headers['content-type'],'audio/mpeg');assert.equal(stream.headers['content-range'],'bytes 0-2/999');assert.equal(stream.headers['cache-control'],'private, no-store');assert.equal(stream.body.length,3);
 assert.equal(calls.at(-1).options.headers['X-Plex-Token'],'own');assert.equal(calls.at(-1).options.headers.Range,'bytes=0-2');assert.equal(calls.at(-1).options.redirect,'error');assert(!JSON.stringify(stream.headers).includes('own'));
 assert.equal(db.prepare('SELECT COUNT(*) n FROM play_events').get().n,0);
 }finally{globalThis.fetch=nativeFetch;db.close();}
});
