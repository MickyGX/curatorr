import test from 'node:test';
import assert from 'node:assert/strict';
import express from 'express';
import request from 'supertest';
import {initDb,getUserTrackRatingMap} from '../db.js';
import {playerRatingChoice,playerPreferences} from '../services/player-preferences.js';
import {registerPlayer} from '../routes/api-player.js';

test('Plex heart and stars share one rating, including imported half-star ratings',()=>{
 assert.deepEqual(playerPreferences(10),{rating:5,favourite:true});
 assert.deepEqual(playerPreferences(7),{rating:3.5,favourite:false});
 assert.equal(playerRatingChoice({favourite:true}),5);assert.equal(playerRatingChoice({favourite:false}),0);
 assert.equal(playerRatingChoice({rating:1}),1);assert.equal(playerRatingChoice({rating:0}),0);
 for(const change of [{rating:6},{rating:1.5},{favourite:'true'},{rating:2,favourite:true},{other:true}])assert.throws(()=>playerRatingChoice(change),TypeError);
});

test('player preferences sync and verify own Plex ratings; denied or failed writes never report local success',async()=>{
 const db=initDb(':memory:'),original=globalThis.fetch;let allowed=true,writeFailure=false,unconfirmed=false,calls=[];
 const ratings=new Map([['alice',8],['bob',2]]);
 try{
  db.prepare('INSERT INTO master_tracks(rating_key,track_title)VALUES(?,?)').run('1','Track');
  globalThis.fetch=async(url,options)=>{
   const u=new URL(url),user=options.headers['X-Plex-Token'];calls.push({url:u,options});
   if(options.method==='PUT'){
    assert.equal(u.pathname,'/:/rate');assert.equal(u.searchParams.get('identifier'),'com.plexapp.plugins.library');assert.equal(u.searchParams.get('key'),'1');
    if(writeFailure)return new Response('',{status:500});if(!unconfirmed)ratings.set(user,Number(u.searchParams.get('rating')));return new Response('');
   }
   return Response.json({MediaContainer:{Metadata:[{type:'track',ratingKey:'1',librarySectionID:allowed?'3':'99',userRating:ratings.get(user)||0}]}});
  };
  const app=express();app.use(express.json());app.use((req,res,next)=>{req.session={user:req.get('X-User')?{username:req.get('X-User'),source:req.get('X-Source')||'plex'}:null,plexServerToken:req.get('X-User'),previewUserId:req.get('X-Preview')};next();});
  registerPlayer(app,{db,requireUser:(req,res,next)=>req.session.user?next():res.sendStatus(401),loadConfig:()=>({plex:{url:'http://plex.test',libraries:['3']}}),buildAppApiUrl:(base,path)=>new URL(path,base+'/'),buildPlexAuthHeaders:token=>({'X-Plex-Token':token})});
  const post=(user,body,extra={})=>{const r=request(app).post('/api/player/preferences/1').send(body);return user?r.set({'X-User':user,...extra}):r;};
  assert.equal((await post(null,{rating:3})).status,401);
  assert.equal((await post('admin',{rating:3},{'X-Source':'local'})).status,403);
  assert.equal((await post('alice',{rating:3},{'X-Preview':'bob'})).status,403);
  for(const body of [{rating:-1},{rating:6},{rating:2.5},{favourite:1},{rating:2,favourite:true}])assert.equal((await post('alice',body)).status,400);
  allowed=false;assert.equal((await post('alice',{rating:3})).status,502);assert.equal(calls.filter(c=>c.options.method==='PUT').length,0);
  allowed=true;assert.deepEqual((await request(app).get('/api/player/preferences/1').set('X-User','alice')).body,{rating:4,favourite:false});
  assert.deepEqual((await post('alice',{rating:3,user:'bob'})).body,{rating:3,favourite:false});assert.equal(ratings.get('bob'),2);
  assert.deepEqual((await post('alice',{favourite:true})).body,{rating:5,favourite:true});assert.equal(getUserTrackRatingMap(db,'alice').get('1'),10);
  assert.deepEqual((await post('alice',{rating:1})).body,{rating:1,favourite:false});
  writeFailure=true;assert.equal((await post('alice',{rating:4})).status,502);assert.equal(getUserTrackRatingMap(db,'alice').get('1'),2);
  writeFailure=false;unconfirmed=true;assert.equal((await post('alice',{rating:4})).status,502);assert.equal(getUserTrackRatingMap(db,'alice').get('1'),2);
  unconfirmed=false;assert.deepEqual((await post('alice',{favourite:false})).body,{rating:0,favourite:false});assert.equal(getUserTrackRatingMap(db,'alice').has('1'),false);
  ratings.set('alice',6);assert.equal((await request(app).get('/api/player/preferences/1').set('X-User','alice')).body.rating,3,'Plex-side changes load on track selection');
  assert.deepEqual((await request(app).get('/api/player/preferences/1').set('X-User','bob')).body,{rating:1,favourite:false});
  assert.equal((await request(app).get('/api/player/preferences/999').set('X-User','alice')).status,404);
  assert(calls.every(c=>c.options.redirect==='error'),'provider redirects cannot escape');
 }finally{globalThis.fetch=original;db.close();}
});
