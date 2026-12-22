import test from 'node:test';
import assert from 'node:assert/strict';
import {createStreamRecovery} from '../../public/player-recovery.js';
import {createTrackCache} from '../../public/player-track-cache.js';
import {createVisualModel,artworkColour,drawVisualiser} from '../../public/player-visualiser.js';
import {reportPlexPlayback,isBrowserPlaybackEcho,browserClientId} from '../services/player-plex-reporting.js';
import {initDb} from '../db.js';
import {createPlayerHistory} from '../services/player-history.js';

test('recovery is bounded and cancelled retries cannot fire after pause, stop or a new selection',()=>{
 const timers=new Map();let next=0,retries=0,failures=0;
 const recovery=createStreamRecovery({retry:()=>retries++,fail:()=>failures++,setTimer:fn=>{timers.set(++next,fn);return next;},clearTimer:id=>timers.delete(id)});
 recovery.schedule();recovery.schedule();assert.equal(timers.size,1);recovery.cancel();assert.equal(timers.size,0);recovery.reset();recovery.schedule();timers.get(next)();timers.delete(next);recovery.schedule();timers.get(next)();timers.delete(next);recovery.schedule();assert.equal(retries,2);assert.equal(failures,1);assert.equal(recovery.attempts,2);
});

test('rolling cache reuses complete audio, pins the active track, bounds memory and revokes URLs on clear',async()=>{
 const revoked=[],URL={createObjectURL:blob=>'blob:'+blob.size+':'+Math.random(),revokeObjectURL:url=>revoked.push(url)};
 const cache=createTrackCache({URL,maxBytes:12,maxTrackBytes:8,fetch:async()=>new Response(new Uint8Array(6),{headers:{'Content-Type':'audio/wav','Content-Length':'6'}})});
 await cache.warm('1');assert(cache.get('1').startsWith('blob:'));cache.pin('1');await cache.warm('2');assert.equal(cache.status().bytes,12);await cache.warm('3');assert(cache.get('1'));assert.equal(cache.get('2'),'');assert(cache.get('3'));assert.equal(cache.status().bytes,12);cache.clear();assert.equal(cache.status().bytes,0);assert.equal(revoked.length,3);
});

test('oversized or partial audio never becomes a complete cached track and aborted preparation cannot repopulate',async()=>{
 let release,signal;const URL={createObjectURL:()=>{throw Error('No partial URL allowed');},revokeObjectURL(){}};
 const cache=createTrackCache({URL,maxTrackBytes:4,fetch:async()=>new Response(new Uint8Array(6),{headers:{'Content-Type':'audio/wav','Content-Length':'6'}})});await cache.warm('1');assert.equal(cache.status().tracks,0);assert.match(cache.status().message,/size limit/);
 const pending=createTrackCache({URL,fetch:(url,options)=>{signal=options.signal;return new Promise(r=>release=r);}});const task=pending.warm('2');pending.clear();assert(signal.aborted);release(new Response(new Uint8Array(2),{headers:{'Content-Type':'audio/wav'}}));await task;assert.equal(pending.status().tracks,0);
});

test('visualiser responds to audio, decays on pause, freezes for reduced motion and caps canvas scale',()=>{
 const model=createVisualModel(32),sample={active:true,data:new Uint8Array(128).fill(220)};assert(model.update(sample).energy>0);let result;for(let i=0;i<40;i++)result=model.update({active:false,data:new Uint8Array(128)});assert(result.energy<.001);assert.equal(model.update(sample,false,true).energy,0);
 assert.equal(artworkColour(new Uint8Array([200,50,30,255,0,0,0,255])),'200 50 30');assert.equal(artworkColour(new Uint8Array([0,0,0,255])),'');
 const ctx=new Proxy({}, {get:(target,key)=>target[key]||(()=>{}),set:(target,key,value)=>{target[key]=value;return true;}}),canvas={width:0,height:0,getBoundingClientRect:()=>({width:200,height:150}),getContext:()=>ctx};for(const mode of [0,1,2])assert(drawVisualiser(canvas,model,sample,{mode,ratio:4}));assert.equal(canvas.width,400);assert.equal(canvas.height,300);
});

test('Plex reporting is off by default, uses only own account when enabled, and exact echoes are scoped by user and track',async()=>{
 const db=initDb(':memory:');try{const history=createPlayerHistory(db),id='a'.repeat(32);history.start({id,user:'alice',key:'1',duration:10000});assert(isBrowserPlaybackEcho(db,{user:'alice',key:'1',client:browserClientId(id)}));assert(!isBrowserPlaybackEcho(db,{user:'bob',key:'1',client:browserClientId(id)}));assert(!isBrowserPlaybackEcho(db,{user:'alice',key:'2',client:browserClientId(id)}));assert(!isBrowserPlaybackEcho(db,{user:'alice',key:'1',client:'ordinary-player'}));
 const calls=[],options={config:{plex:{url:'http://plex.test',libraries:['7']}},session:{user:{source:'plex'},plexServerToken:'alice'},id,key:'1',state:'finished',position:4000,duration:10000,buildAppApiUrl:(base,p)=>new URL(p,base+'/'),buildPlexAuthHeaders:(token,more)=>({'X-Plex-Token':token,...more}),fetch:async(url,init)=>{calls.push({url:new URL(url),init});return String(url).includes('/metadata/')?Response.json({MediaContainer:{Metadata:[{type:'track',ratingKey:'1',librarySectionID:'7'}]}}):new Response('');}};
 assert.equal(await reportPlexPlayback(options),'disabled');assert.equal(calls.length,0);assert.equal(await reportPlexPlayback({...options,enabled:true}),'sent');assert.equal(calls.length,2);assert(calls.every(c=>c.init.headers['X-Plex-Token']==='alice'));assert.equal(calls[1].url.searchParams.get('state'),'stopped');assert.equal(calls[1].init.headers['X-Plex-Client-Identifier'],browserClientId(id));await assert.rejects(reportPlexPlayback({...options,enabled:true,session:{user:{source:'local'}}}),/Own Plex/);
 }finally{db.close();}
});

test('audio details expose own library format without source paths or credentials',async()=>{
 const {default:express}=await import('express'),{default:request}=await import('supertest'),{registerPlayer}=await import('../routes/api-player.js'),db=initDb(':memory:'),original=globalThis.fetch;try{db.prepare('INSERT INTO master_tracks(rating_key,track_title) VALUES(?,?)').run('1','Track');globalThis.fetch=async(url,options)=>{assert.equal(options.headers['X-Plex-Token'],'alice');return Response.json({MediaContainer:{Metadata:[{type:'track',ratingKey:'1',librarySectionID:'7',duration:100000,Media:[{audioCodec:'flac',bitrate:900,Part:[{container:'flac',key:'/library/parts/1/1/file.flac',Stream:[{streamType:2,samplingRate:44100,bitDepth:16,channels:2,gain:"-6.5",albumGain:"0",peak:"1.02",albumPeak:"1.05"}]}]}]}]}});};const app=express();app.use((req,res,next)=>{req.session={user:{username:'alice',source:req.get('X-Local')?'local':'plex'},plexServerToken:'alice'};next();});registerPlayer(app,{db,requireUser:(req,res,next)=>next(),loadConfig:()=>({plex:{url:'http://plex.test',libraries:['7']}}),buildAppApiUrl:(base,p)=>new URL(p,base+'/'),buildPlexAuthHeaders:(token,extra)=>({'X-Plex-Token':token,...extra})});const response=await request(app).get('/api/player/info/1');assert.equal(response.status,200);assert.equal(response.body.codec,'flac');assert.equal(response.body.sampleRate,44100);assert.deepEqual(response.body.loudness,{gain:-6.5,albumGain:0,peak:1.02,albumPeak:1.05});assert.equal(response.body.conversionAvailable,false);assert(!JSON.stringify(response.body).includes('/library/parts'));assert(!JSON.stringify(response.body).includes('alice'));assert.equal((await request(app).get('/api/player/info/1').set('X-Local','1')).status,403);
 }finally{globalThis.fetch=original;db.close();}
});

test('clearing the rolling cache preserves currently playing cached audio until the track changes',async()=>{
 const revoked=[],cache=createTrackCache({URL:{createObjectURL:()=> 'blob:current',revokeObjectURL:value=>revoked.push(value)},fetch:async()=>new Response(new Uint8Array(2),{headers:{'Content-Type':'audio/wav'}})});await cache.warm('1');cache.pin('1');cache.clear({keepPinned:true});assert.equal(cache.get('1'),'blob:current');assert.equal(revoked.length,0);cache.pin('2');assert.equal(cache.get('1'),'');assert.deepEqual(revoked,['blob:current']);assert.equal(cache.status().bytes,0);
});
