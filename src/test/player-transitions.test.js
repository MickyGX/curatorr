import {createListeningReporter} from '../../public/player-history.js';
import test from 'node:test';import assert from 'node:assert/strict';
import {createAudioTransport} from '../../public/player-audio-transport.js';
import {createDecodedStore} from '../../public/player-decoded-store.js';
import {transitionTiming} from '../../public/player-transition-core.js';
import {createPlayerEngine} from '../../public/player-engine.js';
const flush=async()=>{for(let i=0;i<3;i++)await new Promise(resolve=>setImmediate(resolve));};
class NativeAudio extends EventTarget{paused=true;currentTime=0;duration=8;volume=.65;muted=false;readyState=4;src='';pause(){this.paused=true;this.dispatchEvent(new Event('pause'));}load(){this.currentTime=0;}removeAttribute(){this.src='';}async play(){this.paused=false;this.dispatchEvent(new Event('playing'));this.dispatchEvent(new Event('play'));}}
class Param{calls=[];setValueAtTime(...args){this.calls.push(['set',...args]);}linearRampToValueAtTime(...args){this.calls.push(['ramp',...args]);}cancelScheduledValues(...args){this.calls.push(['cancel',...args]);}setTargetAtTime(){}}
class Node{gain=new Param();connect(node){(this.outputs||=[]).push(node);}disconnect(){this.disconnected=true;}}
class Context{static last;currentTime=0;sampleRate=48000;state='running';destination=new Node();sources=[];constructor(){Context.last=this;}createGain(){return new Node();}createAnalyser(){return Object.assign(new Node(),{frequencyBinCount:512,getByteTimeDomainData(){},getByteFrequencyData(){}});}createMediaElementSource(){return new Node();}createBufferSource(){const node=Object.assign(new Node(),{start(when,offset){this.when=when;this.offset=offset;},stop(){this.stopped=true;}});this.sources.push(node);return node;}async decodeAudioData(){return {duration:8,length:384000,numberOfChannels:2};}async resume(){this.state='running';}async close(){this.state='closed';}}
const track=n=>({key:String(n),title:'Track '+n,artist:'Artist '+n,album:'Album '+n,duration:8000});
function setup({mode='gapless',fetch:providedFetch,contextClass=Context,reporterFactory,deviceMemory,coarse=false,narrow=false}={}){
 const native=new NativeAudio(),timers=new Map(),finished=[],states=[],requests=[];let counter=0,id=0,engine;
 const fetch=providedFetch|| (async(url,options)=>{requests.push(url);return url.includes('/info/')?Response.json({duration:8000,channels:2}):new Response(new Uint8Array(12),{headers:{'Content-Type':'audio/wav'}});});
 const audio=createAudioTransport({nativeAudio:native,window:{AudioContext:contextClass,navigator:{deviceMemory},localStorage:{getItem:()=>null,setItem(){}},matchMedia:query=>({matches:query.includes("pointer")?coarse:narrow})},fetch,identity:'alice',setTimer:fn=>{timers.set(++counter,fn);return counter;},clearTimer:key=>timers.delete(key),advance:(entry,commit)=>engine.adoptPrepared(entry,commit)});
 engine=createPlayerEngine({audio,fetch,prepareAudio:()=>audio.ensureContext(),id:()=>String(++id),reporter:reporterFactory?reporterFactory(audio,()=>engine?.current()):{finish(){if(engine?.current())finished.push({key:engine.current().key,time:audio.currentTime});}},resolveSource:track=>{audio.selectTrack(track);return '/api/player/stream/'+track.key;},onState:state=>{states.push(state);const next=engine?.preparedNext();audio.setPlan({track:next,blocked:state.phase!=='playing'||state.paused,sameAlbum:!!next&&next.album===state.track?.album&&!state.shuffle});}});
 audio.setMode(mode);
 async function step(time){Context.last.currentTime=time;const work=[...timers.values()];timers.clear();for(const fn of work)fn();await flush();}
 return {audio,native,engine,finished,states,requests,step,timers,destroy(){engine.destroy();audio.destroy();}};
}
test('scheduled gapless handoff uses the exact decoded boundary and preserves queue identities and the history boundary',async()=>{
 const s=setup();s.engine.setQueue([track(1),track(2)],0,true);await flush();await s.step(.4);const sources=Context.last.sources;assert.equal(sources.length,2);assert.equal(sources[1].when,sources[0].when+8);const ids=s.engine.snapshot(true).queue.map(t=>t.id);await s.step(8.021);assert.equal(s.engine.current().key,'2');assert.equal(s.finished.filter(t=>t.key==='1').length,1);assert.equal(s.finished.find(t=>t.key==='1').time,8);assert.deepEqual(s.engine.snapshot(true).queue.map(t=>t.id),ids);assert.equal(s.native.paused,true,'decoded audio does not also play the HTML stream');assert.equal(s.audio.paused,false);assert(s.audio.currentTime<.01);s.destroy();
});
test('crossfade uses complementary envelopes, logical handoff occurs once, and pause stops outgoing and incoming audio',async()=>{
 const s=setup({mode:'2'});s.engine.setQueue([track(1),track(2)],0,true);await flush();await s.step(.4);const sources=Context.last.sources;assert.equal(sources[1].when,sources[0].when+6);await s.step(6.1);assert.equal(s.engine.current().key,'2');assert.equal(s.finished.filter(t=>t.key==='1').length,1);assert.equal(s.finished.find(t=>t.key==='1').time,6.08);s.engine.command('pause');assert(sources.every(n=>n.stopped));assert.equal(s.audio.paused,true);assert.equal(s.timers.size,0);s.destroy();
});
test('same-album continuity suppresses crossfade and end-of-track sleep cancels a scheduled successor before repeat',async()=>{
 const s=setup({mode:'4'});s.engine.setQueue([track(1),{...track(2),album:track(1).album}],0,true);await flush();await s.step(.4);assert.equal(Context.last.sources[1].when,8.02);s.engine.command('sleep','track');assert.equal(Context.last.sources[1].stopped,true);await s.step(8.1);assert.equal(s.engine.current().key,'1');assert.equal(s.audio.paused,true);assert.match(s.engine.snapshot().status,/Sleep timer finished/);s.destroy();
});
test('queue edits cancel only the stale scheduled successor; seek and stop cancel every obsolete source',async()=>{
 const s=setup();s.engine.setQueue([track(1),track(2)],0,true);await flush();await s.step(.4);const original=Context.last.sources[0],oldNext=Context.last.sources[1];s.engine.add([track(3)],'next');await flush();assert.equal(oldNext.stopped,true);assert.equal(original.stopped,undefined);assert.deepEqual(s.engine.snapshot(true).queue.map(t=>t.key),['1','3','2']);s.engine.command('seek',.5);await flush();assert.equal(original.stopped,true);assert.equal(s.engine.current().key,'1');assert(s.audio.currentTime>=4);s.engine.command('stop');assert(Context.last.sources.every(n=>n.stopped));assert.equal(s.engine.snapshot().total,0);s.destroy();
});
test('preparation failure falls back honestly and is not retried on every transport tick',async()=>{
 const calls=[];const s=setup({fetch:async url=>{calls.push(url);return url.includes('/info/')?Response.json({duration:url.endsWith('/2')?1200000:8000,channels:2}):new Response(new Uint8Array(12),{headers:{'Content-Type':'audio/wav'}});}});s.engine.setQueue([track(1),track(2)],0,true);await flush();await s.step(.4);await s.step(1);await s.step(2);assert.equal(calls.filter(u=>u==='/api/player/info/2').length,1);assert.match(s.audio.status().message,/memory limit/);assert.equal(s.engine.current().key,'1');assert.equal(s.audio.paused,false);s.destroy();
});
test('pause during an uncancellable decode discards its late result and cannot start sound',async()=>{
 let release;class Slow extends Context{decodeAudioData(){return new Promise(resolve=>release=resolve);}}
 const s=setup({contextClass:Slow});s.engine.setQueue([track(1)],0,true);await flush();s.engine.command('pause');release({duration:8,length:384000,numberOfChannels:2});await flush();assert.equal(Context.last.sources.length,0);assert.equal(s.audio.paused,true);assert.equal(s.native.paused,true);s.destroy();
});
test('decoded memory is bounded before download, validates complete responses and discards cancelled preparation',async()=>{
 let downloads=0;const store=createDecodedStore({maxBytes:100,maxTrackBytes:100,sampleRate:()=>10,decode:async()=>({length:8,numberOfChannels:1,duration:.8}),fetch:async url=>url.includes('/info/')?Response.json({duration:10000,channels:2}):(downloads++,new Response(new Uint8Array(2),{headers:{'Content-Type':'audio/wav'}}))});await assert.rejects(store.load({key:'1'}),/memory limit/);assert.equal(downloads,0);assert.equal(store.status().bytes,0);
});
test('transition timing clamps long fades, preserves albums and rejects late scheduling',()=>{
 assert.deepEqual(transitionTiming({end:10,now:1,currentDuration:10,nextDuration:4,seconds:8}),{start:8,end:10,fade:2});assert.deepEqual(transitionTiming({end:10,now:1,currentDuration:10,nextDuration:4,seconds:8,sameAlbum:true}),{start:10,end:10,fade:0});assert.equal(transitionTiming({end:10,now:9.99,currentDuration:10,nextDuration:4}),null);
});

test('cancelled decodes are serialized, cannot repopulate the store, and a later request can recover',async()=>{
 let firstRelease,decodes=0,downloads=0;const store=createDecodedStore({sampleRate:()=>10,maxBytes:200,maxTrackBytes:100,fetch:async url=>url.includes('/info/')?Response.json({duration:1000,channels:1}):(downloads++,new Response(new Uint8Array(2),{headers:{'Content-Type':'audio/wav'}})),decode:async()=>{decodes++;if(decodes===1)await new Promise(resolve=>firstRelease=resolve);return {length:10,numberOfChannels:1,duration:1};}});store.pin(['1']);const first=store.load({key:'1'});const rejected=assert.rejects(first,{name:'AbortError'});await flush();store.pin(['2']);const second=store.load({key:'2'});await flush();assert.equal(decodes,1);assert.equal(downloads,1);firstRelease();await rejected;await second;assert.equal(decodes,2);assert.equal(store.get('1'),null);assert(store.get('2'));assert.equal(store.status().bytes,40);store.clear();assert.equal(store.status().bytes,0);
});
test('a crossfade produces one finished history report per track and never credits overlapping wall time twice',async()=>{
 const originalWindow=globalThis.window,listeners=[],reports=[];let reporter;globalThis.window={addEventListener(name,fn){if(name==='pagehide')listeners.push(fn);}};
 const s=setup({mode:'2',reporterFactory:(audio,getTrack)=>(reporter=createListeningReporter({audio,getTrack,csrf:()=>'',clock:()=>Context.last.currentTime*1000,request:async(url,options)=>{reports.push(JSON.parse(options.body));return Response.json({ok:true});}}))});
 try{s.engine.setQueue([track(1),track(2)],0,true);await flush();await s.step(.4);await s.step(6.1);await s.step(9);s.engine.command('stop');await reporter.flush();const finished=reports.filter(r=>r.state==='finished');assert.equal(finished.length,2);assert.equal(new Set(finished.map(r=>r.id)).size,2);assert.deepEqual(finished.map(r=>r.key),['1','2']);assert(finished.reduce((n,r)=>n+r.listenedMs,0)<=9000,'only one track owns each overlap interval');assert(finished.every(r=>r.listenedMs>0));}finally{s.destroy();for(const fn of listeners)fn();globalThis.window=originalWindow;}
});
test('unsupported decoding falls back to ordinary playback and preserves seek, mute and volume controls',async()=>{
 class Unsupported extends Context{async decodeAudioData(){throw new DOMException('Unsupported codec','EncodingError');}}
 const s=setup({contextClass:Unsupported});try{s.engine.setQueue([track(1)],0,true);await flush();assert.equal(s.audio.status().backend,'direct');assert.match(s.audio.status().message,/fallback/);assert.equal(s.native.paused,false);s.engine.command('volume',.3);assert.equal(s.audio.volume,.3);s.engine.command('mute');assert.equal(s.audio.muted,true);s.engine.command('seek',.5);assert.equal(s.native.currentTime,4);}finally{s.destroy();}
});

 test('decoded budget distinguishes touch desktops, mobile viewports and constrained devices',async()=>{
 for(const [options,mb]of [[{coarse:true},256],[{coarse:true,narrow:true},192],[{deviceMemory:2},96]]){
  const s=setup(options);try{s.engine.setQueue([track(1)],0,true);await flush();assert.equal(s.audio.status().limit,mb*1024*1024);}finally{s.destroy();}
 }
});

test('scheduled repeat-one keeps the queue identity but creates a fresh history boundary',async()=>{
 const s=setup();try{s.engine.setQueue([track(1)],0,true);await flush();s.engine.command('repeat');s.engine.command('repeat');await s.step(.4);const entry=s.engine.current().id;assert.equal(Context.last.sources.length,2);await s.step(8.03);assert.equal(s.engine.current().id,entry);assert.equal(s.finished.filter(t=>t.key==='1').length,1);assert(s.audio.currentTime<.02);assert.equal(s.audio.paused,false);}finally{s.destroy();}
});

test('an explicit converted source bypasses original decoding and scheduled transitions without changing preference',async()=>{const native=new NativeAudio();let reads=0;const audio=createAudioTransport({nativeAudio:native,window:{AudioContext:Context,localStorage:{getItem:()=> 'gapless',setItem(){}},navigator:{}},fetch:async()=>{reads++;throw Error('Original must not be fetched');}});try{audio.selectTrack(track(1),{directOnly:true});audio.src='blob:converted';await audio.play();audio.setPlan({track:track(2),sameAlbum:false});assert.equal(reads,0);assert.equal(native.paused,false);assert.equal(audio.status().mode,'gapless');assert.equal(audio.status().backend,'direct');assert.match(audio.status().message,/MP3 conversion/);assert.equal(audio.status().prepared,'');}finally{audio.destroy();}});

test('visualiser analysis precedes output volume so muting cannot flatten its input',async()=>{class Metered extends Context{createGain(){const gain=super.createGain();(this.gains||=[]).push(gain);return gain;}createAnalyser(){return this.meter=super.createAnalyser();}}const f=setup({contextClass:Metered});try{f.engine.setQueue([track(1)],0,true);await flush();const c=Context.last;assert.equal(c.gains[0].outputs[0],c.meter);assert.equal(c.meter.outputs[0],c.gains[1]);assert.equal(c.gains[1].outputs[0],c.destination);f.engine.command('mute');assert.equal(c.gains[1].gain.calls.at(-1)[1],0);assert.equal(c.gains[0].outputs[0],c.meter);}finally{f.destroy();}});


test('a direct-to-decoded source reload retains a seek applied by early native metadata',async()=>{
 let release;class Slow extends Context{decodeAudioData(){return new Promise(resolve=>release=resolve);}}
 const s=setup({mode:'off',contextClass:Slow});
 try{s.engine.setQueue([track(1),track(2)],0,true);await flush();s.native.currentTime=3.5;const entries=s.engine.snapshot(true).queue.map(t=>t.id),finished=s.finished.length;
  s.audio.setMode('gapless');s.engine.command('reload-source');await flush();assert.equal(typeof release,'function');
  s.native.dispatchEvent(new Event('loadedmetadata'));assert.equal(s.native.currentTime,3.5,'native metadata applies the engine pending seek before decoding finishes');
  release({duration:8,length:384000,numberOfChannels:2});await flush();
  assert.equal(s.audio.status().backend,'scheduled');assert.equal(s.audio.currentTime,3.5,'decoded playback starts at the same requested position');
  assert.deepEqual(s.engine.snapshot(true).queue.map(t=>t.id),entries);assert.equal(s.finished.length,finished,'source reload preserves the listening session');
 }finally{s.destroy();}
});
