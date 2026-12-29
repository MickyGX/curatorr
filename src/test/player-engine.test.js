import {createSleepTimer} from '../../public/player-sleep.js';
import {createStreamRecovery} from '../../public/player-recovery.js';
import test from 'node:test';import assert from 'node:assert/strict';
import {createPlayerEngine} from '../../public/player-engine.js';
const track=n=>({key:String(n),title:'Track '+n,artist:'Artist',album:'Album',duration:120000});
const flush=()=>new Promise(resolve=>setImmediate(resolve));
class Audio extends EventTarget{constructor(){super();this.paused=true;this.currentTime=0;this.duration=120;this.volume=.65;this.muted=false;this.playCalls=0;this.src='';}pause(){this.paused=true;this.dispatchEvent(new Event('pause'));}removeAttribute(){this.src='';}load(){this.currentTime=0;}async play(){this.playCalls++;if(this.gate)await this.gate;this.paused=false;this.dispatchEvent(new Event('playing'));this.dispatchEvent(new Event('play'));}}
function setup(options={}){const audio=new Audio(),states=[],saved=new Map();let id=0,finished=0;const engine=createPlayerEngine({audio,fetch:async()=>Response.json({tracks:[track(9)]}),storage:{getItem:k=>saved.get(k)||null,setItem:(k,v)=>saved.set(k,v)},id:()=>String(++id),reporter:{finish(){finished++;}},onState:s=>states.push(s),...options});return {engine,audio,states,saved,finished:()=>finished};}
test('queue entries are independent, edits preserve the playing entry and removal is undoable',async()=>{
 const {engine:e,audio:a}=setup();e.setQueue([track(1),track(2),track(2),track(3)],0,true);await flush();a.currentTime=23;const [one,two,duplicate,three]=e.snapshot(true).queue;assert.notEqual(two.id,duplicate.id);
 e.moveStep(three.id,'next');assert.deepEqual(e.snapshot(true).queue.map(t=>t.key),['1','3','2','2']);assert.equal(a.currentTime,23);assert.equal(e.current().id,one.id);
 e.remove(two.id);assert.equal(e.snapshot().canUndo,true);assert.equal(e.snapshot().total,3);e.undoRemove();assert.equal(e.snapshot().total,4);assert.equal(e.current().id,one.id);assert.equal(a.currentTime,23);
 e.remove(one.id);assert.equal(e.current().id,one.id,'current entry cannot be removed accidentally');
 e.select(2,false);const current=e.current().id;e.remove(one.id);assert.equal(e.current().id,current,'removing an earlier entry preserves selection');e.undoRemove();assert.equal(e.current().id,current);
 assert.equal(e.snapshot().queue,undefined,'transport ticks do not clone the full queue');
});
test('rapid play/pause during audio preparation never starts after the user cancels',async()=>{
 let release;const gate=new Promise(r=>release=r),{engine:e,audio:a}=setup({prepareAudio:()=>gate});e.setQueue([track(1)]);e.command('toggle');assert.equal(e.snapshot().pending,true);assert.equal(e.snapshot().paused,false);e.command('toggle');assert.equal(e.snapshot().paused,true);release();await flush();assert.equal(a.playCalls,0);assert.equal(a.paused,true);
 e.command('toggle');await flush();assert.equal(a.paused,false);e.command('toggle');assert.equal(a.paused,true);
});
test('pause wins over an unresolved audio.play promise and changing tracks cancels stale starts',async()=>{
 const {engine:e,audio:a}=setup();e.setQueue([track(1),track(2)]);let release;a.gate=new Promise(r=>release=r);e.command('play');await flush();e.command('pause');release();await flush();assert.equal(a.paused,true);
 let prep;const other=setup({prepareAudio:()=>new Promise(r=>prep=r)});other.engine.setQueue([track(1),track(2)]);other.engine.command('play');other.engine.select(1,false);prep();await flush();assert.equal(other.audio.playCalls,0);assert.equal(other.engine.current().key,'2');
});
test('shuffle leaves previous listening/current track intact; repeat creates a fresh play and controls agree',async()=>{
 const {engine:e,audio:a,finished}=setup({random:()=>0});e.setQueue([track(1),track(2),track(3),track(4)],1,true);await flush();const old=e.snapshot(true).queue.slice(0,2).map(t=>t.id);a.currentTime=31;e.command('shuffle');assert.deepEqual(e.snapshot(true).queue.slice(0,2).map(t=>t.id),old);assert.equal(a.currentTime,31);
 e.command('repeat');assert.equal(e.snapshot().repeat,'all');e.command('repeat');assert.equal(e.snapshot().repeat,'one');const calls=a.playCalls,ends=finished();a.dispatchEvent(new Event('ended'));await flush();assert.equal(e.current().key,'2');assert.equal(a.playCalls,calls+1);assert(finished()>ends);
 e.command('previous');await flush();assert.equal(e.current().key,'1');e.command('volume',.3);assert.equal(e.snapshot().volume,.3);e.command('mute');assert.equal(e.snapshot().muted,true);
});
test('a stale selection request cannot replace a newer queue or restart after stop',async()=>{
 let release;const {engine:e}=setup({fetch:()=>new Promise(r=>release=r)});e.setQueue([track(1)]);const pending=e.playSelection({kind:'track',key:'9'});e.command('stop');release(Response.json({tracks:[track(9)]}));await pending;assert.equal(e.snapshot().total,0);
});
test('queue restoration migrates the existing listener queue; destruction keeps saved queue data',()=>{
 const {engine:e,saved}=setup();saved.set('curatorr-room-v1:alice',JSON.stringify({queue:[track(1),track(2)],index:1}));assert.equal(e.restore('alice'),true);assert.equal(e.current().key,'2');assert.equal(e.snapshot().paused,true);e.destroy();assert.equal(JSON.parse(saved.get('curatorr-player-v2:alice')).queue.length,2);
});

test('queue IDs also work on a LAN HTTP origin without randomUUID',async()=>{
 const {default:vm}=await import('node:vm'),{default:fs}=await import('node:fs');const source=fs.readFileSync(new URL('../../public/player-engine.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export function createPlayerEngine','function createPlayerEngine')+'\nthis.createPlayerEngine=createPlayerEngine;';let counter=0;const context={createSleepTimer,createStreamRecovery,setTimeout,clearTimeout,Date,crypto:{getRandomValues(bytes){bytes.fill(++counter);return bytes;}},Uint8Array,URLSearchParams};vm.runInNewContext(source,context);const engine=context.createPlayerEngine({audio:new Audio(),fetch:async()=>{}});engine.setQueue([track(1),track(1)]);const queue=engine.snapshot(true).queue;assert.match(queue[0].id,/^[a-f0-9]{32}$/);assert.notEqual(queue[0].id,queue[1].id);engine.destroy();
});

test('drawer Play next and Add to queue preserve playback and insert complete selections in order',async()=>{
 for(const kind of ['track','album','artist','playlist']){const selected=kind==='track'?[track(9)]:[track(9),track(10)],{engine:e,audio:a}=setup({fetch:async()=>Response.json({tracks:selected,label:kind+' selection'})});e.setQueue([track(1),track(2)],0,true);await flush();a.currentTime=26;const id=e.current().id;
  await e.playSelection({kind,key:'9',artist:'Artist',album:'Album'},'next');assert.deepEqual(e.snapshot(true).queue.map(t=>t.key),['1',...selected.map(t=>t.key),'2']);assert.equal(e.current().id,id);assert.equal(a.currentTime,26);assert.equal(a.paused,false);
  await e.playSelection({kind,key:'9',artist:'Artist',album:'Album'},'end');assert.deepEqual(e.snapshot(true).queue.map(t=>t.key),['1',...selected.map(t=>t.key),'2',...selected.map(t=>t.key)]);assert.equal(e.current().id,id);assert.equal(a.currentTime,26);e.destroy();
 }
 const {engine:e,audio:a}=setup();await e.playSelection({kind:'track',key:'9'},'next');assert.equal(e.current().key,'9');assert.equal(a.paused,true,'queuing into an empty player does not unexpectedly start audio');
 const bad=setup({fetch:async()=>new Response('',{status:403})});bad.engine.setQueue([track(1)]);await bad.engine.playSelection({kind:'playlist',key:'denied'},'end');assert.equal(bad.engine.snapshot().total,1);assert.equal(bad.engine.current().key,'1');
});

test('favourite play and shuffle replace the full selection, shuffle the first track too, and preserve queue on failure',async()=>{
 const tracks=[track(1),track(2),track(3)],urls=[],{engine:e}=setup({random:()=>0,fetch:async url=>{urls.push(url);return Response.json({tracks,label:'Favourite tracks'});}});
 await e.playSelection({kind:'favourites',key:'tab=tracks&q=A%26B'},'play');assert.deepEqual(e.snapshot(true).queue.map(t=>t.key),['1','2','3']);assert.equal(e.snapshot().shuffle,false);assert.equal(urls[0],'/library/favourites-playback?tab=tracks&q=A%26B');
 await e.playSelection({kind:'favourites',key:'tab=tracks'},'shuffle');assert.deepEqual(e.snapshot(true).queue.map(t=>t.key),['2','3','1']);assert.equal(e.snapshot().shuffle,true);assert.equal(e.current().key,'2');
 const failed=setup({fetch:async()=>Response.json({error:'Narrow your filters.'},{status:502})});failed.engine.setQueue([track(9)]);await failed.engine.playSelection({kind:'favourites',key:'tab=albums'},'shuffle');assert.equal(failed.engine.current().key,'9');assert.equal(failed.engine.snapshot().status,'Narrow your filters.');
});

test('position checkpoints restore paused at the correct point and network errors retry at most twice',async()=>{
 let now=10000,next=0;const timers=new Map(),{engine:e,audio:a,saved}=setup({clock:()=>now,setTimer:fn=>{timers.set(++next,fn);return next;},clearTimer:id=>timers.delete(id)});e.restore('alice');e.setQueue([track(1),track(2)]);a.currentTime=37;a.dispatchEvent(new Event('timeupdate'));const snapshot=JSON.parse(saved.get('curatorr-player-v2:alice'));assert.equal(snapshot.position,37);e.destroy();
 const restored=setup({storage:{getItem:key=>saved.get(key),setItem:(key,value)=>saved.set(key,value)}});restored.engine.restore('alice');assert.equal(restored.engine.snapshot().paused,true);restored.audio.dispatchEvent(new Event('loadedmetadata'));assert.equal(restored.audio.currentTime,37);assert.equal(restored.audio.playCalls,0);
 const playing=setup({setTimer:fn=>{timers.set(++next,fn);return next;},clearTimer:id=>timers.delete(id)});playing.engine.setQueue([track(1)],0,true);await flush();playing.audio.error={code:2};playing.audio.dispatchEvent(new Event('error'));assert.equal(playing.engine.snapshot().phase,'recovering');playing.engine.command('pause');assert.equal(timers.size,0);playing.engine.command('play');await flush();for(let i=0;i<2;i++){playing.audio.dispatchEvent(new Event('error'));const fn=timers.get(next);timers.delete(next);fn();await flush();}playing.audio.dispatchEvent(new Event('error'));assert.equal(playing.engine.snapshot().canRetry,true);playing.engine.destroy();restored.engine.destroy();
});

test('switching listeners preserves their independent checkpoints without starting audio',()=>{
 const {engine:e,audio:a,saved}=setup();e.restore('alice');e.setQueue([track(1)]);a.currentTime=23;e.command('pause');e.restore('bob');e.setQueue([track(2)]);a.currentTime=9;e.command('pause');e.restore('alice');a.dispatchEvent(new Event('loadedmetadata'));assert.equal(e.current().key,'1');assert.equal(a.currentTime,23);assert.equal(JSON.parse(saved.get('curatorr-player-v2:bob')).queue[0].key,'2');assert.equal(a.playCalls,0);e.destroy();
});

test('pause cancels a pending selection request and its late result cannot restart audio',async()=>{
 let release,signal;const {engine:e,audio:a}=setup({fetch:(url,options)=>{signal=options.signal;return new Promise(r=>release=r);}});e.setQueue([track(1)]);const pending=e.playSelection({kind:'album',artist:'Artist',album:'Album'});e.command('pause');assert(signal.aborted);release(Response.json({tracks:[track(2)]}));await pending;assert.equal(e.current().key,'1');assert.equal(a.playCalls,0);e.destroy();
});

test('confirmed recommendation artist identities survive queue storage and paused restoration',()=>{const {engine:e,saved}=setup();e.restore('alice');const identity='plex://artist/5d07bbfc403c6402904a6157';e.setQueue([{...track(1),artistIdentity:identity,artistAliases:['Suede','The London Suede']}]);e.command('pause');const restored=setup({storage:{getItem:key=>saved.get(key),setItem:(key,value)=>saved.set(key,value)}});restored.engine.restore('alice');assert.equal(restored.engine.current().artistIdentity,identity);assert.deepEqual(restored.engine.current().artistAliases,['Suede','The London Suede']);assert.equal(restored.audio.playCalls,0);e.destroy();restored.engine.destroy();});

test('Up next follows queue edits, shuffle, repeat, sleep and radio without exposing a stale next song',()=>{
 const {engine:e}=setup({random:()=>0});try{
 e.setQueue([track(1),track(2),track(3)]);assert.equal(e.snapshot().upNext.key,'2');
 e.add([track(4)],'next');assert.equal(e.snapshot().upNext.key,'4');const four=e.snapshot().upNext.id;e.remove(four);assert.equal(e.snapshot().upNext.key,'2');e.undoRemove();assert.equal(e.snapshot().upNext.id,four);
 e.moveStep(e.snapshot(true).queue.find(t=>t.key==='3').id,'next');assert.equal(e.snapshot().upNext.key,'3');e.command('shuffle');assert.equal(e.snapshot().upNext.id,e.snapshot(true).queue[1].id);
 e.select(e.snapshot().total-1,false);assert.equal(e.snapshot().upNext,null);assert.equal(e.snapshot().upNextLabel,'End of queue');e.command('repeat');assert.equal(e.snapshot().upNext.id,e.snapshot(true).queue[0].id);e.command('repeat');assert.equal(e.snapshot().upNext.id,e.current().id);assert.equal(e.snapshot().upNextLabel,'Repeating this track');
 e.command('sleep','track');assert.equal(e.snapshot().upNext,null);assert.equal(e.snapshot().upNextLabel,'Sleep at end of track');e.command('sleep','off');assert.equal(e.snapshot().upNext.id,e.current().id);e.command('repeat');e.command('radio',{enabled:true});assert.equal(e.snapshot().upNext,null);assert.equal(e.snapshot().upNextLabel,'Radio will choose next');e.add([track(5)]);assert.equal(e.snapshot().upNext.key,'5');e.command('stop');assert.equal(e.snapshot().upNext,null);assert.equal(e.snapshot().upNextLabel,'');
 }finally{e.destroy();}
});

test('switching original/converted source preserves queue, position and the existing listening session',()=>{let converted=false;const f=setup({resolveSource:()=>converted?'blob:converted':'/original'}),e=f.engine,a=f.audio;e.setQueue([track(1),track(2)]);const finished=f.finished(),queue=e.snapshot(true).queue;a.currentTime=23;converted=true;e.command('reload-source');assert.equal(a.src,'blob:converted');a.dispatchEvent(new Event('loadedmetadata'));assert.equal(a.currentTime,23);assert.deepEqual(e.snapshot(true).queue,queue);assert.equal(a.paused,true);assert.equal(f.finished(),finished,'source switch never creates another history boundary');converted=false;e.command('reload-source');assert.equal(a.src,'/original');assert.equal(f.finished(),finished);e.destroy();});
