import test from 'node:test';import assert from 'node:assert/strict';
import {createSleepTimer} from '../../public/player-sleep.js';
import {levelGain,createSoundController} from '../../public/player-sound.js';
import {createPlayerEngine} from '../../public/player-engine.js';
test('sleep timer uses wall time, replaces/cancels deadlines and expires once after a suspended tab wakes',()=>{
 let now=0,id=0,expired=0;const jobs=new Map(),timer=createSleepTimer({clock:()=>now,setTimer:fn=>{jobs.set(++id,fn);return id;},clearTimer:key=>jobs.delete(key),expire:()=>expired++});
 timer.set(15);assert.equal(timer.snapshot().remaining,900);timer.set(30);assert.equal(jobs.size,1);assert.equal(timer.snapshot().minutes,30);now=1800001;const tick=jobs.get(id);jobs.delete(id);tick();assert.equal(expired,1);assert.equal(timer.snapshot().mode,'off');assert.equal(jobs.size,0);
 timer.set(15);timer.set('off');assert.equal(jobs.size,0);assert.equal(timer.ended(),false);timer.set('track');assert(timer.ended());assert(!timer.ended());assert.equal(expired,2);timer.set(15);timer.destroy();assert.equal(jobs.size,0);
});
test('end-of-track sleep takes precedence over repeat and the next track while preserving the queue',async()=>{
 class Audio extends EventTarget{paused=true;duration=120;currentTime=0;volume=.6;pause(){this.paused=true;}load(){}removeAttribute(){}async play(){this.paused=false;}}
 const audio=new Audio(),engine=createPlayerEngine({audio,fetch:async()=>{},id:()=>String(Math.random())});engine.setQueue([{key:'1',title:'One'},{key:'2',title:'Two'}],0,true);await new Promise(r=>setImmediate(r));engine.command('repeat');engine.command('repeat');engine.command('sleep','track');audio.dispatchEvent(new Event('ended'));assert.equal(engine.current().key,'1');assert(audio.paused);assert.equal(engine.snapshot().total,2);assert.equal(engine.snapshot().sleep.mode,'off');assert.match(engine.snapshot().status,/Sleep timer finished/);engine.command('sleep',15);engine.command('stop');assert.equal(engine.snapshot().sleep.mode,'off');engine.destroy();
});
test('levelling honours track/album intent, zero gain metadata, headroom and malformed input without amplifying',()=>{
 assert.equal(levelGain({loudness:{gain:-6,albumGain:-3,peak:.9,albumPeak:1}},'off').gain,1);
 assert.equal(levelGain({loudness:{gain:-6}},'track').gain,10**(-6/20));assert.equal(levelGain({loudness:{gain:-6,albumGain:-3}},'album').gain,10**(-3/20));
 assert(levelGain({loudness:{gain:0,peak:1}},'track').gain<1);assert(levelGain({loudness:{gain:12,peak:2}},'track').gain<.45);
 for(const gain of [null,undefined,'-6',NaN,Infinity,-99,99])assert.equal(levelGain({loudness:{gain}},'track').gain,1);
 assert.equal(levelGain({loudness:{gain:-3}},'album').gain,1,'album mode does not substitute track analysis');
});
test('sound processing is opt-in, persists by listener, cancels stale analysis and bypasses on failure',async()=>{
 const pending=[],saved=new Map(),writes=[],controller=createSoundController({storage:{getItem:k=>saved.get(k),setItem:(k,v)=>saved.set(k,v)},key:'alice',fetch:(url,options)=>new Promise(resolve=>pending.push({url,options,resolve}))});
 controller.attach({currentTime:7},{gain:{cancelScheduledValues(){},setTargetAtTime(value){writes.push(value);}}});controller.track('1');assert.equal(pending.length,0);controller.setMode('track');assert.equal(saved.get('alice'),'track');controller.track('2');assert(pending[0].options.signal.aborted);
 pending[0].resolve(Response.json({loudness:{gain:-24}}));pending[1].resolve(Response.json({loudness:{gain:-6}}));await new Promise(r=>setImmediate(r));assert.equal(writes.at(-1),10**(-6/20));controller.setMode('off');assert.equal(writes.at(-1),1);controller.destroy();
});
