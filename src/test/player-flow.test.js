import test from 'node:test';import assert from 'node:assert/strict';import {frequencyBands,bandPath} from '../../public/player-flow.js';
test('layered progress uses distinct actual audio bands and silence produces no wave',()=>{
 const data=new Uint8Array(512),sample={data,active:true,sampleRate:48000};data[2]=255;let bands=frequencyBands(sample);assert(bands[0]>0);assert.equal(bands[1],0);assert.equal(bands[2],0);data.fill(0);data[20]=255;bands=frequencyBands(sample);assert.equal(bands[0],0);assert(bands[1]>0);assert.equal(bands[2],0);data.fill(0);data[150]=255;bands=frequencyBands(sample);assert(bands[2]>0);assert.deepEqual(frequencyBands({...sample,active:false}),[0,0,0]);assert.equal(bandPath(0,0,0),bandPath(0,5,2));assert.notEqual(bandPath(.8,0,0),bandPath(.8,1,0));assert.notEqual(bandPath(.8,0,0),bandPath(.8,0,2));
});

test('frequency rendering stops on pause, hidden pages, reduced motion and disposal',async()=>{
 const {createFlowRenderer}=await import('../../public/player-flow.js');let next=0,calls=0;const frames=new Map(),events={},mediaEvents={},paths=[{},{},{}].map(()=>({setAttribute(name,value){this[name]=value;}}));
 const reduced={matches:false,addEventListener(name,fn){mediaEvents[name]=fn;},removeEventListener(name){delete mediaEvents[name];}},document={hidden:false,addEventListener(name,fn){events[name]=fn;},removeEventListener(name){delete events[name];}},window={matchMedia:()=>reduced,requestAnimationFrame(fn){const id=++next;frames.set(id,fn);return id;},cancelAnimationFrame(id){frames.delete(id);}};
 let state={paused:false,phase:'playing',position:50,duration:100};const renderer=createFlowRenderer({root:{querySelectorAll:()=>paths},window,document,getState:()=>state,sample:()=>{calls++;return {active:true,data:new Uint8Array(512).fill(70),sampleRate:48000};}}),step=time=>{const [id,fn]=frames.entries().next().value;frames.delete(id);fn(time);};
 renderer.update(true);assert.equal(frames.size,1);step(100);assert.equal(calls,1);assert.equal(frames.size,1);assert.notEqual(paths[0].d,bandPath(0,0,0));
 state={paused:true,phase:'paused'};renderer.update(true);assert.equal(frames.size,0);assert.equal(paths[0].d,bandPath(0,0,0));
 state={paused:false,phase:'playing'};renderer.update(true);document.hidden=true;events.visibilitychange();assert.equal(frames.size,0);document.hidden=false;events.visibilitychange();assert.equal(frames.size,1);
 reduced.matches=true;mediaEvents.change();assert.equal(frames.size,0);reduced.matches=false;mediaEvents.change();assert.equal(frames.size,1);renderer.update(false);assert.equal(frames.size,0);renderer.update(true);renderer.destroy();assert.equal(frames.size,0);assert.deepEqual(events,{});assert.deepEqual(mediaEvents,{});
});

test('each frequency layer forms a complete wave within played progress, including seeking to the start and end',()=>{
 for(const progress of [0,.01,.4,1,2,-1]){const path=bandPath(.8,1,0,progress),pairs=path.match(/-?\d+(?:\.\d+)?/g).map(Number),points=Array.from({length:pairs.length/2},(_,i)=>pairs.slice(i*2,i*2+2)),end=800*Math.max(0,Math.min(1,progress));assert(points.every(([x])=>x>=0&&x<=end));assert.equal(points.at(-1)[0],end);assert.equal(points.at(-1)[1],20);assert.equal(points.at(-2)[1],20,'wave rejoins the progress baseline at the played point');}
});
