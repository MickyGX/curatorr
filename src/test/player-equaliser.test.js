import test from 'node:test';
import assert from 'node:assert/strict';
import {equaliserSettings,equaliserHeadroom,createEqualiser,EQ_PRESETS} from '../../public/player-equaliser.js';
test('equaliser validates stored values, bounds bands and reserves cumulative positive gain',()=>{
 assert.deepEqual(equaliserSettings({enabled:'true',bands:[Infinity,NaN,'3',-12,12]}),{enabled:false,bands:[0,0,0,-6,6]});
 assert.equal(equaliserHeadroom({enabled:true,bands:[6,6,6,6,6]}),-31);
 assert.equal(equaliserHeadroom({enabled:true,bands:[-6,-6,-6,-6,-6]}),-1);
 assert.equal(equaliserHeadroom({enabled:false,bands:[6,6,6,6,6]}),0);
});
test('equaliser attaches once to shared graph, bypasses by default, restores preferences and persists separately',()=>{
 const nodes=[],saved=new Map(),changes=[];
 const param=()=>({value:0,writes:[],cancelScheduledValues(){},setTargetAtTime(value){this.writes.push(value);}});
 const node=()=>{const n={gain:param(),frequency:param(),Q:param(),connections:[],connect(to){this.connections.push(to);},disconnect(){this.disconnected=true;}};nodes.push(n);return n;};
 const ctx={currentTime:2,sampleRate:16000,createGain:node,createBiquadFilter:node},source=node();
 const storage={getItem:key=>saved.get(key),setItem:(key,value)=>saved.set(key,value)};
 const eq=createEqualiser({storage,key:'alice',onChange:s=>changes.push(s)}),output=eq.attach(ctx,source);
 assert.equal(eq.attach(ctx,source),output);assert.equal(nodes.length,8);assert.equal(source.connections.length,1);assert.equal(nodes[1].gain.writes.at(-1),1);
 assert.equal(nodes[7].frequency.value,7200,'top band stays below Nyquist');
 eq.set({enabled:true,bands:EQ_PRESETS.warm});assert.equal(eq.snapshot().headroom,-5);assert.equal(nodes[1].gain.writes.at(-1),10**(-5/20));
 eq.set({enabled:false,bands:EQ_PRESETS.warm});assert.equal(nodes[1].gain.writes.at(-1),1);assert(nodes.slice(3).every(n=>n.gain.writes.at(-1)===0));
 const copy=eq.snapshot();copy.bands[0]=99;assert.equal(eq.snapshot().bands[0],3);
 assert.equal(createEqualiser({storage,key:'alice'}).snapshot().bands[0],3);assert.equal(createEqualiser({storage,key:'bob'}).snapshot().bands[0],0);
 eq.destroy();eq.set({enabled:true});assert(nodes.slice(1).every(n=>n.disconnected));assert(changes.length>=3);
});
