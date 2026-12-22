import test from 'node:test';
import assert from 'node:assert/strict';
import {watchRatings,announceRating,sameRatedItem} from '../../public/rating-sync.js';
test('ratings notify every matching surface, isolate item kinds, and prune closed menus',()=>{
 class Change extends Event{constructor(type,init){super(type);this.detail=init.detail;}}
 const window=new EventTarget();window.CustomEvent=Change;const calls=[];let alive=true;
 const entry=(name,item,live=()=>true)=>({item:()=>item,live,update:value=>calls.push([name,value]),refresh:()=>calls.push([name,'refresh'])});
 watchRatings(window,entry('menu',{kind:'track',key:'1'}));watchRatings(window,entry('drawer',{kind:'track',key:'1'},()=>alive));watchRatings(window,entry('mini',{kind:'track',key:'1'}));watchRatings(window,entry('other',{kind:'track',key:'2'}));watchRatings(window,entry('artist',{kind:'artist',artist:'Name'}));
 const value={rating:5,favourite:true};announceRating(window,{kind:'track',key:'1'},value);assert.deepEqual(calls,[['menu',value],['drawer',value],['mini',value]]);
 calls.length=0;alive=false;announceRating(window,{kind:'track',key:1},{rating:3,favourite:false});assert.deepEqual(calls.map(c=>c[0]),['menu','mini']);
 calls.length=0;window.dispatchEvent(new Event('focus'));assert.deepEqual(calls.map(c=>c[0]),['menu','mini','other','artist']);
 assert(sameRatedItem({kind:'album',artist:'NAME',album:'Record'},{kind:'album',artist:'Name',album:'record'}));assert(!sameRatedItem({kind:'artist',artist:'Name'},{kind:'album',artist:'Name'}));assert(!sameRatedItem({kind:'album',artist:'Name',album:'One'},{kind:'album',artist:'Name',album:'Two'}));
});
