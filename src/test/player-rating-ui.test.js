import test from 'node:test';
import assert from 'node:assert/strict';
import {createMiniPreferences} from '../../public/player-preferences.js';
test('background Plex refresh never consumes a mini-player click or overwrites its confirmed save',async()=>{
 class Change extends Event{constructor(type,init){super(type);this.detail=init.detail;}}
 class Element extends EventTarget{constructor(){super();this.style={};this.dataset={};this.attributes={};this.classList={toggle(){}};this.isConnected=true;this.hidden=true;}setAttribute(k,v){this.attributes[k]=v;}focus(){}contains(){return false;}}
 const ids=Object.fromEntries(['mini-feedback','mini-rating','mini-favourite','mini-rating-menu','mini-rating-fill','mini-feedback-status','mini-rating-value'].map(k=>[k,new Element()]));const options=Array.from({length:6},(_,i)=>{const b=new Element();b.dataset.miniRating=String(i);return b;});ids['mini-rating-menu'].querySelectorAll=()=>options;
 const window=new EventTarget();window.CustomEvent=Change;const document=new EventTarget();document.defaultView=window;document.getElementById=id=>ids[id];let reads=0,resolveOld,posts=0;
 const fetch=async(url,options)=>{if(options?.method==='POST'){posts++;assert.equal(JSON.parse(options.body).favourite,true);return Response.json({rating:5,favourite:true});}if(++reads===1)return Response.json({rating:0,favourite:false});return new Promise(resolve=>resolveOld=resolve);};
 const prefs=createMiniPreferences({document,fetch,csrf:'test'});prefs.setTrack('1');await new Promise(setImmediate);assert.equal(ids['mini-rating'].disabled,false);
 window.dispatchEvent(new Event('focus'));assert.equal(ids['mini-rating'].disabled,false,'returning from the iframe must leave the first click usable');ids['mini-favourite'].dispatchEvent(new Event('click'));await new Promise(setImmediate);assert.equal(posts,1);assert.equal(ids['mini-favourite'].attributes['aria-pressed'],'true');
 resolveOld(Response.json({rating:0,favourite:false}));await new Promise(setImmediate);assert.equal(ids['mini-favourite'].attributes['aria-pressed'],'true','an older read must not replace the save');assert.equal(ids['mini-rating-value'].textContent,'5');
});
