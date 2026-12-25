import {createConversion} from '../../public/player-conversion.js';
import {createQueuePersistence} from '../../public/player-queue-persistence.js';
import {createEqualiser} from '../../public/player-equaliser.js';
import {createSoundController} from '../../public/player-sound.js';
import {createTrackCache} from '../../public/player-track-cache.js';
import test from 'node:test';import assert from 'node:assert/strict';import fs from 'node:fs';import vm from 'node:vm';
for(const enabled of [true,false])test('enabled='+enabled+' persistent host boots with the reporter API and owns audio, recommendations state and media controls without a room view',async()=>{
 const commands=[],states=[],handlers={},audio={volume:0,paused:true},storage={getItem:()=>null,setItem(){}},data={listener:'alice',tracks:[{key:'1',title:'Track'}]};let reporterOptions,engineOptions,restored,seeded;
 const engine={restore(user){restored=user;},current(){return null;},setQueue(...args){seeded=args;},snapshot(){return {paused:true};},command(...args){commands.push(args);},playSelection(...args){return args;},destroy(){commands.push(['destroy']);}};
 const window={fetch:async()=>({ok:true,json:async()=>data}),sessionStorage:storage,navigator:{mediaSession:{setActionHandler(action,fn){handlers[action]=fn;}}}};
 const document={body:{dataset:{csrf:'token'}}};
 const source=fs.readFileSync(new URL('../../public/player-host.js',import.meta.url),'utf8').replace(/^import[^\n]+\n/gm,'').replace('export function createPlayerHost','function createPlayerHost')+'\nthis.createPlayerHost=createPlayerHost;';
 const context={createConversion,createAudioTransport:()=>Object.assign(audio,{status:()=>({mode:'off'}),sample:()=>({active:false,data:new Uint8Array(512).fill(128)}),setPlan(){},selectTrack(){},clear(){},destroy(){}}),createSoundController,createEqualiser,createQueuePersistence,createTrackCache,createListeningReporter:options=>{reporterOptions=options;return {finish(){},flush(){return Promise.resolve();}};},createPlayerEngine:options=>{engineOptions=options;return engine;},Uint8Array};vm.runInNewContext(source,context);
 const host=context.createPlayerHost({audio,document,window,enabled,onState:state=>states.push(state)});
 await host.seed();if(!enabled){assert.equal(restored,undefined,'admin never restores listener playback');assert.equal(seeded,undefined,'admin never seeds an unplayable queue');assert.deepEqual(Object.keys(handlers),[],'admin has no OS playback handlers');assert.equal(await host.playSelection({kind:'track',key:'1'}),undefined);return;}assert.equal(restored,'alice');assert.equal(seeded[0],data.tracks);assert.equal(seeded[2],false,'initial queue never starts playback');assert.equal(reporterOptions.audio,audio);assert.equal(reporterOptions.csrf(),'token');assert.equal(engineOptions.audio,audio);assert.equal(engineOptions.storage.getItem('missing'),null);
 handlers.play();handlers.pause();assert.deepEqual(commands,[['play'],['pause']]);assert.deepEqual(await host.playSelection({kind:'album',album:'Album'}),[{kind:'album',album:'Album'},'play']);
 engineOptions.onState({paused:true,track:null});assert.equal(states.length,1);assert.equal(window.navigator.mediaSession.playbackState,'paused');assert.equal(host.sample().active,false);assert.ok(host.sample().data.every(n=>n===128));host.destroy();assert.deepEqual(commands.at(-1),['destroy']);
});
