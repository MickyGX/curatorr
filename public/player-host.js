import {createConversion} from './player-conversion.js';
import {createAudioTransport} from './player-audio-transport.js';
import {createSoundController} from './player-sound.js';
import {createEqualiser} from './player-equaliser.js';
import {createTrackCache} from './player-track-cache.js';
import {createPlayerEngine} from './player-engine.js';
import {createQueuePersistence} from './player-queue-persistence.js';
import {createListeningReporter} from './player-history.js';

// Persistent audio host. Views issue commands and render snapshots only.
export function createPlayerHost({audio:nativeAudio,document,window,onState,enabled=true}) {
 let engine,lastEntry='',lastWarm='',cacheEnabled=true;
 const conversion=createConversion({fetch:window.fetch.bind(window),URL:window.URL,csrf:()=>document.body.dataset.csrf||'',onChange:value=>{if(engine)onState({...engine.snapshot(),conversion:value});}});
 const cache=createTrackCache({fetch:window.fetch.bind(window),URL:window.URL,onChange:value=>{if(engine)onState({...engine.snapshot(),cache:value});}});
 const storage={getItem:key=>{try{return window.localStorage.getItem(key)||window.sessionStorage.getItem(key);}catch{return window.sessionStorage.getItem(key);}},setItem:(key,value)=>{try{window.localStorage.setItem(key,value);}catch{window.sessionStorage.setItem(key,value);}}};
 try{const preferences=JSON.parse(window.localStorage.getItem('curatorr-room-preferences:'+document.body.dataset.identity)||'{}');cacheEnabled=preferences.prepare!==false;}catch{}
 const equaliser=createEqualiser({storage:window.localStorage,key:'curatorr-equaliser:'+document.body.dataset.identity,onChange:()=>{if(engine)onState({...engine.snapshot(),equaliser:equaliser.snapshot()});}});
 const sound=createSoundController({fetch:window.fetch.bind(window),storage:window.localStorage,key:'curatorr-sound:'+document.body.dataset.identity,onChange:()=>{if(engine)onState({...engine.snapshot(),sound:sound.snapshot(),transitions:audio.status()});}});
 const audio=createAudioTransport({nativeAudio,window,fetch:window.fetch.bind(window),identity:document.body.dataset.identity,advance:(id,commit)=>engine?.adoptPrepared(id,commit)||false,onGraph:(context,gain)=>{sound.attach(context,gain);return equaliser.attach(context,gain);},onChange:value=>{if(engine)onState({...engine.snapshot(),transitions:value});}});
 try{const preferences=JSON.parse(window.localStorage.getItem('curatorr-room-preferences:'+document.body.dataset.identity)||'{}');audio.setWaveformEnabled(preferences.waveform===true);}catch{}
 const persistence=createQueuePersistence({indexedDB:window.indexedDB,storage,onWarning:text=>engine?.say(text)});
 const csrf=()=>document.body.dataset.csrf||'';
 const reporter=createListeningReporter({audio,getTrack:()=>engine?.current(),csrf,onStatus:text=>engine?.setHistoryStatus(text)});
 async function prepareAudio(){await audio.ensureContext();}
 audio.volume=.65;
 engine=createPlayerEngine({audio,fetch:window.fetch.bind(window),reporter,prepareAudio,storage,persistence,resolveSource:track=>{conversion.select(track.key);audio.selectTrack(track,{directOnly:!!conversion.source(track.key)});cache.pin(track.key);return conversion.source(track.key)||cache.get(track.key)||'/api/player/stream/'+encodeURIComponent(track.key);},onState:state=>{
  conversion.select(state.track?.key||'');const converted=!!conversion.source(state.track?.key);
  const next=engine?.preparedNext?.(),sameAlbum=!!next&&!!state.track?.album&&state.track.album.toLowerCase()===next.album.toLowerCase()&&state.track.artist.toLowerCase()===next.artist.toLowerCase()&&!state.shuffle;audio.setPlan({track:next,blocked:converted||conversion.snapshot().phase==='preparing'||!cacheEnabled||state.phase!=='playing'||state.paused,sameAlbum});
  if(!state.track){audio.clear();lastWarm='';if(cache.status().tracks||cache.status().pending)cache.clear();}else if(audio.status().mode==='off'&&cacheEnabled&&state.phase==='playing'&&state.position>=2&&!state.paused&&!window.navigator.connection?.saveData&&!/2g/.test(window.navigator.connection?.effectiveType||'')){const next=engine?.upcoming();if(next?.key&&lastWarm!==next.key){lastWarm=next.key;cache.warm(next.key);}}else{cache.cancel();lastWarm='';}
  if('mediaSession'in window.navigator){window.navigator.mediaSession.playbackState=state.paused?'paused':'playing';if(window.navigator.mediaSession.setPositionState&&state.duration>0)try{window.navigator.mediaSession.setPositionState({duration:state.duration,position:Math.min(state.duration,Math.max(0,state.position||0)),playbackRate:1});}catch{}if(state.track?.id!==lastEntry){lastEntry=state.track?.id||'';if(!state.track)window.navigator.mediaSession.metadata=null;else if('MediaMetadata'in window){const t=state.track;window.navigator.mediaSession.metadata=new window.MediaMetadata({title:t.title,artist:t.artist,album:t.album,artwork:[{src:'/api/music/thumb/track/'+encodeURIComponent(t.key)}]});}}}
  sound.track(state.track?.key||'');onState({...state,cache:cache.status(),sound:sound.snapshot(),equaliser:equaliser.snapshot(),transitions:audio.status(),conversion:conversion.snapshot()});
 }});
 if(enabled&&'mediaSession'in window.navigator)for(const [action,fn]of Object.entries({play:()=>engine.command('play'),pause:()=>engine.command('pause'),previoustrack:()=>engine.command('previous'),nexttrack:()=>engine.command('next'),seekto:data=>engine.command('seek',Number(data.seekTime)/(engine.snapshot().duration||1))})){try{window.navigator.mediaSession.setActionHandler(action,fn);}catch{}}
 let initial=null;
 const ready=window.fetch('/api/player/queue').then(async response=>{if(!response.ok)throw Error();initial=await response.json();if(enabled){await persistence.load(initial.listener);engine.restore(initial.listener);}return initial;}).catch(()=>{engine.say('Your music could not be loaded. Refresh or sign in again.');return null;});
 return {engine,ready,async convertCurrent(){const track=engine.current();if(!track)return;engine.command('pause');const url=await conversion.prepare(track.key);if(url&&engine.current()?.id===track.id){audio.clearUpcoming();cache.cancel();engine.command('reload-source');}},useOriginal(){conversion.clear();engine.command('reload-source');},setTransitionMode:value=>audio.setMode(value),setWaveformEnabled:value=>audio.setWaveformEnabled(value),setSoundMode:value=>sound.setMode(value),setEqualiser:value=>equaliser.set(value),cacheStatus:cache.status,clearCache(){audio.clearUpcoming();lastWarm='';cache.clear({keepPinned:true});},setCacheEnabled(value){cacheEnabled=!!value;if(!cacheEnabled){audio.clearUpcoming();lastWarm='';cache.clear({keepPinned:true});}},async seed(){const data=await ready;if(enabled&&data&&!engine.current()&&data.tracks?.length)engine.setQueue(data.tracks,0,false,{origin:'Recent listening'});},async playSelection(selection,mode='play'){if(!enabled)return;await ready;return engine.playSelection(selection,mode);},sample:mode=>audio.sample(mode),destroy(){conversion.clear();equaliser.destroy();sound.destroy();engine.destroy();persistence.close();cache.clear();audio.destroy();}};
}
