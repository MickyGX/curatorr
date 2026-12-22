import {createSoundController} from './player-sound.js';
import {createTrackCache} from './player-track-cache.js';
import {createPlayerEngine} from './player-engine.js';
import {createListeningReporter} from './player-history.js';

// Persistent audio host. Views issue commands and render snapshots only.
export function createPlayerHost({audio,document,window,onState}) {
 let engine,context,analyser,lastEntry='',lastWarm='',cacheEnabled=true;
 const cache=createTrackCache({fetch:window.fetch.bind(window),URL:window.URL,onChange:value=>{if(engine)onState({...engine.snapshot(),cache:value});}});
 const storage={getItem:key=>{try{return window.localStorage.getItem(key)||window.sessionStorage.getItem(key);}catch{return window.sessionStorage.getItem(key);}},setItem:(key,value)=>{try{window.localStorage.setItem(key,value);}catch{window.sessionStorage.setItem(key,value);}}};
 try{const preferences=JSON.parse(window.localStorage.getItem('curatorr-room-preferences:'+document.body.dataset.identity)||'{}');cacheEnabled=preferences.prepare!==false;}catch{}
 const sound=createSoundController({fetch:window.fetch.bind(window),storage:window.localStorage,key:'curatorr-sound:'+document.body.dataset.identity,onChange:()=>{if(engine)onState({...engine.snapshot(),sound:sound.snapshot()});}});
 const csrf=()=>document.body.dataset.csrf||'';
 const reporter=createListeningReporter({audio,getTrack:()=>engine?.current(),csrf,onStatus:text=>engine?.setHistoryStatus(text)});
 async function prepareAudio(){const C=window.AudioContext||window.webkitAudioContext;if(!C)return;try{if(!context){context=new C();analyser=context.createAnalyser();analyser.fftSize=1024;analyser.smoothingTimeConstant=.82;const source=context.createMediaElementSource(audio);const gain=context.createGain();source.connect(gain);gain.connect(analyser);analyser.connect(context.destination);sound.attach(context,gain);}if(context.state==='suspended')await context.resume();}catch{analyser=null;}}
 audio.volume=.65;
 engine=createPlayerEngine({audio,fetch:window.fetch.bind(window),reporter,prepareAudio,storage,resolveSource:track=>{cache.pin(track.key);return cache.get(track.key)||'/api/player/stream/'+encodeURIComponent(track.key);},onState:state=>{
  if(!state.track){lastWarm='';if(cache.status().tracks||cache.status().pending)cache.clear();}else if(cacheEnabled&&state.phase==='playing'&&state.position>=2&&!state.paused&&!window.navigator.connection?.saveData&&!/2g/.test(window.navigator.connection?.effectiveType||'')){const next=engine?.upcoming();if(next?.key&&lastWarm!==next.key){lastWarm=next.key;cache.warm(next.key);}}else{cache.cancel();lastWarm='';}
  if('mediaSession'in window.navigator){window.navigator.mediaSession.playbackState=state.paused?'paused':'playing';if(window.navigator.mediaSession.setPositionState&&state.duration>0)try{window.navigator.mediaSession.setPositionState({duration:state.duration,position:Math.min(state.duration,Math.max(0,state.position||0)),playbackRate:1});}catch{}if(state.track?.id!==lastEntry){lastEntry=state.track?.id||'';if(!state.track)window.navigator.mediaSession.metadata=null;else if('MediaMetadata'in window){const t=state.track;window.navigator.mediaSession.metadata=new window.MediaMetadata({title:t.title,artist:t.artist,album:t.album,artwork:[{src:'/api/music/thumb/track/'+encodeURIComponent(t.key)}]});}}}
  sound.track(state.track?.key||'');onState({...state,cache:cache.status(),sound:sound.snapshot()});
 }});
 if('mediaSession'in window.navigator)for(const [action,fn]of Object.entries({play:()=>engine.command('play'),pause:()=>engine.command('pause'),previoustrack:()=>engine.command('previous'),nexttrack:()=>engine.command('next'),seekto:data=>engine.command('seek',Number(data.seekTime)/(engine.snapshot().duration||1))})){try{window.navigator.mediaSession.setActionHandler(action,fn);}catch{}}
 let initial=null;
 const ready=window.fetch('/api/player/queue').then(async response=>{if(!response.ok)throw Error();initial=await response.json();engine.restore(initial.listener);return initial;}).catch(()=>{engine.say('Your music could not be loaded. Refresh or sign in again.');return null;});
 return {engine,ready,setSoundMode:value=>sound.setMode(value),cacheStatus:cache.status,clearCache(){lastWarm='';cache.clear({keepPinned:true});},setCacheEnabled(value){cacheEnabled=!!value;if(!cacheEnabled){lastWarm='';cache.clear({keepPinned:true});}},async seed(){const data=await ready;if(data&&!engine.current()&&data.tracks?.length)engine.setQueue(data.tracks,0,false,{origin:'Recent listening'});},async playSelection(selection,mode='play'){await ready;return engine.playSelection(selection,mode);},sample(mode=0){const data=new Uint8Array(analyser?.frequencyBinCount||512),state=engine.snapshot(),active=!!analyser&&!state.paused;if(active){if(mode===1)analyser.getByteFrequencyData(data);else analyser.getByteTimeDomainData(data);}else data.fill(mode===1?0:128);return {data,active};},destroy(){sound.destroy();engine.destroy();cache.clear();context?.close();}};
}
