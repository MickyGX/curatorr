import {createPlayerEngine} from './player-engine.js';
import {createListeningReporter} from './player-history.js';

// Persistent audio host. Views issue commands and render snapshots only.
export function createPlayerHost({audio,document,window,onState}) {
 let engine,context,analyser,lastEntry='';
 const csrf=()=>document.body.dataset.csrf||'';
 const reporter=createListeningReporter({audio,getTrack:()=>engine?.current(),csrf,onStatus:text=>engine?.setHistoryStatus(text)});
 async function prepareAudio(){const C=window.AudioContext||window.webkitAudioContext;if(!C)return;try{if(!context){context=new C();analyser=context.createAnalyser();analyser.fftSize=1024;const source=context.createMediaElementSource(audio);source.connect(analyser);analyser.connect(context.destination);}if(context.state==='suspended')await context.resume();}catch{analyser=null;}}
 audio.volume=.65;
 engine=createPlayerEngine({audio,fetch:window.fetch.bind(window),reporter,prepareAudio,storage:window.sessionStorage,onState:state=>{
  if('mediaSession'in window.navigator){window.navigator.mediaSession.playbackState=state.paused?'paused':'playing';if(state.track?.id!==lastEntry){lastEntry=state.track?.id||'';if(!state.track)window.navigator.mediaSession.metadata=null;else if('MediaMetadata'in window){const t=state.track;window.navigator.mediaSession.metadata=new window.MediaMetadata({title:t.title,artist:t.artist,album:t.album,artwork:[{src:'/api/music/thumb/track/'+encodeURIComponent(t.key)}]});}}}
  onState(state);
 }});
 if('mediaSession'in window.navigator)for(const [action,fn]of Object.entries({play:()=>engine.command('play'),pause:()=>engine.command('pause'),previoustrack:()=>engine.command('previous'),nexttrack:()=>engine.command('next'),seekto:data=>engine.command('seek',Number(data.seekTime)/(engine.snapshot().duration||1))})){try{window.navigator.mediaSession.setActionHandler(action,fn);}catch{}}
 let initial=null;
 const ready=window.fetch('/api/player/queue').then(async response=>{if(!response.ok)throw Error();initial=await response.json();engine.restore(initial.listener);return initial;}).catch(()=>{engine.say('Your music could not be loaded. Refresh or sign in again.');return null;});
 return {engine,ready,async seed(){const data=await ready;if(data&&!engine.current()&&data.tracks?.length)engine.setQueue(data.tracks,0,false,{origin:'Recent listening'});},async playSelection(selection,mode='play'){await ready;return engine.playSelection(selection,mode);},sample(mode=0){const data=new Uint8Array(analyser?.frequencyBinCount||512),state=engine.snapshot(),active=!!analyser&&!state.paused;if(active){if(mode===1)analyser.getByteFrequencyData(data);else analyser.getByteTimeDomainData(data);}else data.fill(mode===1?0:128);return {data,active};},destroy(){engine.destroy();context?.close();}};
}
