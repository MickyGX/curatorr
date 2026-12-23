import {createVoice,scheduleSuccessor,transitionTiming} from './player-transition-core.js';
import {createDecodedStore} from './player-decoded-store.js';
import {preparedPeaks} from './player-peaks.js';

// HTML-audio-compatible facade. The engine remains the sole owner of the queue.
export function createAudioTransport({nativeAudio,window,fetch,identity,advance=()=>false,onGraph=()=>{},onChange=()=>{},setTimer=setTimeout,clearTimer=clearTimeout}) {
  const audio=new EventTarget();let context,analyser,input,volumeNode,nativeSource,store;
  let waveformEnabled=false,directOnly=false;
  let mode='off',track=null,url='',active=null,tail=null,plan=null,desired=null,preparing='',generation=0,controller=null;
  let paused=true,offset=0,volume=.65,muted=false,timer=null,pumping=false,destroyed=false,backend='direct',message='Direct streaming',attempted='',loadingMetadata=false;
  const preference='curatorr-transitions:'+identity;
  try{const saved=window.localStorage?.getItem(preference);if(['gapless','2','4','6','8'].includes(saved))mode=saved;}catch{}
  const emit=type=>audio.dispatchEvent(new Event(type));
  function status(){return {mode,backend,message,peaks:waveformEnabled&&active?preparedPeaks(active.buffer):null,...(store?.status()||{bytes:0,limit:0,tracks:0}),prepared:plan?.track.title||''};}
  function tell(){if(!destroyed)onChange(status());}
  function nativeLevel(){if(volumeNode){volumeNode.gain.setValueAtTime(muted?0:volume,context.currentTime);nativeAudio.volume=1;nativeAudio.muted=false;}else{nativeAudio.volume=volume;nativeAudio.muted=muted;}}
  async function ensureContext(){
    const C=window.AudioContext||window.webkitAudioContext;if(!C)return false;
    if(!context){
      context=new C();analyser=context.createAnalyser();analyser.fftSize=1024;analyser.smoothingTimeConstant=.82;
      input=context.createGain();volumeNode=context.createGain();(onGraph(context,input)||input).connect(analyser);analyser.connect(volumeNode);volumeNode.connect(context.destination);
      nativeSource=context.createMediaElementSource(nativeAudio);nativeSource.connect(input);nativeLevel();
      const lowMemory=Number(window.navigator.deviceMemory)>0&&Number(window.navigator.deviceMemory)<=2;
      const mobile=window.matchMedia?.('(pointer:coarse)').matches&&window.matchMedia?.('(max-width:600px)').matches;
      store=createDecodedStore({fetch,decode:data=>context.decodeAudioData(data),sampleRate:()=>context.sampleRate,maxBytes:(lowMemory?96:mobile?192:256)*1024*1024,maxTrackBytes:(lowMemory?48:128)*1024*1024});

    }
    if(context.state==='suspended')await context.resume();return context.state==='running';
  }
  function restoreGain(){if(active&&context){active.level.gain.cancelScheduledValues(context.currentTime);active.level.gain.setValueAtTime(1,context.currentTime);}}
  function cancelPlan(){attempted='';generation++;controller?.abort();controller=null;store?.cancel();preparing='';if(plan){plan.voice.stop();plan=null;}restoreGain();}
  function stopTail(){tail?.stop();tail=null;}
  function position(){return active?Math.min(active.buffer.duration,paused?offset:active.offset+Math.max(0,context.currentTime-active.when)):nativeAudio.currentTime||0;}
  function tick(){clearTimer(timer);timer=null;if(destroyed||!active||paused)return;pump();if(active&&!paused){emit('timeupdate');timer=setTimer(tick,100);}}
  function finishBuffered(){if(!active||paused)return;offset=active.buffer.duration;paused=true;clearTimer(timer);active.stop();emit('timeupdate');emit('ended');}
  function pump(){
    if(pumping||destroyed||!context)return;pumping=true;
    try{
      if(tail&&context.currentTime>=tail.end){stopTail();store?.pin([track?.key,desired?.key].filter(Boolean));tell();}
      if(plan&&!paused&&context.currentTime>=plan.timing.start){
        const next=plan;plan=null;
        const accepted=advance(next.track.id,()=>{
          const old=active;active=next.voice;track=next.track;offset=Math.max(0,context.currentTime-active.when);paused=false;backend='scheduled';
          if(next.timing.fade&&old&&context.currentTime<old.end)tail=old;else old?.stop();
          store.pin([track.key,tail?.trackKey].filter(Boolean));
          active.trackKey=track.key;active.source.onended=()=>{pump();if(active===next.voice)finishBuffered();};
          message=next.timing.fade?'Crossfade · '+next.timing.fade.toFixed(1)+' s':'Gapless · scheduled decoded boundary';
        });
        if(!accepted){next.voice.stop();restoreGain();message='Transition cancelled; queue kept';}
        else{emit('durationchange');emit('playing');tell();}
      }
      if(active&&!paused&&!plan&&context.currentTime>=active.end)finishBuffered();
    }finally{pumping=false;}
  }
  function stopBuffered(){desired=null;cancelPlan();stopTail();active?.stop();active=null;paused=true;offset=0;clearTimer(timer);timer=null;}
  async function play(){
    const token=++generation;controller?.abort();controller=new AbortController();const signal=controller.signal;
    const allowed=!directOnly&&mode!=='off'&&!window.navigator.connection?.saveData&&!/2g/.test(window.navigator.connection?.effectiveType||'');
    if(active){await ensureContext();if(token!==generation||signal.aborted)throw new DOMException('Playback cancelled','AbortError');active.stop();active=createVoice(context,active.buffer,input,{when:context.currentTime+.02,offset:Math.min(offset,Math.max(0,active.buffer.duration-.001))});active.trackKey=track.key;const voice=active;voice.source.onended=()=>{pump();if(active===voice)finishBuffered();};paused=false;emit('playing');emit('play');tick();return;}
    if(allowed&&track&&await ensureContext()){
      try{
        message='Preparing decoded audio…';tell();store.pin([track.key]);
        const buffer=store.get(track.key)||await store.load(track,{signal});
        if(token!==generation||signal.aborted)throw new DOMException('Playback cancelled','AbortError');
        // Native metadata may already have applied the engine's pending seek.
        backend='scheduled';paused=true;offset=Math.max(0,Math.min(buffer.duration,Number(nativeAudio.currentTime)||0));
        active={buffer,when:context.currentTime,offset:0,end:context.currentTime+buffer.duration,stop(){},level:context.createGain()};
        loadingMetadata=true;emit('durationchange');emit('loadedmetadata');loadingMetadata=false;
        if(token!==generation||signal.aborted)throw new DOMException('Playback cancelled','AbortError');
        const startOffset=offset;active=createVoice(context,buffer,input,{when:context.currentTime+.02,offset:startOffset});active.trackKey=track.key;
        const voice=active;voice.source.onended=()=>{pump();if(active===voice)finishBuffered();};paused=false;
        message='Decoded audio · preparing the next boundary';tell();emit('playing');emit('play');tick();return;
      }catch(error){if(error.name==='AbortError'||token!==generation)throw error;active=null;backend='direct';message='Direct stream fallback · '+error.message;tell();}
    }else{backend='direct';message=directOnly?'MP3 conversion · prepared track':mode==='off'?'Direct streaming':'Direct streaming · audio preparation unavailable or data saving enabled';tell();}
    if(token!==generation||signal.aborted)throw new DOMException('Playback cancelled','AbortError');
    return nativeAudio.play();
  }
  function pause(){
    pump();const at=position();cancelPlan();stopTail();if(active){active.stop();offset=at;paused=true;clearTimer(timer);timer=null;emit('pause');}else nativeAudio.pause();tell();
  }
  function setPlan(value){
    desired=value?.track||null;
    if(!desired||directOnly||mode==='off'||value.blocked){if(plan||preparing)cancelPlan();store?.pin([track?.key,tail?.trackKey].filter(Boolean));return;}
    if(!active||paused||tail||!store||position()<.25)return;
    const signature=track.id+'|'+desired.id+'|'+mode+'|'+value.sameAlbum;if(attempted===signature)return;
    if(plan?.track.id===desired.id&&plan.mode===mode&&plan.sameAlbum===value.sameAlbum||preparing===desired.id)return;
    const next=desired;cancelPlan();const token=generation;controller=new AbortController();const signal=controller.signal;
    attempted=signature;preparing=next.id;store.pin([track.key,next.key]);message='Preparing next decoded track…';tell();
    store.load(next,{signal}).then(buffer=>{
      if(token!==generation||signal.aborted||destroyed||!active||paused)return;
      preparing='';const timing=transitionTiming({end:active.end,now:context.currentTime,currentDuration:active.buffer.duration,nextDuration:buffer.duration,seconds:mode==='gapless'?0:Number(mode),sameAlbum:value.sameAlbum});
      if(!timing){message='Next track ready; boundary too close for scheduling';tell();return;}
      const voice=scheduleSuccessor(context,active,buffer,input,timing);voice.trackKey=next.key;
      plan={voice,track:next,timing,mode,sameAlbum:value.sameAlbum};message=(timing.fade?'Crossfade '+timing.fade.toFixed(1)+' s':'Gapless boundary')+' ready · '+next.title;tell();
    }).catch(error=>{if(token!==generation||error.name==='AbortError')return;preparing='';message='Next transition uses normal playback · '+error.message;tell();});
  }
  const forwarded=[];
  for(const name of ['timeupdate','durationchange','loadedmetadata','volumechange','play','pause','waiting','playing','ended','error','seeking','seeked']){
    const handler=()=>{if(!active){if(name==='volumechange'&&volumeNode)return;emit(name);}};
    nativeAudio.addEventListener(name,handler);forwarded.push([name,handler]);
  }
  Object.defineProperties(audio,{
    src:{get:()=>url,set:value=>{stopBuffered();url=String(value);nativeAudio.src=url;backend='direct';}},
    currentTime:{get:()=>position(),set:value=>{if(!active){nativeAudio.currentTime=value;return;}if(loadingMetadata){offset=Math.max(0,Math.min(active.buffer.duration,Number(value)||0));emit('seeking');emit('seeked');return;}const wasPlaying=!paused;pause();offset=Math.max(0,Math.min(active.buffer.duration,Number(value)||0));emit('seeking');emit('seeked');emit('timeupdate');if(wasPlaying)play().catch(()=>{});}},
    duration:{get:()=>active?active.buffer.duration:nativeAudio.duration},
    paused:{get:()=>active?paused:nativeAudio.paused},
    seeking:{get:()=>active?false:nativeAudio.seeking},
    readyState:{get:()=>active?4:nativeAudio.readyState},
    error:{get:()=>active?null:nativeAudio.error},
    volume:{get:()=>volume,set:value=>{volume=Math.max(0,Math.min(1,Number(value)||0));nativeLevel();emit('volumechange');}},
    muted:{get:()=>muted,set:value=>{muted=!!value;nativeLevel();emit('volumechange');}}
  });
  Object.assign(audio,{play,pause,ensureContext,setPlan,status,
    selectTrack(value,options={}){track=value;directOnly=options.directOnly===true;store?.pin([track?.key].filter(Boolean));},
    setMode(value){mode=['gapless','2','4','6','8'].includes(String(value))?String(value):'off';cancelPlan();try{window.localStorage?.setItem(preference,mode);}catch{}message=active?'New transition setting applies to the next boundary':mode==='off'?'Direct streaming':'Prepared transitions on · press Play or select a track';tell();},
    removeAttribute(name){if(name==='src'){stopBuffered();url='';nativeAudio.removeAttribute('src');}},
    load(){if(active)return;nativeAudio.load();},
    clearUpcoming(){cancelPlan();store?.pin([track?.key,tail?.trackKey].filter(Boolean));message='Upcoming decoded audio cleared; current audio kept';tell();},
    clear(){stopBuffered();store?.clear();message='Audio preparation cleared';tell();},
    setWaveformEnabled(value){waveformEnabled=!!value;tell();},
    sample(mode=0){const data=new Uint8Array(analyser?.frequencyBinCount||512),playing=!!analyser&&!audio.paused;if(playing){if(mode===1)analyser.getByteFrequencyData(data);else analyser.getByteTimeDomainData(data);}else data.fill(mode===1?0:128);return {data,active:playing,sampleRate:context?.sampleRate||48000};},
    destroy(){destroyed=true;stopBuffered();store?.clear();nativeAudio.pause();for(const [name,handler]of forwarded)nativeAudio.removeEventListener(name,handler);context?.close();}
  });
  return audio;
}
