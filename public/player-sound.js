// Plex analysis uses dB gain and linear peak. Never amplify; reserve 1 dB headroom.
export function levelGain(info,mode='off'){
 if(!['track','album'].includes(mode))return {gain:1,message:'Loudness levelling off'};
 const data=info?.loudness||{},db=mode==='album'?data.albumGain:data.gain,peak=mode==='album'?data.albumPeak:data.peak;
 if(typeof db!=='number'||!Number.isFinite(db)||db < -60 || db > 30)return {gain:1,message:'No '+mode+' loudness analysis · original level'};
 const headroom=10**(-1/20),requested=Math.min(1,10**(db/20)),ceiling=typeof peak==='number'&&Number.isFinite(peak)&&peak>0?headroom/peak:headroom;
 const gain=Math.max(0,Math.min(requested,ceiling,1));return {gain,message:(mode==='album'?'Album':'Track')+' levelling · '+(20*Math.log10(Math.max(gain,.000001))).toFixed(1)+' dB · no amplification'};
}
export function createSoundController({fetch,storage,key,onChange=()=>{}}){
 let mode='off',node=null,context=null,track='',controller=null,generation=0,info=null,message='Loudness levelling off',destroyed=false;
 try{const saved=storage?.getItem(key);if(['track','album'].includes(saved))mode=saved;}catch{}
 const snapshot=()=>({mode,message});
 function apply(){const result=levelGain(info,mode);message=node?result.message:mode==='off'?'Loudness levelling off':'Press Play to initialise audio processing';if(node){node.gain.cancelScheduledValues(context.currentTime);node.gain.setTargetAtTime(result.gain,context.currentTime,.08);}onChange(snapshot());}
 async function load(){controller?.abort();const token=++generation;info=null;apply();if(!track||mode==='off'||destroyed)return;controller=new AbortController();try{const response=await fetch('/api/player/info/'+encodeURIComponent(track),{signal:controller.signal});if(!response.ok)throw Error();const data=await response.json();if(token!==generation||destroyed)return;info=data;apply();}catch(error){if(token===generation&&!destroyed&&error.name!=='AbortError'){message='Loudness analysis unavailable · original level';onChange(snapshot());}}}
 return {snapshot,attach(ctx,gain){context=ctx;node=gain;apply();},track(value){if(track===value)return;track=value||'';load();},setMode(value){mode=['track','album'].includes(value)?value:'off';try{storage?.setItem(key,mode);}catch{}load();},destroy(){destroyed=true;generation++;controller?.abort();}};
}
