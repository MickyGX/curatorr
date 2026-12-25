// Five bounded peaking bands. Positive gains reserve their sum plus 1 dB.
// Default bypass is a unity path; no processor or stored audio is created here.
export const EQ_FREQUENCIES=[80,250,1000,4000,12000];
export const EQ_PRESETS={flat:[0,0,0,0,0],warm:[3,1,0,-1,-2],voice:[-2,-1,3,2,-1],bright:[-2,-1,0,2,3]};
export function equaliserSettings(value){return {enabled:value?.enabled===true,bands:EQ_FREQUENCIES.map((_,i)=>typeof value?.bands?.[i]==='number'&&Number.isFinite(value.bands[i])?Math.max(-6,Math.min(6,Math.round(value.bands[i]*2)/2)):0)};}
export function equaliserHeadroom(value){const p=equaliserSettings(value);return p.enabled?-(1+p.bands.reduce((sum,gain)=>sum+Math.max(0,gain),0)):0;}
export function createEqualiser({storage,key,onChange=()=>{}}={}){
 let settings=equaliserSettings(null),context,input,output,preamp,filters=[],destroyed=false;
 try{settings=equaliserSettings(JSON.parse(storage?.getItem(key)||'null'));}catch{}
 const snapshot=()=>({...settings,bands:[...settings.bands],headroom:equaliserHeadroom(settings),ready:!!context});
 function param(p,value,time=.04){p.cancelScheduledValues(context.currentTime);p.setTargetAtTime(value,context.currentTime,time);}
 function apply(){if(context){const target=10**(equaliserHeadroom(settings)/20);param(preamp.gain,target,target < preamp.gain.value ? .005 : .12);filters.forEach((filter,i)=>param(filter.gain,settings.enabled?settings.bands[i]:0));}onChange(snapshot());}
 return {snapshot,attach(ctx,source){if(context)return output;context=ctx;input=source;preamp=ctx.createGain();output=ctx.createGain();filters=EQ_FREQUENCIES.map(frequency=>{const node=ctx.createBiquadFilter();node.type='peaking';node.frequency.value=Math.min(frequency,ctx.sampleRate*.45);node.Q.value=.8;return node;});preamp.gain.value=10**(equaliserHeadroom(settings)/20);filters.forEach((filter,i)=>filter.gain.value=settings.enabled?settings.bands[i]:0);input.connect(preamp);let tail=preamp;for(const filter of filters){tail.connect(filter);tail=filter;}tail.connect(output);apply();return output;},set(value){if(destroyed)return;settings=equaliserSettings(value);try{storage?.setItem(key,JSON.stringify(settings));}catch{}apply();},destroy(){destroyed=true;for(const node of [preamp,...filters,output])node?.disconnect();context=null;}};
}
