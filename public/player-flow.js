// Three frequency bands drive layered progress without fetching or decoding extra audio.
export function frequencyBands(sample){
 const data=sample?.data;if(!sample?.active||!data?.length)return [0,0,0];
 const binHz=(sample.sampleRate||48000)/(data.length*2);
 return [[20,250],[250,2000],[2000,12000]].map(([lo,hi])=>{let total=0,count=0;for(let i=Math.max(1,Math.ceil(lo/binHz));i<Math.min(data.length,Math.ceil(hi/binHz));i++){total+=(Math.max(0,Math.min(255,Number(data[i])||0))/255)**2;count++;}return count?Math.min(1,Math.sqrt(total/count)*2):0;});
}
export function bandPath(level,phase,band,progress=1){
 const end=800*Math.max(0,Math.min(1,Number(progress)||0));let d='M0 20';for(let point=0;point<=100;point++){const at=point/100,x=end*at,envelope=Math.sin(Math.PI*at),wave=(1+Math.sin(at*800*(.014+band*.008)+phase*(1+band*.17)))/2,y=20-Math.max(0,Math.min(1,level))*14*envelope*wave;d+=' L'+x.toFixed(2)+' '+y.toFixed(2);}return d+' L'+end.toFixed(2)+' 20 Z';
}
export function createFlowRenderer({root,window,document,sample,getState}){
 const paths=[...root.querySelectorAll('path')],reduced=window.matchMedia('(prefers-reduced-motion: reduce)');
 let frame=0,enabled=false,last=0,levels=[0,0,0],destroyed=false;
 function stop(){window.cancelAnimationFrame(frame);frame=0;last=0;}
 function tick(now){frame=0;const state=getState()||{};if(destroyed||!enabled||state.paused||state.phase!=='playing'||document.hidden||reduced.matches)return;
  if(now-last>=16){last=now;const bands=frequencyBands(sample());levels=levels.map((value,i)=>value+(bands[i]-value)*(bands[i]>value?.48:.16));for(let i=0;i<paths.length;i++)paths[i].setAttribute('d',bandPath(levels[i],now/220,i,state.duration>0?state.position/state.duration:0));}
  frame=window.requestAnimationFrame(tick);
 }
 function update(active){enabled=!!active;const state=getState()||{};if(!enabled||state.paused||state.phase!=='playing'||document.hidden||reduced.matches){stop();levels=[0,0,0];for(let i=0;i<paths.length;i++)paths[i].setAttribute('d',bandPath(0,0,i));}else if(!frame)frame=window.requestAnimationFrame(tick);}
 const refresh=()=>update(enabled);document.addEventListener('visibilitychange',refresh);reduced.addEventListener('change',refresh);
 return {update,destroy(){destroyed=true;stop();document.removeEventListener('visibilitychange',refresh);reduced.removeEventListener('change',refresh);}};
}
