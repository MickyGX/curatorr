// Three frequency bands drive layered progress without fetching or decoding extra audio.
export function frequencyBands(sample){
 const data=sample?.data;if(!sample?.active||!data?.length)return [0,0,0];
 const binHz=(sample.sampleRate||48000)/(data.length*2);
 return [[20,250],[250,2000],[2000,12000]].map(([lo,hi])=>{let total=0,count=0;for(let i=Math.max(1,Math.ceil(lo/binHz));i<Math.min(data.length,Math.ceil(hi/binHz));i++){total+=(Math.max(0,Math.min(255,Number(data[i])||0))/255)**2;count++;}return count?Math.min(1,Math.sqrt(total/count)*2):0;});
}
export function bandPath(level,phase,band){
 let d='M0 20';for(let x=0;x<=800;x+=8){const envelope=Math.sin(Math.PI*x/800),wave=(1+Math.sin(x*(.014+band*.008)+phase*(1+band*.17)))/2,y=20-Math.max(0,Math.min(1,level))*14*envelope*wave;d+=' L'+x+' '+y.toFixed(2);}return d+' L800 20 Z';
}
export function createFlowRenderer({root,window,document,sample,getState}){
 const paths=[...root.querySelectorAll('path')],reduced=window.matchMedia('(prefers-reduced-motion: reduce)');
 let frame=0,enabled=false,last=0,levels=[0,0,0],destroyed=false;
 function stop(){window.cancelAnimationFrame(frame);frame=0;last=0;}
 function tick(now){frame=0;const state=getState()||{};if(destroyed||!enabled||state.paused||state.phase!=='playing'||document.hidden||reduced.matches)return;
  if(now-last>=32){last=now;const bands=frequencyBands(sample());levels=levels.map((value,i)=>value+(bands[i]-value)*.24);for(let i=0;i<paths.length;i++)paths[i].setAttribute('d',bandPath(levels[i],now/1400,i));}
  frame=window.requestAnimationFrame(tick);
 }
 function update(active){enabled=!!active;const state=getState()||{};if(!enabled||state.paused||state.phase!=='playing'||document.hidden||reduced.matches){stop();levels=[0,0,0];for(let i=0;i<paths.length;i++)paths[i].setAttribute('d',bandPath(0,0,i));}else if(!frame)frame=window.requestAnimationFrame(tick);}
 const refresh=()=>update(enabled);document.addEventListener('visibilitychange',refresh);reduced.addEventListener('change',refresh);
 return {update,destroy(){destroyed=true;stop();document.removeEventListener('visibilitychange',refresh);reduced.removeEventListener('change',refresh);}};
}
