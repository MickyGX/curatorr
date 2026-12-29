// Observe layout changes only; no playback clock or continuous animation loop.
export function watchNowPlaying({document,window,getTrack,onChange}){
 const artwork=document.getElementById('room-artwork'),title=document.getElementById('room-title');let frame=null,last='',trackKey='';
 function check(){frame=null;const track=getTrack(),key=String(track?.key||'');
  const width=window.innerWidth,height=window.innerHeight,nav=document.querySelector('.dash-sidebar')?.getBoundingClientRect();
  const top=nav&&nav.bottom>0&&nav.bottom<height/2?nav.bottom:0;
  const ratio=element=>{const r=element.getBoundingClientRect();return r.width>0&&r.height>0?Math.max(0,Math.min(r.right,width)-Math.max(r.left,0))*Math.max(0,Math.min(r.bottom,height)-Math.max(r.top,top))/(r.width*r.height):0;};
  const visible=!!track&&!document.hidden&&!document.body.classList.contains('b-dialog-open')&&ratio(artwork)>=.15&&ratio(title)>=.75;
  const signature=key+'|'+visible;if(signature!==last){last=signature;onChange({key,visible});}
 }
 function refresh(){if(frame===null)frame=window.requestAnimationFrame(check);}
 document.addEventListener('scroll',refresh,{capture:true,passive:true});window.addEventListener('resize',refresh);document.addEventListener('visibilitychange',refresh);
 const observer=new window.MutationObserver(refresh);observer.observe(document.body,{attributes:true,attributeFilter:['class']});
 refresh();return {refresh,track(key){key=String(key||'');if(key!==trackKey){trackKey=key;refresh();}},destroy(){if(frame!==null)window.cancelAnimationFrame(frame);observer.disconnect();document.removeEventListener('scroll',refresh,true);window.removeEventListener('resize',refresh);document.removeEventListener('visibilitychange',refresh);}};
}
