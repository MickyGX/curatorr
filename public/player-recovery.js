// A retry belongs to one selected track. Stop/pause/selection invalidate timers.
export function createStreamRecovery({retry,fail,notice=()=>{},setTimer=setTimeout,clearTimer=clearTimeout,max=2}) {
 let count=0,timer=null,generation=0;
 const cancel=()=>{generation++;if(timer!==null)clearTimer(timer);timer=null;};
 return {cancel,reset(){cancel();count=0;},get attempts(){return count;},schedule(){
  if(timer!==null)return;if(count>=max){fail();return;}
  const token=++generation,attempt=++count;notice(attempt,max);
  timer=setTimer(()=>{timer=null;if(token===generation)retry();},attempt*1000);
 }};
}
