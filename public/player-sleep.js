// Wall-clock timer belongs to the engine, so navigation cannot reset it.
export function createSleepTimer({clock=Date.now,setTimer=setTimeout,clearTimer=clearTimeout,expire,change=()=>{}}){
 let mode='off',deadline=0,minutes=0,timer=null,destroyed=false;
 const snapshot=()=>({mode,minutes,remaining:mode==='time'?Math.max(0,Math.ceil((deadline-clock())/1000)):0});
 function cancel(){clearTimer(timer);timer=null;mode='off';deadline=0;minutes=0;}
 function finish(){cancel();expire();change();}
 function tick(){if(destroyed||mode!=='time')return;if(clock()>=deadline){finish();return;}change();timer=setTimer(tick,Math.min(1000,deadline-clock()));}
 return {snapshot,set(value){cancel();if(value==='track')mode='track';else if([15,30,45,60,90].includes(Number(value))){mode='time';minutes=Number(value);deadline=clock()+Number(value)*60000;timer=setTimer(tick,1000);}change();},ended(){if(mode!=='track')return false;finish();return true;},cancel(){cancel();change();},destroy(){destroyed=true;cancel();}};
}
